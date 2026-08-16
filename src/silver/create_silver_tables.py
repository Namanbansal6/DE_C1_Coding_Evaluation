"""
Build Silver tables from Bronze with quality flags and metrics.

Validation order: Type → Completeness → Uniqueness → RI → Business → finalize.
Rows are never deleted.
"""

from __future__ import annotations

import argparse
import importlib
import logging
import sys
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src import config
from src.bronze.ingest_common import configure_logging, get_spark, new_run_id
from src.silver.quality_common import (
    QUALITY_METRICS_SCHEMA,
    count_failures,
    count_family_failures,
    ensure_silver_schema,
    finalize_quality_result,
    metric_row,
    utc_now,
    write_silver_table,
)

logger = logging.getLogger(__name__)

# Numbered modules are loaded via importlib (names start with digits).
_completeness = importlib.import_module("src.silver.01_quality_completeness")
_uniqueness = importlib.import_module("src.silver.02_quality_uniqueness")
_type = importlib.import_module("src.silver.03_quality_type_validation")
_ri = importlib.import_module("src.silver.04_quality_referential_integrity")
_business = importlib.import_module("src.silver.05_quality_business_logic")


def apply_all_checks(
    spark: SparkSession, df: DataFrame, entity: str
) -> DataFrame:
    """Apply the full Silver quality stack without dropping rows."""
    out = _type.apply_type_validation(df, entity)
    out = _completeness.apply_completeness(out, entity)
    out = _uniqueness.apply_uniqueness(out, entity)
    out = _ri.apply_referential_integrity(spark, out, entity)
    out = _business.apply_business_logic(out, entity)
    return finalize_quality_result(out)


def _attach_run_metadata(
    df: DataFrame, silver_run_id: str, processed_ts: datetime
) -> DataFrame:
    return df.withColumn("silver_run_id", F.lit(silver_run_id)).withColumn(
        "silver_processed_ts", F.lit(processed_ts.replace(tzinfo=None)).cast("timestamp")
    )


def build_metrics_for_entity(
    df: DataFrame,
    entity: str,
    *,
    silver_run_id: str,
    execution_timestamp: datetime,
    check_ids: list[str],
) -> list[dict]:
    total = df.count()
    rows: list[dict] = []
    for check_id in check_ids:
        failed = count_failures(df, check_id)
        rows.append(
            metric_row(
                check_name=check_id,
                entity=entity,
                total=total,
                failed=failed,
                execution_timestamp=execution_timestamp,
                silver_run_id=silver_run_id,
            )
        )

    family = [
        ("TYPE", "dq_type_pass"),
        ("COMPLETENESS", "dq_completeness_pass"),
        ("UNIQUENESS", "dq_uniqueness_pass"),
        ("REFERENTIAL", "dq_referential_pass"),
        ("BUSINESS", "dq_business_pass"),
    ]
    for name, col in family:
        failed = count_family_failures(df, col)
        rows.append(
            metric_row(
                check_name=name,
                entity=entity,
                total=total,
                failed=failed,
                execution_timestamp=execution_timestamp,
                silver_run_id=silver_run_id,
            )
        )

    overall_failed = df.filter(F.col("quality_check_result") == "FAIL").count()
    rows.append(
        metric_row(
            check_name="OVERALL",
            entity=entity,
            total=total,
            failed=overall_failed,
            execution_timestamp=execution_timestamp,
            silver_run_id=silver_run_id,
        )
    )
    return rows


def create_silver_tables(
    spark: SparkSession | None = None, silver_run_id: str | None = None
) -> str:
    configure_logging()
    spark = spark or get_spark("ecommerce-silver")
    run_id = silver_run_id or new_run_id()
    ts = utc_now()
    ensure_silver_schema(spark)

    customers_b = spark.table(config.bronze_table(config.BRONZE_CUSTOMERS_TABLE))
    orders_b = spark.table(config.bronze_table(config.BRONZE_ORDERS_TABLE))
    products_b = spark.table(config.bronze_table(config.BRONZE_PRODUCTS_TABLE))

    customers = _attach_run_metadata(apply_all_checks(spark, customers_b, "customers"), run_id, ts)
    orders = _attach_run_metadata(apply_all_checks(spark, orders_b, "orders"), run_id, ts)
    products = _attach_run_metadata(apply_all_checks(spark, products_b, "products"), run_id, ts)

    customers = customers.cache()
    orders = orders.cache()
    products = products.cache()

    # Preserve all rows
    assert customers.count() == customers_b.count()
    assert orders.count() == orders_b.count()
    assert products.count() == products_b.count()

    write_silver_table(spark, customers, config.SILVER_CUSTOMERS_TABLE)
    write_silver_table(spark, orders, config.SILVER_ORDERS_TABLE)
    write_silver_table(spark, products, config.SILVER_PRODUCTS_TABLE)

    metric_rows: list[dict] = []
    metric_rows.extend(
        build_metrics_for_entity(
            customers,
            "customers",
            silver_run_id=run_id,
            execution_timestamp=ts,
            check_ids=[
                _type.TYPE_CORRUPT_RECORD,
                _type.TYPE_PK_NULL,
                _type.TYPE_DATE_NULL,
                _completeness.COMP_EMAIL,
                _uniqueness.UNIQ_CUSTOMER_ID,
                _business.BIZ_SEGMENT,
                _business.BIZ_MONEY_NONNEGATIVE,
            ],
        )
    )
    metric_rows.extend(
        build_metrics_for_entity(
            orders,
            "orders",
            silver_run_id=run_id,
            execution_timestamp=ts,
            check_ids=[
                _type.TYPE_CORRUPT_RECORD,
                _type.TYPE_PK_NULL,
                _type.TYPE_DATE_NULL,
                _completeness.COMP_CUSTOMER_ID,
                _completeness.COMP_PRODUCT_ID,
                _uniqueness.UNIQ_ORDER_ID,
                _ri.RI_CUSTOMER_NULL,
                _ri.RI_CUSTOMER_ORPHAN,
                _ri.RI_PRODUCT_NULL,
                _ri.RI_PRODUCT_ORPHAN,
                _business.BIZ_ORDER_STATUS,
                _business.BIZ_QUANTITY,
                _business.BIZ_MONEY_NONNEGATIVE,
                _business.BIZ_TOTAL_AMOUNT,
            ],
        )
    )
    metric_rows.extend(
        build_metrics_for_entity(
            products,
            "products",
            silver_run_id=run_id,
            execution_timestamp=ts,
            check_ids=[
                _type.TYPE_CORRUPT_RECORD,
                _type.TYPE_PK_NULL,
                _uniqueness.UNIQ_PRODUCT_ID,
                _business.BIZ_MONEY_NONNEGATIVE,
            ],
        )
    )

    metrics_df = spark.createDataFrame(metric_rows, schema=QUALITY_METRICS_SCHEMA)
    write_silver_table(spark, metrics_df, config.SILVER_QUALITY_METRICS_TABLE)

    cust_n, ord_n, prod_n, met_n = (
        customers.count(),
        orders.count(),
        products.count(),
        metrics_df.count(),
    )
    customers.unpersist()
    orders.unpersist()
    products.unpersist()

    logger.info("Silver tables created silver_run_id=%s", run_id)
    print(f"Silver complete silver_run_id={run_id}")
    print(f"  {config.silver_table('customers')}: {cust_n} rows")
    print(f"  {config.silver_table('orders')}: {ord_n} rows")
    print(f"  {config.silver_table('products')}: {prod_n} rows")
    print(f"  {config.silver_table('quality_metrics')}: {met_n} metric rows")
    return run_id


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Create Silver tables with DQ flags.")
    parser.add_argument("--run-id", default=None, help="Optional silver_run_id")
    args = parser.parse_args(argv)
    try:
        create_silver_tables(silver_run_id=args.run_id)
        return 0
    except Exception as exc:
        logger.exception("Silver creation failed")
        print(f"FAILED: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
