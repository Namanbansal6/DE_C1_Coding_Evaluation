"""
Validate Bronze tables after ingestion.

Checks:
- table schemas (business + metadata columns)
- row counts vs CSV
- intentional DQ defects survive Bronze unchanged in character
"""

from __future__ import annotations

import csv
import sys
from collections import Counter
from pathlib import Path

from pyspark.sql import functions as F

from src import config
from src.bronze.ingest_common import configure_logging, get_spark
from src.bronze.schemas import CUSTOMERS_SCHEMA, ORDERS_SCHEMA, PRODUCTS_SCHEMA, METADATA_COLUMNS


def _csv_row_count(path: Path) -> int:
    with path.open(newline="", encoding="utf-8") as fh:
        return sum(1 for _ in csv.DictReader(fh))


def _extra_dups(values: list[int]) -> int:
    counts = Counter(values)
    return sum(c - 1 for c in counts.values() if c > 1)


def validate_bronze(input_dir: Path | None = None) -> list[str]:
    configure_logging()
    spark = get_spark("ecommerce-bronze-validate")
    input_dir = (input_dir or config.RAW_DATA_DIR).resolve()
    errors: list[str] = []

    expected_counts = {
        "customers": _csv_row_count(input_dir / config.CUSTOMERS_CSV),
        "orders": _csv_row_count(input_dir / config.ORDERS_CSV),
        "products": _csv_row_count(input_dir / config.PRODUCTS_CSV),
    }
    schemas = {
        "customers": CUSTOMERS_SCHEMA,
        "orders": ORDERS_SCHEMA,
        "products": PRODUCTS_SCHEMA,
    }

    for entity, schema in schemas.items():
        table = config.bronze_table(entity)
        df = spark.table(table)
        cols = set(df.columns)
        for field in schema.fieldNames():
            if field not in cols:
                errors.append(f"{table} missing business column {field}")
        for meta in ("ingestion_timestamp", "source_file", "ingestion_run_id"):
            if meta not in cols:
                errors.append(f"{table} missing metadata column {meta}")
        if "_corrupt_record" not in cols:
            errors.append(f"{table} missing _corrupt_record column")

        row_count = df.count()
        expected = expected_counts[entity]
        print(f"{table}: rows={row_count} expected_csv={expected}")
        if row_count != expected:
            errors.append(f"{table} row_count {row_count} != csv {expected}")

        # No business quality columns should exist in Bronze.
        for banned in ("quality_check_result", "quality_flags", "dq_completeness_pass"):
            if banned in cols:
                errors.append(f"{table} unexpectedly has Silver column {banned}")

    customers = spark.table(config.bronze_table("customers"))
    orders = spark.table(config.bronze_table("orders"))
    products = spark.table(config.bronze_table("products"))

    null_emails = customers.filter(F.col("email").isNull()).count()
    print(f"null emails surviving Bronze: {null_emails} (expected 50)")
    if null_emails != 50:
        errors.append(f"null emails {null_emails} != 50")

    cust_ids = [r.customer_id for r in customers.select("customer_id").collect()]
    dup_cust = _extra_dups(cust_ids)
    print(f"duplicate customer_id extra rows: {dup_cust} (expected 10)")
    if dup_cust != 10:
        errors.append(f"duplicate customer extras {dup_cust} != 10")

    null_cid = orders.filter(F.col("customer_id").isNull()).count()
    null_pid = orders.filter(F.col("product_id").isNull()).count()
    print(f"null order customer_id: {null_cid} (expected 100)")
    print(f"null order product_id: {null_pid} (expected 200)")
    if null_cid != 100:
        errors.append(f"null order customer_id {null_cid} != 100")
    if null_pid != 200:
        errors.append(f"null order product_id {null_pid} != 200")

    valid_customers = {r.customer_id for r in customers.select("customer_id").collect()}
    valid_products = {r.product_id for r in products.select("product_id").collect()}
    orphan_c = orders.filter(
        F.col("customer_id").isNotNull() & ~F.col("customer_id").isin(list(valid_customers))
    ).count()
    orphan_p = orders.filter(
        F.col("product_id").isNotNull() & ~F.col("product_id").isin(list(valid_products))
    ).count()
    print(f"orphan customer_id: {orphan_c} (expected 50)")
    print(f"orphan product_id: {orphan_p} (expected 30)")
    if orphan_c != 50:
        errors.append(f"orphan customer_id {orphan_c} != 50")
    if orphan_p != 30:
        errors.append(f"orphan product_id {orphan_p} != 30")

    order_ids = [r.order_id for r in orders.select("order_id").collect()]
    dup_ord = _extra_dups(order_ids)
    print(f"duplicate order_id extra rows: {dup_ord} (expected 20)")
    if dup_ord != 20:
        errors.append(f"duplicate order extras {dup_ord} != 20")

    log_table = config.bronze_table(config.BRONZE_INGESTION_LOG_TABLE)
    log_df = spark.table(log_table)
    success_sources = {
        r.source_name
        for r in log_df.filter(F.col("status") == "SUCCESS").select("source_name").collect()
    }
    print(f"ingestion_log SUCCESS sources seen: {sorted(success_sources)}")
    for required in ("customers", "orders", "products"):
        if required not in success_sources:
            errors.append(f"ingestion_log missing SUCCESS for {required}")

    return errors


def main() -> int:
    errors = validate_bronze()
    if errors:
        print("BRONZE VALIDATION: FAIL")
        for e in errors:
            print(f"  - {e}")
        return 1
    print("BRONZE VALIDATION: PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
