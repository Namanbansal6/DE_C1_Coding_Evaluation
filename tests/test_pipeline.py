"""
Pipeline behavior: missing inputs and idempotent reruns.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import functions as F

from src import config
from src.bronze.ingest_common import (
    BronzeIngestError,
    ingest_entity,
    new_run_id,
    resolve_input_file,
)
from src.bronze.schemas import CUSTOMERS_SCHEMA, PRODUCTS_SCHEMA
from src.gold.create_gold_tables import create_gold_tables
from src.silver.create_silver_tables import create_silver_tables


def test_missing_input_file_raises(tmp_path: Path):
    with pytest.raises(BronzeIngestError, match="Missing source file"):
        resolve_input_file(tmp_path, "customers.csv")


def test_missing_orders_csv_fails_ingest(spark, tmp_path: Path):
    # Only customers present — products path missing should fail that entity
    (tmp_path / "customers.csv").write_text(
        "customer_id,customer_name,email,country,signup_date,customer_segment,lifetime_value\n"
        "1,A,a@example.com,Canada,2020-01-01,Standard,1.00\n"
    )
    with pytest.raises(BronzeIngestError, match="Missing source file"):
        resolve_input_file(tmp_path, "orders.csv")


def test_bronze_rerun_idempotent_row_count(spark, tmp_path: Path):
    """Overwrite ingest of the same CSV yields the same row count (no accumulation)."""
    path = tmp_path / "products.csv"
    path.write_text(
        "product_id,product_name,category,price,cost,stock_quantity,reorder_level\n"
        "1,Widget,Gadgets,9.99,4.00,10,2\n"
        "2,Gadget,Gadgets,19.99,8.00,5,1\n"
    )
    table = "products_idempotency_test"
    r1 = ingest_entity(
        spark,
        source_name="products",
        filename="products.csv",
        table_name=table,
        schema=PRODUCTS_SCHEMA,
        input_dir=tmp_path,
        ingestion_run_id=new_run_id(),
    )
    r2 = ingest_entity(
        spark,
        source_name="products",
        filename="products.csv",
        table_name=table,
        schema=PRODUCTS_SCHEMA,
        input_dir=tmp_path,
        ingestion_run_id=new_run_id(),
    )
    assert r1.status == "SUCCESS" and r2.status == "SUCCESS"
    assert r1.row_count == 2
    assert r2.row_count == 2
    df = spark.table(f"bronze.{table}")
    assert df.count() == 2
    # Schema must map real product columns (regression: wrong CSV headers used to pass)
    assert df.filter(F.col("price").isNotNull()).count() == 2
    assert df.filter(F.col("cost").isNotNull()).count() == 2


def test_bronze_customers_rerun_same_content(spark, tmp_path: Path):
    csv_body = (
        "customer_id,customer_name,email,country,signup_date,customer_segment,lifetime_value\n"
        "1,A,a@example.com,Canada,2020-01-01,Standard,10.00\n"
        "2,B,b@example.com,Canada,2020-01-02,Basic,5.00\n"
    )
    (tmp_path / "customers.csv").write_text(csv_body)
    table = "customers_idempotency_test"
    for _ in range(2):
        ingest_entity(
            spark,
            source_name="customers",
            filename="customers.csv",
            table_name=table,
            schema=CUSTOMERS_SCHEMA,
            input_dir=tmp_path,
            ingestion_run_id=new_run_id(),
        )
    df = spark.table(f"bronze.{table}")
    assert df.count() == 2
    assert df.select("customer_id").distinct().count() == 2


@pytest.mark.integration
def test_silver_rerun_preserves_defect_counts(spark, pipeline_ready):
    """Rebuilding Silver from the same Bronze keeps intentional failure counts."""
    from tests.helpers import fail_count

    del pipeline_ready
    customers = spark.table(config.silver_table("customers"))
    orders = spark.table(config.silver_table("orders"))
    before = {
        "COMP_EMAIL": fail_count(customers, "COMP_EMAIL"),
        "UNIQ_ORDER_ID": fail_count(orders, "UNIQ_ORDER_ID"),
        "RI_CUSTOMER_ORPHAN": fail_count(orders, "RI_CUSTOMER_ORPHAN"),
    }
    assert before["COMP_EMAIL"] == 50

    create_silver_tables(spark, silver_run_id="idempotency-silver-rerun")
    spark.catalog.refreshTable(config.silver_table("customers"))
    spark.catalog.refreshTable(config.silver_table("orders"))

    customers = spark.table(config.silver_table("customers"))
    orders = spark.table(config.silver_table("orders"))
    after = {
        "COMP_EMAIL": fail_count(customers, "COMP_EMAIL"),
        "UNIQ_ORDER_ID": fail_count(orders, "UNIQ_ORDER_ID"),
        "RI_CUSTOMER_ORPHAN": fail_count(orders, "RI_CUSTOMER_ORPHAN"),
    }
    assert after == before
    assert customers.count() == 10010
    assert orders.count() == 100020


@pytest.mark.integration
def test_gold_rerun_idempotent_totals(spark, pipeline_ready):
    """Gold overwrite rebuild yields stable revenue totals."""
    del pipeline_ready
    sales = spark.table(config.gold_table(config.GOLD_SALES_BY_PRODUCT_TABLE))
    before_rev = sales.agg(F.sum("total_revenue")).collect()[0][0]
    before_n = sales.count()

    create_gold_tables(spark)
    spark.catalog.refreshTable(config.gold_table(config.GOLD_SALES_BY_PRODUCT_TABLE))

    sales2 = spark.table(config.gold_table(config.GOLD_SALES_BY_PRODUCT_TABLE))
    after_rev = sales2.agg(F.sum("total_revenue")).collect()[0][0]
    after_n = sales2.count()
    assert before_n == after_n
    assert abs(float(before_rev) - float(after_rev)) < 0.05
