"""Unit tests for Silver quality check modules (small fixtures)."""

from __future__ import annotations

import importlib
from datetime import date, datetime

import pytest
from pyspark.sql import Row
from pyspark.sql import functions as F

from src.bronze.ingest_common import get_spark
from src.silver.quality_common import finalize_quality_result, init_quality_columns

completeness = importlib.import_module("src.silver.01_quality_completeness")
uniqueness = importlib.import_module("src.silver.02_quality_uniqueness")
type_val = importlib.import_module("src.silver.03_quality_type_validation")
ri = importlib.import_module("src.silver.04_quality_referential_integrity")
business = importlib.import_module("src.silver.05_quality_business_logic")


@pytest.fixture(scope="module")
def spark():
    return get_spark("ecommerce-silver-tests")


def test_completeness_null_and_blank_email(spark):
    df = spark.createDataFrame(
        [
            Row(customer_id=1, email=None, customer_name="A"),
            Row(customer_id=2, email="a@example.com", customer_name="B"),
            Row(customer_id=3, email="   ", customer_name="C"),
        ]
    )
    out = completeness.apply_completeness_customers(df)
    assert out.count() == 3
    assert out.filter(F.col("__dq_COMP_EMAIL")).count() == 2
    assert out.filter(~F.col("dq_completeness_pass")).count() == 2


def test_uniqueness_flags_all_duplicates(spark):
    df = spark.createDataFrame(
        [
            Row(
                customer_id=1,
                customer_name="A",
                email="a@example.com",
                ingestion_timestamp=datetime(2024, 1, 1),
            ),
            Row(
                customer_id=1,
                customer_name="A Dup",
                email="a@example.com",
                ingestion_timestamp=datetime(2024, 1, 2),
            ),
            Row(
                customer_id=2,
                customer_name="B",
                email="b@example.com",
                ingestion_timestamp=datetime(2024, 1, 1),
            ),
        ]
    )
    out = uniqueness.apply_uniqueness_customers(df)
    assert out.filter(~out.dq_uniqueness_pass).count() == 2
    assert out.count() == 3


def test_product_uniqueness_flags_duplicate_keys(spark):
    """Duplicate product_id must FAIL — otherwise Gold joins inflate SUM(revenue)."""
    df = spark.createDataFrame(
        [
            Row(product_id=10, product_name="A", category="X"),
            Row(product_id=10, product_name="A Dup", category="X"),
            Row(product_id=11, product_name="B", category="Y"),
        ]
    )
    out = uniqueness.apply_uniqueness_products(df)
    assert out.filter(F.col("__dq_UNIQ_PRODUCT_ID")).count() == 2
    assert out.filter(F.col("product_id") == 11).collect()[0].dq_uniqueness_pass is True


def test_total_amount_tolerance_uses_decimal_not_float_edge(spark):
    """Values within 0.01 decimal tolerance must pass (float lit historically fragile)."""
    df = spark.createDataFrame(
        [
            Row(
                order_status="Completed",
                quantity=3,
                unit_price=10.11,
                total_amount=30.33,
            ),
        ]
    )
    out = business.apply_business_orders(df)
    assert out.filter(F.col("__dq_BIZ_TOTAL_AMOUNT")).count() == 0
    assert out.collect()[0].dq_business_pass is True


def test_type_corrupt_record(spark):
    df = spark.createDataFrame(
        [
            Row(
                customer_id=1,
                signup_date=date(2020, 1, 1),
                _corrupt_record="bad,line",
            ),
            Row(
                customer_id=2,
                signup_date=date(2020, 1, 1),
                _corrupt_record=None,
            ),
        ]
    )
    out = type_val.apply_type_customers(df)
    assert out.filter(F.col("__dq_TYPE_CORRUPT_RECORD")).count() == 1
    assert out.filter(out.customer_id == 1).collect()[0].dq_type_pass is False


def test_ri_null_vs_orphan(spark):
    # Inject parent frames — do NOT overwrite bronze.* tables (that corrupts the warehouse).
    customers = spark.createDataFrame([Row(customer_id=1)])
    products = spark.createDataFrame([Row(product_id=10)])
    orders = spark.createDataFrame(
        [
            Row(order_id=1, customer_id=None, product_id=10),
            Row(order_id=2, customer_id=999, product_id=10),
            Row(order_id=3, customer_id=1, product_id=10),
        ]
    )
    out = ri.apply_referential_orders(
        spark, orders, customers_df=customers, products_df=products
    )
    assert out.count() == 3
    assert out.filter(F.col("__dq_RI_CUSTOMER_NULL")).count() == 1
    assert out.filter(F.col("__dq_RI_CUSTOMER_ORPHAN")).count() == 1
    assert out.filter(out.order_id == 3).collect()[0].dq_referential_pass is True


def test_business_quantity_and_total(spark):
    df = spark.createDataFrame(
        [
            Row(
                order_status="Completed",
                quantity=0,
                unit_price=10.0,
                total_amount=0.0,
            ),
            Row(
                order_status="Completed",
                quantity=2,
                unit_price=10.0,
                total_amount=20.0,
            ),
            Row(
                order_status="Completed",
                quantity=2,
                unit_price=10.0,
                total_amount=99.0,
            ),
        ]
    )
    out = business.apply_business_orders(df)
    assert out.filter(out.quantity == 0).collect()[0].dq_business_pass is False
    assert out.filter(out.total_amount == 20.0).collect()[0].dq_business_pass is True
    assert out.filter(out.total_amount == 99.0).collect()[0].dq_business_pass is False


def test_business_null_segment_fails(spark):
    df = spark.createDataFrame(
        [
            Row(customer_segment=None, lifetime_value=1.0),
            Row(customer_segment="Premium", lifetime_value=1.0),
        ]
    )
    out = business.apply_business_customers(df)
    assert out.filter(F.col("__dq_BIZ_SEGMENT")).count() == 1
    assert out.filter(F.col("customer_segment") == "Premium").collect()[0].dq_business_pass is True


def test_finalize_materializes_failed_checks(spark):
    df = (
        init_quality_columns(spark.createDataFrame([Row(id=1)]))
        .withColumn("__dq_BIZ_SEGMENT", F.lit(True))
        .withColumn("__dq_reason_BIZ_SEGMENT", F.lit("bad segment"))
    )
    # Family columns will be recomputed in finalize from prefixes
    out = finalize_quality_result(df)
    row = out.collect()[0]
    assert row.quality_check_result == "FAIL"
    assert "BIZ_SEGMENT" in row.failed_checks
    assert "bad segment" in row.failure_reasons
