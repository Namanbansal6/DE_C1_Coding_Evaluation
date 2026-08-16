"""
Silver integration: intentional generator defects must surface as quality failures.
"""

from __future__ import annotations

import importlib

import pytest
from pyspark.sql import Row
from pyspark.sql import functions as F

from tests.helpers import fail_count

completeness = importlib.import_module("src.silver.01_quality_completeness")
uniqueness = importlib.import_module("src.silver.02_quality_uniqueness")
type_val = importlib.import_module("src.silver.03_quality_type_validation")
ri = importlib.import_module("src.silver.04_quality_referential_integrity")
business = importlib.import_module("src.silver.05_quality_business_logic")


pytestmark = pytest.mark.integration


def test_silver_row_preservation(silver_tables):
    customers = silver_tables["customers"]
    orders = silver_tables["orders"]
    products = silver_tables["products"]
    assert customers.count() == 10010
    assert orders.count() == 100020
    assert products.count() == 500


def test_completeness_detects_expected_failures(silver_tables):
    customers = silver_tables["customers"]
    orders = silver_tables["orders"]
    assert fail_count(customers, "COMP_EMAIL") == 50
    assert fail_count(orders, "COMP_CUSTOMER_ID") == 100
    assert fail_count(orders, "COMP_PRODUCT_ID") == 200


def test_uniqueness_detects_expected_duplicates(silver_tables):
    customers = silver_tables["customers"]
    orders = silver_tables["orders"]
    products = silver_tables["products"]
    # All members of each duplicate group are flagged (10 keys × 2, 20 keys × 2).
    assert fail_count(customers, "UNIQ_CUSTOMER_ID") == 20
    assert fail_count(orders, "UNIQ_ORDER_ID") == 40
    assert fail_count(products, "UNIQ_PRODUCT_ID") == 0


def test_referential_integrity_detects_orphans_and_nulls(silver_tables):
    orders = silver_tables["orders"]
    assert fail_count(orders, "RI_CUSTOMER_NULL") == 100
    assert fail_count(orders, "RI_PRODUCT_NULL") == 200
    assert fail_count(orders, "RI_CUSTOMER_ORPHAN") == 50
    assert fail_count(orders, "RI_PRODUCT_ORPHAN") == 30


def test_fail_rows_retained_not_deleted(silver_tables):
    customers = silver_tables["customers"]
    orders = silver_tables["orders"]
    fail_c = customers.filter(F.col("quality_check_result") == "FAIL").count()
    fail_o = orders.filter(F.col("quality_check_result") == "FAIL").count()
    assert fail_c >= 50  # at least null emails (+ dups)
    assert fail_o >= 300  # nulls + orphans + dups
    assert customers.count() == 10010
    assert orders.count() == 100020


def test_type_validation_detects_corrupt_records(spark):
    """Type checks must flag malformed rows (generator does not inject these)."""
    from datetime import date

    from pyspark.sql.types import DateType, IntegerType, StringType, StructField, StructType

    schema = StructType(
        [
            StructField("customer_id", IntegerType(), True),
            StructField("signup_date", DateType(), True),
            StructField("_corrupt_record", StringType(), True),
        ]
    )
    df = spark.createDataFrame(
        [
            (1, date(2020, 1, 1), "bad,line"),
            (2, date(2020, 1, 1), None),
        ],
        schema=schema,
    )
    out = type_val.apply_type_customers(df)
    assert out.filter(F.col("__dq_TYPE_CORRUPT_RECORD")).count() == 1
    assert out.filter(~F.col("dq_type_pass")).count() >= 1


def test_business_validation_detects_invalid_records(spark):
    """Business rules must fail bad quantity, totals, and null enums."""
    orders = spark.createDataFrame(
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
                order_status=None,
                quantity=1,
                unit_price=5.0,
                total_amount=5.0,
            ),
            Row(
                order_status="Completed",
                quantity=1,
                unit_price=5.0,
                total_amount=99.0,
            ),
        ]
    )
    out = business.apply_business_orders(orders)
    assert out.filter(~F.col("dq_business_pass")).count() == 3
    assert out.filter(F.col("__dq_BIZ_QUANTITY")).count() == 1
    assert out.filter(F.col("__dq_BIZ_TOTAL_AMOUNT")).count() == 1
    assert out.filter(F.col("__dq_BIZ_ORDER_STATUS")).count() == 1


def test_completeness_and_uniqueness_modules_on_intentional_patterns(spark):
    """Unit-level confirmation modules catch the same defect shapes as generation."""
    c_comp = completeness.apply_completeness_customers(
        spark.createDataFrame(
            [
                Row(customer_id=1, email=None, customer_name="A"),
                Row(customer_id=2, email="ok@example.com", customer_name="B"),
            ]
        )
    )
    assert c_comp.filter(F.col("__dq_COMP_EMAIL")).count() == 1

    from datetime import datetime

    c_uniq = uniqueness.apply_uniqueness_customers(
        spark.createDataFrame(
            [
                Row(
                    customer_id=3,
                    email="x@example.com",
                    customer_name="C",
                    ingestion_timestamp=datetime(2024, 1, 1),
                ),
                Row(
                    customer_id=3,
                    email="x@example.com",
                    customer_name="C2",
                    ingestion_timestamp=datetime(2024, 1, 2),
                ),
                Row(
                    customer_id=4,
                    email="y@example.com",
                    customer_name="D",
                    ingestion_timestamp=datetime(2024, 1, 1),
                ),
            ]
        )
    )
    assert c_uniq.filter(~F.col("dq_uniqueness_pass")).count() == 2
