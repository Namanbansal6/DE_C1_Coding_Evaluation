"""Explicit Spark schemas for Bronze CSV ingestion."""

from __future__ import annotations

from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

MONEY = DecimalType(18, 2)

CUSTOMERS_SCHEMA = StructType(
    [
        StructField("customer_id", IntegerType(), nullable=True),
        StructField("customer_name", StringType(), nullable=True),
        StructField("email", StringType(), nullable=True),
        StructField("country", StringType(), nullable=True),
        StructField("signup_date", DateType(), nullable=True),
        StructField("customer_segment", StringType(), nullable=True),
        StructField("lifetime_value", MONEY, nullable=True),
    ]
)

ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", IntegerType(), nullable=True),
        StructField("customer_id", IntegerType(), nullable=True),
        StructField("order_date", DateType(), nullable=True),
        StructField("product_id", IntegerType(), nullable=True),
        StructField("quantity", IntegerType(), nullable=True),
        StructField("unit_price", MONEY, nullable=True),
        StructField("total_amount", MONEY, nullable=True),
        StructField("order_status", StringType(), nullable=True),
        StructField("payment_date", DateType(), nullable=True),
    ]
)

PRODUCTS_SCHEMA = StructType(
    [
        StructField("product_id", IntegerType(), nullable=True),
        StructField("product_name", StringType(), nullable=True),
        StructField("category", StringType(), nullable=True),
        StructField("price", MONEY, nullable=True),
        StructField("cost", MONEY, nullable=True),
        StructField("stock_quantity", IntegerType(), nullable=True),
        StructField("reorder_level", IntegerType(), nullable=True),
    ]
)

INGESTION_LOG_SCHEMA = StructType(
    [
        StructField("ingestion_run_id", StringType(), nullable=False),
        StructField("source_name", StringType(), nullable=False),
        StructField("source_file", StringType(), nullable=False),
        StructField("row_count", IntegerType(), nullable=True),
        StructField("ingestion_timestamp", TimestampType(), nullable=False),
        StructField("status", StringType(), nullable=False),
        StructField("error_message", StringType(), nullable=True),
        StructField("corrupt_record_count", IntegerType(), nullable=True),
    ]
)

# Metadata columns appended after CSV read (not part of source CSV schema)
METADATA_COLUMNS = (
    "ingestion_timestamp",
    "source_file",
    "ingestion_run_id",
    "_corrupt_record",
)
