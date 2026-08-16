"""
Silver completeness checks.

Independently testable module for required-field presence.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.silver.quality_common import init_quality_columns, record_failure, set_family_pass

# Check IDs
COMP_EMAIL = "COMP_EMAIL"
COMP_CUSTOMER_ID = "COMP_CUSTOMER_ID"
COMP_PRODUCT_ID = "COMP_PRODUCT_ID"

CUSTOMER_COMP_CHECKS = (COMP_EMAIL,)
ORDER_COMP_CHECKS = (COMP_CUSTOMER_ID, COMP_PRODUCT_ID)
PRODUCT_COMP_CHECKS: tuple[str, ...] = ()


def apply_completeness_customers(df: DataFrame) -> DataFrame:
    """Flag customers with NULL or blank email. Does not delete rows."""
    out = init_quality_columns(df)
    email_missing = F.col("email").isNull() | (F.trim(F.col("email")) == F.lit(""))
    out = record_failure(
        out,
        email_missing,
        COMP_EMAIL,
        "customer email is null or blank",
        detail_key="comp_email",
        detail_value=F.lit("null_or_blank"),
    )
    return set_family_pass(out, "dq_completeness_pass", CUSTOMER_COMP_CHECKS)


def apply_completeness_orders(df: DataFrame) -> DataFrame:
    """Flag orders with NULL customer_id or product_id. Does not delete rows."""
    out = init_quality_columns(df)
    out = record_failure(
        out,
        F.col("customer_id").isNull(),
        COMP_CUSTOMER_ID,
        "order customer_id is null",
        detail_key="comp_customer_id",
        detail_value=F.lit("null"),
    )
    out = record_failure(
        out,
        F.col("product_id").isNull(),
        COMP_PRODUCT_ID,
        "order product_id is null",
        detail_key="comp_product_id",
        detail_value=F.lit("null"),
    )
    return set_family_pass(out, "dq_completeness_pass", ORDER_COMP_CHECKS)


def apply_completeness_products(df: DataFrame) -> DataFrame:
    """Products have no required completeness checks in this assignment."""
    out = init_quality_columns(df)
    return set_family_pass(out, "dq_completeness_pass", PRODUCT_COMP_CHECKS)


def apply_completeness(df: DataFrame, entity: str) -> DataFrame:
    if entity == "customers":
        return apply_completeness_customers(df)
    if entity == "orders":
        return apply_completeness_orders(df)
    if entity == "products":
        return apply_completeness_products(df)
    raise ValueError(f"Unknown entity for completeness: {entity}")
