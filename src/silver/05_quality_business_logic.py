"""
Silver business-logic checks (kept minimal / sensible).

Covers: enums, quantity > 0, non-negative money, total_amount consistency.
"""

from __future__ import annotations

from decimal import Decimal

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from src import config
from src.silver.quality_common import init_quality_columns, record_failure, set_family_pass

BIZ_SEGMENT = "BIZ_SEGMENT"
BIZ_ORDER_STATUS = "BIZ_ORDER_STATUS"
BIZ_QUANTITY = "BIZ_QUANTITY"
BIZ_MONEY_NONNEGATIVE = "BIZ_MONEY_NONNEGATIVE"
BIZ_TOTAL_AMOUNT = "BIZ_TOTAL_AMOUNT"

CUSTOMER_SEGMENTS = ["Premium", "Standard", "Basic"]
ORDER_STATUSES = ["Pending", "Completed", "Cancelled"]

CUSTOMER_BIZ_CHECKS = (BIZ_SEGMENT, BIZ_MONEY_NONNEGATIVE)
ORDER_BIZ_CHECKS = (
    BIZ_ORDER_STATUS,
    BIZ_QUANTITY,
    BIZ_MONEY_NONNEGATIVE,
    BIZ_TOTAL_AMOUNT,
)
PRODUCT_BIZ_CHECKS = (BIZ_MONEY_NONNEGATIVE,)


def apply_business_customers(df: DataFrame) -> DataFrame:
    out = init_quality_columns(df)
    bad_segment = F.col("customer_segment").isNull() | (
        ~F.col("customer_segment").isin(CUSTOMER_SEGMENTS)
    )
    out = record_failure(
        out,
        bad_segment,
        BIZ_SEGMENT,
        "customer_segment null or not in Premium/Standard/Basic",
        detail_key="customer_segment",
        detail_value=F.col("customer_segment"),
    )
    out = record_failure(
        out,
        F.col("lifetime_value").isNotNull() & (F.col("lifetime_value") < 0),
        BIZ_MONEY_NONNEGATIVE,
        "lifetime_value is negative",
        detail_key="lifetime_value",
        detail_value=F.col("lifetime_value").cast("string"),
    )
    return set_family_pass(out, "dq_business_pass", CUSTOMER_BIZ_CHECKS)


def apply_business_orders(df: DataFrame) -> DataFrame:
    out = init_quality_columns(df)
    # Keep tolerance as Decimal — comparing money to a float literal can mis-fire
    # around binary float boundaries (e.g. 0.01).
    tol = Decimal(str(config.TOTAL_AMOUNT_TOLERANCE)).quantize(Decimal("0.01"))
    tol_lit = F.lit(tol).cast(DecimalType(18, 2))

    bad_status = F.col("order_status").isNull() | (
        ~F.col("order_status").isin(ORDER_STATUSES)
    )
    out = record_failure(
        out,
        bad_status,
        BIZ_ORDER_STATUS,
        "order_status null or not in Pending/Completed/Cancelled",
        detail_key="order_status",
        detail_value=F.col("order_status"),
    )
    out = record_failure(
        out,
        F.col("quantity").isNull() | (F.col("quantity") <= 0),
        BIZ_QUANTITY,
        "quantity must be > 0",
        detail_key="quantity",
        detail_value=F.col("quantity").cast("string"),
    )
    money_bad = (
        (F.col("unit_price").isNotNull() & (F.col("unit_price") < 0))
        | (F.col("total_amount").isNotNull() & (F.col("total_amount") < 0))
    )
    out = record_failure(
        out,
        money_bad,
        BIZ_MONEY_NONNEGATIVE,
        "unit_price or total_amount is negative",
    )

    # Consistency only when all components present
    expected = F.col("quantity").cast(DecimalType(18, 2)) * F.col("unit_price").cast(
        DecimalType(18, 2)
    )
    inconsistent = (
        F.col("quantity").isNotNull()
        & F.col("unit_price").isNotNull()
        & F.col("total_amount").isNotNull()
        & (F.abs(F.col("total_amount").cast(DecimalType(18, 2)) - expected) > tol_lit)
    )
    out = record_failure(
        out,
        inconsistent,
        BIZ_TOTAL_AMOUNT,
        f"total_amount differs from quantity*unit_price by more than {tol}",
        detail_key="total_amount_expected",
        detail_value=expected.cast("string"),
    )
    return set_family_pass(out, "dq_business_pass", ORDER_BIZ_CHECKS)


def apply_business_products(df: DataFrame) -> DataFrame:
    out = init_quality_columns(df)
    money_bad = (
        (F.col("price").isNotNull() & (F.col("price") < 0))
        | (F.col("cost").isNotNull() & (F.col("cost") < 0))
    )
    out = record_failure(
        out,
        money_bad,
        BIZ_MONEY_NONNEGATIVE,
        "price or cost is negative",
    )
    return set_family_pass(out, "dq_business_pass", PRODUCT_BIZ_CHECKS)


def apply_business_logic(df: DataFrame, entity: str) -> DataFrame:
    if entity == "customers":
        return apply_business_customers(df)
    if entity == "orders":
        return apply_business_orders(df)
    if entity == "products":
        return apply_business_products(df)
    raise ValueError(f"Unknown entity for business logic: {entity}")
