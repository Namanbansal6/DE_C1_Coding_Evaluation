"""
Silver type validation.

Runs conceptually before treating values as safe typed inputs for transforms.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.silver.quality_common import init_quality_columns, record_failure, set_family_pass

TYPE_CORRUPT_RECORD = "TYPE_CORRUPT_RECORD"
TYPE_PK_NULL = "TYPE_PK_NULL"
TYPE_DATE_NULL = "TYPE_DATE_NULL"

CUSTOMER_TYPE_CHECKS = (TYPE_CORRUPT_RECORD, TYPE_PK_NULL, TYPE_DATE_NULL)
ORDER_TYPE_CHECKS = (TYPE_CORRUPT_RECORD, TYPE_PK_NULL, TYPE_DATE_NULL)
PRODUCT_TYPE_CHECKS = (TYPE_CORRUPT_RECORD, TYPE_PK_NULL)


def _apply_corrupt_and_pk(
    df: DataFrame,
    *,
    pk_col: str,
    required_date_cols: list[str],
) -> DataFrame:
    out = init_quality_columns(df)

    if "_corrupt_record" in out.columns:
        corrupt = F.col("_corrupt_record").isNotNull()
        out = record_failure(
            out,
            corrupt,
            TYPE_CORRUPT_RECORD,
            "CSV corrupt/malformed record present",
            detail_key="corrupt_record",
            detail_value=F.substring(F.col("_corrupt_record"), 1, 200),
        )
    else:
        # Still register family column later; no corrupt column available
        pass

    out = record_failure(
        out,
        F.col(pk_col).isNull(),
        TYPE_PK_NULL,
        f"primary key {pk_col} is null (unsafe for joins/identity)",
        detail_key="null_pk",
        detail_value=F.lit(pk_col),
    )

    for date_col in required_date_cols:
        if date_col not in out.columns:
            continue
        out = record_failure(
            out,
            F.col(date_col).isNull(),
            TYPE_DATE_NULL,
            f"required date {date_col} is null/unparseable",
            detail_key=f"null_date_{date_col}",
            detail_value=F.lit("null"),
        )

    return out


def apply_type_customers(df: DataFrame) -> DataFrame:
    out = _apply_corrupt_and_pk(df, pk_col="customer_id", required_date_cols=["signup_date"])
    return set_family_pass(out, "dq_type_pass", CUSTOMER_TYPE_CHECKS)


def apply_type_orders(df: DataFrame) -> DataFrame:
    # payment_date may be null by schema; only order_date is required for type/date
    out = _apply_corrupt_and_pk(df, pk_col="order_id", required_date_cols=["order_date"])
    return set_family_pass(out, "dq_type_pass", ORDER_TYPE_CHECKS)


def apply_type_products(df: DataFrame) -> DataFrame:
    out = _apply_corrupt_and_pk(df, pk_col="product_id", required_date_cols=[])
    return set_family_pass(out, "dq_type_pass", PRODUCT_TYPE_CHECKS)


def apply_type_validation(df: DataFrame, entity: str) -> DataFrame:
    if entity == "customers":
        return apply_type_customers(df)
    if entity == "orders":
        return apply_type_orders(df)
    if entity == "products":
        return apply_type_products(df)
    raise ValueError(f"Unknown entity for type validation: {entity}")
