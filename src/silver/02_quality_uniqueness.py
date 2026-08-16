"""
Silver uniqueness checks.

All rows in a duplicate primary-key group are flagged (none marked valid).
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.silver.quality_common import init_quality_columns, record_failure, set_family_pass

UNIQ_CUSTOMER_ID = "UNIQ_CUSTOMER_ID"
UNIQ_ORDER_ID = "UNIQ_ORDER_ID"
UNIQ_PRODUCT_ID = "UNIQ_PRODUCT_ID"

CUSTOMER_UNIQ_CHECKS = (UNIQ_CUSTOMER_ID,)
ORDER_UNIQ_CHECKS = (UNIQ_ORDER_ID,)
# Product PK uniqueness is required to prevent Gold join fan-out (duplicate PASS
# product rows multiply order amounts even when COUNT DISTINCT order_id is used).
PRODUCT_UNIQ_CHECKS = (UNIQ_PRODUCT_ID,)


def _flag_duplicate_key(
    df: DataFrame,
    *,
    key_col: str,
    check_id: str,
    order_cols: list[str],
) -> DataFrame:
    """
    Flag every row whose key appears more than once.

    Evidence: dup_count, dup_rank (1..N within the key group).
    ``dup_rank`` uses a stable xxhash64 tie-break so ranks are deterministic.
    """
    out = init_quality_columns(df)
    window = Window.partitionBy(key_col)
    # Deterministic ordering: business columns then content hash (stable across runs)
    hash_cols = [F.coalesce(F.col(c).cast("string"), F.lit("")) for c in order_cols]
    out = out.withColumn("_row_hash", F.xxhash64(*hash_cols, F.col(key_col).cast("string")))
    order_window = Window.partitionBy(key_col).orderBy(
        *[F.col(c).asc_nulls_last() for c in order_cols],
        F.col("_row_hash").asc(),
    )
    out = out.withColumn("_dup_count", F.count(F.lit(1)).over(window))
    out = out.withColumn("_dup_rank", F.row_number().over(order_window))
    is_dup = F.col("_dup_count") > 1
    out = record_failure(
        out,
        is_dup,
        check_id,
        f"duplicate {key_col} (all rows in duplicate group flagged)",
        detail_key="duplicate_key",
        detail_value=F.col(key_col).cast("string"),
    )
    out = out.withColumn(
        "dq_details_map",
        F.when(
            is_dup,
            F.map_concat(
                F.col("dq_details_map"),
                F.create_map(
                    F.lit("dup_count"),
                    F.col("_dup_count").cast("string"),
                    F.lit("dup_rank"),
                    F.col("_dup_rank").cast("string"),
                ),
            ),
        ).otherwise(F.col("dq_details_map")),
    )
    return out.drop("_dup_count", "_dup_rank", "_row_hash")


def apply_uniqueness_customers(df: DataFrame) -> DataFrame:
    out = _flag_duplicate_key(
        df,
        key_col="customer_id",
        check_id=UNIQ_CUSTOMER_ID,
        order_cols=["ingestion_timestamp", "customer_name", "email"],
    )
    return set_family_pass(out, "dq_uniqueness_pass", CUSTOMER_UNIQ_CHECKS)


def apply_uniqueness_orders(df: DataFrame) -> DataFrame:
    out = _flag_duplicate_key(
        df,
        key_col="order_id",
        check_id=UNIQ_ORDER_ID,
        order_cols=["ingestion_timestamp", "order_date", "customer_id"],
    )
    return set_family_pass(out, "dq_uniqueness_pass", ORDER_UNIQ_CHECKS)


def apply_uniqueness_products(df: DataFrame) -> DataFrame:
    order_cols = ["product_name", "category"]
    if "ingestion_timestamp" in df.columns:
        order_cols = ["ingestion_timestamp", *order_cols]
    out = _flag_duplicate_key(
        df,
        key_col="product_id",
        check_id=UNIQ_PRODUCT_ID,
        order_cols=order_cols,
    )
    return set_family_pass(out, "dq_uniqueness_pass", PRODUCT_UNIQ_CHECKS)


def apply_uniqueness(df: DataFrame, entity: str) -> DataFrame:
    if entity == "customers":
        return apply_uniqueness_customers(df)
    if entity == "orders":
        return apply_uniqueness_orders(df)
    if entity == "products":
        return apply_uniqueness_products(df)
    raise ValueError(f"Unknown entity for uniqueness: {entity}")
