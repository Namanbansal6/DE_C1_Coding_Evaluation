"""
Silver referential integrity checks.

NULL foreign keys and orphan foreign keys are recorded with distinct check IDs.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src import config
from src.silver.quality_common import init_quality_columns, record_failure, set_family_pass

RI_CUSTOMER_NULL = "RI_CUSTOMER_NULL"
RI_CUSTOMER_ORPHAN = "RI_CUSTOMER_ORPHAN"
RI_PRODUCT_NULL = "RI_PRODUCT_NULL"
RI_PRODUCT_ORPHAN = "RI_PRODUCT_ORPHAN"

ORDER_RI_CHECKS = (
    RI_CUSTOMER_NULL,
    RI_CUSTOMER_ORPHAN,
    RI_PRODUCT_NULL,
    RI_PRODUCT_ORPHAN,
)


def _parent_id_set(spark: SparkSession, table: str, id_col: str) -> DataFrame:
    return (
        spark.table(config.bronze_table(table))
        .select(F.col(id_col).alias("_parent_id"))
        .where(F.col("_parent_id").isNotNull())
        .distinct()
    )


def apply_referential_orders(
    spark: SparkSession,
    orders: DataFrame,
    *,
    customers_df: DataFrame | None = None,
    products_df: DataFrame | None = None,
) -> DataFrame:
    """
    Flag NULL FKs and orphans separately.

    Parents default to distinct IDs from bronze.customers / bronze.products.
    Tests may inject parent DataFrames to avoid mutating Bronze tables.
    """
    out = init_quality_columns(orders)

    if customers_df is None:
        customers = _parent_id_set(
            spark, config.BRONZE_CUSTOMERS_TABLE, "customer_id"
        ).alias("c")
    else:
        customers = (
            customers_df.select(F.col("customer_id").alias("_parent_id"))
            .where(F.col("_parent_id").isNotNull())
            .distinct()
            .alias("c")
        )

    if products_df is None:
        products = _parent_id_set(
            spark, config.BRONZE_PRODUCTS_TABLE, "product_id"
        ).alias("p")
    else:
        products = (
            products_df.select(F.col("product_id").alias("_parent_id"))
            .where(F.col("_parent_id").isNotNull())
            .distinct()
            .alias("p")
        )

    out = out.alias("o")
    out = out.join(
        customers,
        F.col("o.customer_id") == F.col("c._parent_id"),
        "left",
    ).join(
        products,
        F.col("o.product_id") == F.col("p._parent_id"),
        "left",
    )

    # Flatten parent markers onto unambiguous names, then drop join keys
    out = (
        out.withColumn("_cust_parent", F.col("c._parent_id"))
        .withColumn("_prod_parent", F.col("p._parent_id"))
        .select("o.*", "_cust_parent", "_prod_parent")
    )

    out = record_failure(
        out,
        F.col("customer_id").isNull(),
        RI_CUSTOMER_NULL,
        "order customer_id is null (distinct from orphan)",
        detail_key="ri_customer",
        detail_value=F.lit("null_fk"),
    )
    out = record_failure(
        out,
        F.col("customer_id").isNotNull() & F.col("_cust_parent").isNull(),
        RI_CUSTOMER_ORPHAN,
        "order customer_id does not exist in customers",
        detail_key="ri_customer",
        detail_value=F.col("customer_id").cast("string"),
    )
    out = record_failure(
        out,
        F.col("product_id").isNull(),
        RI_PRODUCT_NULL,
        "order product_id is null (distinct from orphan)",
        detail_key="ri_product",
        detail_value=F.lit("null_fk"),
    )
    out = record_failure(
        out,
        F.col("product_id").isNotNull() & F.col("_prod_parent").isNull(),
        RI_PRODUCT_ORPHAN,
        "order product_id does not exist in products",
        detail_key="ri_product",
        detail_value=F.col("product_id").cast("string"),
    )

    out = out.drop("_cust_parent", "_prod_parent")
    return set_family_pass(out, "dq_referential_pass", ORDER_RI_CHECKS)


def apply_referential_na(df: DataFrame) -> DataFrame:
    """Customers/products: RI not applicable → pass."""
    out = init_quality_columns(df)
    return out.withColumn("dq_referential_pass", F.lit(True))


def apply_referential_integrity(
    spark: SparkSession, df: DataFrame, entity: str
) -> DataFrame:
    if entity == "orders":
        return apply_referential_orders(spark, df)
    if entity in {"customers", "products"}:
        return apply_referential_na(df)
    raise ValueError(f"Unknown entity for referential integrity: {entity}")
