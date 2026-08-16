"""
Validate Gold marts against independent Silver recalculations and key constraints.
"""

from __future__ import annotations

import sys
from decimal import Decimal

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src import config
from src.bronze.ingest_common import configure_logging, get_spark


def _dec(value) -> Decimal:
    if value is None:
        return Decimal("0")
    return Decimal(str(value))


def _pass_customers(spark: SparkSession) -> DataFrame:
    return (
        spark.table(config.silver_table(config.SILVER_CUSTOMERS_TABLE))
        .filter(F.col("quality_check_result") == "PASS")
        .dropDuplicates(["customer_id"])
    )


def _pass_products(spark: SparkSession) -> DataFrame:
    return (
        spark.table(config.silver_table(config.SILVER_PRODUCTS_TABLE))
        .filter(F.col("quality_check_result") == "PASS")
        .dropDuplicates(["product_id"])
    )


def _qualifying_orders(spark: SparkSession) -> DataFrame:
    return (
        spark.table(config.silver_table(config.SILVER_ORDERS_TABLE))
        .filter(
            (F.col("quality_check_result") == "PASS")
            & (F.col("order_status") == "Completed")
        )
        .dropDuplicates(["order_id"])
    )



def validate_gold() -> list[str]:
    configure_logging()
    spark = get_spark("ecommerce-gold-validate")
    errors: list[str] = []

    sales = spark.table(config.gold_table(config.GOLD_SALES_BY_PRODUCT_TABLE))
    rev = spark.table(config.gold_table(config.GOLD_REVENUE_BY_CUSTOMER_TABLE))
    seg = spark.table(config.gold_table(config.GOLD_CUSTOMER_SEGMENTATION_TABLE))
    daily = spark.table(config.gold_table(config.GOLD_TRENDS_DAILY_TABLE))
    weekly = spark.table(config.gold_table(config.GOLD_TRENDS_WEEKLY_TABLE))

    q = _qualifying_orders(spark)
    pc = _pass_customers(spark)
    pp = _pass_products(spark)

    q_prod = q.join(pp.select("product_id"), "product_id", "inner")
    q_cust = q.join(pc.select("customer_id"), "customer_id", "inner")

    expected_trend_rev = q.agg(F.sum("total_amount").alias("r")).collect()[0]["r"]
    expected_trend_orders = q.select("order_id").distinct().count()
    expected_prod_rev = q_prod.agg(F.sum("total_amount").alias("r")).collect()[0]["r"]
    expected_prod_orders = q_prod.select("order_id").distinct().count()
    expected_cust_rev = q_cust.agg(F.sum("total_amount").alias("r")).collect()[0]["r"]
    expected_cust_orders = q_cust.select("order_id").distinct().count()

    print(
        "Independent qualifying — "
        f"trends orders={expected_trend_orders} rev={expected_trend_rev}; "
        f"product-join orders={expected_prod_orders} rev={expected_prod_rev}; "
        f"customer-join orders={expected_cust_orders} rev={expected_cust_rev}"
    )

    # --- Unique Gold keys ---
    for name, df, key in [
        ("sales_by_product", sales, "product_id"),
        ("revenue_by_customer", rev, "customer_id"),
        ("customer_segmentation", seg, "segment_type"),
        ("sales_trends_daily", daily, "order_date"),
        ("sales_trends_weekly", weekly, "week_start"),
    ]:
        n = df.count()
        nuniq = df.select(key).distinct().count()
        print(f"{name}: rows={n} distinct_{key}={nuniq}")
        if n != nuniq:
            errors.append(f"{name}: duplicate keys on {key} ({n} rows, {nuniq} keys)")

    # --- Product revenue vs independent (qualifying ⋈ PASS products) ---
    indep_product = q_prod.groupBy("product_id").agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.sum("total_amount").alias("total_revenue"),
    )
    prod_join = sales.alias("g").join(
        indep_product.alias("i"), F.col("g.product_id") == F.col("i.product_id"), "full"
    )
    prod_mismatch = prod_join.filter(
        F.col("g.product_id").isNull()
        | F.col("i.product_id").isNull()
        | (F.col("g.total_orders") != F.col("i.total_orders"))
        | (F.abs(F.col("g.total_revenue") - F.col("i.total_revenue")) > F.lit(0.02))
    ).count()
    print(f"sales_by_product vs independent mismatches={prod_mismatch}")
    if prod_mismatch:
        errors.append(f"sales_by_product mismatches={prod_mismatch}")

    gold_prod_rev = sales.agg(F.sum("total_revenue")).collect()[0][0]
    gold_cust_rev = rev.agg(F.sum("total_revenue")).collect()[0][0]
    gold_seg_rev = seg.agg(F.sum("total_revenue")).collect()[0][0]
    gold_daily_rev = daily.agg(F.sum("total_revenue")).collect()[0][0]
    gold_weekly_rev = weekly.agg(F.sum("total_revenue")).collect()[0][0]

    print(
        "Revenue totals — "
        f"product={gold_prod_rev} customer={gold_cust_rev} "
        f"seg={gold_seg_rev} daily={gold_daily_rev} weekly={gold_weekly_rev}"
    )
    for label, actual, expected in [
        ("sales_by_product", gold_prod_rev, expected_prod_rev),
        ("revenue_by_customer", gold_cust_rev, expected_cust_rev),
        ("customer_segmentation", gold_seg_rev, expected_cust_rev),
        ("sales_trends_daily", gold_daily_rev, expected_trend_rev),
        ("sales_trends_weekly", gold_weekly_rev, expected_trend_rev),
    ]:
        if abs(_dec(actual) - _dec(expected)) > Decimal("0.05"):
            errors.append(
                f"{label} total_revenue {_dec(actual)} != expected {_dec(expected)}"
            )

    gold_prod_orders = sales.agg(F.sum("total_orders")).collect()[0][0]
    gold_cust_orders = rev.agg(F.sum("total_orders")).collect()[0][0]
    gold_daily_orders = daily.agg(F.sum("total_orders")).collect()[0][0]
    print(
        f"Order counts — product_sum={gold_prod_orders} "
        f"customer_sum={gold_cust_orders} daily_sum={gold_daily_orders}"
    )
    if gold_prod_orders != expected_prod_orders:
        errors.append(
            f"sales_by_product order sum {gold_prod_orders} != {expected_prod_orders}"
        )
    if gold_cust_orders != expected_cust_orders:
        errors.append(
            f"revenue_by_customer order sum {gold_cust_orders} != {expected_cust_orders}"
        )
    if gold_daily_orders != expected_trend_orders:
        errors.append(
            f"sales_trends_daily order sum {gold_daily_orders} != {expected_trend_orders}"
        )

    # --- Customer revenue vs independent (qualifying ⋈ PASS customers) ---
    indep_cust = q_cust.groupBy("customer_id").agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.sum("total_amount").alias("total_revenue"),
    )
    cust_mismatch = (
        rev.alias("g")
        .join(indep_cust.alias("i"), "customer_id", "full")
        .filter(
            F.col("g.customer_id").isNull()
            | F.col("i.customer_id").isNull()
            | (F.col("g.total_orders") != F.col("i.total_orders"))
            | (F.abs(F.col("g.total_revenue") - F.col("i.total_revenue")) > F.lit(0.02))
            | (F.abs(F.col("g.lifetime_value_actual") - F.col("g.total_revenue")) > F.lit(0.02))
        )
        .count()
    )
    print(f"revenue_by_customer vs independent mismatches={cust_mismatch}")
    if cust_mismatch:
        errors.append(f"revenue_by_customer mismatches={cust_mismatch}")

    # Zero-order customers must be omitted from revenue mart
    zero_in_rev = rev.filter(F.col("total_orders") <= 0).count()
    if zero_in_rev:
        errors.append(f"revenue_by_customer has {zero_in_rev} zero-order rows")

    # --- AOV math ---
    aov_bad_sales = sales.filter(
        F.abs(
            F.col("avg_order_value")
            - (F.col("total_revenue") / F.col("total_orders"))
        )
        > F.lit(0.02)
    ).count()
    aov_bad_rev = rev.filter(
        F.abs(
            F.col("avg_order_value")
            - (F.col("total_revenue") / F.col("total_orders"))
        )
        > F.lit(0.02)
    ).count()
    print(f"AOV math failures: sales={aov_bad_sales} customer={aov_bad_rev}")
    if aov_bad_sales or aov_bad_rev:
        errors.append(f"AOV mismatches sales={aov_bad_sales} customer={aov_bad_rev}")

    # --- Edge: Pending/Cancelled excluded ---
    pending_rev = (
        spark.table(config.silver_table(config.SILVER_ORDERS_TABLE))
        .filter(
            (F.col("quality_check_result") == "PASS")
            & (F.col("order_status").isin("Pending", "Cancelled"))
        )
        .agg(F.coalesce(F.sum("total_amount"), F.lit(0)).alias("r"))
        .collect()[0]["r"]
    )
    print(f"PASS Pending+Cancelled revenue (must be excluded from Gold)={pending_rev}")

    # --- Segmentation ---
    facts = (
        pc.select("customer_id")
        .join(
            q.groupBy("customer_id").agg(
                F.countDistinct("order_id").alias("total_orders"),
                F.sum("total_amount").alias("total_revenue"),
            ),
            "customer_id",
            "left",
        )
        .fillna({"total_orders": 0, "total_revenue": 0.0})
    )
    active = facts.filter(F.col("total_orders") >= 1).withColumn(
        "revenue_pct_rank",
        F.percent_rank().over(Window.orderBy(F.col("total_revenue").asc())),
    )
    labeled = (
        facts.alias("f")
        .join(active.select("customer_id", "revenue_pct_rank").alias("r"), "customer_id", "left")
        .withColumn(
            "segment_type",
            F.when(F.col("total_orders") == 0, F.lit("Inactive"))
            .when(
                F.col("revenue_pct_rank") >= F.lit(config.HIGH_VALUE_PERCENT_RANK_MIN),
                F.lit("High-Value"),
            )
            .when(F.col("total_orders") >= 2, F.lit("Repeat"))
            .when(F.col("total_orders") == 1, F.lit("One-Time"))
            .otherwise(F.lit("Inactive")),
        )
    )
    indep_seg = labeled.groupBy("segment_type").agg(
        F.count("*").alias("customer_count"),
        F.avg("total_revenue").alias("avg_revenue"),
        F.sum("total_revenue").alias("total_revenue"),
    )
    seg_mismatch = (
        seg.alias("g")
        .join(indep_seg.alias("i"), "segment_type", "full")
        .filter(
            F.col("g.segment_type").isNull()
            | F.col("i.segment_type").isNull()
            | (F.col("g.customer_count") != F.col("i.customer_count"))
            | (F.abs(F.col("g.total_revenue") - F.col("i.total_revenue")) > F.lit(0.05))
        )
        .count()
    )
    print(f"customer_segmentation vs independent mismatches={seg_mismatch}")
    if seg_mismatch:
        errors.append(f"customer_segmentation mismatches={seg_mismatch}")

    pass_cust_n = pc.count()
    seg_cust_n = seg.agg(F.sum("customer_count")).collect()[0][0]
    print(f"PASS customers={pass_cust_n} segmentation customer_count sum={seg_cust_n}")
    if pass_cust_n != seg_cust_n:
        errors.append(
            f"segmentation customer_count sum {seg_cust_n} != PASS customers {pass_cust_n}"
        )

    allowed = {"High-Value", "Repeat", "One-Time", "Inactive"}
    types = {r.segment_type for r in seg.select("segment_type").collect()}
    if not types.issubset(allowed):
        errors.append(f"unexpected segment_type values: {types - allowed}")

    # FAIL Silver revenue must not equal Gold (sanity: Gold < all PASS amounts including non-completed)
    all_pass_amt = (
        spark.table(config.silver_table(config.SILVER_ORDERS_TABLE))
        .filter(F.col("quality_check_result") == "PASS")
        .agg(F.sum("total_amount"))
        .collect()[0][0]
    )
    if _dec(gold_cust_rev) >= _dec(all_pass_amt) and _dec(pending_rev) > 0:
        errors.append(
            "Gold customer revenue should be strictly less than all PASS order amounts when "
            "Pending/Cancelled revenue exists"
        )
    print(f"All PASS order amounts={all_pass_amt} (Gold Completed-only={gold_cust_rev})")

    return errors


def main() -> int:
    errors = validate_gold()
    if errors:
        print("GOLD VALIDATION: FAIL")
        for e in errors:
            print(f"  - {e}")
        return 1
    print("GOLD VALIDATION: PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
