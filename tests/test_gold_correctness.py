"""
Gold correctness against warehouse marts and independent Silver recalculation.
"""

from __future__ import annotations

from decimal import Decimal

import pytest
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src import config

pytestmark = pytest.mark.integration


def _dec(value) -> Decimal:
    if value is None:
        return Decimal("0")
    return Decimal(str(value))


@pytest.fixture
def gold_tables(spark, pipeline_ready):
    del pipeline_ready  # ensure pipeline built
    for t in (
        config.GOLD_SALES_BY_PRODUCT_TABLE,
        config.GOLD_REVENUE_BY_CUSTOMER_TABLE,
        config.GOLD_CUSTOMER_SEGMENTATION_TABLE,
        config.GOLD_TRENDS_DAILY_TABLE,
    ):
        spark.catalog.refreshTable(config.gold_table(t))
    return {
        "sales": spark.table(config.gold_table(config.GOLD_SALES_BY_PRODUCT_TABLE)),
        "revenue": spark.table(config.gold_table(config.GOLD_REVENUE_BY_CUSTOMER_TABLE)),
        "segments": spark.table(
            config.gold_table(config.GOLD_CUSTOMER_SEGMENTATION_TABLE)
        ),
        "daily": spark.table(config.gold_table(config.GOLD_TRENDS_DAILY_TABLE)),
    }


@pytest.fixture
def qualifying(spark, silver_tables):
    orders = silver_tables["orders"].filter(
        (F.col("quality_check_result") == "PASS")
        & (F.col("order_status") == "Completed")
    )
    customers = silver_tables["customers"].filter(
        F.col("quality_check_result") == "PASS"
    )
    products = silver_tables["products"].filter(
        F.col("quality_check_result") == "PASS"
    )
    return orders, customers, products


def test_gold_key_uniqueness(gold_tables):
    sales, rev, seg, daily = (
        gold_tables["sales"],
        gold_tables["revenue"],
        gold_tables["segments"],
        gold_tables["daily"],
    )
    assert sales.count() == sales.select("product_id").distinct().count()
    assert rev.count() == rev.select("customer_id").distinct().count()
    assert seg.count() == seg.select("segment_type").distinct().count()
    assert daily.count() == daily.select("order_date").distinct().count()


def test_sales_totals_match_independent(gold_tables, qualifying):
    q, _c, products = qualifying
    sales = gold_tables["sales"]
    expected = (
        q.join(products.select("product_id"), "product_id", "inner")
        .agg(F.sum("total_amount").alias("r"), F.countDistinct("order_id").alias("o"))
        .collect()[0]
    )
    actual_r = sales.agg(F.sum("total_revenue")).collect()[0][0]
    actual_o = sales.agg(F.sum("total_orders")).collect()[0][0]
    assert abs(_dec(actual_r) - _dec(expected["r"])) < Decimal("0.05")
    assert actual_o == expected["o"]


def test_customer_revenue_calculations(gold_tables, qualifying):
    q, customers, _p = qualifying
    rev = gold_tables["revenue"]
    expected = (
        q.join(customers.select("customer_id"), "customer_id", "inner")
        .groupBy("customer_id")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("total_amount").alias("total_revenue"),
        )
    )
    mismatch = (
        rev.alias("g")
        .join(expected.alias("i"), "customer_id", "full")
        .filter(
            F.col("g.customer_id").isNull()
            | F.col("i.customer_id").isNull()
            | (F.col("g.total_orders") != F.col("i.total_orders"))
            | (F.abs(F.col("g.total_revenue") - F.col("i.total_revenue")) > F.lit(0.02))
            | (
                F.abs(F.col("g.lifetime_value_actual") - F.col("g.total_revenue"))
                > F.lit(0.02)
            )
        )
        .count()
    )
    assert mismatch == 0
    assert rev.filter(F.col("total_orders") <= 0).count() == 0


def test_average_order_value(gold_tables):
    sales = gold_tables["sales"]
    rev = gold_tables["revenue"]
    bad_s = sales.filter(
        F.abs(F.col("avg_order_value") - (F.col("total_revenue") / F.col("total_orders")))
        > F.lit(0.02)
    ).count()
    bad_r = rev.filter(
        F.abs(F.col("avg_order_value") - (F.col("total_revenue") / F.col("total_orders")))
        > F.lit(0.02)
    ).count()
    assert bad_s == 0
    assert bad_r == 0


def test_segmentation_counts(gold_tables, qualifying, silver_tables):
    q, customers, _p = qualifying
    seg = gold_tables["segments"]

    facts = (
        customers.select("customer_id")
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
        .join(
            active.select("customer_id", "revenue_pct_rank").alias("r"),
            "customer_id",
            "left",
        )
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
    indep = labeled.groupBy("segment_type").agg(F.count("*").alias("customer_count"))
    mismatch = (
        seg.select("segment_type", "customer_count")
        .alias("g")
        .join(indep.alias("i"), "segment_type", "full")
        .filter(
            F.col("g.segment_type").isNull()
            | F.col("i.segment_type").isNull()
            | (F.col("g.customer_count") != F.col("i.customer_count"))
        )
        .count()
    )
    assert mismatch == 0

    pass_n = silver_tables["customers"].filter(
        F.col("quality_check_result") == "PASS"
    ).count()
    assert seg.agg(F.sum("customer_count")).collect()[0][0] == pass_n

    types = {r.segment_type for r in seg.collect()}
    assert types == {"High-Value", "Repeat", "One-Time", "Inactive"}


def test_pending_cancelled_excluded_from_gold_revenue(gold_tables, silver_tables):
    rev_sum = gold_tables["revenue"].agg(F.sum("total_revenue")).collect()[0][0]
    pending_cancelled = (
        silver_tables["orders"]
        .filter(
            (F.col("quality_check_result") == "PASS")
            & (F.col("order_status").isin("Pending", "Cancelled"))
        )
        .agg(F.coalesce(F.sum("total_amount"), F.lit(0)))
        .collect()[0][0]
    )
    all_pass = (
        silver_tables["orders"]
        .filter(F.col("quality_check_result") == "PASS")
        .agg(F.sum("total_amount"))
        .collect()[0][0]
    )
    assert _dec(pending_cancelled) > 0
    assert _dec(rev_sum) < _dec(all_pass)
