"""Unit tests for Gold business rules and SQL mart logic."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import Row
from pyspark.sql import functions as F

from src import config
from src.bronze.ingest_common import get_spark
from src.gold.create_gold_tables import render_sql, split_sql_statements


@pytest.fixture(scope="module")
def spark():
    return get_spark("ecommerce-gold-tests")


def _register_fixture_silver(spark):
    """
    Tiny Silver fixture covering:
    - PASS Completed (revenue)
    - PASS Pending / Cancelled (excluded)
    - FAIL duplicate order (excluded)
    - Inactive PASS customer
    - High-Value / Repeat / One-Time
    """
    customers = spark.createDataFrame(
        [
            Row(
                customer_id=1,
                customer_name="Alice",
                customer_segment="Premium",
                quality_check_result="PASS",
            ),
            Row(
                customer_id=2,
                customer_name="Bob",
                customer_segment="Standard",
                quality_check_result="PASS",
            ),
            Row(
                customer_id=3,
                customer_name="Cara",
                customer_segment="Basic",
                quality_check_result="PASS",
            ),
            Row(
                customer_id=4,
                customer_name="Dan",
                customer_segment="Basic",
                quality_check_result="PASS",
            ),
            Row(
                customer_id=99,
                customer_name="FailCust",
                customer_segment="Basic",
                quality_check_result="FAIL",
            ),
        ]
    )
    products = spark.createDataFrame(
        [
            Row(
                product_id=10,
                product_name="Widget",
                category="Gadgets",
                quality_check_result="PASS",
            ),
            Row(
                product_id=20,
                product_name="Gadget",
                category="Gadgets",
                quality_check_result="PASS",
            ),
            Row(
                product_id=30,
                product_name="BadProd",
                category="X",
                quality_check_result="FAIL",
            ),
        ]
    )
    orders = spark.createDataFrame(
        [
            # Alice: two completed → Repeat (unless High-Value)
            Row(
                order_id=1001,
                customer_id=1,
                product_id=10,
                order_date=date(2024, 1, 1),
                order_status="Completed",
                total_amount=100.0,
                quality_check_result="PASS",
            ),
            Row(
                order_id=1002,
                customer_id=1,
                product_id=20,
                order_date=date(2024, 1, 2),
                order_status="Completed",
                total_amount=50.0,
                quality_check_result="PASS",
            ),
            # Bob: one large completed → likely High-Value
            Row(
                order_id=2001,
                customer_id=2,
                product_id=10,
                order_date=date(2024, 1, 3),
                order_status="Completed",
                total_amount=1000.0,
                quality_check_result="PASS",
            ),
            # Cara: one completed → One-Time (if not HV)
            Row(
                order_id=3001,
                customer_id=3,
                product_id=20,
                order_date=date(2024, 1, 8),
                order_status="Completed",
                total_amount=10.0,
                quality_check_result="PASS",
            ),
            # Dan: only Pending → Inactive
            Row(
                order_id=4001,
                customer_id=4,
                product_id=10,
                order_date=date(2024, 1, 4),
                order_status="Pending",
                total_amount=999.0,
                quality_check_result="PASS",
            ),
            # Cancelled PASS — excluded
            Row(
                order_id=4002,
                customer_id=3,
                product_id=10,
                order_date=date(2024, 1, 5),
                order_status="Cancelled",
                total_amount=500.0,
                quality_check_result="PASS",
            ),
            # FAIL order — excluded even if Completed
            Row(
                order_id=5001,
                customer_id=1,
                product_id=10,
                order_date=date(2024, 1, 6),
                order_status="Completed",
                total_amount=777.0,
                quality_check_result="FAIL",
            ),
            # FAIL product parent — order PASS but join drops from product mart
            Row(
                order_id=6001,
                customer_id=2,
                product_id=30,
                order_date=date(2024, 1, 7),
                order_status="Completed",
                total_amount=5.0,
                quality_check_result="PASS",
            ),
        ]
    )
    spark.sql("CREATE DATABASE IF NOT EXISTS gold_test_silver")
    spark.sql("CREATE DATABASE IF NOT EXISTS gold_test_gold")
    customers.write.mode("overwrite").saveAsTable("gold_test_silver.customers")
    products.write.mode("overwrite").saveAsTable("gold_test_silver.products")
    orders.write.mode("overwrite").saveAsTable("gold_test_silver.orders")


def _run_gold_sql_with_overrides(spark, sql_path: str, overrides: dict[str, str], targets: list[str]):
    from pathlib import Path

    from src.gold import create_gold_tables as cgt

    raw = (Path(cgt.__file__).parent / sql_path).read_text(encoding="utf-8")
    original = cgt._placeholders

    def patched():
        base = original()
        base.update(overrides)
        return base

    cgt._placeholders = patched  # type: ignore[method-assign]
    try:
        statements = split_sql_statements(cgt.render_sql(raw))
    finally:
        cgt._placeholders = original  # type: ignore[method-assign]

    assert len(statements) == len(targets)
    for stmt, full_table in zip(statements, targets):
        df = spark.sql(stmt)
        (
            df.write.format("parquet")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(full_table)
        )


def test_render_sql_substitutes_all_placeholders():
    sample = (
        "SELECT * FROM {{SILVER_ORDERS}} JOIN {{SILVER_CUSTOMERS}} "
        "INTO {{GOLD_SALES_BY_PRODUCT}} THRESH {{HV_THRESHOLD}}"
    )
    out = render_sql(sample)
    assert "{{" not in out
    assert config.silver_table(config.SILVER_ORDERS_TABLE) in out
    assert str(config.HIGH_VALUE_PERCENT_RANK_MIN) in out


def test_gold_fixture_excludes_pending_cancelled_fail_and_math(spark):
    _register_fixture_silver(spark)
    overrides = {
        "SILVER_ORDERS": "gold_test_silver.orders",
        "SILVER_CUSTOMERS": "gold_test_silver.customers",
        "SILVER_PRODUCTS": "gold_test_silver.products",
        "GOLD_SALES_BY_PRODUCT": "gold_test_gold.sales_by_product",
        "GOLD_REVENUE_BY_CUSTOMER": "gold_test_gold.revenue_by_customer",
        "GOLD_CUSTOMER_SEGMENTATION": "gold_test_gold.customer_segmentation",
        "GOLD_TRENDS_DAILY": "gold_test_gold.sales_trends_daily",
        "GOLD_TRENDS_WEEKLY": "gold_test_gold.sales_trends_weekly",
        "HV_THRESHOLD": "0.80",
    }
    _run_gold_sql_with_overrides(
        spark,
        "01_sales_by_product.sql",
        overrides,
        ["gold_test_gold.sales_by_product"],
    )
    _run_gold_sql_with_overrides(
        spark,
        "02_revenue_by_customer.sql",
        overrides,
        ["gold_test_gold.revenue_by_customer"],
    )
    _run_gold_sql_with_overrides(
        spark,
        "03_daily_weekly_trends.sql",
        overrides,
        ["gold_test_gold.sales_trends_daily", "gold_test_gold.sales_trends_weekly"],
    )
    _run_gold_sql_with_overrides(
        spark,
        "04_customer_segmentation.sql",
        overrides,
        ["gold_test_gold.customer_segmentation"],
    )

    sales = spark.table("gold_test_gold.sales_by_product")
    rev = spark.table("gold_test_gold.revenue_by_customer")
    seg = spark.table("gold_test_gold.customer_segmentation")
    daily = spark.table("gold_test_gold.sales_trends_daily")

    # Qualifying Completed+PASS with PASS product: 1001,1002,2001,3001 (6001 dropped — FAIL product)
    assert sales.agg(F.sum("total_orders")).collect()[0][0] == 4
    assert abs(float(sales.agg(F.sum("total_revenue")).collect()[0][0]) - 1160.0) < 0.01

    # Unique product keys
    assert sales.count() == sales.select("product_id").distinct().count()

    # Customer mart: Alice 150, Bob 1000 (+5 excluded via FAIL product? wait — revenue by customer
    # joins PASS customers only; order 6001 has PASS customer Bob and PASS order — INCLUDED in customer mart)
    # Product mart INNER JOIN pass products → 6001 excluded from product/trends? Trends don't join products.
    # Trends include all qualifying orders including product 30.
    # Customer revenue includes 6001 → Bob = 1005, Alice=150, Cara=10; total = 1165
    assert rev.count() == rev.select("customer_id").distinct().count()
    bob = rev.filter(F.col("customer_id") == 2).collect()[0]
    assert bob.total_orders == 2
    assert abs(float(bob.total_revenue) - 1005.0) < 0.01
    assert abs(float(bob.lifetime_value_actual) - float(bob.total_revenue)) < 0.01
    assert abs(float(bob.avg_order_value) - (1005.0 / 2)) < 0.01

    # Dan omitted (Inactive only)
    assert rev.filter(F.col("customer_id") == 4).count() == 0

    # Trends include FAIL-product order 6001 (qualifying order, no product join)
    assert abs(float(daily.agg(F.sum("total_revenue")).collect()[0][0]) - 1165.0) < 0.01
    assert daily.agg(F.sum("total_orders")).collect()[0][0] == 5

    # Segmentation: 4 PASS customers
    assert seg.agg(F.sum("customer_count")).collect()[0][0] == 4
    by_seg = {r.segment_type: r for r in seg.collect()}
    assert "Inactive" in by_seg
    assert by_seg["Inactive"].customer_count == 1  # Dan

    # Bob highest revenue → High-Value at threshold 0.80 with 3 active customers
    # percent_rank: lowest Cara=0, Alice=0.5, Bob=1.0 → Bob >= 0.80 High-Value
    assert by_seg["High-Value"].customer_count == 1
    # Alice 2 orders not HV → Repeat; Cara 1 order → One-Time
    assert by_seg["Repeat"].customer_count == 1
    assert by_seg["One-Time"].customer_count == 1


def test_aov_definition_uses_distinct_orders(spark):
    """AOV = sum(amount) / count(distinct order_id), not mean of line AOVs."""
    df = spark.createDataFrame(
        [
            Row(order_id=1, total_amount=Decimal("10.00")),
            Row(order_id=2, total_amount=Decimal("30.00")),
        ]
    )
    row = df.agg(
        (F.sum("total_amount") / F.countDistinct("order_id")).alias("aov")
    ).collect()[0]
    assert abs(float(row.aov) - 20.0) < 1e-9


def test_gold_sql_dedupes_duplicate_pass_products(spark):
    """
    Regression: duplicate PASS product rows must not inflate SUM(total_amount).
    Gold SQL keeps one parent row per product_id before joining.
    """
    spark.sql("CREATE DATABASE IF NOT EXISTS gold_fanout_silver")
    spark.sql("CREATE DATABASE IF NOT EXISTS gold_fanout_gold")
    spark.createDataFrame(
        [
            Row(
                product_id=10,
                product_name="Widget",
                category="Gadgets",
                quality_check_result="PASS",
            ),
            Row(
                product_id=10,
                product_name="Widget Dup",
                category="Gadgets",
                quality_check_result="PASS",
            ),
        ]
    ).write.mode("overwrite").saveAsTable("gold_fanout_silver.products")
    spark.createDataFrame(
        [
            Row(
                order_id=1,
                customer_id=1,
                product_id=10,
                order_date=date(2024, 1, 1),
                order_status="Completed",
                total_amount=100.0,
                quality_check_result="PASS",
            ),
        ]
    ).write.mode("overwrite").saveAsTable("gold_fanout_silver.orders")
    spark.createDataFrame(
        [
            Row(
                customer_id=1,
                customer_name="A",
                customer_segment="Basic",
                quality_check_result="PASS",
            ),
        ]
    ).write.mode("overwrite").saveAsTable("gold_fanout_silver.customers")

    from src.gold import create_gold_tables as cgt

    overrides = {
        "SILVER_ORDERS": "gold_fanout_silver.orders",
        "SILVER_CUSTOMERS": "gold_fanout_silver.customers",
        "SILVER_PRODUCTS": "gold_fanout_silver.products",
        "GOLD_SALES_BY_PRODUCT": "gold_fanout_gold.sales_by_product",
        "HV_THRESHOLD": "0.80",
    }
    original = cgt._placeholders

    def patched():
        base = original()
        base.update(overrides)
        return base

    cgt._placeholders = patched  # type: ignore[method-assign]
    try:
        raw = (Path(cgt.__file__).parent / "01_sales_by_product.sql").read_text(
            encoding="utf-8"
        )
        stmt = split_sql_statements(cgt.render_sql(raw))[0]
    finally:
        cgt._placeholders = original  # type: ignore[method-assign]

    spark.sql(stmt).write.mode("overwrite").saveAsTable(
        "gold_fanout_gold.sales_by_product"
    )
    sales = spark.table("gold_fanout_gold.sales_by_product")
    assert sales.count() == 1
    assert abs(float(sales.agg(F.sum("total_revenue")).collect()[0][0]) - 100.0) < 0.01
