"""
Validate dashboard SQL against local Gold tables.

Substitutes Databricks named parameters with defaults and checks:
column presence, ordering, nulls, duplicates, and aggregation sanity.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src import config
from src.bronze.ingest_common import configure_logging, get_spark

SQL_FILE = Path(__file__).resolve().parent / "dashboard_queries.sql"

# Defaults matching DASHBOARD_GUIDE.md
DEFAULTS = {
    "category": "All",
    "customer_segment": "All",
    "min_total_orders": "1",
    "segment_type": "All",
    "start_date": None,  # filled from data
    "end_date": None,
}


def _split_queries(raw: str) -> list[tuple[str, str]]:
    """Return (label, sql) for each statement, using preceding Q# comment if present."""
    # Strip line comments except we need labels — parse blocks by semicolon after comment strip
    statements: list[tuple[str, str]] = []
    chunks = re.split(r";\s*\n", raw)
    for chunk in chunks:
        label = "query"
        m = re.search(r"--\s*(Q\d+[a-z]?)\b", chunk)
        if m:
            label = m.group(1)
        # Remove -- comments
        lines = []
        for line in chunk.splitlines():
            if "--" in line:
                code, _, _ = line.partition("--")
                lines.append(code)
            else:
                lines.append(line)
        sql = "\n".join(lines).strip().rstrip(";").strip()
        if sql:
            statements.append((label, sql))
    return statements


def _bind_params(sql: str, params: dict[str, str]) -> str:
    """Replace :name with SQL literals (Databricks named params → local Spark)."""

    def repl(match: re.Match[str]) -> str:
        name = match.group(1)
        if name not in params:
            raise KeyError(f"Unbound parameter :{name}")
        val = params[name]
        if val is None:
            raise KeyError(f"Parameter :{name} is None")
        # Numeric params without quotes
        if name in {"min_total_orders"}:
            return str(int(val))
        if name in {"start_date", "end_date"}:
            return f"DATE '{val}'"
        escaped = str(val).replace("'", "''")
        return f"'{escaped}'"

    return re.sub(r":([A-Za-z_][A-Za-z0-9_]*)", repl, sql)


def validate_dashboard(spark: SparkSession | None = None) -> list[str]:
    configure_logging()
    spark = spark or get_spark("ecommerce-dashboard-validate")
    errors: list[str] = []

    # Date range from trends for Q4
    daily = spark.table(config.gold_table(config.GOLD_TRENDS_DAILY_TABLE))
    bounds = daily.agg(
        F.min("order_date").alias("mn"), F.max("order_date").alias("mx")
    ).collect()[0]
    params = {
        **DEFAULTS,
        "start_date": str(bounds["mn"]),
        "end_date": str(bounds["mx"]),
    }

    raw = SQL_FILE.read_text(encoding="utf-8")
    # Use gold schema from config (already gold.*)
    queries = _split_queries(raw)

    results: dict[str, object] = {}
    for label, sql in queries:
        bound = _bind_params(sql, params)
        print(f"\n=== {label} ===")
        try:
            df = spark.sql(bound)
            cols = df.columns
            n = df.count()
            print(f"rows={n} columns={cols}")
            results[label] = df
        except Exception as exc:
            errors.append(f"{label}: execution failed: {exc}")
            print(f"FAILED: {exc}")
            continue

        # Nulls on key display fields
        if label == "Q1":
            expected = {
                "product_id",
                "product_name",
                "category",
                "total_orders",
                "total_revenue",
                "avg_order_value",
            }
            if set(cols) != expected:
                errors.append(f"Q1 columns {cols} != {sorted(expected)}")
            if n > 10:
                errors.append(f"Q1 returned {n} rows (expected <= 10)")
            if n != df.select("product_id").distinct().count():
                errors.append("Q1 duplicate product_id")
            # Ordering: revenue non-increasing
            revs = [r.total_revenue for r in df.collect()]
            if revs != sorted(revs, reverse=True):
                errors.append("Q1 not ordered by total_revenue DESC")
            if df.filter(F.col("total_revenue").isNull()).count():
                errors.append("Q1 null total_revenue")

        elif label == "Q2":
            expected = {
                "revenue_bucket",
                "customer_count",
                "bucket_total_revenue",
                "bucket_avg_revenue",
                "bucket_min_revenue",
                "bucket_max_revenue",
            }
            if set(cols) != expected:
                errors.append(f"Q2 columns {cols} != {sorted(expected)}")
            if n != df.select("revenue_bucket").distinct().count():
                errors.append("Q2 duplicate revenue_bucket")
            buckets = [r.revenue_bucket for r in df.orderBy("revenue_bucket").collect()]
            if buckets != sorted(buckets):
                errors.append("Q2 revenue_bucket not ascending")
            # Customer counts should sum to revenue mart size (All filters)
            cust_n = spark.table(
                config.gold_table(config.GOLD_REVENUE_BY_CUSTOMER_TABLE)
            ).count()
            sum_c = df.agg(F.sum("customer_count")).collect()[0][0]
            if sum_c != cust_n:
                errors.append(
                    f"Q2 customer_count sum {sum_c} != revenue_by_customer {cust_n}"
                )

        elif label == "Q2b":
            expected = {
                "customer_id",
                "customer_name",
                "customer_segment",
                "total_orders",
                "total_revenue",
                "avg_order_value",
                "lifetime_value_actual",
            }
            if set(cols) != expected:
                errors.append(f"Q2b columns {cols} != {sorted(expected)}")
            if n != df.select("customer_id").distinct().count():
                errors.append("Q2b duplicate customer_id")
            gold_n = spark.table(
                config.gold_table(config.GOLD_REVENUE_BY_CUSTOMER_TABLE)
            ).count()
            if n != gold_n:
                errors.append(f"Q2b rows {n} != gold.revenue_by_customer {gold_n}")

        elif label == "Q3":
            required = {
                "segment_type",
                "customer_count",
                "avg_revenue",
                "total_revenue",
                "pct_of_customers",
                "pct_of_revenue",
            }
            if set(cols) != required:
                errors.append(f"Q3 columns {cols} != {sorted(required)}")
            if n != df.select("segment_type").distinct().count():
                errors.append("Q3 duplicate segment_type")
            if n > 4:
                errors.append(f"Q3 unexpected row count {n}")
            pct = df.agg(F.sum("pct_of_customers")).collect()[0][0]
            if abs(float(pct) - 100.0) > 0.05:
                errors.append(f"Q3 pct_of_customers sum {pct} != 100")
            if df.filter(F.col("segment_type").isNull()).count():
                errors.append("Q3 null segment_type")

        elif label == "Q4":
            expected = {
                "order_date",
                "total_orders",
                "total_revenue",
                "avg_order_value",
            }
            if set(cols) != expected:
                errors.append(f"Q4 columns {cols} != {sorted(expected)}")
            if n != df.select("order_date").distinct().count():
                errors.append("Q4 duplicate order_date")
            dates = [r.order_date for r in df.collect()]
            if dates != sorted(dates):
                errors.append("Q4 not ordered by order_date ASC")

    # Cross-check Q1 against Gold ordering
    if "Q1" in results and not any(e.startswith("Q1:") for e in errors):
        top = (
            spark.table(config.gold_table(config.GOLD_SALES_BY_PRODUCT_TABLE))
            .orderBy(F.col("total_revenue").desc(), F.col("product_id").asc())
            .limit(10)
            .select("product_id", "total_revenue")
        )
        q1 = results["Q1"].select("product_id", "total_revenue")
        if top.collect() != q1.collect():
            errors.append("Q1 result differs from independent Gold top-10")

    return errors


def main() -> int:
    errors = validate_dashboard()
    if errors:
        print("\nDASHBOARD VALIDATION: FAIL")
        for e in errors:
            print(f"  - {e}")
        return 1
    print("\nDASHBOARD VALIDATION: PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
