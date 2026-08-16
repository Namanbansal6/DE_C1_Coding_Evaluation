"""
Create Gold analytical tables from trusted Silver data.

Executes the SQL marts under ``src/gold/`` after substituting schema/table names,
then writes results with overwrite (local parquet / Databricks Delta-compatible).
Business rules: design-notes.md §4.0.
"""

from __future__ import annotations

import argparse
import logging
import re
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from src import config
from src.bronze.ingest_common import configure_logging, detect_write_format, get_spark

logger = logging.getLogger(__name__)

GOLD_SQL_DIR = Path(__file__).resolve().parent

# Ordered builds: (sql file, list of (optional @target marker, gold table name))
GOLD_BUILDS: list[tuple[str, list[tuple[str | None, str]]]] = [
    (
        "01_sales_by_product.sql",
        [(None, config.GOLD_SALES_BY_PRODUCT_TABLE)],
    ),
    (
        "02_revenue_by_customer.sql",
        [(None, config.GOLD_REVENUE_BY_CUSTOMER_TABLE)],
    ),
    (
        "03_daily_weekly_trends.sql",
        [
            ("GOLD_TRENDS_DAILY", config.GOLD_TRENDS_DAILY_TABLE),
            ("GOLD_TRENDS_WEEKLY", config.GOLD_TRENDS_WEEKLY_TABLE),
        ],
    ),
    (
        "04_customer_segmentation.sql",
        [(None, config.GOLD_CUSTOMER_SEGMENTATION_TABLE)],
    ),
]


def ensure_gold_schema(spark: SparkSession) -> None:
    schema = config.GOLD_SCHEMA
    if config.CATALOG:
        spark.sql(f"CREATE CATALOG IF NOT EXISTS {config.CATALOG}")
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config.CATALOG}.{schema}")
    else:
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {schema}")


def _placeholders() -> dict[str, str]:
    return {
        "SILVER_ORDERS": config.silver_table(config.SILVER_ORDERS_TABLE),
        "SILVER_CUSTOMERS": config.silver_table(config.SILVER_CUSTOMERS_TABLE),
        "SILVER_PRODUCTS": config.silver_table(config.SILVER_PRODUCTS_TABLE),
        "GOLD_SALES_BY_PRODUCT": config.gold_table(config.GOLD_SALES_BY_PRODUCT_TABLE),
        "GOLD_REVENUE_BY_CUSTOMER": config.gold_table(
            config.GOLD_REVENUE_BY_CUSTOMER_TABLE
        ),
        "GOLD_CUSTOMER_SEGMENTATION": config.gold_table(
            config.GOLD_CUSTOMER_SEGMENTATION_TABLE
        ),
        "GOLD_TRENDS_DAILY": config.gold_table(config.GOLD_TRENDS_DAILY_TABLE),
        "GOLD_TRENDS_WEEKLY": config.gold_table(config.GOLD_TRENDS_WEEKLY_TABLE),
        "HV_THRESHOLD": str(config.HIGH_VALUE_PERCENT_RANK_MIN),
    }


def render_sql(sql_text: str) -> str:
    rendered = sql_text
    for key, value in _placeholders().items():
        rendered = rendered.replace("{{" + key + "}}", value)
    leftover = re.findall(r"\{\{[A-Z0-9_]+\}\}", rendered)
    if leftover:
        raise ValueError(f"Unresolved SQL placeholders: {leftover}")
    return rendered


def strip_sql_line_comments(sql_text: str) -> str:
    """Remove ``--`` line comments so semicolons inside comments are ignored."""
    cleaned: list[str] = []
    for line in sql_text.splitlines():
        if "--" in line:
            code, _sep, _comment = line.partition("--")
            cleaned.append(code)
        else:
            cleaned.append(line)
    return "\n".join(cleaned)


def split_sql_statements(sql_text: str) -> list[str]:
    """Split on statement-terminating semicolons after stripping line comments."""
    parts: list[str] = []
    for chunk in strip_sql_line_comments(sql_text).split(";"):
        stmt = "\n".join(ln for ln in chunk.splitlines() if ln.strip()).strip()
        if stmt:
            parts.append(stmt)
    return parts


def write_gold_table(spark: SparkSession, df: DataFrame, table: str) -> None:
    full_name = config.gold_table(table)
    write_fmt = detect_write_format(spark)
    (
        df.write.format(write_fmt)
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(full_name)
    )
    logger.info("Wrote %s as %s", full_name, write_fmt)


def _statements_with_targets(
    raw: str, targets: list[tuple[str | None, str]]
) -> list[tuple[str, str]]:
    """
    Pair SELECT statements with gold table names.

    For multi-statement files, statements are matched in order to the target list.
    Optional ``-- @target: NAME`` markers in the raw file are documentation only
    (ordering is authoritative).
    """
    statements = split_sql_statements(render_sql(raw))
    if len(statements) != len(targets):
        raise ValueError(
            f"Expected {len(targets)} SQL statements, found {len(statements)}"
        )
    return [(stmt, table) for stmt, (_marker, table) in zip(statements, targets)]


def execute_sql_file(
    spark: SparkSession,
    path: Path,
    targets: list[tuple[str | None, str]],
) -> None:
    pairs = _statements_with_targets(path.read_text(encoding="utf-8"), targets)
    for stmt, table in pairs:
        logger.info("Building gold.%s from %s", table, path.name)
        df = spark.sql(stmt)
        write_gold_table(spark, df, table)


def create_gold_tables(spark: SparkSession | None = None) -> None:
    configure_logging()
    spark = spark or get_spark("ecommerce-gold")
    ensure_gold_schema(spark)

    for filename, targets in GOLD_BUILDS:
        path = GOLD_SQL_DIR / filename
        if not path.exists():
            raise FileNotFoundError(path)
        execute_sql_file(spark, path, targets)

    for table in [
        config.GOLD_SALES_BY_PRODUCT_TABLE,
        config.GOLD_REVENUE_BY_CUSTOMER_TABLE,
        config.GOLD_CUSTOMER_SEGMENTATION_TABLE,
        config.GOLD_TRENDS_DAILY_TABLE,
        config.GOLD_TRENDS_WEEKLY_TABLE,
    ]:
        full = config.gold_table(table)
        n = spark.table(full).count()
        print(f"  {full}: {n} rows")

    print("Gold tables created successfully.")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build Gold marts from Silver.")
    parser.parse_args(argv)
    try:
        create_gold_tables()
        return 0
    except Exception as exc:
        logger.exception("Gold creation failed")
        print(f"FAILED: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
