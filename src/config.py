"""
Central configuration for the e-commerce medallion pipeline.

Paths are resolved relative to the repository root or via environment variables.
No machine-specific absolute paths are hardcoded.
"""

from __future__ import annotations

import os
from pathlib import Path


def repo_root() -> Path:
    """Return repository root (parent of ``src/``)."""
    return Path(__file__).resolve().parents[1]


def _env_path(name: str, default: Path) -> Path:
    raw = os.environ.get(name)
    if raw:
        return Path(raw).expanduser().resolve()
    return default.resolve()


# Raw CSV input (generated sample data)
RAW_DATA_DIR = _env_path("ECOMMERCE_RAW_DIR", repo_root() / "data")

# Local Spark warehouse / table root (Databricks uses catalog tables instead)
WAREHOUSE_DIR = _env_path(
    "ECOMMERCE_WAREHOUSE_DIR", repo_root() / "data" / "warehouse"
)

# Logical schema / database name for Bronze tables
BRONZE_SCHEMA = os.environ.get("ECOMMERCE_BRONZE_SCHEMA", "bronze")

# Logical schema for Silver tables
SILVER_SCHEMA = os.environ.get("ECOMMERCE_SILVER_SCHEMA", "silver")

# Optional Unity Catalog name (Databricks). Empty => spark database only.
CATALOG = os.environ.get("ECOMMERCE_CATALOG", "").strip()

# Default RNG seed used by data generation (not required for Bronze)
DEFAULT_SEED = int(os.environ.get("ECOMMERCE_SEED", "42"))

# CSV file names expected under RAW_DATA_DIR
CUSTOMERS_CSV = "customers.csv"
ORDERS_CSV = "orders.csv"
PRODUCTS_CSV = "products.csv"

# Bronze table names (unqualified)
BRONZE_CUSTOMERS_TABLE = "customers"
BRONZE_ORDERS_TABLE = "orders"
BRONZE_PRODUCTS_TABLE = "products"
BRONZE_INGESTION_LOG_TABLE = "ingestion_log"

# Silver table names (unqualified)
SILVER_CUSTOMERS_TABLE = "customers"
SILVER_ORDERS_TABLE = "orders"
SILVER_PRODUCTS_TABLE = "products"
SILVER_QUALITY_METRICS_TABLE = "quality_metrics"

# Gold schema / tables
GOLD_SCHEMA = os.environ.get("ECOMMERCE_GOLD_SCHEMA", "gold")
GOLD_SALES_BY_PRODUCT_TABLE = "sales_by_product"
GOLD_REVENUE_BY_CUSTOMER_TABLE = "revenue_by_customer"
GOLD_CUSTOMER_SEGMENTATION_TABLE = "customer_segmentation"
GOLD_TRENDS_DAILY_TABLE = "sales_trends_daily"
GOLD_TRENDS_WEEKLY_TABLE = "sales_trends_weekly"

# Business rule: allowed absolute difference for total_amount vs qty * unit_price
TOTAL_AMOUNT_TOLERANCE = float(os.environ.get("ECOMMERCE_TOTAL_AMOUNT_TOLERANCE", "0.01"))

# High-Value: top (1 - threshold) fraction by revenue among active customers
HIGH_VALUE_PERCENT_RANK_MIN = float(
    os.environ.get("ECOMMERCE_HIGH_VALUE_PERCENT_RANK_MIN", "0.80")
)


def qualified_table(schema: str, table: str) -> str:
    """Return ``catalog.schema.table`` or ``schema.table``."""
    if CATALOG:
        return f"{CATALOG}.{schema}.{table}"
    return f"{schema}.{table}"


def bronze_table(table: str) -> str:
    return qualified_table(BRONZE_SCHEMA, table)


def silver_table(table: str) -> str:
    return qualified_table(SILVER_SCHEMA, table)


def gold_table(table: str) -> str:
    return qualified_table(GOLD_SCHEMA, table)
