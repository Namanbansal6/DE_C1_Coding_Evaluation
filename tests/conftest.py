"""Shared pytest fixtures for the medallion pipeline test suite."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

os.environ.setdefault(
    "JAVA_HOME", os.environ.get("JAVA_HOME", "/opt/homebrew/opt/openjdk@17")
)


@pytest.fixture(scope="session")
def spark():
    from src.bronze.ingest_common import get_spark

    return get_spark("ecommerce-pytest-suite")


@pytest.fixture(scope="session")
def repo_raw_dir():
    from src import config

    return config.RAW_DATA_DIR


@pytest.fixture(scope="session")
def pipeline_ready(spark, repo_raw_dir):
    """
    Ensure Bronze/Silver/Gold exist for integration assertions.

    Uses existing warehouse tables when present; otherwise builds from ``data/`` CSVs
    (generating CSVs first if missing). Deterministic seed 42 for generation.

    Does **not** cache DataFrames — callers must re-read tables so overwrite
    rebuilds (idempotency tests) do not leave stale parquet paths.
    """
    from src import config
    from src.bronze.ingest_all import ingest_all
    from src.data_generation.generate_sample_data import GenerationConfig, generate_all
    from src.gold.create_gold_tables import create_gold_tables
    from src.silver.create_silver_tables import create_silver_tables

    customers_csv = repo_raw_dir / "customers.csv"
    if not customers_csv.exists():
        generate_all(
            GenerationConfig(
                output_dir=repo_raw_dir,
                seed=42,
                num_customers=10_000,
                num_orders=100_000,
                num_products=500,
            )
        )

    def _table_ok(qualified: str) -> bool:
        try:
            spark.table(qualified).limit(1).collect()
            return True
        except Exception:
            return False

    need_bronze = not all(
        _table_ok(config.bronze_table(t)) for t in ("customers", "orders", "products")
    )
    if need_bronze:
        ingest_all(Path(repo_raw_dir))

    need_silver = not all(
        _table_ok(config.silver_table(t)) for t in ("customers", "orders", "products")
    )
    if need_silver:
        create_silver_tables(spark)

    need_gold = not all(
        _table_ok(config.gold_table(t))
        for t in (
            config.GOLD_SALES_BY_PRODUCT_TABLE,
            config.GOLD_REVENUE_BY_CUSTOMER_TABLE,
            config.GOLD_CUSTOMER_SEGMENTATION_TABLE,
        )
    )
    if need_gold:
        create_gold_tables(spark)

    return True


@pytest.fixture
def silver_tables(spark, pipeline_ready):
    """Fresh Silver DataFrames for each test (safe after overwrite rebuilds)."""
    from src import config

    del pipeline_ready
    for t in ("customers", "orders", "products"):
        spark.catalog.refreshTable(config.silver_table(t))
    return {
        "customers": spark.table(config.silver_table("customers")),
        "orders": spark.table(config.silver_table("orders")),
        "products": spark.table(config.silver_table("products")),
    }
