"""
Orchestrate Bronze ingestion for customers, orders, and products.

Works locally with PySpark and on Databricks (reuses the active SparkSession).
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from src import config
from src.bronze.ingest_common import (
    BronzeIngestError,
    IngestResult,
    configure_logging,
    get_spark,
    ingest_entity,
    new_run_id,
)
from src.bronze.schemas import CUSTOMERS_SCHEMA, ORDERS_SCHEMA, PRODUCTS_SCHEMA


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest all source CSVs into Bronze.")
    parser.add_argument(
        "--input-dir",
        type=Path,
        default=config.RAW_DATA_DIR,
        help="Directory containing source CSVs (default: ECOMMERCE_RAW_DIR or data/)",
    )
    parser.add_argument(
        "--run-id",
        type=str,
        default=None,
        help="Shared ingestion_run_id for this batch (generated if omitted)",
    )
    return parser.parse_args(argv)


def ingest_all(input_dir: Path, run_id: str | None = None) -> list[IngestResult]:
    configure_logging()
    spark = get_spark("ecommerce-bronze-all")
    ingestion_run_id = run_id or new_run_id()
    input_dir = input_dir.resolve()

    jobs = [
        ("customers", config.CUSTOMERS_CSV, config.BRONZE_CUSTOMERS_TABLE, CUSTOMERS_SCHEMA),
        ("orders", config.ORDERS_CSV, config.BRONZE_ORDERS_TABLE, ORDERS_SCHEMA),
        ("products", config.PRODUCTS_CSV, config.BRONZE_PRODUCTS_TABLE, PRODUCTS_SCHEMA),
    ]

    results: list[IngestResult] = []
    for source_name, filename, table_name, schema in jobs:
        result = ingest_entity(
            spark,
            source_name=source_name,
            filename=filename,
            table_name=table_name,
            schema=schema,
            input_dir=input_dir,
            ingestion_run_id=ingestion_run_id,
        )
        results.append(result)
        print(
            f"SUCCESS source={source_name} table={result.table_name} "
            f"rows={result.row_count} corrupt={result.corrupt_record_count}"
        )
    print(f"Bronze ingest complete run_id={ingestion_run_id}")
    return results


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        ingest_all(args.input_dir, args.run_id)
        return 0
    except BronzeIngestError as exc:
        print(f"FAILED: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
