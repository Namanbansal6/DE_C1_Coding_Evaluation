"""Bronze ingestion: customers.csv → bronze.customers"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from src import config
from src.bronze.ingest_common import (
    BronzeIngestError,
    configure_logging,
    get_spark,
    ingest_entity,
    new_run_id,
)
from src.bronze.schemas import CUSTOMERS_SCHEMA


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest customers CSV into Bronze.")
    parser.add_argument(
        "--input-dir",
        type=Path,
        default=config.RAW_DATA_DIR,
        help="Directory containing customers.csv (default: ECOMMERCE_RAW_DIR or data/)",
    )
    parser.add_argument(
        "--run-id",
        type=str,
        default=None,
        help="Optional ingestion_run_id (generated if omitted)",
    )
    return parser.parse_args(argv)


def run(input_dir: Path, run_id: str | None = None) -> None:
    configure_logging()
    spark = get_spark("ecommerce-bronze-customers")
    result = ingest_entity(
        spark,
        source_name="customers",
        filename=config.CUSTOMERS_CSV,
        table_name=config.BRONZE_CUSTOMERS_TABLE,
        schema=CUSTOMERS_SCHEMA,
        input_dir=input_dir.resolve(),
        ingestion_run_id=run_id or new_run_id(),
    )
    print(
        f"SUCCESS table={result.table_name} rows={result.row_count} "
        f"corrupt={result.corrupt_record_count} run_id={result.ingestion_run_id}"
    )


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        run(args.input_dir, args.run_id)
        return 0
    except BronzeIngestError as exc:
        print(f"FAILED: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
