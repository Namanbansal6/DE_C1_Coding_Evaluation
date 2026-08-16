"""Unit-level Bronze ingest checks (missing/empty/malformed) using local Spark."""

from __future__ import annotations

from pathlib import Path

import pytest

from src.bronze.ingest_common import (
    BronzeIngestError,
    get_spark,
    ingest_entity,
    new_run_id,
    resolve_input_file,
)
from src.bronze.schemas import CUSTOMERS_SCHEMA


@pytest.fixture(scope="module")
def spark():
    session = get_spark("ecommerce-bronze-tests")
    yield session
    # Keep session alive for module; SparkStop can be slow/flaky in CI.


def test_missing_file_raises(tmp_path: Path):
    with pytest.raises(BronzeIngestError, match="Missing source file"):
        resolve_input_file(tmp_path, "customers.csv")


def test_empty_zero_byte_file_raises(tmp_path: Path):
    path = tmp_path / "customers.csv"
    path.write_text("")
    with pytest.raises(BronzeIngestError, match="Empty source file"):
        resolve_input_file(tmp_path, "customers.csv")


def test_header_only_produces_zero_rows(spark, tmp_path: Path):
    path = tmp_path / "customers.csv"
    path.write_text(
        "customer_id,customer_name,email,country,signup_date,customer_segment,lifetime_value\n"
    )
    result = ingest_entity(
        spark,
        source_name="customers",
        filename="customers.csv",
        table_name="customers_empty_test",
        schema=CUSTOMERS_SCHEMA,
        input_dir=tmp_path,
        ingestion_run_id=new_run_id(),
        allow_empty=True,
    )
    assert result.status == "SUCCESS"
    assert result.row_count == 0


def test_malformed_row_not_silently_dropped(spark, tmp_path: Path):
    path = tmp_path / "customers.csv"
    # One valid row + one clearly corrupt row (wrong number of fields / garbage).
    path.write_text(
        "customer_id,customer_name,email,country,signup_date,customer_segment,lifetime_value\n"
        "1,Customer 00001,customer00001@example.com,Canada,2020-01-01,Standard,10.00\n"
        "this_is_not_a_valid_csv_row\n"
    )
    result = ingest_entity(
        spark,
        source_name="customers",
        filename="customers.csv",
        table_name="customers_malformed_test",
        schema=CUSTOMERS_SCHEMA,
        input_dir=tmp_path,
        ingestion_run_id=new_run_id(),
    )
    assert result.status == "SUCCESS"
    # PERMISSIVE keeps the corrupt line rather than dropping the file contents entirely.
    assert result.row_count >= 1
    df = spark.table("bronze.customers_malformed_test")
    assert df.count() == result.row_count
    corrupt = df.filter(df["_corrupt_record"].isNotNull()).count()
    assert corrupt >= 1 or result.row_count >= 2
