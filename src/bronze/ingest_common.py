"""
Shared Bronze ingestion utilities (Databricks + local Spark).

Design goals:
- Explicit schemas
- Preserve source rows (no business cleaning / no silent drops)
- PERMISSIVE CSV parsing with ``_corrupt_record``
- Configurable input paths (env + CLI), no personal filesystem hardcoding
"""

from __future__ import annotations

import logging
import os
import sys
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from src import config
from src.bronze.schemas import INGESTION_LOG_SCHEMA

logger = logging.getLogger(__name__)


class BronzeIngestError(Exception):
    """Hard failure during Bronze ingestion."""


@dataclass(frozen=True)
class IngestResult:
    source_name: str
    source_file: str
    table_name: str
    row_count: int
    corrupt_record_count: int
    ingestion_run_id: str
    ingestion_timestamp: datetime
    status: str
    error_message: Optional[str] = None


def _align_local_spark_home() -> None:
    """
    Avoid mixing pip PySpark with a different Homebrew/system SPARK_HOME.

    A common failure mode on macOS is:
    ``SPARK_HOME`` → apache-spark 4.x, pip → pyspark 3.5.x, which raises
    ``SparkSession(... HashMap) does not exist``.
    """
    import os

    import pyspark

    pip_spark_home = str(Path(pyspark.__file__).resolve().parent)
    current = os.environ.get("SPARK_HOME")
    if current and Path(current).resolve() != Path(pip_spark_home).resolve():
        logger.warning(
            "SPARK_HOME=%s differs from pip PySpark (%s); using pip bundles for local runs.",
            current,
            pip_spark_home,
        )
    os.environ["SPARK_HOME"] = pip_spark_home


def _align_local_pyspark_python() -> None:
    """
    Force Spark workers to use the same interpreter as the driver.

    On machines with multiple Python installs, an unset ``PYSPARK_PYTHON`` can
    pick a different minor version (e.g. system 3.14 vs venv 3.12) and fail with
    ``PYTHON_VERSION_MISMATCH``.
    """
    exe = sys.executable
    os.environ.setdefault("PYSPARK_PYTHON", exe)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", exe)


def get_spark(app_name: str = "ecommerce-bronze") -> SparkSession:
    """
    Reuse an active Spark session (Databricks) or create a local one.

    Warehouse directory is configurable via ``ECOMMERCE_WAREHOUSE_DIR``.
    """
    existing = SparkSession.getActiveSession()
    if existing is not None:
        return existing

    _align_local_spark_home()
    _align_local_pyspark_python()

    warehouse = config.WAREHOUSE_DIR
    warehouse.mkdir(parents=True, exist_ok=True)

    # Local session without assuming Delta JARs are on the classpath.
    # Databricks jobs should call get_spark() after the runtime session exists.
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", str(warehouse))
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.pyspark.python", os.environ["PYSPARK_PYTHON"])
        .config("spark.pyspark.driver.python", os.environ["PYSPARK_DRIVER_PYTHON"])
        .enableHiveSupport()
        .getOrCreate()
    )


def _table_exists(spark: SparkSession, schema: str, table: str) -> bool:
    """Return True if ``schema.table`` is registered in the catalog."""
    qualified = f"{schema}.{table}"
    try:
        return bool(spark.catalog.tableExists(qualified))
    except Exception:
        try:
            spark.table(qualified).limit(0).collect()
            return True
        except Exception:
            return False


def new_run_id() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]


def ensure_bronze_schema(spark: SparkSession) -> None:
    schema = config.BRONZE_SCHEMA
    if config.CATALOG:
        spark.sql(f"CREATE CATALOG IF NOT EXISTS {config.CATALOG}")
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config.CATALOG}.{schema}")
    else:
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {schema}")


def resolve_input_file(input_dir: Path, filename: str) -> Path:
    path = (input_dir / filename).resolve()
    if not path.exists():
        raise BronzeIngestError(f"Missing source file: {path}")
    if not path.is_file():
        raise BronzeIngestError(f"Source path is not a file: {path}")
    if path.stat().st_size == 0:
        raise BronzeIngestError(f"Empty source file (0 bytes): {path}")
    return path


def _is_header_only_csv(path: Path) -> bool:
    """True when file has a header line but no data rows."""
    with path.open("r", encoding="utf-8") as fh:
        lines = [ln for ln in fh.read().splitlines() if ln.strip() != ""]
    return len(lines) <= 1


def detect_write_format(spark: SparkSession) -> str:
    """
    Choose table storage format.

    - Databricks Runtime → delta (built-in)
    - Local PySpark without Delta JARs → parquet
    - Override with ``ECOMMERCE_TABLE_FORMAT=delta|parquet``

    Note: probing ``spark._jvm.io.delta.tables.DeltaTable`` is unreliable under
    Py4J (missing classes look like packages), so we do not use that check.
    """
    import os

    forced = os.environ.get("ECOMMERCE_TABLE_FORMAT", "").strip().lower()
    if forced in {"delta", "parquet"}:
        return forced

    if os.environ.get("DATABRICKS_RUNTIME_VERSION"):
        return "delta"

    try:
        cluster_id = spark.conf.get(
            "spark.databricks.clusterUsageTags.clusterId", ""
        )
        if cluster_id:
            return "delta"
    except Exception:
        pass

    return "parquet"


def read_csv_with_schema(
    spark: SparkSession,
    path: Path,
    schema: StructType,
) -> DataFrame:
    """
    Read CSV with an explicit schema.

    - ``mode=PERMISSIVE`` keeps malformed rows (``_corrupt_record``) instead of
      silently dropping them.
    - Empty-string fields become nulls for nullable typed columns.
    """
    if _is_header_only_csv(path):
        logger.warning("Source file has header but no data rows: %s", path)
        empty = spark.createDataFrame([], schema=schema)
        return empty.withColumn("_corrupt_record", F.lit(None).cast("string"))

    # PERMISSIVE mode requires the corrupt-record column in the read schema.
    # Build a copy so we never mutate the shared module-level schemas.
    read_schema = StructType(
        list(schema.fields) + [StructField("_corrupt_record", StringType(), True)]
    )
    return (
        spark.read.format("csv")
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .option("dateFormat", "yyyy-MM-dd")
        .schema(read_schema)
        .load(str(path))
    )


def add_ingestion_metadata(
    df: DataFrame,
    *,
    source_file: str,
    ingestion_run_id: str,
    ingestion_timestamp: datetime,
) -> DataFrame:
    ts = ingestion_timestamp
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return (
        df.withColumn("ingestion_timestamp", F.lit(ts).cast("timestamp"))
        .withColumn("source_file", F.lit(source_file))
        .withColumn("ingestion_run_id", F.lit(ingestion_run_id))
    )


def write_bronze_table(spark: SparkSession, df: DataFrame, table: str) -> str:
    """Overwrite Bronze table. Returns write format used."""
    ensure_bronze_schema(spark)
    full_name = config.bronze_table(table)
    fmt = detect_write_format(spark)
    (
        df.write.format(fmt)
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(full_name)
    )
    logger.info("Wrote %s as format=%s", full_name, fmt)
    return fmt


def append_ingestion_log(spark: SparkSession, result: IngestResult) -> None:
    ensure_bronze_schema(spark)
    log_table = config.bronze_table(config.BRONZE_INGESTION_LOG_TABLE)
    row = spark.createDataFrame(
        [
            (
                result.ingestion_run_id,
                result.source_name,
                result.source_file,
                result.row_count,
                result.ingestion_timestamp.replace(tzinfo=None),
                result.status,
                result.error_message,
                result.corrupt_record_count,
            )
        ],
        schema=INGESTION_LOG_SCHEMA,
    )

    write_fmt = detect_write_format(spark)
    if _table_exists(spark, config.BRONZE_SCHEMA, config.BRONZE_INGESTION_LOG_TABLE):
        # insertInto is reliable for appending managed tables; saveAsTable(append)
        # can silently overwrite depending on metastore/catalog behavior.
        row.select(INGESTION_LOG_SCHEMA.fieldNames()).write.mode("append").insertInto(
            log_table
        )
    else:
        row.write.format(write_fmt).mode("overwrite").saveAsTable(log_table)


def ingest_entity(
    spark: SparkSession,
    *,
    source_name: str,
    filename: str,
    table_name: str,
    schema: StructType,
    input_dir: Path,
    ingestion_run_id: str,
    allow_empty: bool = True,
) -> IngestResult:
    """
    Ingest one CSV into a Bronze table and append ingestion_log.

    Does not apply business cleansing. Does not filter nulls/duplicates/orphans.
    """
    ingestion_timestamp = datetime.now(timezone.utc)
    source_path_str = str((input_dir / filename).resolve())

    try:
        path = resolve_input_file(input_dir, filename)
        if _is_header_only_csv(path) and not allow_empty:
            raise BronzeIngestError(f"Empty CSV (header only) not allowed: {path}")

        df = read_csv_with_schema(spark, path, schema)
        df = add_ingestion_metadata(
            df,
            source_file=str(path),
            ingestion_run_id=ingestion_run_id,
            ingestion_timestamp=ingestion_timestamp,
        )

        # Materialize once for counts (still preserves all rows on write).
        df.cache()
        row_count = df.count()
        corrupt_record_count = df.filter(F.col("_corrupt_record").isNotNull()).count()

        if row_count == 0 and not allow_empty:
            raise BronzeIngestError(f"Ingest produced 0 rows for {path}")

        write_bronze_table(spark, df, table_name)
        df.unpersist()

        result = IngestResult(
            source_name=source_name,
            source_file=str(path),
            table_name=config.bronze_table(table_name),
            row_count=row_count,
            corrupt_record_count=corrupt_record_count,
            ingestion_run_id=ingestion_run_id,
            ingestion_timestamp=ingestion_timestamp,
            status="SUCCESS",
            error_message=None
            if row_count > 0
            else "Source CSV had no data rows (empty after header).",
        )
        append_ingestion_log(spark, result)
        logger.info(
            "Bronze ingest SUCCESS source=%s rows=%s corrupt=%s table=%s",
            source_name,
            row_count,
            corrupt_record_count,
            result.table_name,
        )
        return result

    except Exception as exc:
        # Attempt to record failure metadata when possible.
        err = str(exc)
        logger.exception("Bronze ingest FAILED source=%s: %s", source_name, err)
        failed = IngestResult(
            source_name=source_name,
            source_file=source_path_str,
            table_name=config.bronze_table(table_name),
            row_count=0,
            corrupt_record_count=0,
            ingestion_run_id=ingestion_run_id,
            ingestion_timestamp=ingestion_timestamp,
            status="FAILED",
            error_message=err,
        )
        try:
            append_ingestion_log(spark, failed)
        except Exception:
            logger.exception("Could not append FAILED row to ingestion_log")
        if isinstance(exc, BronzeIngestError):
            raise
        raise BronzeIngestError(err) from exc


def configure_logging(level: int = logging.INFO) -> None:
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
