"""
Shared Silver quality utilities.

Check modules set boolean ``__dq_{CHECK_ID}`` flags (no nested array_union).
``finalize_quality_result`` materializes ``failed_checks`` / reasons once.
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from typing import Iterable

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    DecimalType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src import config
from src.bronze.ingest_common import detect_write_format


QUALITY_METRICS_SCHEMA = StructType(
    [
        StructField("check_name", StringType(), False),
        StructField("entity", StringType(), False),
        StructField("total_records", LongType(), False),
        StructField("passed_records", LongType(), False),
        StructField("failed_records", LongType(), False),
        StructField("pass_percentage", DecimalType(5, 2), False),
        StructField("execution_timestamp", TimestampType(), False),
        StructField("silver_run_id", StringType(), False),
    ]
)

_FAMILY_PREFIXES = {
    "dq_type_pass": "TYPE_",
    "dq_completeness_pass": "COMP_",
    "dq_uniqueness_pass": "UNIQ_",
    "dq_referential_pass": "RI_",
    "dq_business_pass": "BIZ_",
}


def ensure_silver_schema(spark: SparkSession) -> None:
    schema = config.SILVER_SCHEMA
    if config.CATALOG:
        spark.sql(f"CREATE CATALOG IF NOT EXISTS {config.CATALOG}")
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {config.CATALOG}.{schema}")
    else:
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {schema}")


def init_quality_columns(df: DataFrame) -> DataFrame:
    """Attach detail map used while checks run (arrays filled at finalize)."""
    out = df
    if "dq_details_map" not in out.columns:
        out = out.withColumn(
            "dq_details_map",
            F.from_json(F.lit("{}"), "map<string,string>"),
        )
    return out


def _flag_col(check_id: str) -> str:
    return f"__dq_{check_id}"


def _reason_col(check_id: str) -> str:
    return f"__dq_reason_{check_id}"


def record_failure(
    df: DataFrame,
    condition: Column,
    check_id: str,
    reason: str,
    *,
    detail_key: str | None = None,
    detail_value: Column | None = None,
) -> DataFrame:
    """
    Record a check failure as a boolean flag column (OR if already present).

    Avoids nested ``array_union`` expression trees that explode Catalyst plans.
    """
    flag = _flag_col(check_id)
    safe_cond = F.coalesce(condition.cast("boolean"), F.lit(False))
    if flag in df.columns:
        out = df.withColumn(flag, F.col(flag) | safe_cond)
    else:
        out = df.withColumn(flag, safe_cond)

    # Reason is constant per check_id
    out = out.withColumn(_reason_col(check_id), F.lit(reason))

    if detail_key is not None and detail_value is not None:
        out = out.withColumn(
            "dq_details_map",
            F.when(
                safe_cond,
                F.map_concat(
                    F.col("dq_details_map"),
                    F.create_map(F.lit(detail_key), detail_value.cast("string")),
                ),
            ).otherwise(F.col("dq_details_map")),
        )
    return out


def set_family_pass(df: DataFrame, column_name: str, check_ids: Iterable[str]) -> DataFrame:
    """Set family pass column true iff none of the listed check flags are true."""
    ids = list(check_ids)
    if not ids:
        return df.withColumn(column_name, F.lit(True))
    cond = F.lit(False)
    for cid in ids:
        flag = _flag_col(cid)
        if flag in df.columns:
            cond = cond | F.coalesce(F.col(flag), F.lit(False))
    return df.withColumn(column_name, ~cond)


def _discover_check_ids(df: DataFrame) -> list[str]:
    ids: list[str] = []
    for c in df.columns:
        if c.startswith("__dq_") and not c.startswith("__dq_reason_"):
            ids.append(c[len("__dq_") :])
    return sorted(ids)


def finalize_quality_result(df: DataFrame) -> DataFrame:
    """
    Materialize failed_checks / failure_reasons once, ensure family passes,
    compute overall PASS/FAIL, drop internal flag columns.
    """
    out = init_quality_columns(df)
    check_ids = _discover_check_ids(out)

    if check_ids:
        check_elems = [
            F.when(F.coalesce(F.col(_flag_col(cid)), F.lit(False)), F.lit(cid))
            for cid in check_ids
        ]
        reason_elems = [
            F.when(
                F.coalesce(F.col(_flag_col(cid)), F.lit(False)),
                F.col(_reason_col(cid)),
            )
            for cid in check_ids
        ]
        out = out.withColumn(
            "failed_checks",
            F.filter(F.array(*check_elems), lambda x: x.isNotNull()),
        ).withColumn(
            "failure_reasons",
            F.filter(F.array(*reason_elems), lambda x: x.isNotNull()),
        )
    else:
        out = out.withColumn(
            "failed_checks", F.array().cast(ArrayType(StringType()))
        ).withColumn(
            "failure_reasons", F.array().cast(ArrayType(StringType()))
        )

    # Recompute family passes from prefixes so finalize is self-contained
    for family_col, prefix in _FAMILY_PREFIXES.items():
        family_ids = [cid for cid in check_ids if cid.startswith(prefix)]
        out = set_family_pass(out, family_col, family_ids)

    overall = (
        F.col("dq_type_pass")
        & F.col("dq_completeness_pass")
        & F.col("dq_uniqueness_pass")
        & F.col("dq_referential_pass")
        & F.col("dq_business_pass")
    )
    out = out.withColumn(
        "quality_check_result",
        F.when(overall, F.lit("PASS")).otherwise(F.lit("FAIL")),
    ).withColumn("dq_details", F.to_json(F.col("dq_details_map")))

    drop_cols = [
        c
        for c in out.columns
        if c.startswith("__dq_") or c == "dq_details_map"
    ]
    return out.drop(*drop_cols)


def write_silver_table(spark: SparkSession, df: DataFrame, table: str) -> None:
    ensure_silver_schema(spark)
    full_name = config.silver_table(table)
    fmt = detect_write_format(spark)
    (
        df.write.format(fmt)
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(full_name)
    )


def metric_row(
    *,
    check_name: str,
    entity: str,
    total: int,
    failed: int,
    execution_timestamp: datetime,
    silver_run_id: str,
) -> dict:
    passed = total - failed
    pct = (
        Decimal("0.00")
        if total == 0
        else Decimal(str(round(100.0 * passed / total, 2))).quantize(Decimal("0.01"))
    )
    return {
        "check_name": check_name,
        "entity": entity,
        "total_records": int(total),
        "passed_records": int(passed),
        "failed_records": int(failed),
        "pass_percentage": pct,
        "execution_timestamp": execution_timestamp.replace(tzinfo=None),
        "silver_run_id": silver_run_id,
    }


def count_failures(df: DataFrame, check_id: str) -> int:
    return df.filter(F.array_contains(F.col("failed_checks"), check_id)).count()


def count_family_failures(df: DataFrame, pass_col: str) -> int:
    return df.filter(~F.col(pass_col)).count()


def utc_now() -> datetime:
    return datetime.now(timezone.utc)
