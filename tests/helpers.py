"""Shared assertion helpers for DQ / Gold tests."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def fail_count(df: DataFrame, check_id: str) -> int:
    """Rows where ``failed_checks`` contains ``check_id``."""
    return df.filter(F.array_contains(F.col("failed_checks"), check_id)).count()


def dq_flag_count(df: DataFrame, check_id: str) -> int:
    """Rows where boolean ``__dq_{check_id}`` is true (pre-finalize or retained)."""
    col = f"__dq_{check_id}"
    if col in df.columns:
        return df.filter(F.col(col)).count()
    return fail_count(df, check_id)
