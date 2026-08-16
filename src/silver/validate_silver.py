"""
Validate Silver quality flags against intentional generator defects.
"""

from __future__ import annotations

import sys

from pyspark.sql import functions as F

from src import config
from src.bronze.ingest_common import configure_logging, get_spark


def _fail_count(df, check_id: str) -> int:
    return df.filter(F.array_contains(F.col("failed_checks"), check_id)).count()


def validate_silver() -> list[str]:
    configure_logging()
    spark = get_spark("ecommerce-silver-validate")
    errors: list[str] = []

    customers = spark.table(config.silver_table("customers"))
    orders = spark.table(config.silver_table("orders"))
    products = spark.table(config.silver_table("products"))
    metrics = spark.table(config.silver_table("quality_metrics"))

    # Row preservation
    for name, sdf, expected in [
        ("customers", customers, 10010),
        ("orders", orders, 100020),
        ("products", products, 500),
    ]:
        n = sdf.count()
        print(f"silver.{name} rows={n} (expected {expected})")
        if n != expected:
            errors.append(f"{name} row count {n} != {expected}")

    checks = [
        (customers, "COMP_EMAIL", 50),
        (customers, "UNIQ_CUSTOMER_ID", 20),  # 10 duplicate extras → 10 keys × 2 rows
        (orders, "COMP_CUSTOMER_ID", 100),
        (orders, "COMP_PRODUCT_ID", 200),
        (orders, "RI_CUSTOMER_NULL", 100),
        (orders, "RI_PRODUCT_NULL", 200),
        (orders, "RI_CUSTOMER_ORPHAN", 50),
        (orders, "RI_PRODUCT_ORPHAN", 30),
        (orders, "UNIQ_ORDER_ID", 40),  # 20 duplicate extras → 20 keys × 2 rows
        (products, "UNIQ_PRODUCT_ID", 0),  # no intentional product PK duplicates
    ]

    print("\n=== Intentional defect detection ===")
    for df, check_id, expected in checks:
        actual = _fail_count(df, check_id)
        status = "OK" if actual == expected else "MISMATCH"
        print(f"{check_id}: failed_rows={actual} expected={expected} [{status}]")
        if actual != expected:
            errors.append(f"{check_id} failed_rows {actual} != {expected}")

    # No deletes: FAIL rows still present
    fail_customers = customers.filter(F.col("quality_check_result") == "FAIL").count()
    fail_orders = orders.filter(F.col("quality_check_result") == "FAIL").count()
    print(f"\nFAIL customers={fail_customers} orders={fail_orders} (retained, not deleted)")
    if fail_customers < 50:
        errors.append("expected substantial FAIL customers from null emails/dups")
    if fail_orders < 300:
        errors.append("expected substantial FAIL orders from injected defects")

    # Metrics exist
    mcount = metrics.count()
    print(f"quality_metrics rows={mcount}")
    if mcount < 10:
        errors.append("quality_metrics looks empty")

    # Sample metrics for COMP_EMAIL
    email_metric = (
        metrics.filter(
            (F.col("entity") == "customers") & (F.col("check_name") == "COMP_EMAIL")
        )
        .limit(1)
        .collect()
    )
    if email_metric:
        r = email_metric[0]
        print(
            f"COMP_EMAIL metrics: total={r.total_records} passed={r.passed_records} "
            f"failed={r.failed_records} pass%={r.pass_percentage}"
        )
        if r.failed_records != 50:
            errors.append(f"COMP_EMAIL metric failed_records {r.failed_records} != 50")
    else:
        errors.append("missing COMP_EMAIL metric row")

    return errors


def main() -> int:
    errors = validate_silver()
    if errors:
        print("SILVER VALIDATION: FAIL")
        for e in errors:
            print(f"  - {e}")
        return 1
    print("SILVER VALIDATION: PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
