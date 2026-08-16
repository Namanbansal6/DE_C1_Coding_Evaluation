"""
Deterministic synthetic e-commerce CSV generator with intentional data-quality defects.

Uses the Python standard library only (no third-party dependencies).
"""

from __future__ import annotations

import argparse
import csv
import random
import sys
from collections import Counter
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any


# ---------------------------------------------------------------------------
# Defaults (overridable via CLI)
# ---------------------------------------------------------------------------

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_OUTPUT_DIR = REPO_ROOT / "data"
DEFAULT_SEED = 42
DEFAULT_NUM_CUSTOMERS = 10_000
DEFAULT_NUM_ORDERS = 100_000
DEFAULT_NUM_PRODUCTS = 500

# Exact intentional defect volumes (assignment)
NULL_EMAILS = 50
DUPLICATE_CUSTOMER_ROWS = 10
NULL_ORDER_CUSTOMER_IDS = 100
NULL_ORDER_PRODUCT_IDS = 200
ORPHAN_CUSTOMER_IDS = 50
ORPHAN_PRODUCT_IDS = 30
DUPLICATE_ORDER_ROWS = 20

CUSTOMER_SEGMENTS = ("Premium", "Standard", "Basic")
ORDER_STATUSES = ("Pending", "Completed", "Cancelled")

COUNTRIES = (
    "United States",
    "Canada",
    "United Kingdom",
    "Germany",
    "France",
    "Australia",
    "India",
    "Brazil",
    "Japan",
    "Singapore",
)

PRODUCT_CATEGORIES = (
    "Electronics",
    "Home",
    "Sports",
    "Clothing",
    "Beauty",
    "Books",
    "Toys",
    "Grocery",
)

MONEY_QUANT = Decimal("0.01")


@dataclass(frozen=True)
class GenerationConfig:
    output_dir: Path
    seed: int
    num_customers: int
    num_orders: int
    num_products: int


@dataclass(frozen=True)
class ValidationReport:
    customer_rows: int
    order_rows: int
    product_rows: int
    null_emails: int
    duplicate_customer_extra_rows: int
    null_order_customer_ids: int
    null_order_product_ids: int
    orphan_customer_ids: int
    orphan_product_ids: int
    duplicate_order_extra_rows: int
    ok: bool
    errors: tuple[str, ...]


def money(value: Decimal | float | int | str) -> Decimal:
    return Decimal(value).quantize(MONEY_QUANT, rounding=ROUND_HALF_UP)


def _random_date(rng: random.Random, start: date, end: date) -> date:
    if end < start:
        raise ValueError("end date must be on or after start date")
    span = (end - start).days
    return start + timedelta(days=rng.randint(0, span))


def generate_products(rng: random.Random, n: int) -> list[dict[str, Any]]:
    products: list[dict[str, Any]] = []
    for product_id in range(1, n + 1):
        category = rng.choice(PRODUCT_CATEGORIES)
        cost = money(rng.uniform(3.0, 120.0))
        # Sell above cost
        price = money(cost * Decimal(str(rng.uniform(1.15, 2.40))))
        stock_quantity = rng.randint(0, 5_000)
        reorder_level = rng.randint(10, 200)
        products.append(
            {
                "product_id": product_id,
                "product_name": f"{category} Item {product_id}",
                "category": category,
                "price": price,
                "cost": cost,
                "stock_quantity": stock_quantity,
                "reorder_level": min(reorder_level, max(stock_quantity, reorder_level)),
            }
        )
    return products


def generate_customers(rng: random.Random, n: int) -> list[dict[str, Any]]:
    customers: list[dict[str, Any]] = []
    start = date(2018, 1, 1)
    end = date(2024, 12, 31)
    # Weighted segments: Premium 20%, Standard 50%, Basic 30%
    segment_weights = (20, 50, 30)
    for customer_id in range(1, n + 1):
        segment = rng.choices(CUSTOMER_SEGMENTS, weights=segment_weights, k=1)[0]
        signup_date = _random_date(rng, start, end)
        # Synthetic identifiers only — not real people
        customers.append(
            {
                "customer_id": customer_id,
                "customer_name": f"Customer {customer_id:05d}",
                "email": f"customer{customer_id:05d}@example.com",
                "country": rng.choice(COUNTRIES),
                "signup_date": signup_date,
                "customer_segment": segment,
                "lifetime_value": money(rng.uniform(0.0, 25_000.0)),
            }
        )
    return customers


def generate_orders(
    rng: random.Random,
    n: int,
    customers: list[dict[str, Any]],
    products: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    customer_ids = [c["customer_id"] for c in customers]
    product_by_id = {p["product_id"]: p for p in products}
    product_ids = list(product_by_id.keys())

    orders: list[dict[str, Any]] = []
    order_start = date(2023, 1, 1)
    order_end = date(2025, 6, 30)
    status_weights = (20, 70, 10)  # Pending, Completed, Cancelled

    for order_id in range(1, n + 1):
        customer_id = rng.choice(customer_ids)
        product_id = rng.choice(product_ids)
        product = product_by_id[product_id]
        quantity = rng.randint(1, 8)
        # Unit price near catalog price with small noise
        noise = Decimal(str(rng.uniform(0.90, 1.10)))
        unit_price = money(product["price"] * noise)
        total_amount = money(unit_price * quantity)
        order_date = _random_date(rng, order_start, order_end)
        order_status = rng.choices(ORDER_STATUSES, weights=status_weights, k=1)[0]

        if order_status == "Completed":
            payment_date: date | None = order_date + timedelta(days=rng.randint(0, 14))
        elif order_status == "Pending":
            payment_date = None
        else:  # Cancelled — sometimes paid then cancelled
            payment_date = (
                order_date + timedelta(days=rng.randint(0, 7))
                if rng.random() < 0.3
                else None
            )

        orders.append(
            {
                "order_id": order_id,
                "customer_id": customer_id,
                "order_date": order_date,
                "product_id": product_id,
                "quantity": quantity,
                "unit_price": unit_price,
                "total_amount": total_amount,
                "order_status": order_status,
                "payment_date": payment_date,
            }
        )
    return orders


def inject_customer_defects(
    rng: random.Random, customers: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """
    Apply exact customer defects on a copy of the clean customer list.

    - 50 NULL emails (disjoint from duplicate sources)
    - 10 extra rows that reuse existing customer_id values
    """
    if len(customers) < NULL_EMAILS + DUPLICATE_CUSTOMER_ROWS:
        raise ValueError("Not enough customers to inject required defects disjointly")

    out = [dict(c) for c in customers]
    chosen = rng.sample(range(len(out)), NULL_EMAILS + DUPLICATE_CUSTOMER_ROWS)
    null_email_idxs = chosen[:NULL_EMAILS]
    dup_source_idxs = chosen[NULL_EMAILS:]

    for i in null_email_idxs:
        out[i]["email"] = None

    for i in dup_source_idxs:
        clone = dict(out[i])
        # Keep the same customer_id; vary name slightly so the extra row is visible
        clone["customer_name"] = f"{clone['customer_name']} (Dup)"
        out.append(clone)

    return out


def inject_order_defects(
    rng: random.Random,
    orders: list[dict[str, Any]],
    valid_customer_ids: set[int],
    valid_product_ids: set[int],
) -> list[dict[str, Any]]:
    """
    Apply exact order defects using disjoint base-order subsets, then append duplicates.

    Orphan keys use ID ranges outside the valid parent key sets.
    """
    required = (
        NULL_ORDER_CUSTOMER_IDS
        + NULL_ORDER_PRODUCT_IDS
        + ORPHAN_CUSTOMER_IDS
        + ORPHAN_PRODUCT_IDS
        + DUPLICATE_ORDER_ROWS
    )
    if len(orders) < required:
        raise ValueError("Not enough orders to inject required defects disjointly")

    out = [dict(o) for o in orders]
    chosen = rng.sample(range(len(out)), required)

    i0 = 0
    i1 = i0 + NULL_ORDER_CUSTOMER_IDS
    i2 = i1 + NULL_ORDER_PRODUCT_IDS
    i3 = i2 + ORPHAN_CUSTOMER_IDS
    i4 = i3 + ORPHAN_PRODUCT_IDS
    i5 = i4 + DUPLICATE_ORDER_ROWS

    null_cust_idxs = chosen[i0:i1]
    null_prod_idxs = chosen[i1:i2]
    orphan_cust_idxs = chosen[i2:i3]
    orphan_prod_idxs = chosen[i3:i4]
    dup_source_idxs = chosen[i4:i5]

    for i in null_cust_idxs:
        out[i]["customer_id"] = None

    for i in null_prod_idxs:
        out[i]["product_id"] = None

    # Dedicated orphan ID spaces — guaranteed absent from parents
    orphan_cust_base = max(valid_customer_ids) + 10_000
    orphan_prod_base = max(valid_product_ids) + 10_000

    for offset, i in enumerate(orphan_cust_idxs):
        orphan_id = orphan_cust_base + offset
        assert orphan_id not in valid_customer_ids
        out[i]["customer_id"] = orphan_id

    for offset, i in enumerate(orphan_prod_idxs):
        orphan_id = orphan_prod_base + offset
        assert orphan_id not in valid_product_ids
        out[i]["product_id"] = orphan_id

    # Append 20 extra rows reusing existing order_ids (from clean-enough sources)
    for i in dup_source_idxs:
        clone = dict(out[i])
        clone["quantity"] = max(1, int(clone["quantity"]))  # unchanged logically
        # Keep order_id identical; slightly tag status comment via quantity already set
        out.append(clone)

    return out


def _csv_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return f"{value:.2f}"
    return str(value)


def write_csv(path: Path, rows: list[dict[str, Any]], fieldnames: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({k: _csv_value(row.get(k)) for k in fieldnames})


def _parse_optional_int(raw: str) -> int | None:
    raw = raw.strip()
    if raw == "":
        return None
    return int(raw)


def read_customers_csv(path: Path) -> list[dict[str, Any]]:
    with path.open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        rows: list[dict[str, Any]] = []
        for r in reader:
            rows.append(
                {
                    "customer_id": int(r["customer_id"]),
                    "customer_name": r["customer_name"],
                    "email": r["email"] if r["email"] != "" else None,
                    "country": r["country"],
                    "signup_date": r["signup_date"],
                    "customer_segment": r["customer_segment"],
                    "lifetime_value": r["lifetime_value"],
                }
            )
        return rows


def read_products_csv(path: Path) -> list[dict[str, Any]]:
    with path.open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        return [
            {
                "product_id": int(r["product_id"]),
                "product_name": r["product_name"],
                "category": r["category"],
                "price": r["price"],
                "cost": r["cost"],
                "stock_quantity": int(r["stock_quantity"]),
                "reorder_level": int(r["reorder_level"]),
            }
            for r in reader
        ]


def read_orders_csv(path: Path) -> list[dict[str, Any]]:
    with path.open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        rows: list[dict[str, Any]] = []
        for r in reader:
            rows.append(
                {
                    "order_id": int(r["order_id"]),
                    "customer_id": _parse_optional_int(r["customer_id"]),
                    "order_date": r["order_date"],
                    "product_id": _parse_optional_int(r["product_id"]),
                    "quantity": int(r["quantity"]),
                    "unit_price": r["unit_price"],
                    "total_amount": r["total_amount"],
                    "order_status": r["order_status"],
                    "payment_date": r["payment_date"] if r["payment_date"] != "" else None,
                }
            )
        return rows


def _extra_duplicate_rows(ids: list[int]) -> int:
    """Sum of (count - 1) for each id that appears more than once."""
    counts = Counter(ids)
    return sum(c - 1 for c in counts.values() if c > 1)


def validate_generated_data(
    customers: list[dict[str, Any]],
    orders: list[dict[str, Any]],
    products: list[dict[str, Any]],
    *,
    expected_base_customers: int,
    expected_base_orders: int,
    expected_products: int,
) -> ValidationReport:
    errors: list[str] = []

    customer_rows = len(customers)
    order_rows = len(orders)
    product_rows = len(products)

    if customer_rows != expected_base_customers + DUPLICATE_CUSTOMER_ROWS:
        errors.append(
            f"customer row count {customer_rows} != "
            f"{expected_base_customers + DUPLICATE_CUSTOMER_ROWS}"
        )
    if order_rows != expected_base_orders + DUPLICATE_ORDER_ROWS:
        errors.append(
            f"order row count {order_rows} != {expected_base_orders + DUPLICATE_ORDER_ROWS}"
        )
    if product_rows != expected_products:
        errors.append(f"product row count {product_rows} != {expected_products}")

    null_emails = sum(1 for c in customers if c["email"] is None)
    if null_emails != NULL_EMAILS:
        errors.append(f"null emails {null_emails} != {NULL_EMAILS}")

    dup_cust = _extra_duplicate_rows([c["customer_id"] for c in customers])
    if dup_cust != DUPLICATE_CUSTOMER_ROWS:
        errors.append(
            f"duplicate customer_id extra rows {dup_cust} != {DUPLICATE_CUSTOMER_ROWS}"
        )

    null_order_customer_ids = sum(1 for o in orders if o["customer_id"] is None)
    if null_order_customer_ids != NULL_ORDER_CUSTOMER_IDS:
        errors.append(
            f"null order customer_id {null_order_customer_ids} != {NULL_ORDER_CUSTOMER_IDS}"
        )

    null_order_product_ids = sum(1 for o in orders if o["product_id"] is None)
    if null_order_product_ids != NULL_ORDER_PRODUCT_IDS:
        errors.append(
            f"null order product_id {null_order_product_ids} != {NULL_ORDER_PRODUCT_IDS}"
        )

    valid_customer_ids = {c["customer_id"] for c in customers}
    valid_product_ids = {p["product_id"] for p in products}

    # Orphans: non-null FK not present in parent key set
    orphan_customer_ids = sum(
        1
        for o in orders
        if o["customer_id"] is not None and o["customer_id"] not in valid_customer_ids
    )
    if orphan_customer_ids != ORPHAN_CUSTOMER_IDS:
        errors.append(
            f"orphan customer_id {orphan_customer_ids} != {ORPHAN_CUSTOMER_IDS}"
        )

    orphan_product_ids = sum(
        1
        for o in orders
        if o["product_id"] is not None and o["product_id"] not in valid_product_ids
    )
    if orphan_product_ids != ORPHAN_PRODUCT_IDS:
        errors.append(
            f"orphan product_id {orphan_product_ids} != {ORPHAN_PRODUCT_IDS}"
        )

    dup_orders = _extra_duplicate_rows([o["order_id"] for o in orders])
    if dup_orders != DUPLICATE_ORDER_ROWS:
        errors.append(
            f"duplicate order_id extra rows {dup_orders} != {DUPLICATE_ORDER_ROWS}"
        )

    # Domain checks on enums (all rows)
    bad_segments = sum(
        1 for c in customers if c["customer_segment"] not in CUSTOMER_SEGMENTS
    )
    if bad_segments:
        errors.append(f"invalid customer_segment count={bad_segments}")

    bad_status = sum(1 for o in orders if o["order_status"] not in ORDER_STATUSES)
    if bad_status:
        errors.append(f"invalid order_status count={bad_status}")

    return ValidationReport(
        customer_rows=customer_rows,
        order_rows=order_rows,
        product_rows=product_rows,
        null_emails=null_emails,
        duplicate_customer_extra_rows=dup_cust,
        null_order_customer_ids=null_order_customer_ids,
        null_order_product_ids=null_order_product_ids,
        orphan_customer_ids=orphan_customer_ids,
        orphan_product_ids=orphan_product_ids,
        duplicate_order_extra_rows=dup_orders,
        ok=not errors,
        errors=tuple(errors),
    )


def format_report(report: ValidationReport) -> str:
    lines = [
        "=== Generation validation report ===",
        f"customers rows:                 {report.customer_rows}",
        f"orders rows:                    {report.order_rows}",
        f"products rows:                  {report.product_rows}",
        f"null emails:                    {report.null_emails} (expected {NULL_EMAILS})",
        f"duplicate customer extra rows:  {report.duplicate_customer_extra_rows} "
        f"(expected {DUPLICATE_CUSTOMER_ROWS})",
        f"null order customer_id:         {report.null_order_customer_ids} "
        f"(expected {NULL_ORDER_CUSTOMER_IDS})",
        f"null order product_id:          {report.null_order_product_ids} "
        f"(expected {NULL_ORDER_PRODUCT_IDS})",
        f"orphan customer_id:             {report.orphan_customer_ids} "
        f"(expected {ORPHAN_CUSTOMER_IDS})",
        f"orphan product_id:              {report.orphan_product_ids} "
        f"(expected {ORPHAN_PRODUCT_IDS})",
        f"duplicate order extra rows:     {report.duplicate_order_extra_rows} "
        f"(expected {DUPLICATE_ORDER_ROWS})",
    ]
    if report.ok:
        lines.append("RESULT: PASS — all intentional quality issues verified.")
    else:
        lines.append("RESULT: FAIL")
        for err in report.errors:
            lines.append(f"  - {err}")
    return "\n".join(lines)


def generate_all(config: GenerationConfig) -> tuple[Path, Path, Path, ValidationReport]:
    rng = random.Random(config.seed)

    products = generate_products(rng, config.num_products)
    customers_clean = generate_customers(rng, config.num_customers)
    orders_clean = generate_orders(rng, config.num_orders, customers_clean, products)

    customers = inject_customer_defects(rng, customers_clean)
    valid_customer_ids = {c["customer_id"] for c in customers}
    valid_product_ids = {p["product_id"] for p in products}
    orders = inject_order_defects(rng, orders_clean, valid_customer_ids, valid_product_ids)

    output_dir = config.output_dir
    customers_path = output_dir / "customers.csv"
    orders_path = output_dir / "orders.csv"
    products_path = output_dir / "products.csv"

    write_csv(
        customers_path,
        customers,
        [
            "customer_id",
            "customer_name",
            "email",
            "country",
            "signup_date",
            "customer_segment",
            "lifetime_value",
        ],
    )
    write_csv(
        products_path,
        products,
        [
            "product_id",
            "product_name",
            "category",
            "price",
            "cost",
            "stock_quantity",
            "reorder_level",
        ],
    )
    write_csv(
        orders_path,
        orders,
        [
            "order_id",
            "customer_id",
            "order_date",
            "product_id",
            "quantity",
            "unit_price",
            "total_amount",
            "order_status",
            "payment_date",
        ],
    )

    # Re-read from disk so validation reflects persisted CSV semantics (empty = NULL)
    customers_disk = read_customers_csv(customers_path)
    orders_disk = read_orders_csv(orders_path)
    products_disk = read_products_csv(products_path)

    report = validate_generated_data(
        customers_disk,
        orders_disk,
        products_disk,
        expected_base_customers=config.num_customers,
        expected_base_orders=config.num_orders,
        expected_products=config.num_products,
    )
    return customers_path, orders_path, products_path, report


def parse_args(argv: list[str] | None = None) -> GenerationConfig:
    parser = argparse.ArgumentParser(
        description="Generate deterministic e-commerce sample CSVs with intentional DQ defects."
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help=f"Directory for CSV output (default: {DEFAULT_OUTPUT_DIR})",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=DEFAULT_SEED,
        help=f"Random seed for reproducibility (default: {DEFAULT_SEED})",
    )
    parser.add_argument(
        "--customers",
        type=int,
        default=DEFAULT_NUM_CUSTOMERS,
        help=f"Base customer row count before duplicate extras (default: {DEFAULT_NUM_CUSTOMERS})",
    )
    parser.add_argument(
        "--orders",
        type=int,
        default=DEFAULT_NUM_ORDERS,
        help=f"Base order row count before duplicate extras (default: {DEFAULT_NUM_ORDERS})",
    )
    parser.add_argument(
        "--products",
        type=int,
        default=DEFAULT_NUM_PRODUCTS,
        help=f"Product row count (default: {DEFAULT_NUM_PRODUCTS})",
    )
    args = parser.parse_args(argv)

    if args.customers < NULL_EMAILS + DUPLICATE_CUSTOMER_ROWS:
        parser.error("customers count too small for required customer defects")
    if args.orders < (
        NULL_ORDER_CUSTOMER_IDS
        + NULL_ORDER_PRODUCT_IDS
        + ORPHAN_CUSTOMER_IDS
        + ORPHAN_PRODUCT_IDS
        + DUPLICATE_ORDER_ROWS
    ):
        parser.error("orders count too small for required order defects")
    if args.products < 1:
        parser.error("products must be >= 1")

    return GenerationConfig(
        output_dir=args.output_dir.resolve(),
        seed=args.seed,
        num_customers=args.customers,
        num_orders=args.orders,
        num_products=args.products,
    )


def main(argv: list[str] | None = None) -> int:
    config = parse_args(argv)
    print(
        f"Generating sample data → {config.output_dir} "
        f"(seed={config.seed}, customers={config.num_customers}, "
        f"orders={config.num_orders}, products={config.num_products})"
    )
    customers_path, orders_path, products_path, report = generate_all(config)
    print(f"Wrote {customers_path}")
    print(f"Wrote {orders_path}")
    print(f"Wrote {products_path}")
    print(format_report(report))
    return 0 if report.ok else 1


if __name__ == "__main__":
    sys.exit(main())
