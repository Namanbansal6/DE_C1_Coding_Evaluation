"""
Data generation tests — intentional defect volumes must be exact and deterministic.
"""

from __future__ import annotations

from collections import Counter
from pathlib import Path

import pytest

from src.data_generation.generate_sample_data import (
    DEFAULT_NUM_CUSTOMERS,
    DEFAULT_NUM_ORDERS,
    DEFAULT_NUM_PRODUCTS,
    DUPLICATE_CUSTOMER_ROWS,
    DUPLICATE_ORDER_ROWS,
    GenerationConfig,
    NULL_EMAILS,
    NULL_ORDER_CUSTOMER_IDS,
    NULL_ORDER_PRODUCT_IDS,
    ORPHAN_CUSTOMER_IDS,
    ORPHAN_PRODUCT_IDS,
    generate_all,
    read_customers_csv,
    read_orders_csv,
    read_products_csv,
    validate_generated_data,
)


SEED = 42


@pytest.fixture(scope="module")
def generated_dir(tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("raw_gen")
    generate_all(
        GenerationConfig(
            output_dir=out,
            seed=SEED,
            num_customers=DEFAULT_NUM_CUSTOMERS,
            num_orders=DEFAULT_NUM_ORDERS,
            num_products=DEFAULT_NUM_PRODUCTS,
        )
    )
    return out


@pytest.fixture(scope="module")
def generated_frames(generated_dir: Path):
    customers = read_customers_csv(generated_dir / "customers.csv")
    orders = read_orders_csv(generated_dir / "orders.csv")
    products = read_products_csv(generated_dir / "products.csv")
    return customers, orders, products


def test_approximate_row_counts(generated_frames):
    customers, orders, products = generated_frames
    # Base + intentional duplicate extras
    assert len(customers) == DEFAULT_NUM_CUSTOMERS + DUPLICATE_CUSTOMER_ROWS  # 10010
    assert len(orders) == DEFAULT_NUM_ORDERS + DUPLICATE_ORDER_ROWS  # 100020
    assert len(products) == DEFAULT_NUM_PRODUCTS  # 500


def test_null_customer_emails(generated_frames):
    customers, _, _ = generated_frames
    assert sum(1 for c in customers if c["email"] is None) == NULL_EMAILS


def test_duplicate_customer_ids(generated_frames):
    customers, _, _ = generated_frames
    counts = Counter(c["customer_id"] for c in customers)
    duplicated_ids = [cid for cid, n in counts.items() if n > 1]
    extra_rows = sum(n - 1 for n in counts.values() if n > 1)
    assert len(duplicated_ids) == DUPLICATE_CUSTOMER_ROWS  # 10 IDs
    assert extra_rows == DUPLICATE_CUSTOMER_ROWS  # 10 extra rows


def test_null_order_customer_ids(generated_frames):
    _, orders, _ = generated_frames
    assert sum(1 for o in orders if o["customer_id"] is None) == NULL_ORDER_CUSTOMER_IDS


def test_null_order_product_ids(generated_frames):
    _, orders, _ = generated_frames
    assert sum(1 for o in orders if o["product_id"] is None) == NULL_ORDER_PRODUCT_IDS


def test_orphan_customer_ids(generated_frames):
    customers, orders, _ = generated_frames
    valid = {c["customer_id"] for c in customers}
    orphans = sum(
        1
        for o in orders
        if o["customer_id"] is not None and o["customer_id"] not in valid
    )
    assert orphans == ORPHAN_CUSTOMER_IDS


def test_orphan_product_ids(generated_frames):
    customers, orders, products = generated_frames
    del customers  # unused
    valid = {p["product_id"] for p in products}
    orphans = sum(
        1
        for o in orders
        if o["product_id"] is not None and o["product_id"] not in valid
    )
    assert orphans == ORPHAN_PRODUCT_IDS


def test_duplicate_order_ids(generated_frames):
    _, orders, _ = generated_frames
    counts = Counter(o["order_id"] for o in orders)
    duplicated_ids = [oid for oid, n in counts.items() if n > 1]
    extra_rows = sum(n - 1 for n in counts.values() if n > 1)
    assert len(duplicated_ids) == DUPLICATE_ORDER_ROWS
    assert extra_rows == DUPLICATE_ORDER_ROWS


def test_validate_generated_data_ok(generated_frames):
    customers, orders, products = generated_frames
    report = validate_generated_data(
        customers,
        orders,
        products,
        expected_base_customers=DEFAULT_NUM_CUSTOMERS,
        expected_base_orders=DEFAULT_NUM_ORDERS,
        expected_products=DEFAULT_NUM_PRODUCTS,
    )
    assert report.ok, report.errors


def test_generation_is_deterministic(tmp_path: Path):
    """Same seed → identical defect fingerprints."""
    cfg_a = GenerationConfig(
        output_dir=tmp_path / "a",
        seed=SEED,
        num_customers=DEFAULT_NUM_CUSTOMERS,
        num_orders=DEFAULT_NUM_ORDERS,
        num_products=DEFAULT_NUM_PRODUCTS,
    )
    cfg_b = GenerationConfig(
        output_dir=tmp_path / "b",
        seed=SEED,
        num_customers=DEFAULT_NUM_CUSTOMERS,
        num_orders=DEFAULT_NUM_ORDERS,
        num_products=DEFAULT_NUM_PRODUCTS,
    )
    generate_all(cfg_a)
    generate_all(cfg_b)

    a_cust = read_customers_csv(cfg_a.output_dir / "customers.csv")
    b_cust = read_customers_csv(cfg_b.output_dir / "customers.csv")
    a_null = sorted(c["customer_id"] for c in a_cust if c["email"] is None)
    b_null = sorted(c["customer_id"] for c in b_cust if c["email"] is None)
    assert a_null == b_null

    a_ord = read_orders_csv(cfg_a.output_dir / "orders.csv")
    b_ord = read_orders_csv(cfg_b.output_dir / "orders.csv")
    assert [o["order_id"] for o in a_ord] == [o["order_id"] for o in b_ord]
