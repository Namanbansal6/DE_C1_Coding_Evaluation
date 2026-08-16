# Data Generation Notes

## Purpose

Produce deterministic synthetic CSVs for the e-commerce Medallion exercise:

- `customers.csv`
- `orders.csv`
- `products.csv`

Data is fictional only (`Customer NNNNN`, `*@example.com`). No real personal information is used.

## How to run

From the repository root:

```bash
python -m src.data_generation.generate_sample_data \
  --output-dir data \
  --seed 42 \
  --customers 10000 \
  --orders 100000 \
  --products 500
```

Or:

```bash
python src/data_generation/generate_sample_data.py --output-dir data --seed 42
```

### CLI options

| Argument | Default | Meaning |
|----------|---------|---------|
| `--output-dir` | `<repo>/data` | CSV output directory |
| `--seed` | `42` | RNG seed (full reproducibility) |
| `--customers` | `10000` | Base customer rows **before** duplicate extras |
| `--orders` | `100000` | Base order rows **before** duplicate extras |
| `--products` | `500` | Product rows |

## Generation flow

1. Build **clean** products, customers, and orders with valid keys and consistent amounts.
2. **Inject** intentional defects with disjoint row sets so counts stay exact.
3. Write CSVs (empty field = NULL).
4. **Re-read** CSVs and validate defect counts; exit non-zero on mismatch.

## Valid-record consistency

| Rule | Behavior |
|------|----------|
| Customer FK | Clean orders use `customer_id` from generated customers |
| Product FK | Clean orders use `product_id` from generated products |
| `total_amount` | `quantity * unit_price` rounded to 2 decimal places |
| `unit_price` | Near product catalog `price` (±10% noise) |
| Segments | `Premium` / `Standard` / `Basic` only |
| Status | `Pending` / `Completed` / `Cancelled` only |
| Dates | Signups 2018–2024; orders 2023–2025-06; Completed orders get `payment_date` |

## Intentional defects (exact)

Defects are applied **after** clean generation. Subsets are **disjoint** so metrics do not overlap.

### Customers

| Defect | Count | Method |
|--------|------:|--------|
| NULL `email` | 50 | Set `email` to null on 50 distinct base rows |
| Duplicate `customer_id` | 10 | Append 10 clones of other distinct rows; same `customer_id`, name suffixed ` (Dup)` |

Final customer rows = `base_customers + 10` (default **10,010**).

### Orders

| Defect | Count | Method |
|--------|------:|--------|
| NULL `customer_id` | 100 | Clear FK on 100 distinct base orders |
| NULL `product_id` | 200 | Clear FK on 200 other base orders |
| Orphan `customer_id` | 50 | Set FK to `max(customer_id)+10000+offset` (not in customers) |
| Orphan `product_id` | 30 | Set FK to `max(product_id)+10000+offset` (not in products) |
| Duplicate `order_id` | 20 | Append 20 clones of yet other base orders (same `order_id`) |

Final order rows = `base_orders + 20` (default **100,020**).

Duplicate source rows are chosen outside the null/orphan mutation sets so appending clones does **not** inflate null/orphan counts.

### Approximate “~700 problematic rows”

Instance counts: `50+10+100+200+50+30+20 = 460` defect **instances**.  
Unique bad rows are lower-bounded by these disjoint mutations (plus duplicate extras). The assignment’s “~700” is approximate; this generator prioritizes **exact** per-type counts.

## Validation performed by the script

After write, the generator reloads CSVs and asserts:

- Row counts (including duplicate extras)
- Null email count = 50
- Extra duplicate `customer_id` rows = 10 (`sum(count-1)` for duplicated keys)
- Null order `customer_id` = 100
- Null order `product_id` = 200
- Orphan `customer_id` = 50
- Orphan `product_id` = 30
- Extra duplicate `order_id` rows = 20
- Enum domains for segment and status

Prints a validation report; process exits with code `1` if any assertion fails.

## Dependencies

Standard library only (`argparse`, `csv`, `random`, `decimal`, `datetime`, `pathlib`).
