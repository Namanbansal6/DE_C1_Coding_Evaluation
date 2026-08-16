# Gold layer notes

## Artifacts

| File | Purpose |
|------|---------|
| `01_sales_by_product.sql` | Product mart (SELECT body) |
| `02_revenue_by_customer.sql` | Customer revenue / LTV mart |
| `03_daily_weekly_trends.sql` | Daily + weekly trend marts |
| `04_customer_segmentation.sql` | Segment rollup |
| `create_gold_tables.py` | Substitute placeholders, run SQL, overwrite `saveAsTable` |
| `validate_gold.py` | Independent recalculation checks |

Business rules are locked in `design-notes.md` §4.0.

Local Spark does not support `CREATE OR REPLACE TABLE AS SELECT` for Hive parquet tables, so SQL files are SELECT-only and Python writes with `mode("overwrite")` (same pattern as Bronze/Silver).

## Run (local)

```bash
cd /path/to/DE_C1_Eval
source .venv/bin/activate
export JAVA_HOME="/opt/homebrew/opt/openjdk@17"
unset SPARK_HOME
export PYTHONPATH=.

python -m src.gold.create_gold_tables
python -m src.gold.validate_gold
pytest tests/test_gold_logic.py -q
```

## Validation results (2026-08-16 local run)

### Build row counts

| Table | Rows |
|-------|------|
| `gold.sales_by_product` | 500 |
| `gold.revenue_by_customer` | 9,933 |
| `gold.customer_segmentation` | 4 |
| `gold.sales_trends_daily` | 912 |
| `gold.sales_trends_weekly` | 132 |

### Independent totals

| Scope | Distinct orders | Revenue |
|-------|-----------------|---------|
| Qualifying (PASS + Completed) / trends / product-join | 69,766 | 34,597,965.75 |
| Customer-join (qualifying ⋈ PASS customers) | 69,353 | 34,393,536.14 |

Customer revenue is lower than product/trends because some PASS Completed orders reference **FAIL** customers (e.g. null-email parents that still exist as FKs). Those orders are excluded from customer marts but included in product/trends when the product is PASS. Documented in `design-notes.md` §4.0 (cross-mart totals).

### Checks

| Check | Result |
|-------|--------|
| No duplicate Gold keys | PASS (all grains unique) |
| Product / customer / segment / trends vs independent recalculation | PASS (0 mismatches) |
| AOV = `total_revenue / total_orders` | PASS (0 failures) |
| Segmentation `customer_count` sum = PASS customers | PASS (9,940) |
| Pending + Cancelled PASS revenue excluded | PASS (14,839,256.34 excluded from Gold) |
| `pytest tests/test_gold_logic.py` | PASS (3 tests) |

Edge cases covered in unit tests: Pending/Cancelled/FAIL orders excluded; Inactive customer omitted from revenue mart; High-Value / Repeat / One-Time priority; FAIL product parent drops from product mart but remains in customer/trends when the order itself is PASS.
