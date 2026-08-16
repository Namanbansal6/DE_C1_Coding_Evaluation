# Data Quality Strategy

## Purpose

Silver layer quality framework for the e-commerce Medallion pipeline. Bad records are **flagged, not deleted**. Metrics make pass/fail rates observable. Gold later consumes only `quality_check_result = PASS` rows.

## Quality columns (every Silver entity row)

| Column | Description |
|--------|-------------|
| `dq_type_pass` | Type family passed |
| `dq_completeness_pass` | Completeness family passed |
| `dq_uniqueness_pass` | Uniqueness family passed |
| `dq_referential_pass` | RI family passed (or N/A) |
| `dq_business_pass` | Business family passed |
| `failed_checks` | Array of failed check IDs |
| `failure_reasons` | Array of human-readable reasons |
| `dq_details` | JSON evidence (dup counts, null vs orphan, etc.) |
| `quality_check_result` | `PASS` iff all five family flags are true |
| `silver_run_id` / `silver_processed_ts` | Lineage |

**Threshold:** hard fail — any failed check in a family fails that family; overall `FAIL` if any family fails. No soft-pass thresholds beyond `total_amount` absolute tolerance **0.01** (configurable via `ECOMMERCE_TOTAL_AMOUNT_TOLERANCE`).

## Validation order

1. Type (`03_quality_type_validation.py`)
2. Completeness (`01_quality_completeness.py`)
3. Uniqueness (`02_quality_uniqueness.py`)
4. Referential integrity (`04_quality_referential_integrity.py`)
5. Business logic (`05_quality_business_logic.py`)
6. Finalize overall status (`quality_common.finalize_quality_result`)

## Checks

### Completeness

| Check | Entity | Method | Threshold | Expected intentional failures |
|-------|--------|--------|-----------|-------------------------------|
| `COMP_EMAIL` | customers | `email IS NULL` | hard | **50** |
| `COMP_CUSTOMER_ID` | orders | `customer_id IS NULL` | hard | **100** |
| `COMP_PRODUCT_ID` | orders | `product_id IS NULL` | hard | **200** |

`payment_date` null is allowed (not a completeness failure).

### Uniqueness

| Check | Entity | Method | Threshold | Expected intentional failures |
|-------|--------|--------|-----------|-------------------------------|
| `UNIQ_CUSTOMER_ID` | customers | window `count` over `customer_id`; **all** rows with `dup_count > 1` fail | hard | **20 rows** (10 extra duplicate rows → 10 keys × 2) |
| `UNIQ_ORDER_ID` | orders | same for `order_id` | hard | **40 rows** (20 extras → 20 keys × 2) |

Evidence in `dq_details`: `duplicate_key`, `dup_count`, `dup_rank`.

### Type validation

| Check | Entity | Method | Threshold | Expected intentional failures |
|-------|--------|--------|-----------|-------------------------------|
| `TYPE_CORRUPT_RECORD` | all | `_corrupt_record IS NOT NULL` | hard | **0** on clean generator output |
| `TYPE_PK_NULL` | all | PK column null | hard | **0** expected |
| `TYPE_DATE_NULL` | customers/orders | required `signup_date` / `order_date` null | hard | **0** expected |

Invalid CSV tokens are surfaced via Bronze PERMISSIVE + `_corrupt_record` before Silver transforms rely on typed values.

### Referential integrity

| Check | Entity | Method | Threshold | Expected intentional failures |
|-------|--------|--------|-----------|-------------------------------|
| `RI_CUSTOMER_NULL` | orders | `customer_id` null | hard | **100** (same rows as COMP; distinguishable ID) |
| `RI_CUSTOMER_ORPHAN` | orders | non-null FK not in `bronze.customers` distinct IDs | hard | **50** |
| `RI_PRODUCT_NULL` | orders | `product_id` null | hard | **200** |
| `RI_PRODUCT_ORPHAN` | orders | non-null FK not in `bronze.products` distinct IDs | hard | **30** |

NULL vs orphan are **separate check IDs** so metrics stay distinguishable.

### Business logic (minimal)

| Check | Entity | Method | Threshold | Expected intentional failures |
|-------|--------|--------|-----------|-------------------------------|
| `BIZ_SEGMENT` | customers | ∈ {Premium, Standard, Basic} | hard | **0** |
| `BIZ_ORDER_STATUS` | orders | ∈ {Pending, Completed, Cancelled} | hard | **0** |
| `BIZ_QUANTITY` | orders | `quantity > 0` | hard | **0** |
| `BIZ_MONEY_NONNEGATIVE` | all | money fields ≥ 0 when present | hard | **0** |
| `BIZ_TOTAL_AMOUNT` | orders | `abs(total_amount - qty*unit_price) ≤ 0.01` when all present | hard | **0** |

## Metrics calculation

Table: `silver.quality_metrics` (full overwrite each Silver run).

For each `(entity, check_name)`:

- `total_records` = Silver entity row count  
- `failed_records` = rows where `array_contains(failed_checks, check_name)` (or `~dq_*_pass` / `quality_check_result=FAIL` for rollups)  
- `passed_records` = `total_records - failed_records`  
- `pass_percentage` = `round(100 * passed_records / total_records, 2)` (0 if total=0)  
- `execution_timestamp` = Silver run UTC time  
- `silver_run_id` = run lineage  

Also emits family rollups (`TYPE`, `COMPLETENESS`, `UNIQUENESS`, `REFERENTIAL`, `BUSINESS`) and `OVERALL`.

## Implementation map

| Module | Role |
|--------|------|
| `quality_common.py` | Shared flag helpers, finalize, write, metric rows |
| `01_quality_completeness.py` | Completeness |
| `02_quality_uniqueness.py` | Uniqueness |
| `03_quality_type_validation.py` | Type |
| `04_quality_referential_integrity.py` | RI |
| `05_quality_business_logic.py` | Business |
| `create_silver_tables.py` | Orchestrate Bronze → Silver + metrics |
| `validate_silver.py` | Assert intentional defects detected |

## Run

```bash
source .venv/bin/activate
export JAVA_HOME="/opt/homebrew/opt/openjdk@17"
unset SPARK_HOME

python -m src.silver.create_silver_tables
python -m src.silver.validate_silver
python -m pytest tests/test_silver_quality.py -q
```

### Local validation evidence (2026-08-16) — PASS

| Check | Result |
|-------|--------|
| `COMP_EMAIL` | 50 failed rows |
| `UNIQ_CUSTOMER_ID` | 20 failed rows |
| `COMP_CUSTOMER_ID` / `RI_CUSTOMER_NULL` | 100 / 100 |
| `COMP_PRODUCT_ID` / `RI_PRODUCT_NULL` | 200 / 200 |
| `RI_CUSTOMER_ORPHAN` / `RI_PRODUCT_ORPHAN` | 50 / 30 |
| `UNIQ_ORDER_ID` | 40 failed rows |
| Rows retained (not deleted) | FAIL customers=70, orders=420 |
| `quality_metrics` | 42 rows; COMP_EMAIL pass%=99.50 |
| `pytest tests/test_silver_quality.py` | 6 passed |