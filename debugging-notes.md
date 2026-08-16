# Debugging Notes

## Senior review pass (2026-08-16, full repository)

Complete code-review against Spark correctness, join fan-out, nulls/RI, aggregations, AOV, dates/decimals, schema/docs drift, idempotency, tests, and Databricks compatibility. Issues below were **found and fixed** in this pass (not assumed correct).

### Issue A — Missing product uniqueness (Gold join fan-out)

| | |
|---|---|
| **File(s)** | `src/silver/02_quality_uniqueness.py` (`PRODUCT_UNIQ_CHECKS` was empty); Gold SQL joins |
| **Root cause** | Design/`SILVER_DESIGN.md` called for `UNIQ_PRODUCT_ID`, but products skipped uniqueness. Duplicate PASS `product_id` rows would multiply before `GROUP BY`; `COUNT(DISTINCT order_id)` stays correct while **`SUM(total_amount)` doubles**. Independent validators that join the same duplicated parents would also double — tests could pass while Gold is wrong. |
| **Impact** | Silent revenue inflation if duplicate product keys ever appear. |
| **Fix** | Implement `UNIQ_PRODUCT_ID` (flag all members of dup groups). Gold SQL additionally dedupes PASS parents and qualifying orders with `ROW_NUMBER() ... WHERE rn = 1`. |
| **Validation** | New unit tests `test_product_uniqueness_*`, `test_gold_sql_dedupes_duplicate_pass_products`; full pytest (see below). |

### Issue B — Float tolerance in `BIZ_TOTAL_AMOUNT`

| | |
|---|---|
| **File(s)** | `src/silver/05_quality_business_logic.py` |
| **Root cause** | Compared `DECIMAL` money to `F.lit(float(tolerance))`, which can mis-classify near-tolerance amounts due to binary float representation. |
| **Impact** | False FAIL or false PASS on `total_amount` consistency checks. |
| **Fix** | Compare using `DecimalType(18,2)` literals derived from `Decimal(str(tolerance))`. |
| **Validation** | `test_total_amount_tolerance_uses_decimal_not_float_edge` + existing business tests. |

### Issue C — Docs schema drift (`quality_flags` vs `failed_checks`)

| | |
|---|---|
| **File(s)** | `design-notes.md`, `data-model.md` |
| **Root cause** | Design drafts named the array `quality_flags`; implementation materializes `failed_checks`. |
| **Impact** | Engineers querying the wrong column; debugging guidance pointed at a non-existent field. |
| **Fix** | Docs updated to the implementation name `failed_checks` (with note on historical alias). |
| **Validation** | Doc review; code already uses `failed_checks`. |

### Issue D — Weak Bronze idempotency test (wrong product schema)

| | |
|---|---|
| **File(s)** | `tests/test_pipeline.py` |
| **Root cause** | Test CSV used `unit_price` / `is_active` instead of `price` / `cost`. PERMISSIVE read still “succeeded” with null money columns — row-count-only assertion hid schema mistakes. |
| **Impact** | Test could pass despite broken ingest mapping. |
| **Fix** | Use real product headers; assert `price`/`cost` non-null after ingest. |
| **Validation** | `test_bronze_rerun_idempotent_row_count` in full suite. |

### Issue E — Weekly grain week-start ambiguity (documented)

| | |
|---|---|
| **File(s)** | `src/gold/03_daily_weekly_trends.sql`, `design-notes.md` |
| **Root cause** | `date_trunc('WEEK', ...)` is Monday-based in Spark/Databricks; previously undocumented. |
| **Impact** | Dashboard week buckets could be misinterpreted vs Sunday-start calendars. |
| **Fix** | Document Monday week start in SQL comments and design-notes (behavior unchanged). |
| **Validation** | Documentation update; trends still built by `create_gold_tables`. |

### Other review notes (no code change required this pass)

| Topic | Finding |
|-------|---------|
| RI null vs orphan | Correct; distinct parent IDs; no nulls counted as orphans |
| Customer/order uniqueness | Correct; all dup-group rows FAIL |
| Completeness blank email | Correct (`trim`) |
| Gold AOV | `SUM / COUNT(DISTINCT order_id)` — correct semantics |
| Hardcoded personal paths | Not found in `src/` (env + repo-relative config) |
| Idempotent entity overwrites | Bronze/Silver/Gold overwrite; ingestion_log append-by-design |
| Databricks CTAS | Local uses SELECT + `saveAsTable` (already adapted); SQL is Databricks-compatible |
| Performance | Boolean `__dq_*` flags already address nested `array_union` blow-ups |

### Validation result (this pass)

Rebuild Silver/Gold after uniqueness change, then:

```text
SILVER VALIDATION: PASS  (incl. UNIQ_PRODUCT_ID=0)
GOLD VALIDATION: PASS
pytest tests/ -q
47 passed in 35.21s
```

---

## Test suite (2026-08-16)

### Scope added
Deterministic pytest suite covering data generation defects, Silver detection of those defects, Gold math/keys, and pipeline missing-input / idempotency.

| File | Focus |
|------|--------|
| `tests/test_data_generation.py` | Exact intentional defect volumes + seed determinism |
| `tests/test_silver_intentional_defects.py` | Completeness / uniqueness / RI counts; type & business on fixtures |
| `tests/test_gold_correctness.py` | Sales totals, customer revenue, AOV, segmentation, key uniqueness |
| `tests/test_pipeline.py` | Missing CSV; Bronze/Silver/Gold overwrite idempotency |
| `tests/conftest.py` | Shared Spark + `pipeline_ready` / `silver_tables` fixtures |
| `pytest.ini` | `pythonpath = .` |

### Issue found while running the suite

#### Stale Silver DataFrames after overwrite rebuild
- **Symptom:** Integration tests failed with `SparkFileNotFoundException` on old `silver.db/.../part-*.parquet` paths after `test_silver_rerun_preserves_defect_counts` rebuilt Silver.
- **Root cause:** Session-scoped fixture cached DataFrames pointing at parquet files that overwrite deleted. Spark kept the old file list until refresh/re-read.
- **Fix:** `pipeline_ready` only ensures tables exist (no cached DFs). `silver_tables` / `gold_tables` are function-scoped and call `refreshTable` before `spark.table(...)`. Idempotency tests refresh after rebuild.

#### Type-validation fixture schema inference
- **Symptom:** `PySparkValueError: [CANNOT_DETERMINE_TYPE]` when both `signup_date` values were `None`.
- **Root cause:** Spark cannot infer `DateType` from all-null columns in `createDataFrame` without an explicit schema.
- **Fix:** Provide an explicit `StructType` and non-null dates; only `_corrupt_record` differs.

### Final run

```text
pytest tests/ -q
44 passed in 34.61s
```

Environment: local venv, `JAVA_HOME` = OpenJDK 17, `SPARK_HOME` unset, `PYTHONPATH` = repo root.

Intentional defect assertions confirmed on Silver (among others):
`COMP_EMAIL=50`, `UNIQ_CUSTOMER_ID=20`, `COMP_CUSTOMER_ID=100`, `COMP_PRODUCT_ID=200`, `RI_CUSTOMER_ORPHAN=50`, `RI_PRODUCT_ORPHAN=30`, `UNIQ_ORDER_ID=40`.

---

## Silver quality review (2026-08-16)

Senior review of the Silver layer against intentional generator defects and Spark behavior.

### Review questionnaire (summary)

| # | Topic | Finding |
|---|-------|---------|
| 1 | Completeness vs intentional NULLs | Correct (50/100/200 detected) |
| 2 | Uniqueness vs duplicate keys | Correct; all members of dup groups flagged (20/40 rows) |
| 3 | RI orphans | Correct; null vs orphan separated (50/30) |
| 4 | Type / malformed | `_corrupt_record` handled; field-level bad casts→null look like missing |
| 5 | Flag vs delete | Correct; row counts preserved |
| 6 | Metrics math | Correct (`passed=total-failed`) |
| 7 | Join inflation | Mitigated via `distinct()` parents + `o.*` |
| 8 | Nulls passing RI | Not an issue; nulls fail `RI_*_NULL` |
| 9 | Determinism | PASS/FAIL stable; `dup_rank` ties and NULL enums needed fixes |
| 10 | Independent tests | Yes |
| 11 | Spark performance | Nested `array_union` created huge Catalyst plans |
| 12 | Assumptions | `TYPE_DATE_NULL` mixes missing vs unparseable; blank email edge case |

### Issues found and fixes applied

#### 1. Nested `array_union` / `when` expression explosion
- **Issue:** Each `record_failure` wrapped prior `failed_checks` expressions, producing enormous query plans (visible in Spark explain logs) and slow analysis.
- **Why:** Catalyst must optimize a deeply nested tree of conditional array unions.
- **Fix:** Store per-check boolean flags `__dq_{CHECK_ID}`; materialize `failed_checks` / `failure_reasons` once in `finalize_quality_result`.

#### 2. NULL enums could pass business checks
- **Issue:** `~col.isin(...)` is SQL `NULL` when `col` is null, so `when` did not record a failure.
- **Why:** Three-valued logic; null status/segment looked “valid.”
- **Fix:** `col.isNull() | ~col.isin(allowed)` for `BIZ_SEGMENT` and `BIZ_ORDER_STATUS`.

#### 3. Blank email could bypass completeness
- **Issue:** Only `email IS NULL` was checked; whitespace/empty strings could pass depending on CSV null handling.
- **Why:** Completeness means “usable email present,” not only SQL null.
- **Fix:** `(email IS NULL) OR (trim(email) = '')`.

#### 4. Non-deterministic `dup_rank` on ties
- **Issue:** `row_number()` without a unique order can swap ranks across runs when sort keys tie.
- **Why:** Spark does not guarantee stable ordering without a total order.
- **Fix:** Add `xxhash64(...)` tie-breaker in uniqueness window order.

#### 5. Metrics path re-scanned full lineage repeatedly
- **Issue:** Many `.count()` calls on uncached Silver DataFrames re-ran type→RI→business.
- **Why:** Each action recomputes lazy lineage.
- **Fix:** `.cache()` Silver entity frames before asserts/metrics; `unpersist()` after.

#### 6. Documented assumption (no behavior change required)
- **`TYPE_DATE_NULL`:** Required dates that are null (missing or failed Bronze cast) fail type validation. Intentional generator defects do not target this path; `_corrupt_record` remains the primary malformed-row signal.

### Validation evidence (pre-fix, user run)
- `SILVER VALIDATION: PASS` with exact intentional defect counts
- `pytest tests/test_silver_quality.py` → 6 passed (before review fixes)

### Issue discovered during post-fix run

#### 7. Unit test corrupted Bronze tables
- **Issue:** `test_ri_null_vs_orphan` overwrote `bronze.customers` / `bronze.products` with one-column fixtures, breaking Silver recreate (`email` unresolved).
- **Why:** Shared warehouse metastore; tests must not mutate pipeline Bronze tables.
- **Fix:** RI accepts optional `customers_df` / `products_df`; unit test injects parents in-memory. Restored warehouse via `python -m src.bronze.ingest_all`.

### Post-fix verification (executed 2026-08-16)

```text
Bronze ingest: customers 10010, orders 100020, products 500 — SUCCESS
Silver complete: same counts; quality_metrics 42 rows
SILVER VALIDATION: PASS
  COMP_EMAIL 50, UNIQ_CUSTOMER_ID 20, COMP/RI nulls 100/200,
  orphans 50/30, UNIQ_ORDER_ID 40
  FAIL retained: customers=70, orders=420
  COMP_EMAIL pass%=99.50
pytest tests/test_bronze_ingest.py tests/test_silver_quality.py: 11 passed
```
