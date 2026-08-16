# Task Breakdown

Small, independently implementable and validatable tasks for separate Cursor interactions. Aligns with `requirements-analysis.md`, `design-notes.md`, `data-model.md`, and `cursor-workflow/spec.md`.

**How to use:** complete one task per interaction when possible; run that task’s validation before starting the next. Prefer the listed order; some later tasks can parallelize only when dependencies are marked optional/none.

**Status key:** `[ ]` pending · `[~]` in progress · `[x]` done

---

## Phase 1 — Repository / documentation setup

### T1.1 — Project skeleton and dependency pins
| | |
|---|---|
| **Objective** | Create minimal repo layout and pin runtime/test dependencies without pipeline logic. |
| **Input** | Design docs; stack choice (PySpark, pytest, Delta where available). |
| **Output** | Directory tree (`src/`, `tests/`, `data/raw/`, `sql/`, `notebooks/`, `scripts/`); `requirements.txt` or `pyproject.toml` with pinned versions; `.gitignore`. |
| **Files involved** | `requirements.txt` / `pyproject.toml`, `.gitignore`, empty package dirs, `src/__init__.py` (if needed). |
| **Dependencies** | None (docs already exist). |
| **Validation criteria** | Tree matches agreed structure; `pip install -r requirements.txt` (or equivalent) succeeds in a clean venv; no unrelated docs rewritten. |
| **Likely failure modes** | Unpinned transitive deps; Delta/Spark version mismatch on local Mac; inventing unused frameworks. |

### T1.2 — Central configuration module
| | |
|---|---|
| **Objective** | Single config for paths, table names, seed, decimal precision, Gold filters. |
| **Input** | Assumptions from design-notes (§ naming, seed, PASS+Completed). |
| **Output** | `src/config.py` (or similar) reading env vars / relative paths from repo root. |
| **Files involved** | `src/config.py`, optional `.env.example` (no secrets). |
| **Dependencies** | T1.1 |
| **Validation criteria** | Importing config resolves raw data dir and table namespaces without absolute machine-specific paths hardcoded as the only option. |
| **Likely failure modes** | Hardcoded `/Users/...` paths; config scattered later across modules. |

### T1.3 — Sync workflow docs with skeleton
| | |
|---|---|
| **Objective** | Record final paths/layout in workflow docs. |
| **Input** | T1.1–T1.2 outputs. |
| **Output** | Updated `cursor-workflow/project-context.md` / `spec.md` status notes only if paths changed. |
| **Files involved** | `cursor-workflow/project-context.md`, `cursor-workflow/spec.md` |
| **Dependencies** | T1.1, T1.2 |
| **Validation criteria** | Docs cite real paths; no contradictory layout. |
| **Likely failure modes** | Doc drift; editing design docs unnecessarily. |

---

## Phase 2 — Sample data generation

### T2.1 — Clean base generators (no defects)
| | |
|---|---|
| **Objective** | Generate valid customers/orders/products at target volumes with fixed seed. |
| **Input** | Schemas from data-model; seed from config; volumes ~10k/100k/500. |
| **Output** | Generator functions writing temporary or in-memory frames; or CSVs without intentional defects. |
| **Files involved** | `src/generate_data.py` (or `src/generation/*`), `src/config.py` |
| **Dependencies** | T1.2 |
| **Validation criteria** | Row counts approximate targets; PK uniqueness holds; FKs valid; enums valid; deterministic under same seed. |
| **Likely failure modes** | Non-deterministic RNG; FK collisions; wrong date/decimal formats for CSV. |

### T2.2 — Inject customer defects
| | |
|---|---|
| **Objective** | Add 50 NULL emails and 10 duplicate `customer_id` rows. |
| **Input** | Clean customers from T2.1. |
| **Output** | Defect-injected customers dataset; documented exact counts. |
| **Files involved** | `src/generate_data.py`, optional `tests/test_data_generation.py` (stub OK) |
| **Dependencies** | T2.1 |
| **Validation criteria** | Exactly 50 null emails; exactly 10 extra duplicate-key rows (or documented equivalent); other columns still present. |
| **Likely failure modes** | Counting unique bad IDs vs rows wrong; nulling emails on duplicate rows double-counting “~700”. |

### T2.3 — Inject order defects
| | |
|---|---|
| **Objective** | Add null FKs, orphans, and duplicate `order_id` rows at specified counts. |
| **Input** | Clean orders + final customers/products IDs. |
| **Output** | Defect-injected orders; orphans guaranteed absent from parents. |
| **Files involved** | `src/generate_data.py` |
| **Dependencies** | T2.1, T2.2 (final customer IDs) |
| **Validation criteria** | 100 null `customer_id`; 200 null `product_id`; 50 orphan customers; 30 orphan products; 20 duplicate order rows; mostly disjoint where practical. |
| **Likely failure modes** | “Orphans” accidentally exist in parents; overlapping defects inflate unique bad-row math. |

### T2.4 — Persist CSVs to `data/raw`
| | |
|---|---|
| **Objective** | Write final `customers.csv`, `orders.csv`, `products.csv`. |
| **Input** | Defect-injected frames. |
| **Output** | Three CSVs under configured raw path; short generation summary (counts). |
| **Files involved** | `data/raw/*.csv`, `src/generate_data.py`, `scripts/generate_data.py` (CLI optional) |
| **Dependencies** | T2.2, T2.3 |
| **Validation criteria** | Files exist; headers match schema; re-run with same seed overwrites identically. |
| **Likely failure modes** | Excel-unfriendly date formats; quoting issues; accidental commit of huge diffs without gitignore strategy. |

---

## Phase 3 — Bronze ingestion

### T3.1 — Explicit Spark schemas
| | |
|---|---|
| **Objective** | Define StructTypes for customers, orders, products. |
| **Input** | data-model.md types. |
| **Output** | Schema module/constants used by ingest. |
| **Files involved** | `src/bronze/schemas.py` (or `src/schemas.py`) |
| **Dependencies** | T1.2 |
| **Validation criteria** | Schema field names/types match assignment; DECIMAL precision documented. |
| **Likely failure modes** | Inference-only leftovers; DATE as STRING. |

### T3.2 — Ingest one entity to Delta (customers)
| | |
|---|---|
| **Objective** | Read customers CSV with explicit schema; write `bronze.customers` overwrite; add lineage cols. |
| **Input** | `data/raw/customers.csv`; config paths. |
| **Output** | Delta table/path for bronze customers; row count logged. |
| **Files involved** | `src/bronze/ingest.py`, `src/utils/spark_session.py` |
| **Dependencies** | T2.4, T3.1 |
| **Validation criteria** | Row count = CSV rows; null emails preserved; duplicates preserved; no quality columns yet. |
| **Likely failure modes** | Silent drop via FAILFAST; path wrong; schema mismatch aborts. |

### T3.3 — Ingest orders and products
| | |
|---|---|
| **Objective** | Same Bronze pattern for orders and products. |
| **Input** | Remaining CSVs. |
| **Output** | `bronze.orders`, `bronze.products`. |
| **Files involved** | `src/bronze/ingest.py` |
| **Dependencies** | T3.2 |
| **Validation criteria** | Counts match CSVs; null/orphan FKs preserved; typed columns. |
| **Likely failure modes** | Decimal parse errors; date parse nulling without rescue policy. |

### T3.4 — Ingestion metadata log
| | |
|---|---|
| **Objective** | Append success/failure metadata per source per run. |
| **Input** | Ingest results + `run_id`. |
| **Output** | `bronze.ingestion_log` rows. |
| **Files involved** | `src/bronze/ingest.py`, `src/utils/logging_meta.py` |
| **Dependencies** | T3.2, T3.3 |
| **Validation criteria** | Log has row_count + ingestion_timestamp + run_id + status; failed missing file → FAILED entry / hard fail. |
| **Likely failure modes** | Overwriting log history unintentionally; missing timestamp timezone clarity. |

### T3.5 — Malformed-record policy hook
| | |
|---|---|
| **Objective** | Implement documented PERMISSIVE/`_rescued_data` (or equivalent) behavior. |
| **Input** | Design-notes §2.5; optional tiny bad CSV fixture. |
| **Output** | Ingest options + columns; short comment in design/debugging later. |
| **Files involved** | `src/bronze/ingest.py`, optional `data/sample/malformed_*.csv` |
| **Dependencies** | T3.2 |
| **Validation criteria** | Malformed fixture does not vanish without `_rescued_data`/`_corrupt_record` or explicit fail. |
| **Likely failure modes** | Mode drops rows; policy undocumented. |

---

## Phase 4 — Silver completeness validation

### T4.1 — Completeness check helpers
| | |
|---|---|
| **Objective** | Pure/Spark helpers: email, order customer_id, order product_id not null. |
| **Input** | Check IDs from design-notes. |
| **Output** | Functions returning pass boolean columns / flag arrays. |
| **Files involved** | `src/silver/quality_checks.py` |
| **Dependencies** | T1.2 |
| **Validation criteria** | Unit tests on small DataFrames: null → fail, present → pass. |
| **Likely failure modes** | Empty string treated as present incorrectly (document choice); payment_date wrongly required. |

### T4.2 — Apply completeness to Silver entity drafts
| | |
|---|---|
| **Objective** | Write Silver tables (or intermediate) with completeness flags; retain all rows. |
| **Input** | Bronze tables. |
| **Output** | Silver customers/orders with completeness fields populated. |
| **Files involved** | `src/silver/transform.py`, `src/silver/quality_checks.py` |
| **Dependencies** | T3.3, T4.1 |
| **Validation criteria** | Silver row count = Bronze; known null emails/FKs flagged; no deletes. |
| **Likely failure modes** | Filtering nulls by habit; joining that drops rows. |

---

## Phase 5 — Silver uniqueness validation

### T5.1 — Uniqueness check helpers
| | |
|---|---|
| **Objective** | Flag all rows in duplicate `customer_id` / `order_id` groups. |
| **Input** | Design assumption: all members of duplicate group fail. |
| **Output** | Helper using window `count` over PK. |
| **Files involved** | `src/silver/quality_checks.py` |
| **Dependencies** | T4.1 |
| **Validation criteria** | Fixture with 2 rows same ID → both fail uniqueness; unique ID passes. |
| **Likely failure modes** | Flagging only the second duplicate; null PK edge cases. |

### T5.2 — Wire uniqueness into Silver transform
| | |
|---|---|
| **Objective** | Merge uniqueness results into Silver customers/orders (and products if in scope). |
| **Input** | T4.2 Silver drafts. |
| **Output** | Updated Silver with `dq_uniqueness_pass` / flags. |
| **Files involved** | `src/silver/transform.py` |
| **Dependencies** | T4.2, T5.1 |
| **Validation criteria** | Generator’s 10 customer dup rows and 20 order dup rows fail uniqueness. |
| **Likely failure modes** | Window partition wrong; products skipped inconsistently vs design. |

---

## Phase 6 — Silver type validation

### T6.1 — Type / parse validation helpers
| | |
|---|---|
| **Objective** | Detect nulls-from-bad-parse, non-positive where typed wrong, corrupt markers. |
| **Input** | Bronze technical columns; type rules in design-notes. |
| **Output** | `dq_type_pass` helper. |
| **Files involved** | `src/silver/quality_checks.py` |
| **Dependencies** | T4.1 |
| **Validation criteria** | Fixture with `_corrupt_record` or impossible cast fails type check. |
| **Likely failure modes** | Over-failing all nulls as type errors; conflating completeness with type. |

### T6.2 — Wire type checks into Silver
| | |
|---|---|
| **Objective** | Attach type results on all Silver entities. |
| **Input** | Current Silver transforms. |
| **Output** | Updated Silver tables. |
| **Files involved** | `src/silver/transform.py` |
| **Dependencies** | T5.2, T6.1 |
| **Validation criteria** | Clean rows still pass type; corrupt fixture fails; row counts unchanged. |
| **Likely failure modes** | Dropping corrupt rows instead of flagging. |

---

## Phase 7 — Silver referential integrity

### T7.1 — RI helpers for orders
| | |
|---|---|
| **Objective** | Validate non-null FKs exist in parent ID sets; null FKs fail RI (or documented equivalent). |
| **Input** | Parent customer/product ID sets from Bronze/Silver. |
| **Output** | `RI_CUSTOMER` / `RI_PRODUCT` helpers. |
| **Files involved** | `src/silver/quality_checks.py` |
| **Dependencies** | T4.1 |
| **Validation criteria** | Orphan fixture fails; valid FK passes; null FK fails per design. |
| **Likely failure modes** | Anti-join wrong; using Gold filters; parent set includes only PASS parents prematurely. |

### T7.2 — Wire RI + business validation + overall result
| | |
|---|---|
| **Objective** | Complete Silver enrichment: RI, business rules, `quality_flags`, `quality_check_result`. |
| **Input** | Design-notes business checks; prior DQ columns. |
| **Output** | Final `silver.customers|orders|products` overwrite. |
| **Files involved** | `src/silver/transform.py`, `src/silver/quality_checks.py` |
| **Dependencies** | T6.2, T7.1 |
| **Validation criteria** | Overall PASS iff hard checks pass; cancelled/pending valid status; bad qty/total flagged; no row loss vs Bronze. |
| **Likely failure modes** | Soft payment warning forcing FAIL incorrectly; business rules deleting rows. |

---

## Phase 8 — Silver quality metrics

### T8.1 — Metrics aggregation
| | |
|---|---|
| **Objective** | Compute per-check and overall pass/fail counts and percentages. |
| **Input** | Final Silver tables; check ID list. |
| **Output** | `silver.quality_metrics` (append-by-run_id or overwrite per design). |
| **Files involved** | `src/silver/metrics.py`, `src/silver/transform.py` |
| **Dependencies** | T7.2 |
| **Validation criteria** | Metrics rows exist for COMP_*/UNIQ_*/RI_*/OVERALL; percentages in [0,100]; fail counts ≈ injected defects for those checks. |
| **Likely failure modes** | Wrong denominator; double-counting multi-flag rows in overall; empty metrics table. |

### T8.2 — Metrics smoke report
| | |
|---|---|
| **Objective** | Print or write a small human-readable DQ summary for the run. |
| **Input** | `quality_metrics`. |
| **Output** | Log output or `reports/dq_summary_<run_id>.txt` (optional). |
| **Files involved** | `scripts/run_silver.py` or metrics module |
| **Dependencies** | T8.1 |
| **Validation criteria** | Summary shows entity-level PASS/FAIL rates; runnable after Silver. |
| **Likely failure modes** | Logging secrets/paths only; fragile notebook-only output. |

---

## Phase 9 — Gold sales by product

### T9.1 — Qualifying orders view/helper
| | |
|---|---|
| **Objective** | Shared filter: Silver orders PASS + `Completed` (+ PASS parents as needed). |
| **Input** | Design-notes §4. |
| **Output** | Reusable function/DataFrame builder. |
| **Files involved** | `src/gold/common.py` or `src/gold/aggregates.py` |
| **Dependencies** | T7.2 |
| **Validation criteria** | Pending/cancelled/FAIL orders excluded; unit test on tiny frames. |
| **Likely failure modes** | Including Pending; filtering after aggregation incorrectly. |

### T9.2 — Build `gold.sales_by_product`
| | |
|---|---|
| **Objective** | Aggregate product mart with required columns. |
| **Input** | Qualifying orders ⋈ PASS products. |
| **Output** | `gold.sales_by_product` Delta overwrite. |
| **Files involved** | `src/gold/aggregates.py` |
| **Dependencies** | T9.1 |
| **Validation criteria** | Schema matches assignment; `avg_order_value = total_revenue/total_orders`; no FAIL products/orders. |
| **Likely failure modes** | Counting order lines wrong; joining duplicate products; null avg on zero. |

---

## Phase 10 — Gold revenue by customer

### T10.1 — Build `gold.revenue_by_customer`
| | |
|---|---|
| **Objective** | Customer revenue mart including `lifetime_value_actual`. |
| **Input** | Qualifying orders ⋈ PASS customers. |
| **Output** | `gold.revenue_by_customer`. |
| **Files involved** | `src/gold/aggregates.py` |
| **Dependencies** | T9.1 |
| **Validation criteria** | Columns complete; `lifetime_value_actual` equals summed qualifying `total_amount`; zero-order customers omitted per design. |
| **Likely failure modes** | Using source `lifetime_value` instead of computed; including FAIL customers. |

---

## Phase 11 — Gold customer segmentation

### T11.1 — Per-customer segment assignment
| | |
|---|---|
| **Objective** | Assign Inactive / High-Value / Repeat / One-Time with documented priority. |
| **Input** | PASS customers + qualifying revenue facts; top 20% rule. |
| **Output** | Customer-level segment DataFrame (intermediate OK). |
| **Files involved** | `src/gold/segmentation.py` or `aggregates.py` |
| **Dependencies** | T10.1 (or shared facts from T9.1) |
| **Validation criteria** | Mutually exclusive segments; Inactive have 0 qualifying orders; High-Value ⊆ revenue top band; fixture covers all four. |
| **Likely failure modes** | Overlapping labels; percentile calc off-by-one; empty active set. |

### T11.2 — Build `gold.customer_segmentation`
| | |
|---|---|
| **Objective** | Aggregate segment metrics table. |
| **Input** | T11.1 assignments. |
| **Output** | `gold.customer_segmentation` with four segment rows (or only present segments—document). |
| **Files involved** | `src/gold/aggregates.py` |
| **Dependencies** | T11.1 |
| **Validation criteria** | Required columns; `customer_count` sums to PASS customer count; revenue sums consistent with inputs. |
| **Likely failure modes** | Missing Inactive row; averaging incorrectly (macro vs micro). |

---

## Phase 12 — Dashboard SQL

### T12.1 — Top 10 products by revenue SQL
| | |
|---|---|
| **Objective** | SQL dataset ordered by revenue limit 10. |
| **Input** | `gold.sales_by_product`. |
| **Output** | `sql/dashboard_top10_products.sql` |
| **Files involved** | `sql/dashboard_top10_products.sql` |
| **Dependencies** | T9.2 |
| **Validation criteria** | Valid SQL against configured catalog/table names; returns ≤10 rows when run. |
| **Likely failure modes** | Wrong table name; missing ORDER BY. |

### T12.2 — Customer revenue distribution SQL
| | |
|---|---|
| **Objective** | SQL for distribution (raw grain or buckets). |
| **Input** | `gold.revenue_by_customer`. |
| **Output** | `sql/dashboard_customer_revenue.sql` |
| **Files involved** | `sql/dashboard_customer_revenue.sql` |
| **Dependencies** | T10.1 |
| **Validation criteria** | Query runnable; documents whether pre-bucketed. |
| **Likely failure modes** | Non-deterministic bucket edges undocumented. |

### T12.3 — Customer segmentation SQL
| | |
|---|---|
| **Objective** | SQL selecting segmentation mart for dashboard. |
| **Input** | `gold.customer_segmentation`. |
| **Output** | `sql/dashboard_customer_segmentation.sql` |
| **Files involved** | `sql/dashboard_customer_segmentation.sql` |
| **Dependencies** | T11.2 |
| **Validation criteria** | Returns segment_type + metrics columns. |
| **Likely failure modes** | Hardcoding segment filter that drops Inactive. |

---

## Phase 13 — Database / schema setup

### T13.1 — Namespace / path bootstrap
| | |
|---|---|
| **Objective** | Create bronze/silver/gold schemas or directories idempotently. |
| **Input** | Config catalog/path strategy. |
| **Output** | `src/setup_schemas.py` or SQL DDL; documented local vs Databricks. |
| **Files involved** | `src/setup_schemas.py`, optional `sql/ddl_schemas.sql`, `notebooks/00_setup.py` |
| **Dependencies** | T1.2 |
| **Validation criteria** | Re-run safe; tables land under expected namespaces. |
| **Likely failure modes** | UC vs HMS confusion; creating schemas only in notebooks and not locally. |

### T13.2 — Databricks notebook entrypoints (thin wrappers)
| | |
|---|---|
| **Objective** | Notebooks call into `src` modules for each layer. |
| **Input** | Implemented modules. |
| **Output** | `notebooks/01_bronze_ingest.py` … `03_gold_aggregates.py` (+ setup). |
| **Files involved** | `notebooks/*` |
| **Dependencies** | T3.4, T8.1, T11.2, T13.1 |
| **Validation criteria** | Notebooks contain minimal logic; import/run documented in README later. |
| **Likely failure modes** | Duplicating business logic in notebooks only. |

---

## Phase 14 — Tests

### T14.1 — Generator defect-count tests
| | |
|---|---|
| **Objective** | Assert intentional defect volumes and seed stability. |
| **Input** | Generator API / raw CSVs. |
| **Output** | `tests/test_data_generation.py` passing. |
| **Files involved** | `tests/test_data_generation.py` |
| **Dependencies** | T2.4 |
| **Validation criteria** | `pytest` passes for these tests; counts match targets. |
| **Likely failure modes** | Tests reading stale CSVs; non-seeded runs. |

### T14.2 — Quality-check unit tests
| | |
|---|---|
| **Objective** | Cover completeness, uniqueness, RI, type/business helpers. |
| **Input** | Tiny Spark/local fixtures. |
| **Output** | `tests/test_quality_checks.py` passing. |
| **Files involved** | `tests/test_quality_checks.py`, `tests/conftest.py` |
| **Dependencies** | T7.2 |
| **Validation criteria** | Each hard check has pass and fail cases; no reliance on full 100k data. |
| **Likely failure modes** | Slow full-pipeline tests only; shared mutable SparkSession issues. |

### T14.3 — Gold logic tests
| | |
|---|---|
| **Objective** | Validate aggregations and segmentation on fixtures. |
| **Input** | Hand-calculated expected frames. |
| **Output** | `tests/test_gold_logic.py` passing. |
| **Files involved** | `tests/test_gold_logic.py` |
| **Dependencies** | T11.2 |
| **Validation criteria** | avg/revenue/segment priority asserted; Completed filter covered. |
| **Likely failure modes** | Floating decimal compare without tolerance. |

---

## Phase 15 — End-to-end validation

### T15.1 — Local pipeline runner
| | |
|---|---|
| **Objective** | Single script: generate (optional) → bronze → silver → gold. |
| **Input** | All layer modules. |
| **Output** | `scripts/run_pipeline.py`; exit 0 on success. |
| **Files involved** | `scripts/run_pipeline.py` |
| **Dependencies** | T3.4, T8.1, T11.2 |
| **Validation criteria** | Fresh run creates/updates all tables; second run idempotent on mart grains. |
| **Likely failure modes** | Partial failure leaving inconsistent layers; relative path CWD bugs. |

### T15.2 — E2E acceptance checklist run
| | |
|---|---|
| **Objective** | Manually/automate verify AC-GEN through AC-GLD / AC-DSH against a full run. |
| **Input** | `requirements-analysis.md` §6; pipeline outputs. |
| **Output** | Checked list in `docs/e2e_checklist.md` or testing notes (fill in Phase 17 if preferred). |
| **Files involved** | checklist doc; metrics/Gold sample queries |
| **Dependencies** | T15.1, T12.3 |
| **Validation criteria** | Each AC marked pass/fail with evidence (counts, screenshots optional). |
| **Likely failure modes** | Claiming pass without executing; skipping DQ metric ACs. |

---

## Phase 16 — Debugging

### T16.1 — Debugging notes from real runs
| | |
|---|---|
| **Objective** | Capture actual issues found (Spark, paths, DQ surprises) and fixes. |
| **Input** | Failures from T14–T15. |
| **Output** | `debugging-notes.md` (or `docs/06_debugging_notes.md`). |
| **Files involved** | `debugging-notes.md` |
| **Dependencies** | At least one failed-then-fixed run (or “none encountered” with smoke evidence). |
| **Validation criteria** | Notes are concrete (symptom → cause → fix); not generic filler. |
| **Likely failure modes** | Invented debugging; missing commands/repro steps. |

### T16.2 — DQ sanity vs injected defects
| | |
|---|---|
| **Objective** | Reconcile `quality_metrics` fail counts with generator injection targets. |
| **Input** | Metrics + generation summary. |
| **Output** | Short reconciliation section in debugging or DQ strategy doc. |
| **Files involved** | `debugging-notes.md` and/or `data-quality-strategy.md` |
| **Dependencies** | T8.1, T2.4 |
| **Validation criteria** | Explain overlaps if unique bad rows ≠ sum of defect counts. |
| **Likely failure modes** | Ignoring multi-fail rows; wrong entity denominators. |

---

## Phase 17 — Documentation

### T17.1 — README
| | |
|---|---|
| **Objective** | Runbook: setup, generate, pipeline, tests, Databricks notes. |
| **Input** | Working scripts and config. |
| **Output** | `README.md` |
| **Files involved** | `README.md` |
| **Dependencies** | T15.1 |
| **Validation criteria** | Newcomer can follow steps; links to analysis/design/model/workflow. |
| **Likely failure modes** | Stale commands; missing Spark install notes. |

### T17.2 — Data quality strategy + testing docs
| | |
|---|---|
| **Objective** | Formalize DQ approach and test plan. |
| **Input** | Silver/Gold design; pytest layout. |
| **Output** | `data-quality-strategy.md`, `testing.md` |
| **Files involved** | those docs |
| **Dependencies** | T8.1, T14.3 |
| **Validation criteria** | Maps checks → flags → metrics → Gold exclusion; lists how to run tests. |
| **Likely failure modes** | Contradicting design-notes assumptions. |

### T17.3 — Reflection, AI usage, prompt history
| | |
|---|---|
| **Objective** | Assignment meta-docs: reflection, AI summary, complete prompt history to date. |
| **Input** | Chat history / workflow. |
| **Output** | `reflection.md`, `ai-usage-summary.md`, `docs/ai/prompt_history.md` (paths may vary). |
| **Files involved** | those docs |
| **Dependencies** | Ongoing; finalize after T18.1 |
| **Validation criteria** | Prompt history includes this project’s major prompts; no fabricated test claims. |
| **Likely failure modes** | Empty reflection; missing Cursor workflow mention. |

---

## Phase 18 — Final review

### T18.1 — Assignment requirements traceability review
| | |
|---|---|
| **Objective** | Line-by-line review of code/docs vs assignment + AC list before calling complete. |
| **Input** | All deliverables; `.cursor/rules/medallion-pipeline.mdc` completion rule. |
| **Output** | Traceability matrix (AC → evidence) in `cursor-workflow/final-review.md` or README appendix. |
| **Files involved** | review doc; possibly small fix PRs |
| **Dependencies** | T15.2, T17.1–T17.3 (as applicable) |
| **Validation criteria** | Every assignment requirement mapped; gaps fixed or explicitly waived with assumption note. |
| **Likely failure modes** | Rubber-stamp review; undocumented deviations. |

### T18.2 — Final consistency pass
| | |
|---|---|
| **Objective** | Ensure docs, config, SQL table names, and code assumptions match. |
| **Input** | Full repo. |
| **Output** | Consistency fixes only; updated prompt history. |
| **Files involved** | any drifted files |
| **Dependencies** | T18.1 |
| **Validation criteria** | No conflicting Gold filter statements; rule file still accurate; tests still pass if previously run. |
| **Likely failure modes** | Drive-by refactors; unrelated file edits. |

---

## Suggested Cursor interaction map

| Interaction focus | Tasks |
|-------------------|-------|
| Skeleton + config | T1.1 → T1.2 → T1.3 |
| Data gen | T2.1 → T2.2 → T2.3 → T2.4 |
| Bronze | T3.1 → T3.2 → T3.3 → T3.4 → T3.5 |
| Silver DQ (split) | T4.* → T5.* → T6.* → T7.* → T8.* |
| Gold (split) | T9.* → T10.* → T11.* |
| SQL + schemas | T12.* ∥ T13.* |
| Tests + E2E | T14.* → T15.* |
| Docs + review | T16.* → T17.* → T18.* |

**Parallelism note:** T12 can start after respective Gold tasks; T13.1 can run early after T1.2; T14.1 can start right after T2.4.

---

## Dependency overview (simplified)

```text
T1.1 → T1.2 → T2.1 → T2.2/T2.3 → T2.4
                ↘ T3.1 → T3.2 → T3.3 → T3.4/T3.5
                           ↓
              T4 → T5 → T6 → T7 → T8
                           ↓
                    T9 → T10 → T11 → T12
                           ↓
              T13 (setup early) → T15 → T16 → T17 → T18
              T14 alongside layers as each becomes ready
```
