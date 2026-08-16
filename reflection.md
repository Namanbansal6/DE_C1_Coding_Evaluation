# Reflection

## What I Built

An e-commerce **Medallion** analytics pipeline:

```text
Synthetic CSV → Bronze → Silver → Gold → Databricks SQL dashboard queries
```

Delivered artifacts include:

- Deterministic sample generator with **exact** intentional DQ defects (`src/data_generation/`)
- Bronze ingest with explicit schemas and ingestion metadata (`src/bronze/`)
- Silver quality framework (completeness, uniqueness, RI, type, business) plus metrics (`src/silver/`)
- Gold marts: sales by product, revenue by customer, segmentation, daily/weekly trends (`src/gold/`)
- Dashboard SQL + guide (`src/dashboard/`)
- pytest suite and layer validators (`tests/`, `validate_*.py`)
- Design/ops docs: requirements, design, data model, DQ strategy, README, tool-workflow, prompt history, debugging notes, acceptance review

Local validation used PySpark 3.5.x with a parquet warehouse; code is structured for Databricks Runtime (reuse cluster Spark; Delta when available).

## How I Used AI Across the Lifecycle

Cursor was used as a **pair-programming agent**, not as an unsupervised builder:

1. **Requirements / plan** — analyze assignment; produce structured plan (no full codebase dump yet).
2. **Design docs** — `requirements-analysis.md`, `design-notes.md`, `data-model.md`.
3. **Cursor rules / workflow** — `.cursor/rules/medallion-pipeline.mdc`, `cursor-workflow/*`, task breakdown.
4. **Implement by layer** — generation → Bronze → Silver → Gold → dashboard → tests → README.
5. **Review / debug** — senior Silver review; full-repo senior review; acceptance review for missing docs.
6. **Audit trail** — `ai-prompts/` records real prompts and outcomes.

Humans sequenced work, ran many local Spark commands, shared terminal failures, and decided accept/modify/reject.

## What AI Helped With Most

- Turning assignment text into **testable acceptance criteria** and explicit assumptions.
- Scaffolding consistent **module layouts**, schemas, and config.
- Drafting the **Silver check split** and Gold SQL CTEs aligned to documented rules.
- Writing **validators and pytest** that assert defect counts and aggregation math.
- Diagnosing concrete failures (`SPARK_HOME` mismatch, unsupported CTAS REPLACE, stale parquet after overwrite, join fan-out risk, float money tolerance).

## What AI Got Wrong

Examples that actually occurred (not hypothetical):

- Initial Gold SQL used `CREATE OR REPLACE TABLE AS SELECT`, which **failed on local Hive parquet** — had to switch to SELECT + overwrite `saveAsTable`.
- Early Silver uniqueness / flagging approach led to **Catalyst plan blow-ups** (nested `array_union`); fixed with boolean `__dq_*` flags.
- NULL enums could **slip past** `~col.isin(...)` until explicitly handled.
- Product uniqueness was **omitted** even though design called for it — left a join fan-out risk until the senior review.
- A pipeline idempotency test used **wrong product CSV headers** and could still pass on row count alone.
- Session-cached Silver DataFrames broke after overwrite (`SparkFileNotFoundException`).
- Design docs briefly referred to `quality_flags` while code emitted `failed_checks`.

AI also could not replace **local environment setup** (JDK / `SPARK_HOME`); that required human terminal runs.

## How I Validated AI Output

- Generator self-check after write (exact defect counts).
- Layer validators: `validate_bronze`, `validate_silver`, `validate_gold`, `validate_dashboard`.
- `pytest tests/` (final green run recorded: **47 passed**).
- Independent Gold recalculation in `validate_gold` / gold correctness tests.
- Content review against AC-* in `requirements-analysis.md` and `acceptance-review.md`.
- Rule: do not claim “tested” unless the command was actually executed (`debugging-notes.md`, README limitations).

## Important Design Decisions

| Decision | Rationale |
|----------|-----------|
| Flag bad rows in Silver; never delete | Assignment requirement; auditability |
| Gold = Silver `PASS` + `Completed` orders | Explicit trusted subset for revenue |
| High-Value = top 20% by revenue among active (`percent_rank ≥ 0.80`) | Documented assumption |
| Segmentation priority: Inactive → High-Value → Repeat → One-Time | Mutually exclusive segments |
| `lifetime_value_actual` = sum of qualifying order amounts | Distinct from source `lifetime_value` |
| Exact defect counts over vague “~700 rows” | Measurable Silver acceptance |
| Central `src/config.py` + env paths | No personal hardcoded paths |
| Local parquet; Delta on Databricks Runtime | Practical local PySpark classpath |

## Debugging Experience

Debugging was iterative and evidence-driven:

1. Bronze would not start until `SPARK_HOME` / JDK issues were resolved from terminal output.
2. Silver review fixed null-enum logic, blank emails, dup_rank determinism, metrics caching, and RI unit tests that had overwritten Bronze.
3. Gold adapted write strategy after CTAS REPLACE failure; documented cross-mart totals when PASS orders reference FAIL parents.
4. Senior full-repo review added `UNIQ_PRODUCT_ID`, Gold parent/order dedupe, Decimal tolerance, doc/test hardening.
5. Acceptance review found **missing workflow docs** (tool-workflow, reflection, AI summary, testing guide) and closed them without changing green pipeline logic.

## What I Would Improve Next

- Run and record a **real Databricks workspace** E2E (Volumes + Unity Catalog + SQL dashboard).
- Optional **incremental** loads instead of full overwrite only.
- Stronger separation of missing vs unparseable dates in type checks.
- Publish a small Databricks dashboard definition, not only SQL datasets.
- Keep `cursor-workflow/spec.md` phase statuses updated continuously (they lagged mid-project).

## Reusable Workflow

Codified in `tool-workflow.md`:

```text
Orient → Scope one task → Prompt Cursor → Review vs AC → Validate → Test → Document → Next
```

Supporting pieces: Cursor project rules, task breakdown, prompt history, debugging notes, and validators as gates. The same loop applies to a new domain if requirements/design are rewritten first.
