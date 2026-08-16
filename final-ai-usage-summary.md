# Final AI Usage Summary

This summary is based only on the actual Cursor-assisted work recorded in this repository (`ai-prompts/`, `debugging-notes.md`, validators, and pytest evidence). Cursor accelerated drafting and diagnosis; **humans owned sequencing, local execution, and acceptance**.

## How Cursor was used for requirements

- Initial prompt asked for an **implementation plan only** (not the full codebase).
- Follow-up produced `requirements-analysis.md`: problem statement, FRs/NFRs, assumptions vs assignment facts, edge cases, and AC-* criteria.
- Outcome: a checklist used throughout delivery (`requirements-analysis.md` §6; later `acceptance-review.md`).

## How Cursor was used for architecture

- Produced `design-notes.md` and `data-model.md` (Bronze/Silver/Gold/Dashboard contracts, DQ model, Gold rules, idempotency).
- Created `.cursor/rules/medallion-pipeline.mdc` and `cursor-workflow/*` (context, spec, task breakdown, how to use rules).
- Silver DQ was **designed in a dedicated prompt** before coding (flag model, metrics, null vs orphan, duplicate-group policy).

## How Cursor was used for coding

Layer-by-layer implementation prompts produced:

| Layer | Primary outputs |
|-------|-----------------|
| Generation | `generate_sample_data.py`, notes, seeded CSVs |
| Bronze | schemas, ingest modules, metadata, validate |
| Silver | five check modules, metrics, create/validate |
| Gold | SQL marts, create/validate, design-notes §4.0 lock-in |
| Dashboard | `dashboard_queries.sql`, guide, validate |
| Config | `src/config.py` env-based paths |

Humans re-ran generators/ingests locally when Spark env blocked the agent sandbox.

## How Cursor was used for testing

- Unit tests for Silver rules and Bronze edge cases.
- Intentional-defect integration tests against warehouse Silver.
- Gold fixture + independent recalculation tests.
- Pipeline missing-input and overwrite idempotency tests.
- `testing.md` documents how to run the suite.
- Recorded result after acceptance doc fixes: **`pytest tests/ -q` → 47 passed**.

## How Cursor was used for debugging

- Bronze: diagnosed `SPARK_HOME` / Java gateway failures from shared terminal output; fixed Spark-home alignment and ingestion_log append.
- Silver senior review (inspect-first): nested `array_union` plans, NULL enums, blank email, dup_rank ties, RI test isolation.
- Gold: CTAS REPLACE unsupported locally → SELECT + `saveAsTable`.
- Full senior review: product uniqueness gap, float money tolerance, doc/test weaknesses.
- Findings recorded in `debugging-notes.md` with fix + validation.

## Examples of suggestions accepted

- Flag-not-delete Silver model with per-check IDs and overall `quality_check_result`.
- Exact intentional defect volumes with generator post-validation.
- Gold revenue = PASS + Completed; High-Value top 20%; segmentation priority order.
- Central config without personal absolute paths.
- Prompt history under `ai-prompts/` from real transcript text.

## Examples of suggestions modified

- Gold write path changed from `CREATE OR REPLACE TABLE AS SELECT` to overwrite `saveAsTable` after local failure.
- Silver failure recording changed to boolean `__dq_*` flags after plan explosion.
- Product uniqueness added and Gold SQL given parent/order dedupe after review.
- `BIZ_TOTAL_AMOUNT` tolerance comparison switched to Decimal typed literals.
- Pipeline product idempotency fixture corrected to real `price`/`cost` columns.
- Design docs updated from draft name `quality_flags` to implementation `failed_checks`.

## Examples of suggestions rejected

- Building the **entire project in one shot** (first prompt forbade it).
- **Deleting** bad Silver rows to “clean” quality.
- Collapsing **null FK and orphan FK** into one indistinguishable check.
- Inventing dashboard/Gold columns not present on marts.
- Claiming **live Databricks workspace E2E** without recorded evidence.
- Fabricating prompt-history interactions that did not occur.
- Weakening intentional defect assertions to make tests green.

## How human validation was performed

- Ran or required: generator validation report; `validate_bronze` / `validate_silver` / `validate_gold` / `validate_dashboard`.
- Ran `pytest tests/` and recorded pass counts in debugging/acceptance notes.
- Compared Silver failure counts to intentional defect targets (e.g. COMP_EMAIL=50, orphans 50/30).
- Acceptance review inspected **contents**, not filenames only (`acceptance-review.md`).
- Continued to next phase only after prior layer evidence looked sound.

## Responsible AI considerations

- Synthetic data only (no real customer PII).
- Explicit assumptions labeled so AI “defaults” are not confused with assignment mandates.
- No silent drops; DQ failures remain observable.
- No fabricated test or prompt claims.
- Agent constrained by project rules (medallion boundaries, config discipline, “don’t claim tested unless run”).
- Humans remained accountable for accepting changes into the repository.

## Bottom line

Cursor substantially **sped up drafting and iterative debugging**. It did **not** independently deliver a correct pipeline without human direction, environment troubleshooting, design lock-in, and review-driven fixes. The repository’s value for the assignment is the combination of working code **and** an auditable AI-assisted engineering process.
