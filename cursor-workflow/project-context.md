# Project Context

## What this repository is

AI-assisted Data Engineering capability exercise: a **Databricks Medallion** pipeline for an e-commerce sales use case.

```text
Raw CSV → Bronze → Silver → Gold → Databricks SQL Dashboard
```

**Sources:** `customers.csv`, `orders.csv`, `products.csv` (synthetically generated with intentional data-quality defects).

**Stack:** Python, PySpark, SQL, Databricks, Delta Lake (where appropriate), pytest (or equivalent).

## Current documentation (authoritative so far)

| Document | Role |
|----------|------|
| `requirements-analysis.md` | Problem, FRs/NFRs, assumptions, edge cases, acceptance criteria |
| `design-notes.md` | Layer design, DQ model, Gold rules, idempotency, observability |
| `data-model.md` | Source/Bronze/Silver/Gold schemas, keys, derived columns |
| `.cursor/rules/medallion-pipeline.mdc` | Persistent Cursor agent constraints for this project |
| `cursor-workflow/` | How Cursor is used on this assignment |

## Architecture summary

- **Bronze:** typed land of CSVs; raw preservation; ingestion metadata; no DQ deletes.
- **Silver:** completeness, uniqueness, referential integrity, type/business checks; flag not drop; quality metrics.
- **Gold:** sales by product, revenue by customer, customer segmentation from trusted (PASS + Completed) data—see design assumptions.
- **Dashboard:** SQL for top products, customer revenue distribution, segmentation.

## Working assumptions (not assignment text)

Documented in `requirements-analysis.md` §4 and `design-notes.md` §8. Key ones:
- Gold excludes quality FAIL rows and non-Completed orders for revenue.
- Segmentation: Inactive → High-Value (top 20%) → Repeat → One-Time.
- Configuration centralized; paths not hardcoded to one machine.

## Implementation status

As of creation of this file: **design and Cursor workflow only**. Pipeline code is not yet implemented.

## How agents should use this context

1. Read requirements and design docs before coding.
2. Follow `.cursor/rules/medallion-pipeline.mdc` on every change.
3. Surface ambiguities instead of inventing conflicting behavior.
4. Update docs when decisions change.
5. Treat assignment acceptance criteria as the completion checklist.
