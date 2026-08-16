# AI prompt history — Dashboard

Source of truth: Cursor agent transcript for this workspace (`645cd0f7-52f1-41bd-8c0a-465bc6cc4b48`), session dated **2026-08-16**.

Only interactions that actually occurred are listed. Accepted/changed/rejected reflect the human workflow (continuing to the next task, re-running commands, or requesting fixes).

---

# Prompt 1

## PROMPT SENT

```text
Implement the dashboard SQL layer.

Create:

src/dashboard/dashboard_queries.sql
src/dashboard/DASHBOARD_GUIDE.md

Create at least these queries:

1. Top 10 products by revenue

   * suitable for bar chart

2. Customer revenue distribution

   * suitable for histogram/distribution visualization

3. Customer segmentation

   * suitable for pie/donut visualization

Add useful dashboard filters where appropriate.

For each query document:

* purpose
* source Gold table
* important fields
* recommended visualization
* expected business question answered

Ensure all SQL works with Databricks SQL.

Validate:

* column names
* aggregation logic
* ordering
* null handling
* duplicate results

Do not invent columns that don't exist in the Gold layer.
```

## AI RESPONSE SUMMARY

Created dashboard_queries.sql (Q1-Q4), DASHBOARD_GUIDE.md, and validate_dashboard.py with Databricks :param binding for local Spark.

## WHAT I ACCEPTED

Accepted Gold-only datasets, named parameters with All defaults, pre-bucketed histogram SQL, and requested doc fields.

## WHAT I CHANGED

Added optional Q2b/Q4; only derived aliases beyond Gold columns (revenue_bucket, pct_*).

## WHAT I REJECTED

Rejected inventing non-Gold columns or pointing SQL at Bronze/Silver.

## VALIDATION

validate_dashboard -> DASHBOARD VALIDATION: PASS.

## FINAL DECISION

**Accepted** after local dashboard validation PASS.
