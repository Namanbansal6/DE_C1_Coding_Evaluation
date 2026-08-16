# AI prompt history — Gold layer

Source of truth: Cursor agent transcript for this workspace (`645cd0f7-52f1-41bd-8c0a-465bc6cc4b48`), session dated **2026-08-16**.

Only interactions that actually occurred are listed. Accepted/changed/rejected reflect the human workflow (continuing to the next task, re-running commands, or requesting fixes).

---

# Prompt 1

## PROMPT SENT

```text
Implement the Gold layer.

Create:

src/gold/01_sales_by_product.sql
src/gold/02_revenue_by_customer.sql
src/gold/03_daily_weekly_trends.sql
src/gold/04_customer_segmentation.sql
src/gold/create_gold_tables.py

Required Gold outputs:

1. Sales by Product:

* product_id
* product_name
* category
* total_orders
* total_revenue
* avg_order_value

2. Revenue by Customer:

* customer_id
* customer_name
* customer_segment
* total_orders
* total_revenue
* avg_order_value
* lifetime_value_actual

3. Customer Segmentation:

* segment_type:

  * High-Value
  * Repeat
  * One-Time
  * Inactive
* customer_count
* avg_revenue
* total_revenue

Also implement daily/weekly trends because the required repository structure includes that artifact.

Before coding, define the exact business rules for:

* which orders contribute to revenue
* how cancelled orders are treated
* how pending orders are treated
* how average order value is calculated
* what constitutes High-Value
* what constitutes Repeat
* what constitutes One-Time
* what constitutes Inactive

Document these assumptions in `design-notes.md`.

Avoid double-counting caused by duplicate or invalid Silver records.

Use the validated/appropriate Silver data rather than raw Bronze data.

Make the SQL readable and maintainable.

After implementation:

* validate totals against independent calculations
* test edge cases
* verify no duplicate Gold keys
* verify aggregation math
* document the validation results.
```

## AI RESPONSE SUMMARY

Locked Gold rules in design-notes.md section 4.0; added SQL marts, create_gold_tables.py, validate_gold.py. Adapted from CREATE OR REPLACE CTAS to SELECT-only SQL + overwrite saveAsTable when local Spark rejected CTAS REPLACE.

## WHAT I ACCEPTED

Accepted PASS+Completed revenue, AOV definition, High-Value percent_rank >= 0.80, segmentation priority, trends artifact, independent validation.

## WHAT I CHANGED

Changed write path for local Spark; documented cross-mart totals when PASS orders reference FAIL parents; fixed SQL comment semicolon splitting.

## WHAT I REJECTED

Rejected Gold from Bronze/raw; rejected Pending/Cancelled in revenue; rejected inventing undeclared Gold columns.

## VALIDATION

create_gold_tables + validate_gold PASS; GOLD_NOTES snapshot (500/9933/4/912/132); gold unit/integration tests later PASS.

## FINAL DECISION

**Accepted (modified)** — rules kept; write strategy adapted.

---

# Prompt 2 (continuation after chat summary)

## PROMPT SENT

```text
Implement the Gold layer.

Create:

src/gold/01_sales_by_product.sql
src/gold/02_revenue_by_customer.sql
src/gold/03_daily_weekly_trends.sql
src/gold/04_customer_segmentation.sql
src/gold/create_gold_tables.py

Required Gold outputs:

1. Sales by Product:

* product_id
* product_name
* category
* total_orders
* total_revenue
* avg_order_value

2. Revenue by Customer:

* customer_id
* customer_name
* customer_segment
* total_orders
* total_revenue
* avg_order_value
* lifetime_value_actual

3. Customer Segmentation:

* segment_type:

  * High-Value
  * Repeat
  * One-Time
  * Inactive
* customer_count
* avg_revenue
* total_revenue

Also implement daily/weekly trends because the required repository structure includes that artifact.

Before coding, define the exact business rules for:

* which orders contribute to revenue
* how cancelled orders are treated
* how pending orders are treated
* how average order value is calculated
* what constitutes High-Value
* what constitutes Repeat
* what constitutes One-Time
* what constitutes Inactive

Document these assumptions in `design-notes.md`.

Avoid double-counting caused by duplicate or invalid Silver records.

Use the validated/appropriate Silver data rather than raw Bronze data.

Make the SQL readable and maintainable.

After implementation:

* validate totals against independent calculations
* test edge cases
* verify no duplicate Gold keys
* verify aggregation math
* document the validation results.
```

## AI RESPONSE SUMMARY

Same Gold prompt re-issued after conversation summary. Cursor finished remaining Gold SQL/Python, validation, and notes from the interrupted state.

## WHAT I ACCEPTED

Accepted completing interrupted Gold delivery without redesigning business rules.

## WHAT I CHANGED

Same adaptations as Prompt 1 (saveAsTable, independent recalculation validation).

## WHAT I REJECTED

No alternate Gold design adopted.

## VALIDATION

Gold create/validate PASS; gold tests PASS.

## FINAL DECISION

**Accepted (modified)** — delivery completed and validated.
