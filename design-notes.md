# Design Notes

## 1. End-to-end flow

```text
CSV sources (generated)
  customers.csv / orders.csv / products.csv
        │
        ▼
Bronze  — typed Delta land + ingestion metadata
  bronze.customers | bronze.orders | bronze.products
  bronze.ingestion_log
        │
        ▼
Silver  — validate, flag, retain all rows + quality metrics
  silver.customers | silver.orders | silver.products
  silver.quality_metrics
        │
        ▼
Gold    — business aggregates from trusted Silver subset
  gold.sales_by_product
  gold.revenue_by_customer
  gold.customer_segmentation
        │
        ▼
Dashboard — Databricks SQL queries / datasets over Gold
```

**Layer contracts**

| Layer | Purpose | Mutates business values? | Drops bad rows? |
|-------|---------|--------------------------|-----------------|
| Bronze | Faithful landing + types + lineage | No (except type coercion on read) | No |
| Silver | Quality assessment | No (adds quality columns only) | No |
| Gold | Analytics marts | Aggregates only | Yes — excludes non-trusted / non-qualifying rows from aggregates (**assumption**) |

---

## 2. Bronze

### 2.1 Raw preservation
- Land every CSV row into the corresponding Bronze table.
- Do not filter nulls, duplicates, orphans, or invalid business values in Bronze.
- Do not derive Gold metrics or apply Silver quality flags in Bronze.
- Source attribute values are preserved as ingested after schema application (nulls stay null; duplicate keys stay as separate rows).

### 2.2 Explicit schemas
- Read CSVs with an **explicit StructType** per entity (not schema-on-read inference alone).
- Target types follow the assignment: `INT`, `STRING`, `DATE`, `DECIMAL` as specified.
- **Assumption:** monetary fields use `DECIMAL(18,2)`; integer keys use `INT`.

### 2.3 Ingestion metadata
Maintain `bronze.ingestion_log` (or equivalent) with at least:
- `source_name` (e.g. `customers`)
- `source_path`
- `row_count`
- `ingestion_timestamp` (UTC)
- `run_id` (pipeline execution identifier)
- `status` (`SUCCESS` / `FAILED`)
- optional: `error_message` on failure

### 2.4 Table naming
**Assumption** (assignment does not mandate catalog names):

| Logical name | Physical (example) |
|--------------|--------------------|
| Bronze customers | `bronze.customers` |
| Bronze orders | `bronze.orders` |
| Bronze products | `bronze.products` |
| Ingestion log | `bronze.ingestion_log` |

On Databricks with Unity Catalog this may be `main.bronze.customers` (catalog configurable). Locally, equivalent path-based Delta tables under a configured warehouse root.

### 2.5 Malformed records
**Assumption** (assignment requires handling to be defined, not a specific mechanism):

1. Prefer `mode=PERMISSIVE` (or Databricks Autoloader/`_rescued_data` equivalent) so parse failures do not abort the whole file silently.
2. Add Bronze technical columns when needed:
   - `_corrupt_record` and/or `_rescued_data`
   - `ingest_ts`, `source_file`, `run_id`
3. Rows that cannot be coerced into the typed schema are still landed when possible; unparseable fields become null and are later failed by Silver type/business checks.
4. Empty source file: write zero-row table (or fail the step with explicit log entry); never fabricate rows.
5. Missing source file / unreadable path: **hard fail** the Bronze step; record `FAILED` in `ingestion_log`.

---

## 3. Silver

Silver reads Bronze, appends quality columns, and writes full-fidelity Silver tables. Row counts for entity tables equal Bronze (plus quality columns only).

### 3.1 Validation order
Apply checks in this order so later rules can short-circuit sensibly and metrics stay interpretable:

1. **Type validation** — values conform to expected types / coercions already applied
2. **Completeness** — required fields present
3. **Business validation** — enums, ranges, cross-field consistency
4. **Uniqueness** — primary key uniqueness within the entity
5. **Referential integrity** — FK existence in parent Silver/Bronze parents  
   (**Assumption:** RI evaluated against Bronze/Silver parent keys after parent uniqueness is known; orphan check uses the set of distinct parent `*_id` values present in the parent table.)

Null FKs fail completeness first; RI treats null FK as fail (or N/A fail) rather than “orphan.”

### 3.2 Completeness
| Check ID | Entity | Rule |
|----------|--------|------|
| `COMP_EMAIL` | customers | `email` IS NOT NULL |
| `COMP_CUSTOMER_ID` | orders | `customer_id` IS NOT NULL |
| `COMP_PRODUCT_ID` | orders | `product_id` IS NOT NULL |

**Assumption:** `payment_date` null is **not** a completeness failure.

### 3.3 Uniqueness
| Check ID | Entity | Rule |
|----------|--------|------|
| `UNIQ_CUSTOMER_ID` | customers | `customer_id` appears exactly once |
| `UNIQ_ORDER_ID` | orders | `order_id` appears exactly once |

**Assumption:** every row belonging to a duplicated key group is flagged FAIL for uniqueness (not only the “extra” copy).

### 3.4 Referential integrity
| Check ID | Entity | Rule |
|----------|--------|------|
| `RI_CUSTOMER` | orders | non-null `customer_id` exists in `customers.customer_id` |
| `RI_PRODUCT` | orders | non-null `product_id` exists in `products.product_id` |

Null FKs: fail completeness; RI check recorded as fail (or skipped-with-fail contribution to overall status)—documented in metrics as a distinct rule.

### 3.5 Type validation
| Check ID | Examples |
|----------|----------|
| `TYPE_DATES` | `signup_date`, `order_date`, `payment_date` parseable as dates when present |
| `TYPE_NUMERIC` | quantities, prices, amounts, IDs numeric as typed |
| `TYPE_STRING` | required string fields are strings when present |

Rows with `_corrupt_record` / rescued bad fields fail type checks.

### 3.6 Business validation
**Assumption** (assignment says “as appropriate”):

| Check ID | Rule |
|----------|------|
| `BIZ_SEGMENT` | `customer_segment` ∈ {Premium, Standard, Basic} |
| `BIZ_ORDER_STATUS` | `order_status` ∈ {Pending, Completed, Cancelled} |
| `BIZ_QTY` | `quantity` > 0 |
| `BIZ_PRICE` | `unit_price`, `price`, `cost`, `total_amount`, `lifetime_value` ≥ 0 when present |
| `BIZ_TOTAL` | `abs(total_amount - quantity * unit_price) ≤ 0.01` when all three present |
| `BIZ_PAYMENT` | if `order_status = 'Completed'` then `payment_date` should be non-null (**soft** warning flag; does not alone force overall FAIL—**assumption**) |

### 3.7 Quality flags
**Assumption** — column model:

| Column | Meaning |
|--------|---------|
| `dq_completeness_pass` | BOOLEAN |
| `dq_uniqueness_pass` | BOOLEAN |
| `dq_referential_pass` | BOOLEAN (orders; true for entities without RI rules) |
| `dq_type_pass` | BOOLEAN |
| `dq_business_pass` | BOOLEAN |
| `quality_flags` / `failed_checks` | ARRAY&lt;STRING&gt; of failed check IDs (implementation column: **`failed_checks`**) |
| `quality_check_result` | `PASS` \| `FAIL` |

**Overall rule:** `quality_check_result = PASS` iff all hard checks for that entity pass. Soft warnings (e.g. completed-without-payment), if introduced, would appear in failure detail fields but do not force FAIL unless configured as hard checks.

Entity-specific hard checks:
- **customers:** completeness (email), uniqueness (customer_id), type, business (segment, non-negative LTV)
- **orders:** completeness (customer_id, product_id), uniqueness (order_id), RI, type, business (status, qty, totals)
- **products:** type, business (non-negative price/cost/stock); uniqueness on `product_id` applied for consistency even though assignment defects focus on customers/orders (**assumption**)

### 3.8 Quality metrics
Write `silver.quality_metrics` at end of Silver:

| Column | Description |
|--------|-------------|
| `run_id` | Pipeline run |
| `entity` | customers / orders / products |
| `check_id` | e.g. `COMP_EMAIL` |
| `total_rows` | Denominator |
| `pass_count` | Rows passing check |
| `fail_count` | Rows failing check |
| `pass_pct` | `pass_count / total_rows * 100` |
| `fail_pct` | `fail_count / total_rows * 100` |
| `metric_timestamp` | UTC |

Also emit an **overall** row per entity for `quality_check_result` PASS/FAIL rates.

---

## 4. Gold

### 4.0 Confirmed business rules (implementation contract)

These rules govern all Gold marts. They supersede informal wording elsewhere if conflict arises.

| Rule | Definition |
|------|------------|
| **Trusted Silver rows** | `quality_check_result = 'PASS'` only. FAIL rows (nulls, orphans, duplicates, type/business failures) are **excluded** to prevent double-counting and bad joins. |
| **Qualifying order (revenue)** | Trusted Silver order **and** `order_status = 'Completed'`. |
| **Cancelled orders** | Valid in Silver; **excluded** from all Gold revenue, order counts, AOV, LTV, trends, and segmentation activity. |
| **Pending orders** | Valid in Silver; **excluded** from the same Gold metrics as cancelled. |
| **Average order value (AOV)** | `total_revenue / total_orders` where `total_orders = COUNT(DISTINCT order_id)` of qualifying orders and `total_revenue = SUM(total_amount)` of those orders. |
| **High-Value** | Among PASS customers with ≥1 qualifying order, those with `PERCENT_RANK()` of `total_revenue` **≥ 0.80** (top 20% by revenue). Ties at the cutoff are included. |
| **Repeat** | ≥2 qualifying orders **and** not High-Value. |
| **One-Time** | Exactly 1 qualifying order **and** not High-Value. |
| **Inactive** | PASS customer with **0** qualifying orders (may still have Pending/Cancelled/FAIL orders in Silver). |
| **Segmentation exclusivity** | Evaluated in priority: Inactive → High-Value → Repeat → One-Time (each customer in exactly one segment). |
| **`lifetime_value_actual`** | Sum of `total_amount` on qualifying orders for that customer (= `total_revenue` on `revenue_by_customer`). Distinct from source `lifetime_value`. |
| **Parents for joins** | Only PASS products / PASS customers. |
| **Cross-mart totals** | Trends = all qualifying orders. Product mart = qualifying ⋈ PASS products. Customer / segmentation revenue = qualifying ⋈ PASS customers. These can differ slightly if a PASS order references a FAIL parent (rare after RI, but possible when the parent fails non-RI checks). |

### 4.1 Whether invalid records participate
**Assumption (explicit):** Gold uses only rows with `quality_check_result = 'PASS'`.
- Failed Silver rows remain in Silver for audit and DQ reporting.
- For joins: use PASS customers and PASS products; orders must be PASS.

**Duplicate-key edge:** uniqueness failures are FAIL, so duplicate PK rows do not enter Gold. This avoids double-counting revenue.

### 4.2 Order status treatment
**Assumption:**

| Status | In Silver | In Gold revenue metrics |
|--------|-----------|-------------------------|
| Completed | retained; validated | **Included** |
| Pending | retained; validated | **Excluded** |
| Cancelled | retained; validated | **Excluded** |

“Qualifying order” hereafter means: Silver order with `quality_check_result = PASS` AND `order_status = 'Completed'`.

### 4.3 Sales by Product (`gold.sales_by_product`)

**Grain:** one row per `product_id`.

**Inputs:** qualifying orders ⋈ PASS products (on `product_id`).

| Column | Calculation |
|--------|-------------|
| `product_id` | from products |
| `product_name` | from products |
| `category` | from products |
| `total_orders` | `COUNT(DISTINCT order_id)` of qualifying orders for the product |
| `total_revenue` | `SUM(total_amount)` of qualifying orders |
| `avg_order_value` | `total_revenue / total_orders` (null-safe; 0 orders → product may be omitted or show zeros—**assumption: include only products with ≥1 qualifying order**) |

### 4.4 Revenue by Customer (`gold.revenue_by_customer`)

**Grain:** one row per `customer_id`.

**Inputs:** qualifying orders ⋈ PASS customers.

| Column | Calculation |
|--------|-------------|
| `customer_id` | from customers |
| `customer_name` | from customers |
| `customer_segment` | source segment (Premium/Standard/Basic) |
| `total_orders` | `COUNT(DISTINCT order_id)` qualifying |
| `total_revenue` | `SUM(total_amount)` qualifying |
| `avg_order_value` | `total_revenue / total_orders` |
| `lifetime_value_actual` | same as `total_revenue` for qualifying orders (**assumption**; distinct from source `lifetime_value`) |

**Assumption:** customers with zero qualifying orders are **omitted** from this table (they appear under Inactive in segmentation).

### 4.5 Customer Segmentation (`gold.customer_segmentation`)

**Grain:** one row per `segment_type`.

**Assumption — per-customer classification (mutually exclusive, evaluated in order):**

1. Build customer revenue facts from qualifying orders (same rules as §4.4), left-joined to all PASS customers so zero-order customers appear with revenue 0 / order count 0.
2. Assign:
   - **Inactive:** `total_orders = 0`
   - **High-Value:** `total_orders ≥ 1` AND customer revenue in the **top 20%** of customers who have `total_orders ≥ 1` (percentile rank ≥ 0.80)
   - **Repeat:** `total_orders ≥ 2` AND not High-Value
   - **One-Time:** `total_orders = 1` AND not High-Value

3. Aggregate:

| Column | Calculation |
|--------|-------------|
| `segment_type` | High-Value / Repeat / One-Time / Inactive |
| `customer_count` | `COUNT(*)` customers in segment |
| `avg_revenue` | `AVG(total_revenue)` in segment |
| `total_revenue` | `SUM(total_revenue)` in segment |

Ties at the High-Value cutoff: include all customers at/above the threshold percentile (**assumption**).

### 4.6 Daily / weekly trends (`gold.sales_trends_daily` / `gold.sales_trends_weekly`)

Repository requires a trends artifact. Same qualifying-order filter as §4.0.

| Mart | Grain | Metrics |
|------|-------|---------|
| Daily | `order_date` | `total_orders` (distinct), `total_revenue`, `avg_order_value` |
| Weekly | `week_start` = date_trunc('week', order_date) (**Monday week start** in Spark/Databricks) | same metrics |

Only dates/weeks with ≥1 qualifying order are emitted.

---

## 5. Dashboard

### 5.1 SQL datasets
Provide SQL (files and/or Databricks SQL queries) over Gold:

| Dataset | Source table | Purpose |
|---------|--------------|---------|
| `ds_top10_products` (Q1) | `gold.sales_by_product` | Top 10 by `total_revenue` |
| `ds_customer_revenue` (Q2 / Q2b) | `gold.revenue_by_customer` | Revenue distribution / histogram-friendly grain |
| `ds_customer_segmentation` (Q3) | `gold.customer_segmentation` | Segment mix |
| `ds_daily_trends` (Q4, optional) | `gold.sales_trends_daily` | Daily revenue line chart |

Implementation: `src/dashboard/dashboard_queries.sql` + `src/dashboard/DASHBOARD_GUIDE.md`.

### 5.2 Visualization mapping
**Assumption** (assignment asks for SQL, not a specific chart library):

| Dataset | Suggested viz |
|---------|----------------|
| Top 10 products | Horizontal bar: product_name vs total_revenue |
| Customer revenue distribution | Histogram or bar buckets of `total_revenue` (SQL may pre-bucket) |
| Customer segmentation | Pie or stacked bar: segment_type vs customer_count and/or total_revenue |

### 5.3 Filters
**Assumption — optional dashboard parameters:**
- Date is not required on Gold marts (marts are current full-load snapshots).
- Optional filter: `customer_segment` (Premium/Standard/Basic) on revenue dataset.
- Optional filter: `category` on product dataset.
- Segmentation dataset typically unfiltered (four fixed segment types).

---

## 6. Rerun / idempotency strategy

**Assumption:** batch **full refresh** per layer (appropriate for ~100k orders).

| Step | Write mode | Idempotent behavior |
|------|------------|---------------------|
| Bronze entity tables | `overwrite` schema-safe replace | Same CSV → same row set |
| `ingestion_log` | `append` | New row per run; history retained |
| Silver entity tables | `overwrite` | Rebuild from current Bronze |
| `quality_metrics` | `overwrite` **or** append-by-`run_id` | Prefer append-by-`run_id` for history; latest run used by default |
| Gold tables | `overwrite` | Rebuild from current Silver |

Reruns must not accumulate duplicate business rows inside entity/mart tables. `run_id` ties logs and metrics to a single execution.

---

## 7. Error handling and observability

### 7.1 Error handling
| Class | Examples | Behavior |
|-------|----------|----------|
| Hard failure | Missing CSV, warehouse path unwritable, Spark job crash | Stop step; non-zero exit; `ingestion_log.status=FAILED` |
| Soft data defect | Null email, orphan FK, bad total | Land in Bronze; FAIL flags in Silver; excluded from Gold |
| Parse defect | Malformed CSV field | Rescued/null + type FAIL in Silver; do not silent-drop without trace |

### 7.2 Observability
- **Ingestion:** row counts + timestamps + `run_id` in `bronze.ingestion_log`
- **Quality:** pass/fail counts and percentages in `silver.quality_metrics`
- **Lineage columns on tables:** `ingest_ts` / `run_id` on Bronze; quality columns on Silver
- **Operational expectation:** after each run, compare metrics to known injected defect volumes (~700 problematic rows) as a sanity check

### 7.3 Debugging posture
When Gold looks wrong, inspect in order: Gold filters → Silver `quality_check_result` distribution → specific `failed_checks` → Bronze row counts vs CSV → generator seed/defect injection.

---

## 8. Assumptions index

Items below are **design choices**, not assignment mandates:
1. Catalog/schema naming (`bronze.*` / `silver.*` / `gold.*`)
2. `DECIMAL(18,2)` for money; full overwrite refresh
3. PERMISSIVE/`_rescued_data`-style malformed handling
4. Multi-flag + overall `quality_check_result` model; soft payment-date warning
5. Product `product_id` uniqueness enforced in Silver
6. Gold = PASS + Completed only for revenue
7. Segmentation rules and top-20% High-Value definition + priority order
8. `lifetime_value_actual` = sum of qualifying order `total_amount`
9. Dashboard viz types and optional filters
10. `quality_metrics` history via `run_id`
