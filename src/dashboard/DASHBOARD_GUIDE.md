# Dashboard SQL guide

Databricks SQL queries over **Gold only**. File: `src/dashboard/dashboard_queries.sql`.

Gold business rules (PASS Silver + Completed orders, etc.) are already applied in marts — dashboard SQL does not re-filter quality or order status.

## Setup (Databricks SQL)

1. Ensure Gold tables exist (`gold.sales_by_product`, `gold.revenue_by_customer`, `gold.customer_segmentation`, optionally trends).
2. Open `dashboard_queries.sql` in a Databricks SQL query editor (or paste each section as its own query/dataset).
3. Create query parameters / widgets matching the `:param` names below.
4. For Unity Catalog, replace `gold.` with `<catalog>.gold.` if needed.

### Parameter defaults

| Parameter | Type | Default | Used by |
|-----------|------|---------|---------|
| `category` | STRING | `All` | Q1 |
| `customer_segment` | STRING | `All` | Q2, Q2b |
| `min_total_orders` | INT | `1` | Q2, Q2b |
| `segment_type` | STRING | `All` | Q3 |
| `start_date` / `end_date` | DATE | data min/max | Q4 |

`All` means “no filter” for string dimensions.

---

## Q1 — Top 10 products by revenue

| Item | Detail |
|------|--------|
| **Purpose** | Surface the highest-revenue products for executive / merchandising views. |
| **Source Gold table** | `gold.sales_by_product` |
| **Important fields** | `product_id`, `product_name`, `category`, `total_orders`, `total_revenue`, `avg_order_value` |
| **Recommended visualization** | Horizontal **bar chart**: X = `total_revenue`, Y = `product_name` (ordered by revenue). Optional color by `category`. |
| **Business question** | *Which products generate the most revenue, and what are their order volumes and AOVs?* |
| **Filters** | `category` — restrict to one product category, or `All`. |
| **Ordering** | `total_revenue DESC`, tie-break `product_id ASC`. |
| **Null handling** | Drops rows with null `product_id`, `product_name`, or `total_revenue`. |
| **Duplicates** | Gold grain is one row per `product_id`; `LIMIT 10` returns at most 10 distinct products. |

---

## Q2 — Customer revenue distribution (pre-bucketed)

| Item | Detail |
|------|--------|
| **Purpose** | Show how customers are spread across revenue bands (histogram-friendly). |
| **Source Gold table** | `gold.revenue_by_customer` |
| **Important fields** | Derived: `revenue_bucket`; measures: `customer_count`, `bucket_total_revenue`, `bucket_avg_revenue`, `bucket_min_revenue`, `bucket_max_revenue`. Input fields used: `total_revenue`, `customer_segment`, `total_orders`. |
| **Recommended visualization** | **Histogram / column chart**: X = `revenue_bucket`, Y = `customer_count`. Optional secondary series: `bucket_total_revenue`. |
| **Business question** | *How is customer revenue distributed — are most customers low-value, or is revenue concentrated in high bands?* |
| **Filters** | `customer_segment` (`Premium` / `Standard` / `Basic` / `All`); `min_total_orders` (integer, default `1`). |
| **Ordering** | Lexicographic bucket labels (`00.` … `06.`) so bands sort left-to-right. |
| **Null handling** | Excludes null `customer_id` / `total_revenue`. Empty buckets are omitted (no zero-fill). |
| **Duplicates** | Aggregation is `GROUP BY revenue_bucket` — one row per band. |

### Q2b — Detail grain (optional)

Same source and filters as Q2, but returns one row per customer (`customer_id`, `total_revenue`, …) for BI tools that bin client-side. Gold PK `customer_id` guarantees no duplicate customers.

---

## Q3 — Customer segmentation

| Item | Detail |
|------|--------|
| **Purpose** | Show mix of behavioral segments (High-Value, Repeat, One-Time, Inactive). |
| **Source Gold table** | `gold.customer_segmentation` |
| **Important fields** | `segment_type`, `customer_count`, `avg_revenue`, `total_revenue`; derived `pct_of_customers`, `pct_of_revenue`. |
| **Recommended visualization** | **Pie or donut**: slice = `segment_type`, size = `customer_count`. Optional second chart or tooltip for `total_revenue` / `pct_of_revenue`. |
| **Business question** | *What share of customers (and revenue) sits in High-Value vs Repeat vs One-Time vs Inactive?* |
| **Filters** | `segment_type` — focus on one segment, or `All` for the full mix. |
| **Ordering** | Fixed business order: High-Value → Repeat → One-Time → Inactive. |
| **Null handling** | Excludes null `segment_type`. Window `NULLIF(..., 0)` avoids divide-by-zero for percentages. |
| **Duplicates** | Gold grain is one row per `segment_type` (max four rows when unfiltered). |

Segment definitions: `design-notes.md` §4.0 / §4.5.

---

## Q4 — Daily revenue trend (optional)

| Item | Detail |
|------|--------|
| **Purpose** | Time series of qualifying revenue for trend / seasonality views. |
| **Source Gold table** | `gold.sales_trends_daily` |
| **Important fields** | `order_date`, `total_orders`, `total_revenue`, `avg_order_value` |
| **Recommended visualization** | **Line chart**: X = `order_date`, Y = `total_revenue`. |
| **Business question** | *How has daily revenue changed over a selected period?* |
| **Filters** | `start_date`, `end_date` (`BETWEEN`). |
| **Ordering** | `order_date ASC`. |
| **Null handling** | Excludes null `order_date`. |
| **Duplicates** | One row per `order_date` in Gold. |

---

## Validation checklist

Run after Gold is built (`python -m src.dashboard.validate_dashboard` locally):

| Check | Expectation |
|-------|-------------|
| Column names | Only Gold columns + documented derived aliases (`revenue_bucket`, `pct_*`, `bucket_*`) |
| Aggregation | Q1 top-10 by revenue; Q2 counts customers per bucket; Q3 one row per segment |
| Ordering | Q1 revenue desc; Q2 bucket label asc; Q3 segment priority; Q4 date asc |
| Null handling | Key measures filtered `IS NOT NULL` where noted |
| Duplicates | Distinct `product_id` / `customer_id` / `segment_type` / `order_date` / `revenue_bucket` as applicable |
| Databricks SQL | Standard SQL + named parameters; no PySpark-only APIs |

## Local vs Databricks

| Environment | How to run |
|-------------|------------|
| Databricks SQL | Paste query sections; bind widgets to `:params` |
| Local PySpark | `python -m src.dashboard.validate_dashboard` substitutes defaults and executes against `gold.*` |

Do not point dashboard queries at Bronze or Silver for these charts.
