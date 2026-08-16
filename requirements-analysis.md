# Requirement Analysis

## 1. Problem Statement

An e-commerce organization needs a reliable analytics foundation for sales reporting. Source data arrives as CSV extracts for customers, orders, and products. The extracts contain known data-quality defects (nulls, duplicate keys, and broken referential links). The engineering task is to land that data unchanged in a Bronze layer, validate and flag defective records in Silver without deleting them, publish business aggregations in Gold, and expose SQL suitable for a Databricks SQL dashboard—using Python, PySpark, SQL, Databricks, and Delta Lake where appropriate, with automated tests and supporting documentation.

## 2. Functional Requirements

### 2.1 Sample data generation
- Generate `customers.csv` (~10,000 rows), `orders.csv` (~100,000 rows), and `products.csv` (~500 rows) matching the required schemas and allowed enum values.
- Embed intentional defects at the specified approximate volumes (~700 problematic rows total):
  - customers: 50 NULL `email`; 10 duplicate `customer_id` rows
  - orders: 100 NULL `customer_id`; 200 NULL `product_id`; 50 orphan `customer_id`; 30 orphan `product_id`; 20 duplicate `order_id` rows
- Output must be consumable by Bronze ingestion as raw CSV.

### 2.2 Bronze ingestion
- Ingest the three CSVs into Bronze tables with appropriate schemas and data types.
- Preserve raw business content (no business cleansing or row removal).
- Persist ingestion metadata including at least row counts and ingestion timestamp.

### 2.3 Silver validation
- Apply quality checks and attach quality-status information (e.g. `quality_check_result` or equivalent); do not delete failing rows.
- Required checks:
  - Completeness: `email`, `customer_id`, `product_id`
  - Uniqueness: `customer_id`, `order_id`
  - Referential integrity: `customer_id` → customers; `product_id` → products
  - Type/business validation as appropriate for the schemas

### 2.4 Data-quality reporting
- Produce quality metrics showing pass/fail percentages for the defined checks.
- Metrics must be derivable from Silver outcomes (tables, views, or equivalent artifacts).

### 2.5 Gold aggregations
- **Sales by Product:** `product_id`, `product_name`, `category`, `total_orders`, `total_revenue`, `avg_order_value`
- **Revenue by Customer:** `customer_id`, `customer_name`, `customer_segment`, `total_orders`, `total_revenue`, `avg_order_value`, `lifetime_value_actual`
- **Customer Segmentation:** `segment_type` in {High-Value, Repeat, One-Time, Inactive}; `customer_count`, `avg_revenue`, `total_revenue`

### 2.6 Dashboard queries
- Provide Databricks SQL (or equivalent) for at least:
  - Top 10 products by revenue
  - Customer revenue distribution
  - Customer segmentation

### 2.7 Testing
- Cover critical behavior with pytest or an equivalent lightweight approach (generation defect counts, quality rules, aggregation logic, and/or pipeline smoke checks).

### 2.8 Error handling
- Fail clearly on unrecoverable ingest/transform errors (missing required sources, unreadable paths, Spark write failures).
- For recoverable data defects inside records: flag in Silver rather than silently dropping rows.
- Document how malformed or unparsable values are handled when they appear.

## 3. Non-Functional Requirements

| Area | Expectation |
|------|-------------|
| Maintainability | Layered modules (generate → bronze → silver → gold → sql); configuration centralized; minimal coupling between layers |
| Readability | Clear naming aligned to medallion tables; documented schemas and quality rules |
| Reproducibility | Fixed seed for synthetic data; documented run order and environment assumptions |
| Data quality | Defects flagged, measurable, and auditable in Silver; Gold built from an explicitly defined trusted subset |
| Observability | Ingestion metadata (counts, timestamps); quality pass/fail metrics per check |
| Scalability | Spark/Delta-oriented design suitable for the stated volumes and larger batch reruns |
| Testability | Pure check/aggregate logic testable with fixtures; pipeline steps invocable independently |
| Idempotency | Reruns produce consistent Bronze/Silver/Gold outputs for the same inputs (overwrite or deterministic merge by design) |

## 4. Assumptions

**Assignment requirements (not assumptions):** source schemas and volumes; intentional defect counts; Bronze/Silver/Gold responsibilities; flagging instead of deleting bad rows; quality pass/fail metrics; three Gold tables; minimum dashboard SQL topics; Python/PySpark/SQL/Databricks/Delta; testing; documentation deliverables listed by the assignment.

**Assumptions we are making (to be confirmed if the evaluator specifies otherwise):**

1. **Gold trusted subset:** Gold aggregations use Silver rows that pass required quality checks; failed rows remain in Silver for audit only.
2. **Revenue order filter:** Revenue-style metrics use `order_status = 'Completed'` unless a query explicitly requests otherwise.
3. **Segmentation definitions (mutually exclusive, priority order):**
   - Inactive: customer has no qualifying completed orders
   - High-Value: among customers with qualifying orders, those in the top revenue band (e.g. top 20% by revenue)
   - Repeat: qualifying completed order count ≥ 2 and not High-Value
   - One-Time: exactly one qualifying completed order and not High-Value
4. **`lifetime_value_actual`:** computed as sum of qualifying completed order revenue for the customer (distinct from source `lifetime_value`).
5. **Quality model:** per-check flags plus an overall `quality_check_result` of PASS/FAIL (FAIL if any hard rule fails).
6. **Duplicate generation:** intentional duplicates are extra rows sharing an existing primary key (not in-place overwrites only).
7. **`payment_date` NULL:** allowed by schema; not a hard completeness failure.
8. **Runtime:** implementable locally with PySpark/Delta for development and tests; Databricks notebooks/SQL as deployment artifacts for the dashboard.
9. **Catalog naming:** logical namespaces `bronze` / `silver` / `gold` (Unity Catalog or equivalent path-based Delta tables).
10. **Pipeline refresh:** full reload/overwrite per layer is acceptable at this data volume.

## 5. Edge Cases

| Edge case | Expected handling |
|-----------|-------------------|
| Null foreign keys (`customer_id` / `product_id`) | Fail completeness (and related RI checks as applicable); flag; retain row |
| Orphan foreign keys | Fail referential integrity; flag; retain row |
| Duplicate primary keys | Fail uniqueness; flag all rows in the duplicate key group (or document equivalent); retain rows |
| Empty files | Ingest fails or yields zero-row table with explicit metadata/error; do not invent data |
| Malformed records | Capture via parse/`_rescued_data`-style handling or typed read failure policy; document; do not silently drop without record |
| Invalid numeric values | Fail type/business validation; flag; retain where row can still be stored |
| Invalid dates | Fail type/business validation; flag; retain where possible |
| Cancelled orders | Valid status; excluded from revenue Gold metrics under assumption §4.2 |
| Pending orders | Valid status; excluded from revenue Gold metrics under assumption §4.2; `payment_date` may be null |
| Zero/negative quantity | Fail business validation; flag; retain |
| Inconsistent `total_amount` vs `quantity * unit_price` | Fail business validation (tolerance documented); flag; retain |
| Missing `payment_date` | Allowed; not a hard FAIL solely for null payment date |
| Rerunning the pipeline | Idempotent overwrite/rebuild; metadata and metrics reflect the new run; no duplicate accumulation from reruns |

## 6. Clarifications Needed

Resolved during implementation (documented as assumptions in §4 / design-notes):

- Exact vs approximate “~700” defect total → use exact per-type counts; document instance sum.
- Whether Gold may include Pending/Cancelled → **no** for revenue; Completed only.
- Whether failing Silver rows may appear in Gold → **no**; PASS only.
- Whether duplicate keys should be hard-deleted in Silver → **no**; flag and retain.

Open for evaluator / environment:

- Preferred Databricks workspace edition and catalog naming for submission demo.
- Whether Delta format is required for local grading or parquet is acceptable.

## 7. Acceptance Criteria

1. **AC-GEN-01:** Generated CSVs conform to the required column sets and enum domains for segment and order status.
2. **AC-GEN-02:** Generated volumes are approximately 10k customers, 100k orders, 500 products.
3. **AC-GEN-03:** Intentional defect counts match the assignment targets (50 null emails; 10 duplicate customer rows; 100 null order `customer_id`; 200 null order `product_id`; 50 orphan customers; 30 orphan products; 20 duplicate order rows), totaling on the order of ~700 problematic rows; exact counts are documented if overlap is used.
4. **AC-BRZ-01:** Bronze tables exist for customers, orders, and products with typed schemas aligned to the source definitions.
5. **AC-BRZ-02:** Bronze row counts match the ingested CSV row counts for a successful run.
6. **AC-BRZ-03:** Ingestion metadata records row counts and an ingestion timestamp per source/load.
7. **AC-BRZ-04:** Bronze contains no business cleansing that removes or rewrites defective values solely to “fix” quality issues.
8. **AC-SLV-01:** Silver tables retain all Bronze rows at the same grain (no hard delete of bad records).
9. **AC-SLV-02:** Completeness checks for `email`, `customer_id`, and `product_id` are applied and reflected in quality-status fields.
10. **AC-SLV-03:** Uniqueness checks for `customer_id` and `order_id` are applied and reflected in quality-status fields.
11. **AC-SLV-04:** Referential integrity checks for order `customer_id` and `product_id` are applied and reflected in quality-status fields.
12. **AC-SLV-05:** Additional type/business validations are applied where appropriate and reflected in quality-status fields.
13. **AC-SLV-06:** Quality metrics report pass and fail percentages for the defined checks.
14. **AC-GLD-01:** `sales_by_product` exists with the required columns and correct aggregation semantics under the documented Gold filters.
15. **AC-GLD-02:** `revenue_by_customer` exists with the required columns, including `lifetime_value_actual`.
16. **AC-GLD-03:** `customer_segmentation` exists with only the four required `segment_type` values and the required metrics columns.
17. **AC-DSH-01:** SQL is provided for top 10 products by revenue, customer revenue distribution, and customer segmentation against Gold (or equivalent curated views).
18. **AC-TST-01:** Automated tests validate generation defect injection and/or Silver rules and/or Gold calculations.
19. **AC-OPS-01:** A second pipeline run on the same inputs does not duplicate output rows beyond the designed table grain (idempotent refresh).
20. **AC-DOC-01:** Project documentation covers README, requirement analysis, design notes, data model, data quality strategy, testing, debugging notes, reflection, AI usage summary, prompt history, and Cursor workflow artifacts as required by the assignment.
