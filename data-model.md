# Data Model

Logical medallion model for the e-commerce sales pipeline. Physical names assume namespaces `bronze`, `silver`, and `gold` (**assumption** — assignment does not mandate catalog names).

---

## 1. Source entities (CSV)

### 1.1 `customers`

| Column | Type | Constraints / notes |
|--------|------|---------------------|
| `customer_id` | INT | Primary key (logical); intentional duplicates exist in sample data |
| `customer_name` | STRING | |
| `email` | STRING | Nullable in defective rows |
| `country` | STRING | |
| `signup_date` | DATE | |
| `customer_segment` | STRING | Domain: `Premium` \| `Standard` \| `Basic` |
| `lifetime_value` | DECIMAL(18,2) | Source attribute; not the Gold `lifetime_value_actual` |

**Approximate volume:** 10,000 rows (+ intentional duplicate extras).

### 1.2 `orders`

| Column | Type | Constraints / notes |
|--------|------|---------------------|
| `order_id` | INT | Primary key (logical); intentional duplicates exist |
| `customer_id` | INT | FK → `customers.customer_id`; nulls and orphans intentional |
| `order_date` | DATE | |
| `product_id` | INT | FK → `products.product_id`; nulls and orphans intentional |
| `quantity` | INT | |
| `unit_price` | DECIMAL(18,2) | |
| `total_amount` | DECIMAL(18,2) | Should equal `quantity * unit_price` when valid |
| `order_status` | STRING | Domain: `Pending` \| `Completed` \| `Cancelled` |
| `payment_date` | DATE | Nullable by schema (allowed) |

**Approximate volume:** 100,000 rows (+ intentional duplicate extras).

### 1.3 `products`

| Column | Type | Constraints / notes |
|--------|------|---------------------|
| `product_id` | INT | Primary key |
| `product_name` | STRING | |
| `category` | STRING | |
| `price` | DECIMAL(18,2) | |
| `cost` | DECIMAL(18,2) | |
| `stock_quantity` | INT | |
| `reorder_level` | INT | |

**Approximate volume:** 500 rows.

### 1.4 Source keys

| Entity | Primary key | Foreign keys |
|--------|-------------|--------------|
| customers | `customer_id` | — |
| products | `product_id` | — |
| orders | `order_id` | `customer_id` → customers; `product_id` → products |

---

## 2. Bronze tables

Typed Delta tables. Business columns match sources. Technical columns support lineage.

### 2.1 `bronze.customers` / `bronze.orders` / `bronze.products`

Business columns: same as §1.

**Derived / technical columns (assumption):**

| Column | Type | Description |
|--------|------|-------------|
| `ingestion_timestamp` | TIMESTAMP | Ingestion timestamp (UTC) |
| `source_file` | STRING | Source path/name |
| `ingestion_run_id` | STRING | Pipeline run identifier |
| `_corrupt_record` | STRING | PERMISSIVE CSV corrupt row payload |
| `_rescued_data` | STRING | Optional / Databricks Autoloader equivalent (not required locally) |

**Keys:** same logical PKs/FKs as sources; **not enforced** as constraints in Bronze.

### 2.2 `bronze.ingestion_log`

| Column | Type | Description |
|--------|------|-------------|
| `run_id` | STRING | Run identifier |
| `source_name` | STRING | `customers` \| `orders` \| `products` |
| `source_path` | STRING | File path |
| `row_count` | BIGINT | Rows written |
| `ingestion_timestamp` | TIMESTAMP | UTC |
| `status` | STRING | `SUCCESS` \| `FAILED` |
| `error_message` | STRING | Nullable |

**Grain:** one row per source per run (append-only history).

---

## 3. Silver tables

Same business grain as Bronze. Quality columns added; rows not deleted.

### 3.1 Shared quality columns (assumption)

| Column | Type | Description |
|--------|------|-------------|
| `dq_completeness_pass` | BOOLEAN | Completeness hard checks |
| `dq_uniqueness_pass` | BOOLEAN | PK uniqueness |
| `dq_referential_pass` | BOOLEAN | FK RI (orders); `true` if N/A |
| `dq_type_pass` | BOOLEAN | Type checks |
| `dq_business_pass` | BOOLEAN | Business rules |
| `failed_checks` | ARRAY&lt;STRING&gt; | Failed check IDs (also referred to historically as quality_flags in design drafts) |
| `quality_check_result` | STRING | `PASS` \| `FAIL` |
| `run_id` | STRING | Transform run |

### 3.2 `silver.customers`

- Business columns from `bronze.customers`
- Completeness focuses on `email`
- Uniqueness on `customer_id`
- RI column N/A → `dq_referential_pass = true`

**Logical PK:** `customer_id` (may be duplicated while FAIL).

### 3.3 `silver.orders`

- Business columns from `bronze.orders`
- Completeness: `customer_id`, `product_id`
- Uniqueness: `order_id`
- RI: `customer_id` → customers; `product_id` → products

**Logical PK:** `order_id`  
**Logical FKs:** `customer_id`, `product_id`

### 3.4 `silver.products`

- Business columns from `bronze.products`
- Uniqueness on `product_id` (**assumption** for consistency)
- Completeness/RI: N/A or trivial pass

**Logical PK:** `product_id`

### 3.5 `silver.quality_metrics`

| Column | Type | Description |
|--------|------|-------------|
| `run_id` | STRING | |
| `entity` | STRING | customers / orders / products |
| `check_id` | STRING | e.g. `COMP_EMAIL`, `OVERALL` |
| `total_rows` | BIGINT | |
| `pass_count` | BIGINT | |
| `fail_count` | BIGINT | |
| `pass_pct` | DECIMAL(5,2) | |
| `fail_pct` | DECIMAL(5,2) | |
| `metric_timestamp` | TIMESTAMP | |

**Grain:** one row per `run_id` + `entity` + `check_id`.

---

## 4. Gold tables

Built from Silver **PASS** rows; revenue facts use **Completed** orders only (**assumption**).

### 4.1 `gold.sales_by_product`

| Column | Type | Derivation |
|--------|------|------------|
| `product_id` | INT | PK of mart |
| `product_name` | STRING | from PASS products |
| `category` | STRING | from PASS products |
| `total_orders` | BIGINT | `COUNT(DISTINCT order_id)` qualifying orders |
| `total_revenue` | DECIMAL(18,2) | `SUM(total_amount)` |
| `avg_order_value` | DECIMAL(18,2) | `total_revenue / total_orders` |

**Primary key:** `product_id`  
**Foreign keys:** none enforced; sourced from products/orders.

### 4.2 `gold.revenue_by_customer`

| Column | Type | Derivation |
|--------|------|------------|
| `customer_id` | INT | PK of mart |
| `customer_name` | STRING | from PASS customers |
| `customer_segment` | STRING | source Premium/Standard/Basic |
| `total_orders` | BIGINT | `COUNT(DISTINCT order_id)` qualifying |
| `total_revenue` | DECIMAL(18,2) | `SUM(total_amount)` |
| `avg_order_value` | DECIMAL(18,2) | `total_revenue / total_orders` |
| `lifetime_value_actual` | DECIMAL(18,2) | **Derived:** same as qualifying `total_revenue` (**assumption**) |

**Primary key:** `customer_id`  
**Note:** source `lifetime_value` is not required on this mart; `lifetime_value_actual` is computed.

### 4.3 `gold.customer_segmentation`

| Column | Type | Derivation |
|--------|------|------------|
| `segment_type` | STRING | `High-Value` \| `Repeat` \| `One-Time` \| `Inactive` (**assumed definitions** in design-notes) |
| `customer_count` | BIGINT | customers in segment |
| `avg_revenue` | DECIMAL(18,2) | average customer qualifying revenue |
| `total_revenue` | DECIMAL(18,2) | sum of customer qualifying revenue |

**Primary key:** `segment_type`

### 4.4 `gold.sales_trends_daily` / `gold.sales_trends_weekly`

| Column | Type | Derivation |
|--------|------|------------|
| `order_date` / `week_start` | DATE | Day grain / `date_trunc('WEEK', order_date)` |
| `total_orders` | BIGINT | `COUNT(DISTINCT order_id)` qualifying |
| `total_revenue` | DECIMAL(18,2) | `SUM(total_amount)` |
| `avg_order_value` | DECIMAL(18,2) | `total_revenue / total_orders` |

**Primary keys:** `order_date` / `week_start`  
**Note:** trends use all qualifying orders (no parent join filter).

---

## 5. Relationship diagram

```text
bronze.customers          bronze.products
       │                         │
       │                         │
       └──────────┬──────────────┘
                  │
           bronze.orders
                  │
                  ▼
silver.customers  silver.products
       │                │
       └───────┬────────┘
               │
        silver.orders
               │
               ▼
    ┌──────────┼──────────┐
    ▼          ▼          ▼
sales_by   revenue_by  customer_
product    customer    segmentation
```

**Dashboard reads Gold only** (not Bronze/Silver), except operational DQ views may read `silver.quality_metrics`.

---

## 6. Important data types (summary)

| Concept | Type choice | Notes |
|---------|-------------|-------|
| IDs | INT | Per assignment |
| Money / LTV / amounts | DECIMAL(18,2) | **Assumption** on precision/scale |
| Dates | DATE | `payment_date` nullable |
| Status / segment | STRING + enum domain | Validated in Silver |
| Quality result | STRING | `PASS`/`FAIL` |
| Quality flags | ARRAY&lt;STRING&gt; | **Assumption** |
| Metrics percentages | DECIMAL(5,2) | **Assumption** |
| Timestamps | TIMESTAMP | UTC ingestion / metrics |

---

## 7. Important derived columns (summary)

| Column | Layer | Meaning |
|--------|-------|---------|
| `ingest_ts`, `run_id`, `source_file` | Bronze | Lineage |
| `_rescued_data` / `_corrupt_record` | Bronze | Malformed capture (**assumption**) |
| `dq_*_pass`, `failed_checks`, `quality_check_result` | Silver | DQ outcomes |
| `pass_pct` / `fail_pct` | Silver metrics | Check-level reporting |
| `total_orders`, `total_revenue`, `avg_order_value` | Gold | Aggregates |
| `lifetime_value_actual` | Gold | Computed LTV from qualifying orders |
| `segment_type` | Gold | Behavioral segment (**assumed rules**) |

---

## 8. Constraints vs enforcement

| Constraint | Enforced where? |
|------------|-----------------|
| PK uniqueness | Validated in Silver (flagged); not DB-enforced |
| FK integrity | Validated in Silver (flagged); not DB-enforced |
| Enum domains | Validated in Silver business checks |
| Gold grain uniqueness | Ensured by aggregation keys + overwrite rebuild |

Delta Lake provides ACID table storage; referential integrity remains **application-level** in this design.
