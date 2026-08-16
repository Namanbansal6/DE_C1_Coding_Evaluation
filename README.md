# E-commerce Medallion Pipeline (DE_C1_Coding_Evaluation)

Databricks-oriented **Medallion** data pipeline for e-commerce sales analytics:

```text
Raw CSV → Bronze → Silver → Gold → Databricks SQL Dashboard
```

Synthetic source extracts intentionally include data-quality defects. Bronze preserves them; Silver flags them without deleting rows; Gold aggregates only a documented trusted subset; dashboard SQL reads Gold.

---

## 1. Project overview

| Item | Detail |
|------|--------|
| **Domain** | E-commerce customers, orders, products |
| **Pattern** | Medallion (Bronze / Silver / Gold) + SQL dashboard datasets |
| **Languages** | Python, PySpark, SQL |
| **Local runtime** | PySpark 3.5.x + Hive warehouse (parquet tables by default) |
| **Cloud target** | Databricks Runtime (reuses cluster `spark`; Delta when available) |
| **Tests** | pytest (generation, Silver DQ detection, Gold math, pipeline behavior) |

Authoritative design docs (read these for edge cases and assumptions):

| Document | Contents |
|----------|----------|
| `requirements-analysis.md` | Problem, requirements, acceptance criteria |
| `design-notes.md` | Layer design, Gold business rules §4.0 |
| `data-model.md` | Schemas and keys |
| `data-quality-strategy.md` | Silver check catalog and metrics |
| `testing.md` | How to run pytest and validators |
| `debugging-notes.md` | Issues found, fixes, test-run evidence |
| `tool-workflow.md` | Reusable Cursor delivery playbook |
| `reflection.md` | Lifecycle reflection: AI use, validation, decisions, lessons |
| `final-ai-usage-summary.md` | Final AI usage summary (requirements → debug) |
| `ai-usage-summary.md` | Stub pointing to `final-ai-usage-summary.md` |
| `acceptance-review.md` | Final acceptance checklist vs assignment |
| `ai-prompts/` | Prompt history by layer |
| `cursor-workflow/` | Cursor context, spec, task breakdown |

---

## 2. Business problem

The organization needs a **reliable sales analytics foundation**. CSV extracts for customers, orders, and products arrive with known defects (nulls, duplicate keys, broken foreign keys). The pipeline must:

1. Land data without silent cleansing or row drops (Bronze).
2. Validate and **flag** defective records while retaining them for audit (Silver).
3. Publish business aggregations from an explicit trusted subset (Gold).
4. Expose SQL suitable for a Databricks SQL dashboard (top products, revenue distribution, segmentation).

---

## 3. Architecture

```text
┌─────────────────┐
│   data/*.csv    │  Deterministic generator (seed 42)
└────────┬────────┘
         ▼
┌─────────────────┐
│     Bronze      │  Typed land + ingestion metadata
│ customers/orders│  No business cleansing
│ products + log  │
└────────┬────────┘
         ▼
┌─────────────────┐
│     Silver      │  Completeness, uniqueness, RI, type, business
│ + quality flags │  Flag failures; never delete bad rows
│ + metrics       │
└────────┬────────┘
         ▼
┌─────────────────┐
│      Gold       │  PASS Silver + Completed orders (revenue)
│ sales / revenue │  Segmentation + daily/weekly trends
│ segmentation    │
└────────┬────────┘
         ▼
┌─────────────────┐
│    Dashboard    │  Databricks SQL over gold.* only
└─────────────────┘
```

**Layer boundaries (enforced in `.cursor/rules/medallion-pipeline.mdc`):**

- **Bronze:** preserve raw content; explicit schemas; ingestion metadata.
- **Silver:** validation and quality enrichment only; failures observable.
- **Gold:** business-ready aggregates from the documented trusted subset only.

---

## 4. Repository structure

Aligned with assignment §8 (extras such as `tests/`, `cursor-workflow/`, and validators are retained):

```text
databricks-medallion-pipeline/   # this repo (DE_C1_Coding_Evaluation)
├── README.md
├── candidate-info.md
├── tool-workflow.md
├── requirements-analysis.md
├── design-notes.md
├── data-model.md
├── data-quality-strategy.md
├── debugging-notes.md
├── reflection.md
├── final-ai-usage-summary.md
├── requirements.txt
├── pytest.ini
├── ai-prompts/
│   ├── data-generation.md
│   ├── bronze-layer.md
│   ├── silver-layer.md
│   ├── gold-layer.md
│   ├── dashboard.md
│   ├── debugging.md
│   └── documentation.md
├── database/
│   ├── schema.sql
│   ├── seed-data-notes.md
│   └── setup-notes.md
├── data/
│   ├── customers.csv
│   ├── orders.csv
│   ├── products.csv
│   └── warehouse/                # Local Spark warehouse (generated)
├── src/
│   ├── config.py
│   ├── data_generation/
│   │   ├── generate_sample_data.py
│   │   └── DATA_GENERATION_NOTES.md
│   ├── bronze/
│   │   ├── 01_ingest_customers.py
│   │   ├── 02_ingest_orders.py
│   │   ├── 03_ingest_products.py
│   │   └── ingest_all.py
│   ├── silver/
│   │   ├── 01_quality_completeness.py
│   │   ├── 02_quality_uniqueness.py
│   │   ├── 03_quality_type_validation.py
│   │   ├── 04_quality_referential_integrity.py
│   │   ├── 05_quality_business_logic.py
│   │   └── create_silver_tables.py
│   ├── gold/
│   │   ├── 01_sales_by_product.sql
│   │   ├── 02_revenue_by_customer.sql
│   │   ├── 03_daily_weekly_trends.sql
│   │   ├── 04_customer_segmentation.sql
│   │   └── create_gold_tables.py
│   └── dashboard/
│       ├── dashboard_queries.sql
│       └── DASHBOARD_GUIDE.md
└── tests/
```

---

## 5. Technology stack

| Component | Choice | Notes |
|-----------|--------|-------|
| Language | Python 3.12 (validated locally) | 3.10+ recommended |
| Processing | PySpark **3.5.5** | Pinned in `requirements.txt` |
| Tables (local) | Parquet via `saveAsTable` | Default when not on Databricks Runtime |
| Tables (Databricks) | Delta when runtime detected | See Bronze notes / `ECOMMERCE_TABLE_FORMAT` |
| SQL | Spark SQL + Databricks SQL | Gold marts + `src/dashboard/dashboard_queries.sql` |
| Tests | pytest **8.3.5** | `pytest.ini` sets `pythonpath = .` |
| JDK | Java 17 | Required for local Spark |

---

## 6. Source schemas

### `customers.csv`

| Column | Type | Notes |
|--------|------|-------|
| `customer_id` | INT | Logical PK; intentional duplicates exist |
| `customer_name` | STRING | |
| `email` | STRING | Nullable on defective rows |
| `country` | STRING | |
| `signup_date` | DATE | |
| `customer_segment` | STRING | `Premium` \| `Standard` \| `Basic` |
| `lifetime_value` | DECIMAL(18,2) | Source attribute (not Gold LTV) |

### `orders.csv`

| Column | Type | Notes |
|--------|------|-------|
| `order_id` | INT | Logical PK; intentional duplicates exist |
| `customer_id` | INT | FK → customers; nulls/orphans intentional |
| `order_date` | DATE | |
| `product_id` | INT | FK → products; nulls/orphans intentional |
| `quantity` | INT | |
| `unit_price` | DECIMAL(18,2) | |
| `total_amount` | DECIMAL(18,2) | Clean rows = `quantity * unit_price` |
| `order_status` | STRING | `Pending` \| `Completed` \| `Cancelled` |
| `payment_date` | DATE | Nullable by schema (allowed) |

### `products.csv`

| Column | Type | Notes |
|--------|------|-------|
| `product_id` | INT | PK |
| `product_name` | STRING | |
| `category` | STRING | |
| `price` | DECIMAL(18,2) | |
| `cost` | DECIMAL(18,2) | |
| `stock_quantity` | INT | |
| `reorder_level` | INT | |

Full logical model (Bronze/Silver/Gold columns): `data-model.md`.

---

## 7. Intentional data-quality issues

Exact volumes (seed `42`, default sizes). Generator validates after write.

| Defect | Entity | Count |
|--------|--------|------:|
| NULL `email` | customers | 50 |
| Duplicate `customer_id` (extra rows) | customers | 10 |
| NULL `customer_id` | orders | 100 |
| NULL `product_id` | orders | 200 |
| Orphan `customer_id` | orders | 50 |
| Orphan `product_id` | orders | 30 |
| Duplicate `order_id` (extra rows) | orders | 20 |

**Final default row counts:** customers **10,010**, orders **100,020**, products **500**.

Silver detection of these defects has been validated (see §14 and `debugging-notes.md`): e.g. `COMP_EMAIL=50`, `UNIQ_CUSTOMER_ID=20` (both members of each dup group), `RI_CUSTOMER_ORPHAN=50`, `RI_PRODUCT_ORPHAN=30`, `UNIQ_ORDER_ID=40`.

---

## 8. Data generation

```bash
cd /path/to/DE_C1_Coding_Evaluation
source .venv/bin/activate
export PYTHONPATH=.

python -m src.data_generation.generate_sample_data \
  --output-dir data \
  --seed 42 \
  --customers 10000 \
  --orders 100000 \
  --products 500
```

- Standard library only (no Spark required for generation).
- Empty CSV fields = NULL.
- Exits non-zero if post-write validation fails.
- Details: `src/data_generation/DATA_GENERATION_NOTES.md`.

---

## 9. Bronze layer

**Role:** typed land of CSVs; preserve raw business content; attach ingestion metadata; no DQ deletes.

| Module | Purpose |
|--------|---------|
| `src/bronze/schemas.py` | Explicit `StructType`s |
| `src/bronze/ingest_common.py` | Read/write, metadata, Spark session |
| `src/bronze/01_ingest_customers.py` | Customers |
| `src/bronze/02_ingest_orders.py` | Orders |
| `src/bronze/03_ingest_products.py` | Products |
| `src/bronze/ingest_all.py` | All three |
| `src/bronze/validate_bronze.py` | Count / survival checks |

**Tables:** `bronze.customers`, `bronze.orders`, `bronze.products`, `bronze.ingestion_log` (append).

**Metadata on entity tables:** `ingestion_timestamp`, `source_file`, `ingestion_run_id`, `_corrupt_record` (PERMISSIVE CSV).

```bash
python -m src.bronze.ingest_all --input-dir data
python -m src.bronze.validate_bronze
```

---

## 10. Silver layer

**Role:** apply quality checks; flag failures; **never delete** rows; write metrics.

| Module | Purpose |
|--------|---------|
| `src/silver/01_quality_completeness.py` | Completeness |
| `src/silver/02_quality_uniqueness.py` | Uniqueness |
| `src/silver/03_quality_type_validation.py` | Types / corrupt records |
| `src/silver/04_quality_referential_integrity.py` | FK null vs orphan |
| `src/silver/05_quality_business_logic.py` | Enums, quantity, totals |
| `src/silver/create_silver_tables.py` | Orchestrate + write |
| `src/silver/validate_silver.py` | Intentional-defect counts |

**Tables:** `silver.customers`, `silver.orders`, `silver.products`, `silver.quality_metrics`.

```bash
python -m src.silver.create_silver_tables
python -m src.silver.validate_silver
```

Design: `src/silver/SILVER_DESIGN.md`, `data-quality-strategy.md`.

---

## 11. Quality checks

Overall result: `quality_check_result` = `PASS` \| `FAIL` (FAIL if any hard check fails). Failed check IDs land in `failed_checks` / related flag columns.

| Family | Examples (check IDs) | Intentional expectation |
|--------|----------------------|-------------------------|
| Completeness | `COMP_EMAIL`, `COMP_CUSTOMER_ID`, `COMP_PRODUCT_ID` | 50 / 100 / 200 |
| Uniqueness | `UNIQ_CUSTOMER_ID`, `UNIQ_ORDER_ID` | 20 / 40 failed **rows** (all dup-group members) |
| Referential | `RI_*_NULL`, `RI_*_ORPHAN` | nulls 100/200; orphans 50/30 |
| Type | `TYPE_CORRUPT_RECORD`, date/PK nulls | Malformed rows when present |
| Business | `BIZ_SEGMENT`, `BIZ_ORDER_STATUS`, `BIZ_QUANTITY`, `BIZ_TOTAL_AMOUNT` | Invalid enums/qty/totals |

Metrics: `silver.quality_metrics` with per-check totals and pass percentages.

---

## 12. Gold layer

**Trusted subset (locked in `design-notes.md` §4.0):**

| Rule | Definition |
|------|------------|
| Trusted Silver | `quality_check_result = 'PASS'` |
| Qualifying order | PASS **and** `order_status = 'Completed'` |
| Pending / Cancelled | Excluded from revenue metrics |
| AOV | `SUM(total_amount) / COUNT(DISTINCT order_id)` |
| High-Value | Among active customers, `PERCENT_RANK(revenue) ≥ 0.80` |
| Repeat / One-Time / Inactive | Priority: Inactive → High-Value → Repeat → One-Time |
| `lifetime_value_actual` | Sum of qualifying order amounts (= mart `total_revenue`) |

| Table | Grain |
|-------|-------|
| `gold.sales_by_product` | `product_id` |
| `gold.revenue_by_customer` | `customer_id` (customers with ≥1 qualifying order) |
| `gold.customer_segmentation` | `segment_type` |
| `gold.sales_trends_daily` / `weekly` | `order_date` / `week_start` |

```bash
python -m src.gold.create_gold_tables
python -m src.gold.validate_gold
```

**Validated local snapshot (seed 42 pipeline, 2026-08-16):** product mart 500 rows; customer revenue 9,933; segmentation 4; trends daily 912 / weekly 132; `validate_gold` **PASS**. See `src/gold/GOLD_NOTES.md`.

---

## 13. Dashboard

| Artifact | Role |
|----------|------|
| `src/dashboard/dashboard_queries.sql` | Databricks SQL datasets |
| `src/dashboard/DASHBOARD_GUIDE.md` | Purpose, viz, filters per query |
| `src/dashboard/validate_dashboard.py` | Local execution checks |

Required queries:

1. **Top 10 products by revenue** → bar chart (`gold.sales_by_product`)
2. **Customer revenue distribution** → histogram buckets (`gold.revenue_by_customer`)
3. **Customer segmentation** → pie/donut (`gold.customer_segmentation`)

Optional: raw customer grain (Q2b), daily trends (Q4). Parameters use Databricks named params (`:category`, `:customer_segment`, …); default string filters to `All`.

```bash
python -m src.dashboard.validate_dashboard
```

**Validated locally (2026-08-16):** `DASHBOARD VALIDATION: PASS` (Q1–Q4 column/order/duplicate checks).

---

## 14. Testing

```bash
cd /path/to/DE_C1_Coding_Evaluation
source .venv/bin/activate
export JAVA_HOME="/opt/homebrew/opt/openjdk@17"   # adjust for your OS
unset SPARK_HOME
export PYTHONPATH=.

pytest tests/ -q
```

| Suite | What it asserts |
|-------|-----------------|
| `test_data_generation.py` | Exact defect volumes + seed determinism |
| `test_silver_quality.py` / `test_silver_intentional_defects.py` | Unit rules + warehouse intentional counts |
| `test_gold_logic.py` / `test_gold_correctness.py` | Fixture rules + independent Gold math |
| `test_bronze_ingest.py` / `test_pipeline.py` | Missing files; overwrite idempotency |

**Validated:** `pytest tests/ -q` → **44 passed** (2026-08-16). Evidence in `debugging-notes.md`.

Integration tests use `data/*.csv` + `data/warehouse` when present (or build them via `pipeline_ready` fixture).

---

## 15. Configuration

Central module: `src/config.py`. No machine-specific absolute paths.

| Variable | Default | Meaning |
|----------|---------|---------|
| `ECOMMERCE_RAW_DIR` | `<repo>/data` | CSV input directory |
| `ECOMMERCE_WAREHOUSE_DIR` | `<repo>/data/warehouse` | Local Spark warehouse |
| `ECOMMERCE_BRONZE_SCHEMA` | `bronze` | Bronze database/schema |
| `ECOMMERCE_SILVER_SCHEMA` | `silver` | Silver database/schema |
| `ECOMMERCE_GOLD_SCHEMA` | `gold` | Gold database/schema |
| `ECOMMERCE_CATALOG` | _(empty)_ | Optional Unity Catalog name |
| `ECOMMERCE_SEED` | `42` | Generator default seed |
| `ECOMMERCE_TOTAL_AMOUNT_TOLERANCE` | `0.01` | Business total vs qty×price |
| `ECOMMERCE_HIGH_VALUE_PERCENT_RANK_MIN` | `0.80` | High-Value cutoff |
| `ECOMMERCE_TABLE_FORMAT` | auto | `delta` \| `parquet` override |
| `JAVA_HOME` | _(required locally)_ | JDK for Spark |
| `SPARK_HOME` | unset / pip PySpark | **Do not** point at Homebrew Spark 4.x while using pip PySpark 3.5.x |

---

## 16. Databricks setup

Local development does **not** require Databricks. For deployment:

1. Sync this repo to the workspace (Repos / Git folder / wheel).
2. Use a cluster with Databricks Runtime that includes Spark + Delta.
3. Place CSVs on DBFS or a Unity Catalog Volume; set `ECOMMERCE_RAW_DIR` (or pass `--input-dir`) to that path.
4. Optionally set `ECOMMERCE_CATALOG` to your catalog; schemas `bronze` / `silver` / `gold` are created by the jobs.
5. In a notebook with an active session, `get_spark()` reuses the cluster session:

```python
from pathlib import Path
from src.bronze.ingest_all import ingest_all
from src.silver.create_silver_tables import create_silver_tables
from src.gold.create_gold_tables import create_gold_tables

raw = Path("/Volumes/<catalog>/<schema>/ecommerce_raw")  # example
ingest_all(raw)
create_silver_tables()
create_gold_tables()
```

6. In **Databricks SQL**, open `src/dashboard/dashboard_queries.sql`, create one query per section, bind widgets to `:param` names (see `DASHBOARD_GUIDE.md`). Prefix tables with `<catalog>.gold.` if using Unity Catalog.

**Note:** End-to-end runs in this repository were validated on **local PySpark**, not on a live Databricks workspace in the recorded evidence. Databricks paths above follow the same APIs (`get_spark` reuse, Delta when runtime is detected).

---

## 17. How to run the pipeline end-to-end

### Prerequisites (macOS example — validated pattern)

```bash
cd /path/to/DE_C1_Coding_Evaluation

# Python 3.12+ recommended
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# Java 17 for Spark
export JAVA_HOME="/opt/homebrew/opt/openjdk@17"
# or: export JAVA_HOME="$(/usr/libexec/java_home -v 17)"

unset SPARK_HOME
export PYTHONPATH=.
```

Linux: install OpenJDK 17 and set `JAVA_HOME` accordingly. Windows: use a JDK 17 install and equivalent env vars in PowerShell.

### Full pipeline

```bash
# 1) Generate (or reuse existing data)
python -m src.data_generation.generate_sample_data \
  --output-dir data --seed 42

# 2) Bronze
python -m src.bronze.ingest_all --input-dir data
python -m src.bronze.validate_bronze

# 3) Silver
python -m src.silver.create_silver_tables
python -m src.silver.validate_silver

# 4) Gold
python -m src.gold.create_gold_tables
python -m src.gold.validate_gold

# 5) Dashboard SQL smoke (optional)
python -m src.dashboard.validate_dashboard

# 6) Tests
pytest tests/ -q
```

Each layer overwrites its entity/mart tables (idempotent full refresh). `bronze.ingestion_log` appends.

---

## 18. Expected outputs

### Raw (default seed / sizes)

| File | Rows |
|------|-----:|
| `data/customers.csv` | 10,010 |
| `data/orders.csv` | 100,020 |
| `data/products.csv` | 500 |

### Bronze / Silver

Same business row counts as raw (no deletes). Silver retains FAIL rows (validated example: FAIL customers ≈ 70, FAIL orders ≈ 420).

### Gold (validated local snapshot, seed 42)

| Table | Approx. rows |
|-------|-------------:|
| `gold.sales_by_product` | 500 |
| `gold.revenue_by_customer` | 9,933 |
| `gold.customer_segmentation` | 4 |
| `gold.sales_trends_daily` | 912 |
| `gold.sales_trends_weekly` | 132 |

Validator exits:

- `SILVER VALIDATION: PASS`
- `GOLD VALIDATION: PASS`
- `DASHBOARD VALIDATION: PASS`
- `pytest` → `44 passed`

Absolute revenue totals depend on the generated sample; compare via `validate_gold` rather than hard-coding in dashboards.

---

## 19. Troubleshooting

| Symptom | Likely cause | What to do |
|---------|--------------|------------|
| `JAVA_GATEWAY_EXITED` / Spark fails to start | Missing JDK or sandbox restrictions | Set `JAVA_HOME` to JDK 17; run outside restricted sandboxes |
| `SparkSession(... HashMap) does not exist` | `SPARK_HOME` points at Spark 4.x while pip is 3.5.x | `unset SPARK_HOME` (ingest also realigns to pip PySpark) |
| `ModuleNotFoundError: src` | Repo root not on path | `export PYTHONPATH=.` or use `pytest` (via `pytest.ini`) |
| Missing CSV / `BronzeIngestError` | Wrong `--input-dir` or empty CSV dir | Generate into `data/` first |
| Stale parquet / `SparkFileNotFoundException` after rebuild | Cached DataFrame after overwrite | `REFRESH TABLE` / re-read tables (tests do this); restart Spark session if needed |
| Gold revenue “too low” | Pending/Cancelled or FAIL rows excluded | Expected — see `design-notes.md` §4.0 |
| Customer Gold total ≠ product Gold total | PASS orders referencing FAIL parents | Documented cross-mart behavior in §4.0 / `GOLD_NOTES.md` |
| Tests fail on intentional counts | Warehouse not built from seed-42 raw | Re-run generate → bronze → silver, then `pytest` |

More history: `debugging-notes.md`, `src/bronze/BRONZE_NOTES.md`.

---

## 20. Limitations

- **Local table format** is parquet by default, not Delta (Delta JARs are not bundled with plain PySpark). Databricks Runtime uses Delta when detected.
- **Full refresh only** — no incremental CDC / merge into marts.
- **Gold is a snapshot** of current Silver; no slowly changing dimensions.
- **Dashboard** provides SQL datasets and a guide; a published Databricks dashboard UI is not shipped as a workspace artifact in this repo.
- **Databricks workspace E2E** is designed and documented; recorded validation evidence in this repo is from **local** PySpark runs.
- Generator prioritizes **exact** defect counts over the assignment’s approximate “~700 problematic rows” wording (instance sum is 460 plus overlapping FAIL semantics in Silver).
- Single-node local Spark is fine for ~100k orders; not tuned for multi-GB production loads.

---

## 21. AI-assisted development workflow

This project was built with **Cursor** under explicit project rules and workflow docs.

| Artifact | Role |
|----------|------|
| `.cursor/rules/medallion-pipeline.mdc` | Always-on agent constraints (layer boundaries, no silent drops, config discipline, “don’t claim tested unless run”) |
| `cursor-workflow/project-context.md` | Short orientation |
| `cursor-workflow/spec.md` | Phased delivery / definition of done |
| `cursor-workflow/task-breakdown.md` | Task-level breakdown |
| `cursor-workflow/cursor-rules-or-instructions.md` | How to use the rules day-to-day |

**Recommended practice for contributors / agents:**

1. Open the repo as the Cursor workspace root.
2. Read `requirements-analysis.md` + `design-notes.md` before changing behavior.
3. Prefer small, reviewable increments; update docs when assumptions change.
4. Run the relevant validate module / `pytest` before claiming success.
5. Trace acceptance criteria (`AC-*` in `requirements-analysis.md`) before calling a phase complete.

---

## Quick reference — module entrypoints

```bash
python -m src.data_generation.generate_sample_data --output-dir data --seed 42
python -m src.bronze.ingest_all --input-dir data
python -m src.bronze.validate_bronze
python -m src.silver.create_silver_tables
python -m src.silver.validate_silver
python -m src.gold.create_gold_tables
python -m src.gold.validate_gold
python -m src.dashboard.validate_dashboard
pytest tests/ -q
```
