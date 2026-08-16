# Bronze Ingestion Notes

## Purpose

Land raw e-commerce CSVs into Bronze tables with explicit schemas and ingestion metadata. No business cleansing. Invalid / defective rows are preserved for Silver.

## Modules

| File | Role |
|------|------|
| `schemas.py` | Explicit Spark `StructType` definitions |
| `ingest_common.py` | Shared read/write, metadata, logging, errors |
| `01_ingest_customers.py` | Customers ingest entrypoint |
| `02_ingest_orders.py` | Orders ingest entrypoint |
| `03_ingest_products.py` | Products ingest entrypoint |
| `ingest_all.py` | Batch ingest all three sources |
| `validate_bronze.py` | Post-ingest schema / count / DQ-survival checks |

## Configuration

| Variable / CLI | Meaning |
|----------------|---------|
| `--input-dir` | Directory with CSVs (default: `data/` under repo root) |
| `ECOMMERCE_RAW_DIR` | Overrides default input directory |
| `ECOMMERCE_WAREHOUSE_DIR` | Local Spark warehouse (default: `data/warehouse`) |
| `ECOMMERCE_BRONZE_SCHEMA` | Schema/database name (default: `bronze`) |
| `ECOMMERCE_CATALOG` | Optional Unity Catalog name for Databricks |
| `--run-id` | Shared `ingestion_run_id` for a batch |

No personal filesystem paths are hardcoded.

## Run (local)

```bash
pip install -r requirements.txt
export JAVA_HOME="$(/usr/libexec/java_home 2>/dev/null || echo /opt/homebrew/opt/openjdk@17)"

# Important: do not point SPARK_HOME at a different Spark install (e.g. Homebrew
# apache-spark 4.x) while using pip pyspark 3.5.x. ingest_common overrides
# SPARK_HOME to the pip package automatically; you can also:
#   unset SPARK_HOME

python -m src.bronze.ingest_all --input-dir data
python -m src.bronze.validate_bronze
```

Individual sources:

```bash
python -m src.bronze.01_ingest_customers --input-dir data
python -m src.bronze.02_ingest_orders --input-dir data
python -m src.bronze.03_ingest_products --input-dir data
```

## Run (Databricks)

1. Upload/sync repo or install as a wheel/fileset.
2. Set widgets/env for input path (DBFS/Volumes), e.g. `/Volumes/.../raw` or `/dbfs/FileStore/...`.
3. In a notebook with an active `spark` session:

```python
from pathlib import Path
from src.bronze.ingest_all import ingest_all
ingest_all(Path("/path/to/raw"))
```

On Databricks Runtime, `get_spark()` reuses the cluster session. Writes use **Delta**
when `DATABRICKS_RUNTIME_VERSION` is set or a Databricks cluster conf is present.
Local PySpark defaults to **parquet** `saveAsTable` (Delta JARs are not bundled with
plain PySpark). Override with `ECOMMERCE_TABLE_FORMAT=delta|parquet`.

## Tables

- `bronze.customers`
- `bronze.orders`
- `bronze.products`
- `bronze.ingestion_log` (append-only run history)

### Metadata columns on entity tables

- `ingestion_timestamp`
- `source_file`
- `ingestion_run_id`
- `_corrupt_record` (PERMISSIVE CSV parse failures)

## Error handling

| Condition | Behavior |
|-----------|----------|
| Missing file | `BronzeIngestError`; `ingestion_log` row with `FAILED` when possible |
| 0-byte file | Hard fail (`FAILED`) |
| Header-only empty CSV | Allowed by default → 0-row table, SUCCESS with note |
| Malformed CSV rows | Kept via `mode=PERMISSIVE` + `_corrupt_record` (not silently dropped) |
| Schema / Spark write errors | Hard fail + `FAILED` log attempt |

## Idempotency

Entity tables are overwritten per run. `ingestion_log` appends one row per source per run.

## Validation

See `validate_bronze.py`.

### Local run evidence (2026-08-16) — PASS

| Check | Result |
|-------|--------|
| Row counts vs CSV | 10010 / 100020 / 500 |
| DQ defects survive Bronze | null emails 50; dup customers 10; null order FKs 100/200; orphans 50/30; dup orders 20 |
| `ingestion_log` SUCCESS sources | customers, orders, products |
| `pytest tests/test_bronze_ingest.py` | 4 passed |

Local format: **parquet** (Delta on Databricks). Log appends use `insertInto`.