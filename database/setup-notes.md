# Database / Schema Setup Notes

## Local (PySpark)

1. Install deps (`requirements.txt`), set `JAVA_HOME` (JDK 17), `unset SPARK_HOME`, `PYTHONPATH=.`.
2. Generate or place CSVs under `data/`.
3. Run Bronze → Silver → Gold Python modules. Each calls `CREATE DATABASE IF NOT EXISTS` for `bronze` / `silver` / `gold` and writes managed tables under `data/warehouse/` (parquet by default).

Optional env:

| Variable | Purpose |
|----------|---------|
| `ECOMMERCE_RAW_DIR` | CSV directory (default: `<repo>/data`) |
| `ECOMMERCE_WAREHOUSE_DIR` | Spark warehouse (default: `<repo>/data/warehouse`) |
| `ECOMMERCE_CATALOG` | Unity Catalog name when set |
| `ECOMMERCE_TABLE_FORMAT` | `parquet` \| `delta` |

## Databricks

1. Sync repo; place CSVs on DBFS/Volumes.
2. Set `ECOMMERCE_RAW_DIR` (or `--input-dir`) to that path; optionally `ECOMMERCE_CATALOG`.
3. In a notebook with an active cluster session, run `ingest_all` → `create_silver_tables` → `create_gold_tables`.
4. Optionally run `database/schema.sql` in Databricks SQL to pre-create schemas/Gold DDL (Python overwrite still rebuilds marts).
5. Point dashboard queries at `gold.*` or `<catalog>.gold.*`.

## Reference DDL

See `database/schema.sql` for documented Bronze/Silver columns and Gold `CREATE TABLE` stubs.

Full logical model: `data-model.md`.
