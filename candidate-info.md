# Candidate Information

**Name:** Naman Bansal
**Role:** SE
**Primary Technology Stack:** Python / PySpark, SQL, Databricks  
**Primary AI Tool Used:** Cursor  
**Project Option Selected:** Data Pipeline (Medallion Architecture)  
**Assessment Start Date:** 2026-08-16  
**Submission Date:** 2026-08-21

## Tools & Environment

- Databricks: Local PySpark development; Databricks-compatible SQL/Delta patterns (workspace E2E optional)
- Languages: Python, PySpark, SQL
- Libraries: PySpark 3.5.5, pytest 8.3.5 (Delta on Databricks Runtime when available)
- AI Tool: Cursor (with project rule `.cursor/rules/medallion-pipeline.mdc`)

## Setup Summary

```bash
source .venv/bin/activate
export JAVA_HOME="/opt/homebrew/opt/openjdk@17"   # or your JDK 17
unset SPARK_HOME
export PYTHONPATH=.

python -m src.data_generation.generate_sample_data --output-dir data --seed 42
python -m src.bronze.ingest_all --input-dir data
python -m src.silver.create_silver_tables
python -m src.gold.create_gold_tables
pytest tests/ -q
```

Expanded runbook, troubleshooting, and architecture: see `README.md`.  
Schema/setup notes: `database/setup-notes.md`.
