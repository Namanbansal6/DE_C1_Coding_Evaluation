# Testing Guide

## Purpose

Automated tests prove **business/data correctness**: intentional defects exist and are detected, Gold math matches independent recalculation, and pipeline steps fail/idempotent-refresh as designed. Tests that only assert “code runs” are insufficient.

## How to run

```bash
cd /path/to/DE_C1_Eval
source .venv/bin/activate
export JAVA_HOME="/opt/homebrew/opt/openjdk@17"   # or your JDK 17
unset SPARK_HOME
export PYTHONPATH=.

pytest tests/ -q
```

Integration tests use `data/*.csv` + `data/warehouse` (built via `tests/conftest.py` `pipeline_ready` if missing).

## Suite map

| File | Asserts |
|------|---------|
| `tests/test_data_generation.py` | Row counts; exact null/dup/orphan volumes; seed determinism |
| `tests/test_bronze_ingest.py` | Missing/empty/malformed CSV handling |
| `tests/test_silver_quality.py` | Unit DQ rules (incl. product uniqueness, Decimal tolerance) |
| `tests/test_silver_intentional_defects.py` | Warehouse Silver matches intentional failure counts |
| `tests/test_gold_logic.py` | Fixture Gold rules; join fan-out defense |
| `tests/test_gold_correctness.py` | Independent totals, AOV, segmentation, keys |
| `tests/test_pipeline.py` | Missing inputs; Bronze/Silver/Gold overwrite idempotency |

Markers: `@pytest.mark.integration` for warehouse-backed tests (`pytest.ini`).

## Layer validators (complement pytest)

```bash
python -m src.bronze.validate_bronze
python -m src.silver.validate_silver
python -m src.gold.validate_gold
python -m src.dashboard.validate_dashboard
```

## Evidence standard

Do not claim a layer passes unless the corresponding validate module or pytest run was executed and recorded (see `debugging-notes.md`).
