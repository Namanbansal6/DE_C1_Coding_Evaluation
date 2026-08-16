# AI prompt history — Bronze layer

Source of truth: Cursor agent transcript for this workspace (`645cd0f7-52f1-41bd-8c0a-465bc6cc4b48`), session dated **2026-08-16**.

Only interactions that actually occurred are listed. Accepted/changed/rejected reflect the human workflow (continuing to the next task, re-running commands, or requesting fixes).

---

# Prompt 1

## PROMPT SENT

```text
Implement the Bronze ingestion layer.

Create:

src/bronze/01_ingest_customers.py
src/bronze/02_ingest_orders.py
src/bronze/03_ingest_products.py
src/bronze/ingest_all.py

Requirements:

* Read the generated CSV files.
* Support a configurable input path.
* Use appropriate Spark schemas.
* Preserve source data as raw as practical.
* Create Bronze tables.
* Add ingestion metadata such as:

  * ingestion_timestamp
  * source_file
  * ingestion_run_id if useful
* Record row counts.
* Do not perform business cleaning in Bronze.
* Do not silently remove invalid records.

The implementation should work in Databricks.

Make the code modular and configurable.

Include appropriate error handling for:

* missing files
* empty files
* malformed CSV
* schema problems

Do not hardcode my personal filesystem paths.

After implementation:

* run whatever local/static tests are possible
* validate schemas
* validate row counts
* verify the intentional bad data survives Bronze
* document the validation performed

Also update relevant documentation if needed.
```

## AI RESPONSE SUMMARY

Cursor created Bronze modules (`schemas.py`, `ingest_common.py`, numbered ingest scripts, `ingest_all.py`, `validate_bronze.py`), centralized config paths, PERMISSIVE CSV + `_corrupt_record`, ingestion metadata, and `bronze.ingestion_log`. Documented local parquet vs Databricks Delta behavior.

## WHAT I ACCEPTED

Accepted modular ingest layout, explicit schemas, configurable input paths, metadata columns, and no business cleansing / no silent drops.

## WHAT I CHANGED

After local runs, fixed SPARK_HOME alignment to pip PySpark and ingestion_log append via `insertInto`. User asked for shell commands to run locally rather than agent-only execution.

## WHAT I REJECTED

Did not reject the Bronze design. Did not accept silent dropping of malformed rows.

## VALIDATION

User ran provided shell commands. After env fixes: ingest 10010/100020/500; validate_bronze confirmed intentional defects survived. `tests/test_bronze_ingest.py` covers missing/empty/malformed cases.

## FINAL DECISION

**Accepted (modified)** — design kept; runtime/logging fixes applied after validation.

---

# Prompt 2

## PROMPT SENT

```text
tell me the shell commands , i will run them
```

## AI RESPONSE SUMMARY

Cursor provided explicit local shell commands (venv, JAVA_HOME, unset SPARK_HOME, ingest_all, validate_bronze) and iterated as terminal failures appeared.

## WHAT I ACCEPTED

Accepted the command-list approach so Spark could run with full local permissions and terminal output could be shared.

## WHAT I CHANGED

Commands iterated for Java gateway / SPARK_HOME / ingest log issues.

## WHAT I REJECTED

Nothing rejected beyond avoiding opaque agent-only execution for this step.

## VALIDATION

User terminal showed successful Bronze ingest and validation after environment fixes.

## FINAL DECISION

**Accepted** — operational workflow for Bronze validation.
