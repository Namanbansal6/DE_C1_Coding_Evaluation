# AI prompt history — Debugging and review

Source of truth: Cursor agent transcript for this workspace (`645cd0f7-52f1-41bd-8c0a-465bc6cc4b48`), session dated **2026-08-16**.

Only interactions that actually occurred are listed. Accepted/changed/rejected reflect the human workflow (continuing to the next task, re-running commands, or requesting fixes).

---

# Prompt 1 — Senior Silver review

## PROMPT SENT

```text
Act as a senior data engineer reviewing the current Silver layer.

Do NOT immediately modify code.

First inspect all Silver quality checks and answer:

1. Does completeness correctly identify the intentional NULLs?
2. Does uniqueness correctly identify duplicate customer_id and order_id?
3. Does referential integrity correctly identify orphan customer/product IDs?
4. Does type validation correctly handle malformed values?
5. Are bad rows flagged rather than silently deleted?
6. Are quality metrics mathematically correct?
7. Could duplicate joins inflate metrics?
8. Could nulls accidentally pass a referential integrity check?
9. Are quality flags deterministic?
10. Are the checks independently testable?
11. Are there any Spark performance problems?
12. Are there any incorrect assumptions?

For every problem found:

* explain the issue
* explain why it is an issue
* propose a fix

Only after the review, make the required fixes.

Finally, run the available tests and provide evidence of the results.

Also update `debugging-notes.md` with issues discovered and fixes applied.
```

## AI RESPONSE SUMMARY

Reviewed Silver against 12 questions, then fixed: __dq_* flags, NULL enum business fails, blank-email completeness, xxhash64 uniqueness tie-break, metrics cache, RI tests injecting parents. Updated debugging-notes.md.

## WHAT I ACCEPTED

Accepted review findings and fixes for real Spark/SQL and test-isolation bugs.

## WHAT I CHANGED

Code and notes updated; warehouse re-validated after restoring Bronze corrupted by an earlier RI unit-test pattern.

## WHAT I REJECTED

Rejected nested array_union flagging and RI tests mutating shared bronze.* tables.

## VALIDATION

Silver validate PASS on intentional counts; pytest bronze+silver passed (contemporaneous note: 11 passed before suite expansion).

## FINAL DECISION

**Accepted (modified)** — review fixes merged and evidenced.

---

# Prompt 2 — Test suite failure diagnosis

## PROMPT SENT

```text
Implement a meaningful test suite for the project.

The tests must verify that the pipeline actually catches the intentional data-quality problems.

Include tests for:

DATA GENERATION:

* expected approximate row counts
* 50 NULL customer emails
* 10 duplicate customer IDs
* 100 NULL order customer IDs
* 200 NULL order product IDs
* 50 orphan customer IDs
* 30 orphan product IDs
* 20 duplicate order IDs

SILVER:

* completeness detects expected failures
* uniqueness detects expected duplicates
* referential integrity detects expected orphan records
* type/business validation detects invalid records

GOLD:

* sales totals
* customer revenue calculations
* average order value
* segmentation counts
* uniqueness of expected Gold keys

PIPELINE:

* missing input handling
* rerun/idempotency behavior where testable

Use pytest or an appropriate lightweight test framework.

Keep tests deterministic.

Do not write tests that merely assert that the code runs.

The tests should validate business/data correctness.

Run the tests.

If anything fails:

* diagnose the root cause
* fix the implementation or test
* rerun the tests

Document the results in `debugging-notes.md`.
```

## AI RESPONSE SUMMARY

While building the meaningful test suite: fixed stale Silver DataFrames after overwrite (refreshTable + function-scoped fixtures) and type fixture schema inference. Documented in debugging-notes.md.

## WHAT I ACCEPTED

Accepted fixing test infrastructure without weakening intentional defect assertions.

## WHAT I CHANGED

Fixtures/helpers changed; DQ production logic not loosened to greenwash tests.

## WHAT I REJECTED

Rejected tests that only assert code runs; rejected diluting exact defect counts.

## VALIDATION

pytest tests/ -q -> 44 passed (2026-08-16).

## FINAL DECISION

**Accepted (modified)** — suite green after fixture fixes.

---

# Prompt 3 — Bronze runtime troubleshooting

## PROMPT SENT

```text
tell me the shell commands , i will run them

[Follow-ups: user shared terminal selections / done messages with Spark error then success output.]
```

## AI RESPONSE SUMMARY

Diagnosed SPARK_HOME vs pip PySpark mismatch; provided corrected env/commands; fixed ingestion_log append when overwrite symptoms appeared.

## WHAT I ACCEPTED

Accepted JAVA_HOME / unset SPARK_HOME guidance and related code fixes.

## WHAT I CHANGED

Runbook and ingest_common Spark-home alignment / log-append path updated from terminal evidence.

## WHAT I REJECTED

Rejected ignoring Spark version mismatch as a stable solution.

## VALIDATION

User-confirmed successful Bronze ingest/validate in terminal after fixes.

## FINAL DECISION

**Accepted (modified)** — local Bronze path made runnable.
