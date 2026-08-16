# AI prompt history — Documentation and planning

Source of truth: Cursor agent transcript for this workspace (`645cd0f7-52f1-41bd-8c0a-465bc6cc4b48`), session dated **2026-08-16**.

Only interactions that actually occurred are listed. Accepted/changed/rejected reflect the human workflow (continuing to the next task, re-running commands, or requesting fixes).

---

# Prompt 1 — Implementation plan (no code)

## PROMPT SENT

```text
You are helping me implement an AI-assisted Data Engineering capability exercise.

I need to build a complete Databricks Medallion Architecture pipeline for an e-commerce sales use case:

SOURCES:

1. customers.csv
2. orders.csv
3. products.csv

ARCHITECTURE:
Raw CSV → Bronze → Silver → Gold → Databricks SQL Dashboard

TECHNOLOGY:

* Python
* PySpark
* SQL
* Databricks
* Delta Lake where appropriate
* pytest or an equivalent lightweight testing approach

IMPORTANT:
Do not immediately generate the entire project.

First, analyze the requirements below and create a detailed implementation plan.

Required source schemas:

customers.csv:

* customer_id INT, primary key
* customer_name STRING
* email STRING
* country STRING
* signup_date DATE
* customer_segment STRING: Premium/Standard/Basic
* lifetime_value DECIMAL

Expected approximately 10,000 customers.

orders.csv:

* order_id INT, primary key
* customer_id INT, foreign key → customers
* order_date DATE
* product_id INT, foreign key → products
* quantity INT
* unit_price DECIMAL
* total_amount DECIMAL
* order_status STRING: Pending/Completed/Cancelled
* payment_date DATE nullable

Expected approximately 100,000 orders.

products.csv:

* product_id INT, primary key
* product_name STRING
* category STRING
* price DECIMAL
* cost DECIMAL
* stock_quantity INT
* reorder_level INT

Expected approximately 500 products.

Intentional data-quality issues that the generated data MUST contain:

customers:

* 50 rows with NULL email
* 10 duplicate customer_id rows

orders:

* 100 rows with NULL customer_id
* 200 rows with NULL product_id
* 50 rows with customer_id values that do not exist in customers
* 30 rows with product_id values that do not exist in products
* 20 duplicate order_id rows

The assignment describes approximately 700 problematic rows.

BRONZE:

* Ingest raw CSV files
* Preserve raw data without business transformations
* Handle schema and data types appropriately
* Create Bronze tables
* Log ingestion metadata including row counts and ingestion timestamp

SILVER:
Implement these quality checks:

1. Completeness

   * email
   * customer_id
   * product_id
2. Uniqueness

   * customer_id
   * order_id
3. Referential integrity

   * customer_id exists in customers
   * product_id exists in products
4. Type/business validation as appropriate

IMPORTANT:
Bad rows must NOT simply be deleted.
They should be flagged with a quality_check_result or equivalent quality-status information.

Generate quality metrics showing pass/fail percentages.

GOLD:
Create:

1. Sales by Product

   * product_id
   * product_name
   * category
   * total_orders
   * total_revenue
   * avg_order_value

2. Revenue by Customer

   * customer_id
   * customer_name
   * customer_segment
   * total_orders
   * total_revenue
   * avg_order_value
   * lifetime_value_actual

3. Customer Segmentation

   * segment_type: High-Value/Repeat/One-Time/Inactive
   * customer_count
   * avg_revenue
   * total_revenue

DASHBOARD:
Create SQL queries for at least:

* Top 10 products by revenue
* Customer revenue distribution
* Customer segmentation

The project must also include:

* README
* requirement analysis
* design notes
* data model
* data quality strategy
* testing
* debugging notes
* reflection
* final AI usage summary
* complete AI prompt history
* Cursor-specific workflow artifacts

Now do ONLY the following:

1. Restate the requirements in structured form.
2. Identify ambiguities or decisions that need to be made.
3. Propose the architecture.
4. Propose the repository structure.
5. Propose the implementation sequence.
6. Identify validation/testing requirements.
7. Identify risks and edge cases.

Do not generate implementation code yet.

Wait for my next instruction.
```

## AI RESPONSE SUMMARY

Produced a detailed implementation plan only; did not generate the entire project yet.

## WHAT I ACCEPTED

Accepted plan-first approach and explicit Gold/segmentation assumptions call-outs.

## WHAT I CHANGED

No files in that turn; next prompts created docs.

## WHAT I REJECTED

Rejected scaffolding the full codebase in that turn.

## VALIDATION

Human reviewed plan; followed with requirements-analysis.md prompt.

## FINAL DECISION

**Accepted**.

---

# Prompt 2 — requirements-analysis.md

## PROMPT SENT

```text
Based on the requirements and architecture we just analyzed, create `requirements-analysis.md`.

The document must contain:

# Requirement Analysis

## 1. Problem Statement

Explain the e-commerce data engineering problem in clear engineering language.

## 2. Functional Requirements

Cover:

* sample data generation
* Bronze ingestion
* Silver validation
* data-quality reporting
* Gold aggregations
* dashboard queries
* testing
* error handling

## 3. Non-Functional Requirements

Cover:

* maintainability
* readability
* reproducibility
* data quality
* observability
* scalability
* testability
* idempotency where applicable

## 4. Assumptions

Clearly distinguish assignment requirements from assumptions we are making.

## 5. Edge Cases

Include:

* null foreign keys
* orphan foreign keys
* duplicate primary keys
* empty files
* malformed records
* invalid numeric values
* invalid dates
* cancelled orders
* pending orders
* zero/negative quantity
* inconsistent total_amount
* missing payment_date
* rerunning the pipeline

## 6. Acceptance Criteria

Convert the assignment requirements into explicit testable acceptance criteria.

Do not invent requirements that conflict with the assignment.

Keep the document concise but technically strong.
```

## AI RESPONSE SUMMARY

Created requirements-analysis.md with problem, FRs/NFRs, assumptions vs assignment facts, edge cases, AC-* criteria.

## WHAT I ACCEPTED

Accepted structure and assignment-vs-assumption split.

## WHAT I CHANGED

No major rewrite requested.

## WHAT I REJECTED

Rejected inventing conflicting requirements.

## VALIDATION

Used thereafter as acceptance checklist.

## FINAL DECISION

**Accepted**.

---

# Prompt 3 — design-notes.md and data-model.md

## PROMPT SENT

```text
Now create `design-notes.md` and `data-model.md`.

Before writing them, reason through the architecture carefully.

The design must explain:

1. Source → Bronze → Silver → Gold → Dashboard flow.

2. Bronze:

   * raw preservation
   * explicit schemas where appropriate
   * ingestion metadata
   * table naming
   * handling malformed records

3. Silver:

   * validation order
   * completeness
   * uniqueness
   * referential integrity
   * type validation
   * business validation
   * quality flags
   * quality metrics

4. Gold:

   * how each aggregation is calculated
   * whether invalid records participate in Gold
   * how cancelled/pending/completed orders are treated
   * how customer segmentation is derived

5. Dashboard:

   * SQL datasets
   * visualization mapping
   * filters

6. Rerun/idempotency strategy.

7. Error handling and observability.

For `data-model.md`, document:

* customers
* orders
* products
* Bronze tables
* Silver tables
* Gold tables
* primary keys
* foreign keys
* important data types
* important derived columns

Do not implement code yet.

If the assignment leaves something ambiguous, explicitly document the assumption rather than pretending it was specified.
```

## AI RESPONSE SUMMARY

Created design-notes and data-model; ambiguities labeled assumptions; no code.

## WHAT I ACCEPTED

Accepted PASS+Completed Gold stance and segmentation priority as documented assumptions.

## WHAT I CHANGED

Gold section 4.0 later expanded at Gold implementation time (additive).

## WHAT I REJECTED

Rejected treating ambiguities as assignment mandates.

## VALIDATION

Consistency checked against requirements-analysis.

## FINAL DECISION

**Accepted** (later amended for Gold rules).

---

# Prompt 4 — Cursor rules and workflow docs

## PROMPT SENT

```text
Create a Cursor project instruction file, preferably `.cursor/rules/medallion-pipeline.mdc` if the repository supports Cursor rules.

The rules should enforce:

* Python code follows clean, readable conventions.
* PySpark transformations should be explicit and understandable.
* SQL should be formatted consistently.
* Avoid unnecessary abstractions.
* Do not silently drop bad records.
* Data-quality failures must be observable.
* Preserve Bronze data as raw as possible.
* Silver is responsible for validation/quality enrichment.
* Gold contains business-ready data.
* Use explicit schemas rather than relying blindly on inference where practical.
* Avoid hardcoded environment-specific paths.
* Configuration should be centralized.
* Functions should have clear responsibilities.
* Add useful logging.
* Include error handling.
* Code should be testable.
* Do not introduce unnecessary dependencies.
* Do not modify unrelated files.
* Before changing existing code, inspect it and explain the proposed change.
* Never claim code has been tested unless it was actually tested.
* When a requirement is ambiguous, identify the ambiguity before implementing.
* Prefer small incremental changes.
* Maintain documentation when implementation decisions change.

Also include a rule that generated code must be reviewed against the assignment requirements before being considered complete.

Create `cursor-workflow/project-context.md`, `cursor-workflow/spec.md`, and `cursor-workflow/cursor-rules-or-instructions.md` documenting how these instructions are being used.
Do not generate the actual pipeline implementation yet.
```

## AI RESPONSE SUMMARY

Created medallion-pipeline.mdc (alwaysApply) and cursor-workflow project-context, spec, cursor-rules-or-instructions.

## WHAT I ACCEPTED

Accepted always-on boundaries, no silent drops, config discipline, never claim tested unless run.

## WHAT I CHANGED

Minor polish in later phases only.

## WHAT I REJECTED

Rejected hardcoding personal paths or delete-bad-rows guidance.

## VALIDATION

Rule applied in subsequent coding prompts.

## FINAL DECISION

**Accepted**.

---

# Prompt 5 — task-breakdown.md

## PROMPT SENT

```text
Create `cursor-workflow/task-breakdown.md`.

Break the project into small implementation tasks that can be completed and validated independently.

Use these major phases:

1. Repository/documentation setup
2. Sample data generation
3. Bronze ingestion
4. Silver completeness validation
5. Silver uniqueness validation
6. Silver type validation
7. Silver referential integrity
8. Silver quality metrics
9. Gold sales by product
10. Gold revenue by customer
11. Gold customer segmentation
12. Dashboard SQL
13. Database/schema setup
14. Tests
15. End-to-end validation
16. Debugging
17. Documentation
18. Final review

For every task provide:

* objective
* input
* output
* files involved
* dependencies
* validation criteria
* likely failure modes

Keep tasks small enough that each can be implemented and tested through a separate Cursor interaction.
```

## AI RESPONSE SUMMARY

Created task-breakdown.md with small tasks across 18 phases and validation criteria.

## WHAT I ACCEPTED

Accepted one-task-per-interaction style and Silver/Gold splits.

## WHAT I CHANGED

Delivery sometimes batched adjacent tasks (e.g. full Silver framework) while matching phase goals.

## WHAT I REJECTED

Nothing material rejected.

## VALIDATION

Used as roadmap; spec.md status updated as layers completed.

## FINAL DECISION

**Accepted**.

---

# Prompt 6 — README.md

## PROMPT SENT

```text
Create a complete `README.md` for this repository.

It must allow another engineer to understand and reproduce the project.

Include:

1. Project overview
2. Business problem
3. Architecture
4. Repository structure
5. Technology stack
6. Source schemas
7. Intentional data-quality issues
8. Data generation
9. Bronze layer
10. Silver layer
11. Quality checks
12. Gold layer
13. Dashboard
14. Testing
15. Configuration
16. Databricks setup
17. How to run the pipeline end-to-end
18. Expected outputs
19. Troubleshooting
20. Limitations
21. AI-assisted development workflow

Do not claim that something works unless it has been validated.

Make setup instructions executable and specific.
```

## AI RESPONSE SUMMARY

Created README.md with all 21 sections; executable setup; validation-scoped claims only.

## WHAT I ACCEPTED

Accepted section outline and do-not-claim-unvalidated constraint.

## WHAT I CHANGED

None required after that delivery.

## WHAT I REJECTED

Rejected claiming live Databricks workspace E2E without evidence.

## VALIDATION

Cross-checked against validate notes and pytest evidence.

## FINAL DECISION

**Accepted**.

---

# Prompt 7 — AI prompt-history files

## PROMPT SENT

```text
Create and maintain the following AI prompt-history files:

ai-prompts/data-generation.md
ai-prompts/bronze-layer.md
ai-prompts/silver-layer.md
ai-prompts/gold-layer.md
ai-prompts/dashboard.md
ai-prompts/debugging.md
ai-prompts/documentation.md

For every significant Cursor interaction documented, use this structure:

# Prompt N

## PROMPT SENT

Record the actual prompt used.

## AI RESPONSE SUMMARY

Summarize what Cursor proposed/generated.

## WHAT I ACCEPTED

Explain which suggestions were accepted and why.

## WHAT I CHANGED

Explain what was modified after reviewing Cursor's output and why.

## WHAT I REJECTED

Explain suggestions that did not fit the requirements and why.

## VALIDATION

Explain how the output was tested/verified.

## FINAL DECISION

State whether the output was accepted, modified, or rejected.

Important:
Do not fabricate AI interactions that did not occur.

Use the actual prompts and actual development history available in this repository/workflow.
```

## AI RESPONSE SUMMARY

Created ai-prompts/*.md from actual transcript prompts and recorded outcomes.

## WHAT I ACCEPTED

Accepted layer-organized history and mandated Prompt N sections.

## WHAT I CHANGED

Maintain by appending new Prompt N blocks for future significant interactions.

## WHAT I REJECTED

Rejected fabricating interactions not in the transcript.

## VALIDATION

Prompt texts extracted from transcript JSONL; outcomes checked against repo artifacts and debugging-notes.md.

## FINAL DECISION

**Accepted** — history files created from real interactions.

---

# Prompt 8

## PROMPT SENT

```text
Perform a final acceptance review of this repository against the original assignment requirements.
...
After producing the review, fix all reasonable FAIL/PARTIAL items.
Then rerun the relevant tests.
Finally produce: Final acceptance checklist; Tests executed and results; Remaining limitations; Files changed during final review.
```

## AI RESPONSE SUMMARY

Produced `acceptance-review.md` with PART A/B/C statuses; identified missing `tool-workflow.md`, `reflection.md`, `ai-usage-summary.md`, `testing.md`; created those artifacts; refreshed README/spec links.

## WHAT I ACCEPTED

Accepted closing documentation FAILs without changing working pipeline logic.

## WHAT I CHANGED

Added the four missing docs; updated README doc table and `cursor-workflow/spec.md` phase statuses; finalized acceptance checklist after pytest.

## WHAT I REJECTED

Did not invent a live Databricks workspace E2E claim.

## VALIDATION

`pytest tests/ -q` re-run after doc fixes (pipeline code unchanged).

## FINAL DECISION

**Accepted** — documentation gaps closed; acceptance review updated to final PASS where content now exists.
