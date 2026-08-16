# Silver Validation Framework Design

Status: **implemented** (see `create_silver_tables.py` and `data-quality-strategy.md`)

Business logic is included as a fifth family (`05_quality_business_logic.py`) per implementation request; overall PASS requires type + completeness + uniqueness + RI + business.

Aligns with: Bronze (`bronze.*` + `_corrupt_record` + metadata), `design-notes.md`, `data-model.md`, `requirements-analysis.md`.

---

## 1. Principles (from Bronze + assignment)

| Principle | Implication |
|-----------|-------------|
| Bronze already typed CSVs with PERMISSIVE + `_corrupt_record` | Silver does **not** re-parse CSV; it validates landed Bronze rows |
| Bad rows are flagged, not deleted | Silver row count = Bronze row count per entity |
| Four first-class checks | Completeness, Uniqueness, Type, Referential integrity |
| Observable DQ | Per-row status + failed checks + reasons; aggregate metrics table |
| Gold later | Uses `quality_check_result = PASS` only (existing assumption) |

**Out of scope for this Silver framework slice (unless you ask to include it):** business rules (enums, qty > 0, total_amount consistency). Those remain documented assumptions for a later optional pass so the four assignment checks stay clearly identifiable.

---

## 2. Pipeline position

```text
bronze.customers / orders / products
        │
        ▼
Silver validators (Type → Completeness → Uniqueness → RI)
        │
        ▼
silver.customers / orders / products   (all rows + quality columns)
silver.quality_metrics                 (per check aggregates)
```

**Validation order (execution):**

1. **Type** — catch corrupt / unsafe typed rows first  
2. **Completeness** — required fields present  
3. **Uniqueness** — PK appears once  
4. **Referential integrity** — non-null FKs resolve to parents  

Order does not drop rows; it only makes metrics and reasons easier to interpret (e.g. NULL FK fails Completeness distinctly from Orphan RI).

---

## 3. Per-row quality contract

Every Silver entity row keeps all Bronze business + lineage columns and adds:

| Column | Type | Meaning |
|--------|------|---------|
| `dq_type_pass` | BOOLEAN | Passed type validation |
| `dq_completeness_pass` | BOOLEAN | Passed completeness |
| `dq_uniqueness_pass` | BOOLEAN | Passed uniqueness |
| `dq_referential_pass` | BOOLEAN | Passed RI (`true` if N/A for entity) |
| `failed_checks` | ARRAY&lt;STRING&gt; | Check IDs that failed (e.g. `COMP_EMAIL`, `RI_CUSTOMER_ORPHAN`) |
| `failure_reasons` | ARRAY&lt;STRING&gt; | Human-readable parallel reasons |
| `quality_check_result` | STRING | `PASS` \| `FAIL` |
| `dq_details` | STRING (JSON) | Structured evidence (dup counts, null vs orphan, corrupt snippet) |
| `silver_run_id` | STRING | Silver transform run id |
| `silver_processed_ts` | TIMESTAMP | When Silver flags were applied |

**Overall status rule (hard):**

```text
quality_check_result = PASS
  iff dq_type_pass
  AND dq_completeness_pass
  AND dq_uniqueness_pass
  AND dq_referential_pass
  AND dq_business_pass
```

Any failed check → `FAIL`. Rows are **never** deleted.

---

## 4. Check catalog (four families)

### 4.1 Type validation (`TYPE_*`)

**Goal:** Catch rows unsafe for downstream transforms **before** treating values as trustworthy typed data.

| Check ID | Entity | Fail when |
|----------|--------|-----------|
| `TYPE_CORRUPT_RECORD` | all | `_corrupt_record` IS NOT NULL |
| `TYPE_PK_NULL` | customers / orders / products | Primary key column IS NULL (cannot uniquely identify / join safely) |
| `TYPE_CORE_NULL_UNEXPECTED` | orders | Optional refinement: if row is otherwise populated but a core typed field needed for joins is null **and** not explained by intentional completeness defects — **not used for generator null FKs**; those are Completeness |

**Practical Bronze reality:** Invalid CSV tokens often become SQL `NULL` under PERMISSIVE mode, with the raw line in `_corrupt_record`. Therefore:

- Corrupt line → **Type fail** (`TYPE_CORRUPT_RECORD`) with reason including truncated corrupt payload.
- Intentional NULL `email` / NULL FKs from the generator → **not** Type fails; they are Completeness (and RI for null FKs — see §4.4).
- Null primary key (should be rare) → Type fail (`TYPE_PK_NULL`) because uniqueness/RI cannot be applied safely.

`dq_type_pass = true` iff no `TYPE_*` check fails for that row.

---

### 4.2 Completeness (`COMP_*`)

| Check ID | Entity | Rule |
|----------|--------|------|
| `COMP_EMAIL` | customers | `email` IS NOT NULL |
| `COMP_CUSTOMER_ID` | orders | `customer_id` IS NOT NULL |
| `COMP_PRODUCT_ID` | orders | `product_id` IS NOT NULL |

**Not completeness:** `payment_date` null (schema-nullable; existing assumption).

`dq_completeness_pass = true` iff all applicable `COMP_*` pass.

---

### 4.3 Uniqueness (`UNIQ_*`)

| Check ID | Entity | Rule |
|----------|--------|------|
| `UNIQ_CUSTOMER_ID` | customers | `count(*) over (partition by customer_id) = 1` |
| `UNIQ_ORDER_ID` | orders | `count(*) over (partition by order_id) = 1` |
| `UNIQ_PRODUCT_ID` | products | same pattern (consistency; no injected dups expected) |

#### Duplicate policy (explicit)

| Decision | Choice |
|----------|--------|
| Which rows fail? | **All rows** in a duplicate key group (`dup_count > 1`) |
| Why not “keep one survivor”? | Assignment requires flagging quality issues, not silently choosing a winner in Silver; Gold excludes all `FAIL` rows to avoid double-counting |
| Evidence preserved | `dq_details` includes `{"duplicate_key": <id>, "dup_count": N, "dup_rank": k}` where `dup_rank` is `row_number()` ordered by `ingestion_timestamp`, then stable tie-breakers (`customer_name` / `order_date`, etc.) |
| Are any rows in the group “valid” for uniqueness? | **No.** Every member gets `dq_uniqueness_pass = false` |

Example: `customer_id=42` appears twice → both rows fail `UNIQ_CUSTOMER_ID`; both remain in Silver with evidence.

Null PK rows: already Type-failed; uniqueness treats null PK as fail as well (`dup_count` among nulls may be >1) — still flagged, not deleted.

---

### 4.4 Referential integrity (`RI_*`) — NULL vs orphan distinguishable

Applies to **orders** only. Parents = Bronze/Silver customer and product **key sets** (distinct `customer_id` / `product_id` present in parent tables — including duplicate parent keys’ ID values).

| Check ID | Fail when | Meaning |
|----------|-----------|---------|
| `RI_CUSTOMER_NULL` | `customer_id` IS NULL | Missing FK (completeness overlap — still recorded under RI for distinguishability in RI metrics) |
| `RI_CUSTOMER_ORPHAN` | `customer_id` IS NOT NULL AND not in parent customer ids | Broken reference |
| `RI_PRODUCT_NULL` | `product_id` IS NULL | Missing FK |
| `RI_PRODUCT_ORPHAN` | `product_id` IS NOT NULL AND not in parent product ids | Broken reference |

**Distinguishability rules:**

- A row can fail **Completeness** (`COMP_CUSTOMER_ID`) **and** `RI_CUSTOMER_NULL` — same fact, two lenses. Metrics report both so Completeness % and RI-null % are visible.
- Orphans never use the `*_NULL` check IDs.
- `dq_referential_pass = false` if any `RI_*` fails; else `true`.
- Customers/products: `dq_referential_pass = true` (N/A), `failed_checks` has no `RI_*`.

**Parent set note:** Use distinct IDs from `bronze.customers` / `bronze.products` (or Silver parents if already built). Duplicate parent rows do not remove the ID from the set; orphan means “ID value absent entirely.”

---

## 5. Quality metrics output

Table: `silver.quality_metrics` (overwrite per Silver run, or append-by-`silver_run_id` — prefer **overwrite latest run snapshot** plus optional history append; implement as overwrite of current metrics table for simplicity unless you prefer append).

| Column | Type | Required |
|--------|------|----------|
| `check_name` | STRING | yes — e.g. `COMP_EMAIL`, `UNIQ_ORDER_ID`, `RI_CUSTOMER_ORPHAN`, `TYPE_CORRUPT_RECORD`, plus family rollups `COMPLETENESS`, `UNIQUENESS`, `TYPE`, `REFERENTIAL`, `OVERALL` |
| `entity` | STRING | yes |
| `total_records` | BIGINT | yes — rows evaluated (usually entity row count) |
| `passed_records` | BIGINT | yes |
| `failed_records` | BIGINT | yes |
| `pass_percentage` | DECIMAL(5,2) | yes — `passed/total*100` (0 if total=0) |
| `execution_timestamp` | TIMESTAMP | yes — UTC |
| `silver_run_id` | STRING | yes — lineage |

**Rollup rows:** For each entity, emit family-level metrics where “pass” means the corresponding `dq_*_pass` is true, plus `OVERALL` from `quality_check_result`.

---

## 6. Entity applicability matrix

| Check family | customers | orders | products |
|--------------|:---------:|:------:|:--------:|
| Type | ✓ | ✓ | ✓ |
| Completeness | email | customer_id, product_id | none → `dq_completeness_pass=true` |
| Uniqueness | customer_id | order_id | product_id |
| RI | N/A pass | null + orphan for both FKs | N/A pass |

---

## 7. Consistency with existing project

| Existing artifact | How Silver design matches |
|-------------------|---------------------------|
| Bronze preserves nulls, dups, orphans | Silver flags them; does not clean |
| `_corrupt_record` | Primary Type signal |
| Intentional defects (50/10/100/200/50/30/20) | Map cleanly to COMP / UNIQ / RI_NULL / RI_ORPHAN |
| design-notes Gold = PASS only | Unchanged; all duplicate-group rows FAIL uniqueness → excluded from Gold |
| Config / no hardcoded paths | Reuse `src.config`, `get_spark()` from Bronze |
| Local parquet / Databricks Delta | Same write-format detection as Bronze |

**Small refinements vs earlier design-notes (to confirm):**

1. Split RI into `*_NULL` vs `*_ORPHAN` check IDs (stronger than a single `RI_CUSTOMER`).  
2. Add `failure_reasons` + JSON `dq_details` (not only `quality_flags`).  
3. Defer business-rule checks so the four assignment checks stay primary.  
4. Metrics column names match your requested vocabulary (`check_name`, `total_records`, `passed_records`, `failed_records`, `pass_percentage`, `execution_timestamp`).

---

## 8. Proposed modules (implementation later)

```text
src/silver/
  SILVER_DESIGN.md          # this document
  checks.py                 # pure check builders (Type/Comp/Uniq/RI)
  transform.py              # apply checks → Silver tables
  metrics.py                # aggregate quality_metrics
  run_silver.py             # CLI / Databricks entry
  validate_silver.py        # assert flags + metrics vs known defects
```

---

## 9. Confirmation checklist

Please confirm or adjust:

1. **Duplicate policy:** flag **all** rows in a duplicate PK group (recommended).  
2. **RI null vs orphan:** separate check IDs as above (recommended).  
3. **Business rules:** defer to a later optional pass (recommended for clarity).  
4. **Metrics:** overwrite `silver.quality_metrics` each Silver run (vs append history).  
5. **NULL FK double-counting:** allow both `COMP_*` and `RI_*_NULL` on the same row (recommended for distinguishable metrics).

After you confirm, implementation will follow this design only.
