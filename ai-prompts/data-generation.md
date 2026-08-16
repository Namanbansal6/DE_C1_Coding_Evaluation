# AI prompt history — Data generation

Source of truth: Cursor agent transcript for this workspace (`645cd0f7-52f1-41bd-8c0a-465bc6cc4b48`), session dated **2026-08-16**.

Only interactions that actually occurred are listed. Accepted/changed/rejected reflect the human workflow (continuing to the next task, re-running commands, or requesting fixes).

---

# Prompt 1

## PROMPT SENT

```text
Implement the sample data generation component.

Create:

`src/data_generation/generate_sample_data.py`

and:

`src/data_generation/DATA_GENERATION_NOTES.md`

Requirements:

Generate:

* approximately 10,000 customers
* approximately 100,000 orders
* approximately 500 products

Use realistic synthetic data.

The generated data must satisfy the assignment's intentional quality issues exactly:

CUSTOMERS:

* 50 NULL email values
* 10 duplicate customer_id rows

ORDERS:

* 100 NULL customer_id values
* 200 NULL product_id values
* 50 orphan customer_id values
* 30 orphan product_id values
* 20 duplicate order_id rows

Make the generation deterministic using a configurable random seed.

Do not use real personal/customer information.

Ensure valid records are internally consistent:

* order customer IDs normally reference customers
* order product IDs normally reference products
* quantities and prices are sensible
* total_amount is derived appropriately
* dates are realistic
* customer segments use Premium/Standard/Basic
* order status uses Pending/Completed/Cancelled

The intentional bad records should be added deliberately and documented.

Add CLI arguments/configuration for:

* output directory
* random seed
* row counts

Add validation at the end of generation that reports:

* generated row counts
* number of intentional nulls
* number of duplicates
* number of orphan keys

Do not merely generate the files; verify that the requested quality issues actually exist.

After implementation:

1. Review the code against the assignment.
2. Run the generator.
3. Inspect the generated statistics.
4. Fix any mismatch.
5. Tell me exactly what was validated.

Do not claim successful validation unless you actually run it.
```

## AI RESPONSE SUMMARY

Cursor implemented `src/data_generation/generate_sample_data.py` and `DATA_GENERATION_NOTES.md`: deterministic CLI (`--output-dir`, `--seed`, row counts), clean generation then disjoint intentional defects, CSV write with empty=NULL, post-write validation report and non-zero exit on mismatch. Synthetic names/emails only.

## WHAT I ACCEPTED

Accepted the modular generator, exact defect counts, seed-based determinism, and built-in validation reporting—matched assignment DQ volumes and reproducibility needs.

## WHAT I CHANGED

No substantive product changes after the first successful run. Later tests reused the same generator APIs without rewriting generation logic.

## WHAT I REJECTED

Nothing material rejected. Exact per-defect counts were prioritized over a vague ~700 bad-rows total; that trade-off was documented.

## VALIDATION

Generator run with seed 42; validation asserted customers 10010, orders 100020, products 500, and exact null/dup/orphan counts. Later covered by `tests/test_data_generation.py`.

## FINAL DECISION

**Accepted** after successful generation validation.
