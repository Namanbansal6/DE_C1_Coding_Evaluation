# Spec — Cursor-Assisted Delivery

## Goal

Deliver a complete, testable Medallion pipeline and supporting artifacts for the e-commerce assignment, using Cursor as the primary AI-assisted development environment—without skipping analysis, design, or requirement traceability.

## Delivery phases

| Phase | Outcome | Status |
|-------|---------|--------|
| 1. Requirement analysis | `requirements-analysis.md` | Done |
| 2. Design + data model | `design-notes.md`, `data-model.md` | Done |
| 3. Cursor instructions | `.cursor/rules/medallion-pipeline.mdc` + `cursor-workflow/*` | Done |
| 4. Data generation | Seeded CSVs with required defect volumes | Done |
| 5. Bronze | Ingest + metadata + tables | Done |
| 6. Silver | Flags, checks, quality metrics | Done |
| 7. Gold | Three marts + trends | Done |
| 8. Dashboard SQL | ≥3 required query topics | Done |
| 9. Tests | pytest + `testing.md` | Done |
| 10. Remaining docs | README, DQ strategy, debugging, reflection, AI usage, prompt history, tool-workflow | Done — see `acceptance-review.md` |

## In-scope behaviors

- Explicit schemas on CSV read where practical.
- No silent drops of bad records in Bronze/Silver.
- Observable DQ (flags + metrics + logs).
- Centralized config; no machine-specific hardcoded paths.
- Idempotent full-refresh writes for entity/mart tables.
- Small, reviewable increments; docs updated when decisions change.

## Out of scope (unless assignment later requires)

- Real-time streaming ingestion.
- Enforcing PK/FK as database constraints (application-level validation only).
- Extra Gold marts beyond the three required.
- New third-party libraries beyond what is necessary for Spark/Delta/pytest.

## Definition of done (implementation)

Work is complete only when:

1. Behavior matches assignment requirements and documented assumptions.
2. Code has been reviewed against acceptance criteria in `requirements-analysis.md` §6.
3. Tests that were claimed have actually been executed.
4. README and remaining assignment documentation artifacts exist and reflect the final design.
5. Ambiguities encountered during build are recorded (assumption or open question)—not hidden in code.

## Agent operating rules (summary)

See `.cursor/rules/medallion-pipeline.mdc` and `cursor-rules-or-instructions.md`. Prefer incremental PRs/commits of meaning (when the user requests commits); do not implement the full pipeline in one unreviewed dump unless explicitly asked.
