# Tool Workflow — Cursor-Assisted Medallion Delivery

Reusable playbook for building data pipelines with Cursor (or similar coding agents) on this repository’s pattern.

## 1. Goals

- Keep **assignment requirements** and **design assumptions** explicit and separate.
- Implement in **small, reviewable increments**.
- **Validate before claiming success** (run generators, validate_* modules, pytest).
- Keep DQ failures **observable** (never silent deletes).

## 2. Standard loop

```text
1. Orient     → requirements-analysis.md + design-notes.md + Cursor rules
2. Scope      → one phase/task from cursor-workflow/task-breakdown.md
3. Prompt     → precise Cursor prompt (files, acceptance, constraints)
4. Review     → inspect generated code vs AC-* and medallion boundaries
5. Validate   → run layer validate_* / generator checks
6. Test       → pytest for the touched surface
7. Document   → update design/debugging/prompt history if decisions changed
8. Proceed    → next task only after evidence is green
```

## 3. Tooling map

| Tool / artifact | Role |
|-----------------|------|
| Cursor + `.cursor/rules/medallion-pipeline.mdc` | Always-on engineering constraints |
| `cursor-workflow/*` | Context, phased spec, task breakdown |
| `src/config.py` | Paths, schemas, thresholds (no personal absolute paths) |
| Layer `validate_*.py` | Intentional-defect / aggregation evidence |
| `pytest` | Deterministic regression suite |
| `ai-prompts/` | Prompt history for auditability |
| `debugging-notes.md` | Issue → root cause → fix → validation |

## 4. Prompting guidelines

- Ask for **design first** when rules are ambiguous (e.g. Gold filters, segmentation).
- Name **exact files** to create/change; forbid unrelated refactors.
- Require: “Do not claim tested unless you ran it.”
- After failures: paste terminal evidence; ask for root-cause fix, not symptom patches.

## 5. Validation gates (minimum)

| Gate | Command / check |
|------|-----------------|
| Data | Generator report: exact defect counts |
| Bronze | `python -m src.bronze.validate_bronze` |
| Silver | `python -m src.silver.validate_silver` |
| Gold | `python -m src.gold.validate_gold` |
| Dashboard | `python -m src.dashboard.validate_dashboard` |
| Suite | `pytest tests/ -q` |

## 6. Responsible use (summary)

- Treat AI output as **draft**; human owns acceptance.
- No fabricated validation results.
- Synthetic data only (no real PII).
- Do not commit secrets; config via env vars.
- Prefer smallest fix that restores correctness.

## 7. How to reuse on a new project

1. Copy the rule file pattern and workflow docs.
2. Rewrite requirements/design for the new domain.
3. Keep the same loop: analyze → design → implement → validate → test → reflect.
4. Maintain prompt history and debugging notes as first-class artifacts.
