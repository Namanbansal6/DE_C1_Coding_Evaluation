# Cursor Rules / Instructions — Usage Guide

## What was created

| Artifact | Purpose |
|----------|---------|
| `.cursor/rules/medallion-pipeline.mdc` | Project rule file (`alwaysApply: true`) loaded into Cursor agent context for this repo |
| `cursor-workflow/project-context.md` | Short orientation for humans and agents |
| `cursor-workflow/spec.md` | Phased delivery spec and definition of done |
| This file | Explains how the instructions are applied day-to-day |

## Why `.cursor/rules/` (`.mdc`)

This repository supports Cursor project rules. Rules under `.cursor/rules/*.mdc` with YAML frontmatter are the preferred mechanism for persistent agent guidance (vs. one-off chat reminders).

`medallion-pipeline.mdc` is set to **`alwaysApply: true`** so medallion, DQ, and change-discipline constraints apply across Python, SQL, docs, and tests—not only when a specific file is open.

## What the rule enforces (checklist)

- Readable Python; explicit PySpark; consistent SQL formatting
- No unnecessary abstractions or dependencies
- No silent drops of bad records; DQ failures observable
- Bronze raw / Silver validate / Gold business-ready
- Explicit schemas; centralized config; no hardcoded env paths
- Clear function responsibilities; logging; error handling; testability
- Inspect-then-explain before edits; small increments; no unrelated file churn
- Never claim tests passed unless run
- Call out ambiguity before implementing
- Keep documentation in sync with decision changes
- **Review generated code against assignment requirements before calling work complete**

## How to use in Cursor

1. Open this repo as the Cursor workspace root (`DE_C1_Eval`).
2. Confirm the rule appears under project rules (Cursor Settings → Rules, or the rules picker).
3. Prefer prompts that reference phase intent, e.g. “Implement Bronze ingest only; follow design-notes and the medallion rule.”
4. For each increment: agent proposes change → user reviews → tests run when claimed → docs updated if assumptions shift.
5. Before closing a feature: explicitly ask the agent to **trace acceptance criteria** (`AC-*` in `requirements-analysis.md`).

## Relationship to other docs

```text
Assignment requirements
        │
        ▼
requirements-analysis.md  ←── acceptance criteria
        │
        ├── design-notes.md / data-model.md  ←── technical decisions
        │
        └── .cursor/rules/medallion-pipeline.mdc  ←── agent enforcement
                    │
                    └── cursor-workflow/*  ←── how we work with Cursor
```

If design decisions change, update `design-notes.md` / `data-model.md` / `requirements-analysis.md` assumptions **and** keep the `.mdc` rule aligned if a boundary changed (e.g. Gold filter policy).

## What not to do

- Do not bypass the rule by asking the agent to “just delete bad rows” or hardcode local absolute paths without config.
- Do not treat chat-only instructions as a replacement for the committed `.mdc` file.
- Do not mark the pipeline complete without the assignment requirement review step.

## Implementation note

No pipeline application code is generated as part of this workflow-setup step. Implementation should proceed only on the next explicit user instruction, phase by phase per `spec.md`.
