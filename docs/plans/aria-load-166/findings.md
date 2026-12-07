# aria-load-166 findings

Spec: docs/specs/2026-12-07-aria-load-166.md. Plan: docs/plans/aria-load-166/plan.json.

Summary: (1) brachy SourceIsotopeName resolves to a canonical isotope (brachy_sources.json substring map, then a
fixed element-mass parse); Energy stores the canonical name; modality follows it. (2) courses_query drops Deleted
primary diagnoses and prefers Active. (3) FFF comes from the DimAddOn PrimaryFluenceMode add-on on the delivered
records (FFF wins per energy), with EnergyMode as fallback reading tokens of 1000 or more as keV.

Order: task-01 || task-02, then task-03, then task-04.

Guardrails: synthetic SYNTHETIC_/FAKE_ values only (the PHI gate flags the word DOB next to a date: reword);
LF line endings; open files with encoding="utf-8"; UV_PROJECT_ENVIRONMENT on a local disk; no Windows user-profile
path in tracked files (tests/test_repo_hygiene.py). Append your notes under `## <task-id>` only.
