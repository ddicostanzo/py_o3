# Findings: load-aria #165

Spec: docs/specs/2026-12-05-aria-load-165.md (amends docs/specs/2026-12-04-aria-load.md). Plan: plan.json here.

Summary: XRT Energy moves to the O3 format (X06, X10FFF, E06; kV kept as <n>kV; protons P070-226; whole numbers
rounded half up; FFF matched on the unrounded energy; numeric ordering). The Patient natural key stays MRN; a
resolved Patient whose stored PatIDS is not exactly the run's value refuses the patient ('PatIDS differs from this
run'). PatientInformation.AgeAtRecord is computed with rules.age_years.

Environment: UV_PROJECT_ENVIRONMENT must point at a local-disk venv (C:/Users/dico01/.venvs/...). Write files
with LF endings. Synthetic SYNTHETIC_/FAKE_ values only. Baseline: tests/aria_load + test_docs_commands 834 passed.

Append your task's findings below under `## <task-id>` (append only).
