# Findings: load-aria test/QA patient exclusion (#162)

Spec: `docs/specs/2026-12-11-aria-load-test-patients.md` (decisions 1-18, acceptance criteria 1-18).
Plan: `docs/plans/aria-load-162/plan.json` (11 tasks, 6 groups).

Summary: a pure classifier (`src/aria_load/patient_class.py`, rules in `src/Resources/aria_maps/patient_class_rules.json`)
sorts each SQL-cohort patient into real / qa / archived / unsure by rules R0-R15 in order; only `real` loads. A local,
owner-only override file (`--exclusions`, default `./aria_exclusions.json`) excludes or includes MRNs. Counts go to
`--report`, MRNs only to `--private-report`; names never leave memory.

Guardrails for every task:
- Use `UV_PROJECT_ENVIRONMENT` pointing at a local-disk venv (Windows share venvs fail numpy).
- Lint tracked files only: `uv run --extra dev ruff check $(git ls-files '*.py')`.
- No 9-digit valid-MRN-shaped literal in any committed file: build such IDs at runtime (e.g. `"9" + "0" * 8`).
  Bash input with long digit runs is blocked by a hook.
- MRNs and IDs in tests: SYNTHETIC_/FAKE_. Plain invented names that must pass the person-style test live only in
  `tests/fixtures/patient_class_cases.json`.
- Names never reach stdout, stderr, reports, logs or exception messages.
- Every negative test asserts the specific rule/step that fired (no vacuous green).
- NumPy-style docstrings on new public APIs; SQL parameterized.
- Do not push.

Append your section below as `## task-NN` (files changed, decisions, gotchas). Append only.
