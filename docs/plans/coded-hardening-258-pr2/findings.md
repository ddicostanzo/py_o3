# Findings: #258 PR 2 + #262 (coded-column hardening, deferred findings)

- Spec: `docs/specs/2026-12-21-coded-hardening-258-pr2.md` (REVIEWED)
- Plan: `docs/plans/coded-hardening-258-pr2/plan.json` (the contract; review record in `plan-review.md`)
- Base: `4e474a0` (origin/master, rt_dvh v0.9.0)

Subagents read this file before exploring. When a task is done, append short findings under `## <task-id>`, and never
rewrite what is already here.

## Read first: where the plan overrides the spec

**The plan wins over the spec.** Two spec sentences are stale:
- **`tests/mssql_logins.py`.** The spec says it is "the first `tests.*` helper import" in the container modules. It is
  not: `tests.dicom_ingest_fixtures`, `tests.test_dicom_ingest_cli` and `tests.aria_load.sql_script` are already
  imported. task-07 resolves every `from tests.x import name`.
- **D6.** It lists `tests.*` helpers as a limit that remains. Plain from-imports of `tests.*` names are now checked.
  Only attribute chains through a `tests.*` alias remain out of scope.

## Summary

**#258 PR 2 + #262 in one PR.** It changes no generated DDL and no migration fixture.

| Task | What |
|---|---|
| task-01 | `_check_flags` requires `include_lookup` (exact message pinned); the run-time 253 guard (50001) and the pre-COMMIT count check (50002, exact text pinned); `_kept_lookup_fks`; `_membership` without its dead branch; the `_drift` docstring; `SnapshotError` |
| task-02 | `StandardValueCodes` refuses a coded attribute whose `string_code` is shared; O3_ absent from the message; a preflight `MSG_SCHEMA` test |
| task-03 | The ingest-dicom setup `try` is narrowed; `O3Unreachable` is raised outside the `except`; `probe_conn` keys on statement objects |
| task-04 | `REFERENCE_SYSTEM_MARKER`; the fix-tool prefixes pinned by a test; `column_name_for(..., has_values)`; the `named` rename; docstring order |
| task-05 | The `RULES_LITERALS` guard over every function, with `NOT_CODED_FUNCTIONS = {'_fold', 'classify_plan'}`; `RowSchema.attribute_of` |
| task-06 | Container tests: both 253 checks, the `COVERED_ELSEWHERE` map, `JOIN_TOTAL`, the accepted-code control, BIN2; a local test module for the database-free parts |
| task-07 | `tests/mssql_logins.py`; the `_insert` refusal; `attribute_of`; the NumericCode negative; the shell FK name; patch targets and `tests.*` imports in the name checker |
| task-08 | `--include-lookup` dropped from `tests/`; the `DEPRECATION_TESTS` hygiene test |
| task-09 | The migrations README (guards, recovery, required flag), AGENTS.md, README |

## Guardrails

- **Venvs.** One venv per worktree on a local disk: `UV_PROJECT_ENVIRONMENT=<local-disk>/.venvs/py_o3-258pr2-<task-id>`,
  set in the shell only. Create it with `uv venv --python 3.13`, then `uv sync --extra dev`. `export` does not persist
  between bash calls, so set it in each call. Never write the path into a tracked file.
- **DDL.** Before pushing anything that reads generated DDL, run the suite with `PYTHONUTF8=0` and
  `uv run --extra dev python -X utf8=0 -m pytest`.
- **Fixtures.** The 2025 DDL goldens and every migration fixture (real and synthetic) are never edited.
- **Data.** SYNTHETIC_/FAKE_ data only. Every message is fixed text naming no stored value or code.
- **No local Docker.** The container modules must collect locally; pyodbc imports in the venv.
- **Staging.** Stage files by name.
- **Vault.** [[string-agg-concat-over-bin2-columns-throws-collation-conflict]]: collate both sides of a BIN2 comparison.
  The py_o3 note says NumericCodes are reused across versions, so match on StringCode.
