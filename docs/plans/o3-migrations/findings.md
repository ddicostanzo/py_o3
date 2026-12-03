# Findings: O3 schema migrations (feature B)

Shared notes for every task. Read before exploring; append under `## <task-id>` when done (append only).

## Context
- Spec: `docs/specs/2026-12-03-o3-schema-migrations.md` (the contract; its "Spike results" section is verified
  SQL Server 2022 behavior — do not re-derive it).
- Plan: `docs/plans/o3-migrations/plan.json`; review log `plan-review.md`.
- Integration branch `feat/o3-migrations`; per-task branches `feat/<task-id>-o3-migrations`.
- Unit tests: `uv run --extra dev pytest -q --tb=short`. Container tests: `scripts/mssql_integration.sh` (~3 min,
  Docker); `scripts/` is gitignored, so `git add -f` new or changed files there.
- Pre-commit refuses more than 5 staged files: split commits. It runs ruff on changed files.
- PHI: no MRN, UID, ROI name or path in logs, output or messages; synthetic data uses `SYNTHETIC_`/`FAKE_`.
- Never edit `src/Resources/dvh_templates/` or raw `src/Resources/O3_*.json` downloads.
- A tmp-guard hook blocks deleting temp files outside your own scratch directory; create temp files with
  `mktemp -d` and remove them by literal path.
- Vault notes (read if your task touches them): `~/Documents/AI Vault/Engineering/Patterns/sql-server/`
  `temporal-history-table-test-and-teardown-traps.md`, `same-batch-alter-add-column-invisible-to-later-statement.md`,
  `mssql-server-image-doubles-as-pyodbc-test-client.md`, `on-update-cascade-multiple-cascade-paths-msg-1785.md`,
  `noexec-before-throw-suppresses-the-throw.md`, `try-convert-succeeds-while-changing-the-value.md`.

## Real 2025 -> 2026 pair facts (measured 2026-12-03)
- 7 renames, all with identical definitions: DVHCurve.CummulativeDVH, PatientInformation.AlchoholDrinksPerWeekId
  (-> HistoryOfTobaccoUseId), ProviderReportedToxicity.ToxictyCodingSystemId, RTCourse.InvolvesReirradiation and
  ReirradiationDosesEvaluated (case-only), RTTreatedPlan.AdaptationOrRevisionOPlanName.
- 12 toggles; 9 change varchar(max) -> int (HCO_* count/time-point columns), 1 decimal -> varchar (coded),
  2 keep varchar(max).
- No NumericCode matches more than one column. 2025 `_Fixed` cannot be built with `--include-lookup` (issue #20).

## task-01
- **Canonical flags:** `canonical_build_flags(*, clean=False, include_lookup=False, include_patient_hash=False,
  phi_allowed=False) -> str` in `src/api/workflow.py` (keyword-only; sorted names, `,`-joined, `""` for none).
  Migration code imports it from `api.workflow`; never build the string by hand.
- **Signature change:** `o3_schema_version_table(schema_file, sql_server_type, build_flags: str)`; `build_flags` is
  required (the canonical string, not booleans). The INSERT is now
  `INSERT INTO O3SchemaVersion (SchemaFile, SchemaSha256, BuildFlags) VALUES ('<file>', '<sha>', '<flags>');`. Single
  quotes in the flags are doubled. Column order: `SchemaFile, SchemaSha256, BuildFlags, AppliedAt`; MSSQL
  `BuildFlags varchar(256) NOT NULL`, PostgreSQL `BuildFlags text NOT NULL`.
- **cli.py** builds the string from `args.clean / include_lookup / include_patient_hash / phi_allowed`.
- **Files changed:** `src/api/workflow.py`, `src/cli.py`, `tests/test_workflow.py`, `tests/test_cli.py`,
  `tests/test_ddl_golden.py` (literal `'include_lookup'` / `'clean,include_lookup'`), `tests/test_o3_writer_mssql.py`
  (fixture passes `"phi_allowed"`, test asserts it), `scripts/mssql_integration.sh` (new `build flags` check per load:
  2025 `include_patient_hash,phi_allowed`, 2026 `include_lookup,include_patient_hash,phi_allowed`).
- **Out-of-plan file:** `tests/test_o3_2026_ddl.py::test_fixed_ddl_identical_with_and_without_clean` compared whole DDL
  with and without `--clean`; the recorded flag now differs (`'clean'` vs `''`), so it asserts that as the only
  difference. Later tasks that touch the version INSERT must keep it consistent.
- **Gotcha:** the goldens in `tests/fixtures/ddl/` are unchanged (they end at the DVHIngestSource FK; the version
  statements are appended by the test from `o3_schema_version_table`).
- **Gotcha:** ruff (pre-commit) flags unsorted imports in touched test files; keep `canonical_build_flags` first in
  `from api.workflow import (...)`.
- Results: unit 1172 passed / 4 skipped; `scripts/mssql_integration.sh` passed (4 DDL loads x BuildFlags check, 4 writer tests).
