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
