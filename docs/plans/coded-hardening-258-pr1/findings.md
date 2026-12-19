# Findings: #258 PR 1 (coded predicate split, shared O3 probes)

- Spec: `docs/specs/2026-12-19-coded-hardening-258-pr1.md`
- Plan: `docs/plans/coded-hardening-258-pr1/plan.json`

Subagents read this file before exploring. When a task is done, append short findings under `## <task-id>`, and never
rewrite what is already here.

## Summary

- **task-01.** A standard values list that holds only placeholders ("Reference System..." / "Current ICD standard...")
  is no longer coded. The column keeps its `...Id` name and its String type, with no `varchar(32)` and no lookup FK.
  - There is one predicate, three functions in `src/base/o3_standard_value.py`: `is_placeholder_value`,
    `has_standard_values` (the naming predicate) and `is_coded`. Every consumer derives from them.
  - Migration fallout: the real 0001 `DiagStaging.PrimaryICDCodesWhenTreatingSecondaryId` copy toggle becomes a column
    rename.
- **task-02.** A new driver-free `src/sql/o3_probes.py` holds the step functions `check_version`, `check_visible`
  (Patient, then the lookup) and `check_coded_fk` (the FK must reference `NumericCode`). load-aria's preflight composes
  them.
- **task-03.** ingest-dicom uses the same steps through `O3Writer.schema_refusal()`: SHA only, no `phi_allowed`. It
  now prints the `MSG_O3` frame when the O3 connection fails.
- **task-04.** The docs.

## Verified before kickoff (orchestrator)

- **Coded counts** (MSSQL `coded_columns`) are measured at base and simulated after:
  - raw 2026 non-clean: 248 -> 236 (clean 236);
  - 2025 `_Fixed` non-clean: 162 -> 161;
  - packaged 2026 `_Fixed`: 218 in both modes.
- **Every placeholder-only attribute** across `_BUILDABLE` raw has `column_data_type == 'String'`, so its column is
  `varchar(max)` / `text`.
- **The simulated real 0001 script**, with the pair moved to `renames.columns`:
  - its catalog guard lists `('DiagStaging', 'PrimaryICDCodesWhenTreatingSecondaryId', 'varchar', -1, NULL, NULL, 1)`,
    so a #257-built database (`varchar(32)` plus FK) stops at the guard;
  - the rename itself is a bare `sp_rename`.
- **No release pair in `_PAIRS`** produces a same-name toggle under the new predicate.
- **The simulated draft** (2025 `_Fixed` -> 2026 `_Fixed`, `--phi-allowed`) moves only that one entry from `toggles`
  (12 -> 11) to `renames.columns` (6 -> 7). Real 0001 has no `relabels` section, and none is added.
- **`test_ac7` `due`** stays 12: renames are now 7, and no copy is seeded.
- **Base DDL at `273f101`** (scratchpad `base_ddl/`, not committed), default build `--clean --phi-allowed
  --include-patient-hash`:
  - MSSQL sha256 `ec217f34413e552e3d795894d145d5f21b2274cea16932d79b795d4a6ad3f62f`
  - PSQL sha256 `f109d531e8d2f83b97731e04a428f08b8ffa0c71aabc60bf57efddb3c3bb1aa5`

  The non-clean DDL of each `_BUILDABLE` schema was captured too. At head, the non-clean diff must be only the
  placeholder-only columns' type lines and their FK statements.

## Guardrails

- **One venv per worktree.** Use `UV_PROJECT_ENVIRONMENT=C:/Users/dico01/.venvs/py_o3-258-<task-id>`, set in the shell
  only (`uv sync --extra dev` once in the task worktree). Never use the shared `py_o3` venv, and never write the path
  into a tracked file.
- **Before pushing anything that reads generated DDL**, run the suite as
  `uv run --extra dev python -X utf8=0 -m pytest` with `PYTHONUTF8=0`.
- **2025 DDL goldens are never edited.** Decisions fixtures change only through `migration-draft`, and real 0001 only
  by the one-entry move.
- **SYNTHETIC_/FAKE_ data only.** Messages are fixed text.
- **No local Docker.** The `*_mssql.py` and `test_integration.py` tests must at least collect locally.
- **Vault:** [[two-validators-define-valid-differently-derive-dont-duplicate]].
