# Plan review: multi-value-coded-270

## Round 1 (fresh-context Opus reviewer, 2026-12-22)

6 BLOCKING, 12 WARNING, 6 NOTE. Lenses: scope, engineering, DX (the CLI and decisions format). Design was skipped:
no screens or UI copy.

| Lens | Task | Finding | Severity | Edit made |
|---|---|---|---|---|
| Eng+Scope | task-05 | The probe's no-row/error behaviour and message reuse were unspecified; hidden test files: `test_dicom_ingest_cli.py`, `aria_fakes.py` | BLOCKING | criterion 1 rewritten: `RACE_COLUMN_SQL`, reuse of `VISIBLE_SQL`/`CODED_FK_SQL`, `MSG_PRE_270`, fail closed; fakes criterion added; both files added; deps changed to [task-01] (group 2); task-06 depends on task-05 |
| Eng | task-06, task-07 | "passes with the switch on and off" could not be met (module-scoped schema fixtures, existing pins) | BLOCKING | replaced by: new-path tests build their schema inside the test with the fixture; existing tests migrate in task-09 (files moved there) |
| Eng+Scope | task-09 | Missing files (`test_o3_2026_ddl.py`, `etl/test_loader.py`, `fixtures/ddl/README.md`, `dicom_ingest/o3_writer.py`, the new test files) and the `test_o3_2026_ddl` rewrite rule | BLOCKING | files added; criteria for the rule-6 columns via `required`, the 4 raw-only Energy value tables, the dead `_UPDATE_EBRT` |
| Scope | task-01 | D2's flag validation was not wired to model build | BLOCKING | `src/api/data_model.py` added; criterion: O3DataModel and `py-o3 -i` fail on `SYNTHETIC_maybe` |
| Scope | task-01/02 | Parent-FK name format unspecified | BLOCKING | `parent_foreign_key_name` returns `fk_<VT>_<Parent>` via `dialect.identifier` |
| Eng | plan | Integration gate not enforced | BLOCKING | `metadata.pr_labels`, `metadata.merge_gates` (gh run list check, push and open the PR before the review round) |
| Eng | task-04 | Too big | WARNING | split: task-04 (create/keep/drop, guards, counts) and task-12 (renames, flips, set-aside, refusals) |
| Eng | task-06 | Too big | WARNING | split: task-06 (owned sets) and task-13 (shared set, SharedValues) |
| Scope | task-03 | `required` and missing flips were open | WARNING | criteria: required False on non-multi; required-only change gives no diff; a flip without an entry is refused; value lists by code |
| Eng | task-04 | Flip and rename details | WARNING | task-12 criteria: set-aside names, copy drops old storage, versioning ON |
| Eng | task-02 | Drift room in the DDL criteria | WARNING | 79 tables, exact columns, literal NO ACTION, LIKE vault note named |
| Eng | task-01 | Sentinel pin path | WARNING | reads `o3_probes.PACKAGED_SCHEMA_FILE` |
| Eng | task-10 | AC18 container fixtures | WARNING | generated in tmp_path at test time |
| Scope | task-04/10 | Stray files | WARNING | `migrations/cli.py`, `scripts/mssql_integration.sh` and `tests/test_integration.py` dropped |
| Eng | 04/06/07 | No PHI/message criterion | WARNING | added to tasks 04, 05, 06, 07, 12, 13 |
| Eng | 10, 11 | UTF-8 gate only in task-09 | WARNING | added to tasks 10 and 11 |
| Eng | plan | Container signal arrives after the review | WARNING | merge_gates: open the PR before the review round |
| Eng | task-10 | Run-time 253 recheck | WARNING | named in the task-10 container criterion |
| — | — | 6 NOTEs: 13535 on a concurrent newer commit fails loud; the 30-min integration timeout; task-09 size; no group overlap after the fixes; no DEFAULT on any multi column; the decisions loader has no unknown-key check (covered by the missing-flip refusal) | NOTE | none |

## Round 2 (fresh-context Opus re-review, 2026-12-22)

All six round-1 BLOCKINGs are resolved. The edits surfaced 3 new BLOCKING and 3 WARNING findings, all applied:

| Lens | Task | Finding | Severity | Edit made |
|---|---|---|---|---|
| Eng | task-10 | Restricted-login positive controls lack SELECT on Patient_Race | BLOCKING | criterion: grant it, plus the AC15 not-visible case |
| Eng+Scope | task-03 | migration-draft bytes pinned by `expected_draft_20250128_to_20261106.json` (flips key and column order) | BLOCKING | criteria: flips written only when present, after backfills; multi entries keep their column position; draft byte-identical with the switch on and off (fixture not edited) |
| Eng+Scope | task-09 | `tests/etl/test_etl_offline_only.py` table map lacks value tables | BLOCKING | file and criterion added to task-09 |
| Eng | task-05 | Two more order pins; probe position relative to `_CLOCK_SQL` | WARNING | pins named; order stated |
| Eng | task-03 | Other ColumnDef constructions | WARNING | new fields default False |
| Eng | 02/03/06 | One source for `required` | WARNING | `AttributeToSQLColumn.required` (task-02), read by 03 and 06 |

## Advisor review (2026-12-22), applied

- Per-task venvs `D:/DevCache/venvs/py_o3-270-<task-id>` in every command.
- The switch fixture restores itself, and new-path tests run in-process only. No `src` cache depends on the switch:
  checked `lru_cache` in `coded_values.py` and `dialects`, and `cached_property` in `O3KeyElement`.
- task-06 carries the shared set in `shared_sets` without writing it; task-13 writes it.
- `merge_gates`:
  - `integration.yml` re-runs on `synchronize`;
  - a red run is a 2.4g failure with three attempts;
  - `gh pr checks --required` must pass;
  - merge with `gh pr merge --squash`, without `--delete-branch`.

## Round 3 (last re-review, 2026-12-22): 1 BLOCKING, 5 WARNING, 1 NOTE, all applied

| Task | Finding | Severity | Edit |
|---|---|---|---|
| task-06/09/13 | `MemoryO3` (`aria_fakes.py`) cannot serve value-table statements; `test_runner.py` would break at the flip | BLOCKING | task-06 criterion extends `MemoryO3`; file added to tasks 09 and 13 |
| 01/06/07/08 | Caches of an `is_multi_coded` result would outlive the fixture | WARNING | no-cache criterion |
| task-04 | Value-table CREATE source | WARNING | rendered by `ValueTableCreator`, pinned equal to `ddl_commands` |
| all | venv on ruff and utf8 commands | WARNING | every `uv run` prefixed |
| task-05 | Probe step 2 on no row or error | WARNING | `MSG_NOT_VISIBLE` |
| task-13 | Shared-set count and type | WARNING | criterion added |
| task-06 | `O3Row` defaults | NOTE | `sets` and `shared_sets` default to empty |
