# #272 findings (shared by every task)

Read this before exploring. When done, append short findings, decisions and gotchas under `## <task-id>` (append
only).

## Contract

- Spec: `docs/specs/2026-12-23-272-deferred-findings.md` (decisions W1-W3, M1-M3, D1-D6, T1-T8; AC1-AC20).
- Plan: `docs/plans/272-deferred-findings/plan.json`. Your task's `criteria` are the contract. Never weaken one; if
  one cannot be met, stop and report what you tried, the observed value and why.
- Review record: `docs/plans/272-deferred-findings/plan-review.md`.
- Source of every item: issue #272 and `docs/plans/multi-value-coded-270/findings.md` (`review-*` sections).
- Out of scope: SP-2 (a new issue), #34, the 49 plain multi attributes.

## Guardrails (every task)

- **Venv.** Use your own venv: `UV_PROJECT_ENVIRONMENT=D:/DevCache/venvs/py_o3-272-<task-id>` on every `uv run`.
  Never use the repo `.venv` on U: (a network share), and never another task's venv.
- **Verify.** Run the full suite and `ruff check .` before you finish (the suite takes about 8 minutes).
  - If you touch code that reads DDL or files, also run
    `PYTHONUTF8=0 UV_PROJECT_ENVIRONMENT=... uv run --extra dev python -X utf8=0 -m pytest -q`.
  - Stage new test files (`git add <file>`) before the verification run: the hygiene scan reads tracked files only.
- **Files.**
  - The repo is LF (`* text=auto eol=lf`; `src/Resources/**` is `-text`). Check `git ls-files --eol` on edited files.
  - Stage files by name, never `git add -A`. `.dev-worktrees.json` and `SCOPE.md` are not committed.
  - Leave alone: the untracked `scripts/clinical_lattice_rerun.py`, `dry*.json`, `load_20_run*.json`,
    `docs/handoffs/*` in the main checkout.
- **Commits.** Commit with `git commit -F <file>` (a message file in the scratchpad).
- **Data.** SYNTHETIC_/FAKE_ test data only. Messages carry table, column and count names only, never a stored value
  or a patient identifier.
- **Fixtures.** Never edit the 2025 DDL goldens (`tests/fixtures/ddl/*.sql`). Decisions fixtures change only via
  `migration-draft`.
- **Byte identity.** The MSSQL DDL of `O3_20261106_Fixed`, the committed decisions files and the real 0001 migration
  script stay byte-identical (spec AC11, AC19).
- **No local Docker.** The container tests (`tests/test_*_mssql.py`, `tests/test_integration.py`) skip locally and run
  only in CI `integration.yml`.
- **Vault notes.**
  - [[for-system-time-all-skips-zero-length-history-rows]]: every `FOR SYSTEM_TIME` form skips the remover's
    zero-length stamp row; read `<ValueTable>History` directly.
  - [[temporal-history-table-test-and-teardown-traps]]: empty a history table with versioning OFF, the DELETE and
    versioning ON as separate batches; `sp_rename` works with versioning ON.

## Merge gates (orchestrator; user decision 2026-12-23)

- **Open the PR early.** Push and open the PR, labelled `integration`, right after task-01 and task-02 merge into
  `feat/272-deferred-findings`, so the container tests written without Docker get their first CI run early.
- **A red `integration.yml` run** is handled like a failing test (Step 2.4g): read the log, find the root cause, fix,
  re-run the local suite and push. Three failed attempts on the same failure means a 2.11 safe halt.
- **Before the auto-merge**, both must hold on the PR head SHA, or the run halts at 2.11 with no merge:
  - `gh pr checks <n> --required` all pass;
  - `gh run list --workflow integration.yml --branch feat/272-deferred-findings --json headSha,status,conclusion`
    shows a completed success run for that SHA.
- **Before merging**, a new issue for SP-2 is opened and linked from #272; the PR body says `Closes #272`.
- **Merge** with `gh pr merge <n> --squash`, without `--delete-branch`; then clean up by hand.

## Decisions Log

- 2026-12-23: branch fast-forwarded to origin/master `8feb01d` (#273, rt_dvh v0.11.0) before planning.
- 2026-12-23: plan committed after plan review (3 BLOCKING, 8 WARNING applied; see plan-review.md) and an advisor pass.
- 2026-12-23 (advisor): SP-3 widening simulated on the DDL-building tests (two-line patch, reverted): 517 passed, one
  failed, `test_psql_identifier_length.py::test_ddl_commands_on_mssql_is_not_checked`, which pinned that MSSQL accepts
  tables differing only in case. User decision: refuse, invert the test (task-05).
- 2026-12-23 (advisor): byte-identity baseline captured on `8feb01d` with
  `docs/plans/272-deferred-findings/gen_byte_identity.py` (run from the checkout root:
  `UV_PROJECT_ENVIRONMENT=... uv run --extra dev python -W ignore docs/plans/272-deferred-findings/gen_byte_identity.py <out-dir>`).
  Two runs gave the same bytes. Every later run must print exactly these lines:
  - `ddl_mssql.sql 333441 13a3a1ef907c10e1d677b77811ffb1a0ef8a6795b848a3b3e9839ce5a3cf87f1`
  - `ddl_mssql_clean.sql 333447 ad04cf53e254d690126d231115135e04d396e0eda3fd5af2ca324dedab627079`
  - `real_0001.sql 402524 43d42153caed7db9c615a4209fc96f510cb3de044fe29aa55806ad94b69ba17a`
- 2026-12-23 (Phase 2): tasks run one at a time (max 1 worktree): the machine killed a background full-suite run for
  low memory during planning, and two concurrent 8-minute suites would risk that again.

## task-01

- Files changed: `src/aria_load/o3_writer.py`, `src/dicom_ingest/o3_writer.py`, `tests/aria_load/test_value_sets.py`,
  `tests/test_dicom_value_sets.py`, `README.md`, `AGENTS.md`, `docs/specs/2026-12-22-multi-value-coded-270.md`,
  `docs/plans/multi-value-coded-270/findings.md` (two Decisions Log entries: W2 won't-fix, D4/N5 no change), and this
  file. Same set as the task's `files`.
- Writers: `_replace_set` and `_replace_device_sets` now run stamp + DELETE of every stored code not wanted (sorted),
  then INSERT of each wanted code not stored (loader's order). Lock statements, the equal-set short-circuit and the D8
  `set(stored) == set(last_written)` check are untouched.
- W2 comment sits above the `_find_sidecar` call in `_write_row` (the sidecar row is where `SharedValues` is read,
  before the lock `_write_sets` takes), naming both reasons.
- Tests: RED first (9 failures against INSERT-first), then GREEN. New tests: load-aria mis-cased `SYNTHETIC_abc` ->
  `SYNTHETIC_ABC` (UPDATE, DELETE, INSERT with params), two added + one removed (removals before both INSERTs, loader's
  order kept); ingest-dicom `_replace_device_sets` called directly with device `SYNTHETIC_DEV` (the real device code
  comes from the map, so the mixed-case code cannot go through `_run`). Re-pinned: 3 dicom order tests, 3 load-aria
  `["SELECT", "INSERT", "UPDATE", "DELETE"]` pins.
- Gotchas: `MemoryO3` compares codes byte-exactly (no collation), so the mocked tests pin the statement order, not the
  PK failure; the collation behaviour is task-02's container test. `tests/test_o3_writer_mssql.py` (~8, ~419 comments)
  is task-02's file, so its stale "INSERT, then stamp" comments are left to task-02.

## task-05

- Files changed: `src/api/workflow.py`, `src/cli.py`, `tests/test_ddl_name_collisions.py` (new),
  `tests/test_psql_identifier_length.py`, and this file. Same set as the task's `files`.
- `_NameRegistry.add` now raises on every case-insensitive collision in its namespace; the `value_table` keyword and
  the `(description, flag)` tuple are gone (nothing needed them). The early `if not value_tables: return` is gone, so
  `_check_value_table_names` runs on every build. The set of names registered is unchanged (the per-table PSQL
  constraint registries included; with no value table they register nothing). Docstrings (`_NameRegistry`,
  `_check_value_table_names`, `ddl_commands` Raises) state the widened rule. AGENTS.md is task-03's.
- `cli.py`: the `except ValueError` comment also names `UnicodeDecodeError` from reading the schema.
- Tests: `test_ddl_commands_on_mssql_is_not_checked` is inverted and renamed
  `test_ddl_commands_on_mssql_refuses_tables_differing_only_in_case` (names both tables). New file pins the MSSQL
  FK-name-equals-table-name collision, the MSSQL case-only collision, a PSQL `<T>History` collision, the registry,
  the packaged-schema matrix (6 schemas x clean x phi_allowed x include_patient_hash, one model per schema/clean pair,
  both dialects, about 4 s in all) and the reserved-history pin (names recorded by wrapping `_NameRegistry.add`, then
  compared with the `HISTORY_TABLE = dbo.<T>History` / `CREATE TABLE <T>History (LIKE ...)` statements of the
  generated DDL; `O3SchemaVersion` and `AriaSourceKey` reserve none).
- Gotchas: on PostgreSQL the existing `_check_psql_ddl_names` backstop (run from `create_tables`) catches a table named
  like another's `<T>History` before `_check_value_table_names` runs, with its own message, so the test asserts the
  build fails and calls `_check_value_table_names` directly for the widened check's message. Python's text-mode write
  on Windows turned an edited LF file into CRLF: write with `newline=''` or re-check `git ls-files --eol`.

## review-group-1 (task-01, task-05; 34e308b..d0bae8b): PASS

- AC15 mutations (reviewer): INSERT-first restored in both writers -> 10 failed; `_NameRegistry.add` value-table-only
  -> 7 failed; early return restored -> 5 failed; last history reservation dropped -> 2 failed. All reverted.
- W1-W1 (WARNING, fixed by the orchestrator): README :672/:822 and a 121-char test docstring rewrapped.
- W1-N3 (NOTE, deferred): no load-aria test with two removals plus an INSERT (an interleaving mutant survives there;
  the ingest-dicom two-removal test catches it).
- W1-N4 (task-03): AGENTS.md "Build-time name checks" sentence still narrow; task-03 owns it.
- W1-N5 (NOTE, deferred): spec #270 D6 and the #270 findings entry "Widening it is deferred" have no pointer to #272.
- W1-N6/N7/N8: notes only (duplicate case-only pin; matrix reports the first failure; PSQL backstop answers first).
