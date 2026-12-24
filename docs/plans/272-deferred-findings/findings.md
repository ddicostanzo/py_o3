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
- 2026-12-23 (Phase 2): the session branch was pushed and PR #274 opened (label `integration`) after task-02, before
  Step 2.6, so the container tests of task-02 run in CI early. The push used `CLAUDE_SKIP_TESTS=1`: the pre-push suite
  run was killed for low memory, and the pushed head `49d1e62` has the same tree as task-02's commit, on which task-02
  ran the full suite (6068 passed). integration.yml on `49d1e62`: 103 passed, incl. the four AC3 collation tests.
- 2026-12-23 (task-03): README's value-table column line named only `INT`; README was not in task-03's files, so the
  orchestrator added `INTEGER` for PostgreSQL in `fix(review)` c95181b. task-03's UTF-8-off run covered its nine DDL
  files (559 passed); the full suite in both modes is left to Step 2.6.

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

## task-02

- Files changed: `tests/test_o3_writer_mssql.py`, `tests/test_aria_load_mssql.py`, and this file. Same set as the task's
  `files`.
- Container tests (written without Docker; the first real run is CI `integration.yml`), each parametrized over
  `lower` (canonical code lower-cased) and `space` (canonical code plus one trailing space):
  - `test_a_collation_equal_stored_device_code_is_replaced` (ingest-dicom, last test of its module): a fresh Patient,
    RTCourse, RTTreatedPlan and XRT row per case (MRN / plan UID `SYNTHETIC_*_CI_<TAG>`); the bad Linac code is
    seeded by `_insert_device` under `SEED_USER`; `O3Writer.write_plan` runs with a `PlanFacts` (as the aria module's
    `_ingest_plan` does: no DICOM files), twice. Asserts per write: outcome PARTIAL with the two fixed reasons, stored
    set `== [linac]` in Python, `DATALENGTH == len(linac)`, `_assert_removed_by(history, seeded, HISTORY_USER)`, no
    history row for the canonical code, current row's HistoryUser is the writer's; the second write leaves history and
    the current row's `ValidFrom` identical.
  - `test_a_collation_equal_stored_race_code_is_replaced` (load-aria, after the changed-Race test): patient A, whose
    set is canonical White; the test DELETEs the set and INSERTs the bad White spelling (autocommit), then
    `--mrn-file` loads: Patient counts `updated` (not refused), set `== [white]`, DATALENGTH, HistoryUser is the
    loader's, `_assert_removed_by(Patient_RaceHistory, seeded, ARIA_HISTORY_USER)`; a second load counts `unchanged`
    and the history list is identical. The load leaves the canonical set, as the later sections expect.
- Both start with `_assert_case_insensitive`: `CONVERT(varchar(128), DATABASEPROPERTYEX(DB_NAME(), 'Collation'))`
  contains `_CI_` (the convert avoids relying on pyodbc's sql_variant handling).
- Stale order comments fixed: `tests/test_o3_writer_mssql.py` module docstring (~8) and ~419; also two docstrings in
  `tests/test_aria_load_mssql.py` (the changed-Race test's step 2, the ingest-dicom set replacement) that said INSERT
  first.
- Decisions: the ingest test appends at the end of its module because `test_writer_end_to_end_and_rerun` asserts the
  Delivery Device table holds exactly one row (shared module database); a new test before it would break that. No
  cleanup, no history teardown: nothing empties a history table. The aria seed replaces the whole set (DELETE then
  INSERT) rather than assuming it is canonical, so a failed earlier case cannot cascade.
- CI must confirm (no Docker here): the lookup FK accepts the lower-cased and the trailing-space seed (the spec says it
  does under the CI collation); pyodbc returns the trailing space of a `varchar` unchanged (so `seeded` compares equal
  to the history value); the stamp UPDATE and DELETE with an `nvarchar` parameter match the collation-equal stored
  row; the container's default collation is `_CI_`.

## task-03

- Files changed: `src/sql/data_model_to_sql/foreign_keys.py`, `src/sql/data_model_to_sql/table_generator.py`,
  `src/dicom_ingest/o3_writer.py`, `src/migrations/mssql_script.py`, `tests/test_value_table_names.py` (new),
  `tests/test_value_tables.py`, `AGENTS.md`, and this file. Same set as the task's `files`.
- `foreign_keys.py`: new `value_table_parent_column(parent)` and `value_table_primary_key_name(table, server)` (PK
  through the dialect identifier, quotes stripped, server type checked); `value_table_name` raises `ValueError` naming
  the column (and the table) when the column does not end with `Id`; a private `_identity_column_name` reads the
  parent's identity from `get_dialect(t).identity_column(parent).split()[0].strip('"[]')`, and
  `parent_foreign_key_text` uses it for the referenced column and `value_table_parent_column` for the FK column
  (both re-quoted with `q`; the statement text is unchanged, also for a 69-byte PostgreSQL parent). The `SQLDialect`
  protocol is untouched.
- Users of the functions: `ValueTableCreator.__init__` (lazy import extended; parent id, PK name, and
  `dialect.integer_type.upper()`: `INT` on MSSQL, `INTEGER` on PostgreSQL, D3), `mssql_script._Builder._plan` (guard
  column of a from-schema value table), `_rename_value_table` (both sides of the parent-id rename), `_object_names`
  (PK). `mssql_script.py` has no non-docstring `"PK_"` string left. `_plan` ~593-598 (a table's own identity) and
  `decisions.py` ~396 are left alone on purpose (other concepts).
- ingest-dicom constants: `_XRT_ID_COLUMN` is gone; `_XRT_IDENTITY_COLUMN = f"{XRT_TABLE}Id"` (used by
  `_SELECT_XRT_ROWS`, `_LOCK_XRT_ROW`) and `_XRT_PARENT_COLUMN = value_table_parent_column(XRT_TABLE)` (the four set
  statements). All six SQL constants are byte-identical (pinned as literal text). `_LOCK_XRT_ROW` was re-wrapped in
  parentheses over two lines (same string).
- Tests (`tests/test_value_table_names.py`, 51 tests, local builders, no import from another test module): function
  outputs and docstrings, D5 refusal, D2 (key element `Tag` with attribute `Tag_Tag`, so the creator really refuses
  `TagId`, case-insensitively), per-site output pins and per-site source checks (AST of the named functions and of the
  ingest constants' assignments), the identity split on both dialects (synthetic, XRT, a 69-byte parent), the PK name
  pinned equal between script and creator, an AST scan of `mssql_script.py` for `PK_` (docstrings excluded, the helper
  itself tested). Mutation check: reverting the ingest constant, the `_rename_value_table` / `_object_names` sites
  and the creator's PK to literals failed 5 tests; reverted.
- `tests/test_value_tables.py`: the 79-table pin is `<Parent>Id INTEGER NOT NULL` on PostgreSQL and `INT` on MSSQL.
- AGENTS.md: foreign_keys.py line, the `<Parent>Id INT NOT NULL` text (INT/INTEGER per dialect, the two functions,
  the `Id` suffix refusal) and the widened "Build-time name checks" sentence (closes W1-N4).
- Gotchas / not done: README.md line ~163 still says `<ParentTable>Id INT NOT NULL` without the PostgreSQL
  `INTEGER` (README is not in this task's `files`; left for the orchestrator). The tests/fixtures/ddl goldens hold no
  value table, so D3 changes none of them. Ruff's SIM300 autofix turned an assert into a Yoda-reversed long line:
  rewritten as a dict comparison.
- Byte-identity generator, before (master baseline) and after the change, identical:
  - `ddl_mssql.sql 333441 13a3a1ef907c10e1d677b77811ffb1a0ef8a6795b848a3b3e9839ce5a3cf87f1`
  - `ddl_mssql_clean.sql 333447 ad04cf53e254d690126d231115135e04d396e0eda3fd5af2ca324dedab627079`
  - `real_0001.sql 402524 43d42153caed7db9c615a4209fc96f510cb3de044fe29aa55806ad94b69ba17a`
- Verification: full suite 6120 passed, 125 skipped; UTF-8-off run of the nine DDL/migration/value-table files 559
  passed (not the full suite in that mode, as briefed); `ruff check .` clean.

## review-group-2

Wave review of task-02 + task-03 (`c8606ea..97d5a03`, opus, fresh context). Verdict PASS, no BLOCKING. Every task-02
criterion met; task-03 criteria 1-11 met, 12 (full suite in both UTF-8 modes) partly met, owed at Step 2.6.

- W2-W1 (CI): PostgreSQL `INTEGER` value-table DDL not yet loaded in the container; push and confirm integration on a
  head containing 3e68c25. Gate, handled before task-04 merges.
- W2-W2: full suite in UTF-8-off mode owed at Step 2.6.
- W2-W3 (`AGENTS.md`): an added line of 127 characters. Fixed (trivial).
- W2-N1 (`tests/test_aria_load_mssql.py`): "remover," alone on a docstring line. Fixed (trivial).
- W2-N2 (`findings.md`): added lines over 120. Fixed, except the generator command line in the Decisions Log, which
  stays one line so it can be copied.
- W2-N3 (`tests/test_value_table_names.py` ~145): `test_the_message_names_no_other_text` asserts only substrings.
  Deferred.
- W2-N4 (container tests): `DATALENGTH` tells only the trailing-space case apart; a part-way failure of the aria test
  leaves the bad spelling on patient A. Deferred (optional `finally` restore).
- W2-N5 (`tests/test_o3_writer_mssql.py` ~66): `XRT_ID = f"{XRT}Id"` built by hand on the test side. Deferred.
- W2-N6: `_identity_column_name` one-line docstring; allowed for simple helpers. No change.

## task-04

- Files changed: `src/migrations/mssql_script.py`, `tests/test_migration_value_tables_script.py`,
  `tests/test_migration_script.py`, `src/Resources/migrations/README.md`, and this file. Same set as the task's `files`.
- M1: `_plan_value_tables` has an `elif name in self.kept_vts and new_parent != parent` branch after the set-aside
  check. It refuses with `the kept <kind> name for <NewParent>.<Column> exceeds 128 characters (its parent <Old> is
  renamed)`, `<kind>` the first of table, history table, primary key, foreign key. The set-aside branch and the new one
  share `_Builder._over_long` (the set-aside message is unchanged). A renamed value table that is not kept is not
  checked (spec M1). Boundary pinned: with a 59-character parent the longest name is 127 and passes, 60 makes the FK
  129; 120 makes the history table first (table 125, history 132); 124 makes the table first.
- M2: `_check_rename_targets` runs at the end of `_plan_value_tables`, after the kept/added check (untouched). Targets
  come from `_rename_targets` (each renamed table and its history table, then each renamed value table's table,
  history table and PK, in the order of the from schema's value tables; recorded by `_rename_value_table` in
  `_vt_renames`). The present set is built with `setdefault` in a fixed order: from-snapshot tables and histories,
  value tables with history and PK, from-snapshot FKs not in `self.foreign_keys()[0]`, then `_owned_object_names()`.
  A target is skipped against the set only when it equals its own old name (per kind), and is then compared with the
  targets already claimed. Message: `<target> and <object> would have the same object name '<lower>': ...`.
- `_owned_object_names()` is module level (the creators' `table_name` / `foreign_key_name`,
  `ARIA_SOURCE_KEY_CONSTRAINTS`; literals `AK_NumericCode`, `O3SchemaVersion`, `AriaSourceKey`); the patient hash
  objects are always in it. One test pins all 13 names against the DDL of `O3_20261106_Fixed` with
  `include_patient_hash=True`, and one pins that `mssql_script.py` has no `aria_load` import.
- T1: the toggle test is parametrized per direction, `DecisionsError` and the whole copy-toggle sentence (old/new side).
  T2: `TestCatalogGuard` pins the `WHERE e.C IS NULL AND (... temporal_type <> 2 ... <Table>History ...)` line, the
  history join, and a table-level guard row per from-schema value table. T3: the filter in
  `test_drift_warning_for_every_surviving_or_renamed_coded_column` is now an assertion
  (`assert old.multi == col.multi`): no fixture flips a column, so it still never excludes one, but it fails if one
  does.
- Tests: `TestNameRefusals` (M1, 7 tests), `TestRenameTargetCollisions` (M2: dropped table, history target, unchanged
  value table's history / PK / table / case variant, FK that stays vs. FK in the drops batch, another renamed object's
  old name, value table target vs. table, set-aside target, 13 owned names, two targets equal, table target vs. a
  renamed value table's history / PK, fixed order), `TestRenameTargetsThatAreNotCollisions` (case-only `Foo` ->
  `FOO` with a value table, parent rename with value table, kept value table under a renamed parent, plain rename),
  `TestOwnedNames`. Mutations by hand (each caught): own-old exclusion removed, all FKs counted, target-vs-target
  dropped, history target off by one, PK target dropped, check order in M1 changed.
- Gotchas: the fixture column name comes from the attribute StringCode after the first `_` (underscores removed), so a
  synthetic table whose name holds `_` needs `_plain_table` (attribute code `T<n>_Note`) or `load_decisions` asks for a
  column rename. A same-kind exact collision cannot be built (diff pairs exactly); fixtures use case variants and
  cross-kind names. `self.foreign_keys()` is now called while the builder is constructed when a step renames anything
  (a refusal from it, `kept table ... references renamed table`, now comes from `_Builder.__init__`; same exception).
  The real 0001 step renames nothing, so the check returns before it.
- Byte-identity generator, before and after the change, identical to the baseline:
  - `ddl_mssql.sql 333441 13a3a1ef907c10e1d677b77811ffb1a0ef8a6795b848a3b3e9839ce5a3cf87f1`
  - `ddl_mssql_clean.sql 333447 ad04cf53e254d690126d231115135e04d396e0eda3fd5af2ca324dedab627079`
  - `real_0001.sql 402524 43d42153caed7db9c615a4209fc96f510cb3de044fe29aa55806ad94b69ba17a`
- Verification: full suite 6163 passed, 125 skipped (was 6120 after task-03); UTF-8-off run of
  `tests/test_migration_*.py` 600 passed, 45 skipped; `ruff check .` clean. The full suite in UTF-8-off mode stays
  with Step 2.6.

## review-group-3

Wave review of task-04 (`d03e5cd..f8cd866`, opus, fresh context). Verdict PASS, no BLOCKING; every task-04 criterion
met (T3 as a removal: the `assert old.multi == col.multi` is a fixture precondition, not a filter). Before it,
integration.yml passed on `d03e5cd` (the task-03 head; both container DDL loads), closing W2-W1.

- W3-N1 (`mssql_script.py`): "kept table ... references renamed table" is now raised in `_Builder.__init__`, before
  the `schemas_dir` and 253-limit errors `batches()` raised first. Same exception type; only which of two errors is
  reported changes. No change (noted here).
- W3-N2 (`mssql_script.py`, migrations README): "the renames run before anything is dropped", but the FK drops run
  first. Fixed (trivial): "before any table is dropped".
- W3-N3 (migrations README): the conservative-refusal sentence named only tables; value tables are refused the same
  way. Fixed (trivial).
- W3-N4 (`mssql_script.py` `_drift`): no unit test pins the flip exclusion `old_col.multi != col.multi` (a gap from
  before this task). Deferred.
- W3-N5 (`_owned_object_names`): owned FKs are compared even when the drops batch removes them; over-conservative,
  matches the spec. No change.

## task-06

- Files changed: `tests/schema_builders.py` (new), `tests/test_multi_value.py`, `tests/test_migration_diff.py`,
  `tests/test_dicom_o3_writer.py`, `tests/test_migration_value_tables_diff.py`,
  `tests/test_migration_value_tables_script.py`, `tests/test_value_tables.py`, `tests/test_migration_script.py`,
  `tests/test_migration_decisions.py`, `tests/test_coded_foreign_keys.py`, `tests/test_psql_identifier_length.py`,
  `README.md`, `src/dicom_ingest/o3_writer.py`, and this file. Same set as the task's `files`.
- T4: the packaged schema has 128 multi attributes (`allows_multiple_values`) and 79 multi-coded ones, with and
  without `--clean`, so 128 = 79 + 49 holds and is pinned. The flag-error test compares the whole message
  (`Unrecognized MoreThanOneValueAllowed flag ... on attribute 'Elem_Attr' of key element 'SYNTHETIC_Elem'`); the
  long-name test pins the shortened PostgreSQL FK name (`..._LongAtt_33ad9d66`) besides the 63-byte limit.
  `test_is_multi_coded_has_no_cache` is deleted.
- T5: only `_attr` and `_ke` were imported from `tests/test_migration_diff.py` (eight modules); `test_migration_diff`
  imports them back from `tests/schema_builders.py`. Siblings are imported as `from tests.x import`, as elsewhere.
  `tests/test_migration_script.py` also imports helpers from `tests/test_migration_decisions.py`; not in scope.
- T6: `RACE_STRING_CODE`, `RACE_COLUMN`, `RACE_VALUE_TABLE`, `CODED_FK_PARENT_TABLE` from `sql.o3_probes`.
- T7: `device_inserts` returns `sql_starting(...)` directly.
- T8: found by `git blame` (lines still attributed to f576c16 and over 120 characters, table rows excluded): README
  six paragraph/list lines (load-aria intro, Delivery device bullet, ingest-dicom run-order sentence, preflight
  intro, the `MSG_PRE_270` bullet, the access sentence) and one `o3_writer.py` docstring line. The `MSG_PRE_270`
  bullet's code span now wraps over two lines (renders as one space). Three README table rows stay long.
- Gotcha: `tests/test_rt_dvh_boundary.py` is parametrized per test file, so the new module adds one test id
  (`test_file_imports_rt_dvh_only_through_its_public_api[tests/schema_builders.py]`).
- Collect-only before/after: 6288 tests each; the only differences are
  `test_multi_value.py::TestIsMultiCoded::test_is_multi_coded_has_no_cache` (gone) and the new boundary id above.
- Verification: full suite 6163 passed, 125 skipped (675 s); `ruff check .` clean (ruff fixed one import order).

## review-group-4

Wave review of task-06 (`45a2b55..a6064d4`, opus, static only while the final suite ran). Verdict PASS; T4-T8 met.

- W4-W1 (README ~842): T8 rewrapped the verbatim `MSG_PRE_270` message bullet, splitting its code span;
  `tests/test_dicom_ingest_cli.py` matches each ingest message as a raw `` `{message}` `` substring of README, so the
  ingest list's own copy stopped counting (the test passed only through the load-aria preflight table row). Fixed
  (trivial): the bullet is one line again. Verbatim message bullets are exempt from T8, as their siblings already are.
- W4-N1 (`tests/test_multi_value.py` ~147): `RACE_COLUMN` is itself `column_name_for(RACE_STRING_CODE, True)`, so that
  check is self-referential; the literal pins live in `tests/test_o3_probes.py`. No change.
- W4-N2 (`tests/test_multi_value.py` ~174): the shortened FK name is a literal pin of current behaviour; intended.

## final-verification

- Full suite, default mode, on `a6064d4`: 6163 passed, 125 skipped (603 s).
- The background UTF-8-off full run was killed by the harness for low memory (not a failure); rerun in the foreground
  in two halves (see below).
- UTF-8-off full suite (`PYTHONUTF8=0 ... python -X utf8=0 -m pytest`) on `dd8360f`, foreground in two halves:
  `tests/aria_load tests/etl tests/test_[a-l]*.py` 4231 passed, 55 skipped; `tests/test_[m-z]*.py` 1932 passed, 70
  skipped. Total 6163 passed, 125 skipped, equal to the default-mode run.
- `ruff check .` clean. `gen_byte_identity.py` on `dd8360f` printed exactly the three baseline lines (ddl_mssql.sql
  333441, ddl_mssql_clean.sql 333447, real_0001.sql 402524, same sha256).
- Pushed with `CLAUDE_SKIP_TESTS=1`: the suite ran in both modes on this tree (a findings.md entry is the only change).

## review-loop-pass-1

One review round on PR #274 (head `081373f`): `/code-review high 274` (opus): no important findings. Spec axis plus
integration seams (opus, fresh context): PASS, no BLOCKING. No BLOCKING fix, so no verification pass.

- S-W1 (merge gate): the SP-2 issue and the deferred-findings issue are not open yet. Done before the merge (below).
- S-W2: the PR body is stale. Rewritten before the merge.
- S-N1: AC16/T8 exempts only table rows, but the verbatim `MSG_PRE_270` bullet (README ~842) stays one line
  (W4-W1). Decision: verbatim message bullets are exempt from T8 as table rows are, because
  `tests/test_dicom_ingest_cli.py` matches each message as a raw substring of README; their siblings are already
  one line each.
- S-N2 (`tests/aria_load/test_value_sets.py:4`): module docstring listed the old order. Fixed (trivial).
- S-N3 (`mssql_script.py` `_over_long`): unused `parent` parameter. Fixed (trivial).
- S-N4 (README): the README does not say that an MSSQL build with two tables differing only in case, or any other
  name collision, now fails. Deferred.
- I-N1 (`tests/test_ddl_name_collisions.py`, `tests/test_value_table_names.py`): private copies of `_attr`/`_ke`
  after T5, and `test_the_module_reads_no_other_test_module` forbids `tests.schema_builders`. Deferred.
- I-N2: name functions, owned sets, message templates and the writer order agree across tasks and docs. No change.
