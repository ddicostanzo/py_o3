# #270 findings (shared by every task)

Read this before exploring. When done, append short findings, decisions and gotchas under `## <task-id>` (append
only).

## Contract

- Spec: `docs/specs/2026-12-22-multi-value-coded-270.md` (decisions D1-D15, acceptance criteria AC1-AC23).
- Plan: `docs/plans/multi-value-coded-270/plan.json`. Your task's `criteria` are the contract. Never weaken one; if
  one cannot be met, stop and report what you tried, the observed value and why.
- Review record: `docs/plans/multi-value-coded-270/plan-review.md`.

## The temporary switch

- `base/o3_standard_value.py` holds `_MULTI_VALUE_STORAGE` (False). `is_multi_coded` is always False while it is
  off, so every existing test keeps passing.
- New-path tests turn it on per test with the `multi_value_storage` fixture (tests/conftest.py). They build their
  model, `RowSchema` and snapshot inside the test, never from a module-scoped fixture. They run in-process only: a
  subprocess such as `py-o3` never sees the switch.
- No other module reads the switch, and nothing caches an `is_multi_coded` result.
- task-09 removes the switch and the fixture, and migrates the existing tests.

## Guardrails (every task)

- **Venv.** Use your own venv: `UV_PROJECT_ENVIRONMENT=D:/DevCache/venvs/py_o3-270-<task-id>` on every `uv run`.
  Never use the repo `.venv` on U: (a network share), and never use another task's venv.
- **Verify.** Run the full suite and `ruff check .` before you finish.
  - If you touch code that reads DDL or files, also run
    `PYTHONUTF8=0 UV_PROJECT_ENVIRONMENT=... uv run --extra dev python -X utf8=0 -m pytest -q`.
  - Stage new test files (`git add <file>`) before the verification run: the hygiene scan reads tracked files only.
- **Files.**
  - The repo is LF (`* text=auto eol=lf`; `src/Resources/**` is `-text`). Check `git ls-files --eol` on edited files.
  - Stage files by name, never `git add -A`. `.dev-worktrees.json` and `SCOPE.md` are ignored via `.git/info/exclude`.
  - Leave alone: the untracked `scripts/clinical_lattice_rerun.py`, `dry*.json`, `load_20_run*.json`,
    `docs/handoffs/*`.
- **Commits.** Commit with `git commit -F <file>` (a message file in the scratchpad).
- **Data.** SYNTHETIC_/FAKE_ test data only.
  - Messages carry table, column and count names only, never a stored value or a patient identifier.
- **Fixtures.**
  - Never edit the 2025 DDL goldens (`tests/fixtures/ddl/*.sql`).
  - Decisions fixtures change only via `migration-draft`.
- **No local Docker.** The container tests (`tests/test_*_mssql.py`, `tests/test_integration.py`) skip locally and
  run only in CI `integration.yml`.
- **Vault notes.**
  - New FKs are `ON DELETE NO ACTION ON UPDATE NO ACTION`: a cascade fails on SQL Server with Msg 1785
    ([[on-update-cascade-multiple-cascade-paths-msg-1785]]).
  - When emptying a temporal history table, run versioning OFF, the DELETE and versioning ON as separate batches;
    renames work with versioning ON ([[temporal-history-table-test-and-teardown-traps]]).
  - A PostgreSQL `<T>History` is a `LIKE` copy that matches only at creation, so value tables get their history only
    through `table_suffix` ([[like-including-all-guarantees-column-order-once]]).

## Merge gates (orchestrator, Steps 2.7-2.10; user decision 2026-12-22)

- **Open the PR early.** Push and open the PR, labelled `integration`, right after task-10 and task-11 merge into
  `feat/270-multi-value-coded`, before the review round.
- **A red `integration.yml` run** is handled like a failing test (Step 2.4g): read the log, find the root cause, fix,
  re-run the local suite and push. Three failed attempts on the same failure means a 2.11 safe halt.
- **Before the auto-merge**, both must hold on the PR head SHA, or the run halts at 2.11 with no merge:
  - `gh pr checks <n> --required` all pass;
  - `gh run list --workflow integration.yml --branch feat/270-multi-value-coded --json headSha,status,conclusion`
    shows a completed success run for that SHA.
- **Merge** with `gh pr merge <n> --squash`, without `--delete-branch`; then clean up by hand.

## Decisions Log

- 2026-12-22: plan committed as `893cd16` after three plan-review rounds and an advisor pass.
- 2026-12-22 (scope addition, review-group-3 W1): `src/migrations/decisions.py` refuses every same-name
  coded/plain toggle ("same-name toggle has no DDL mapping"). D11/AC18 need a same-name plain->multi `new_empty` (and
  `copy` when empty) toggle, so task-12 relaxes that refusal for a toggle whose multi side has a `flips` entry.
  `decisions.py` joins task-12's file set. Corrected after task-12: a same-name toggle is never in `diff.flips`, and
  the spec refuses a `copy` toggle with a multi side, so the relaxation is "a side is multi and the toggle entry is
  decided `new_empty`" (no `flips` entry); every other same-name toggle stays refused.
- 2026-12-22 (review-group-3 W2): the ingest-dicom lock is per XRT row by identity (list the plan's rows, then
  `UPDLOCK, HOLDLOCK` on `RTTreatedPlanDetailsXRTId = ?` before each set read), not a HOLDLOCK on the unindexed
  `RTTreatedPlanId`, which took range locks on the whole XRT table until the plan committed.

## task-01

- The flag lives on `O3Element.more_than_one_value_allowed` (JSON `MoreThanOneValueAllowed`). `allows_multiple_values`
  reads it; the error text is `Unrecognized MoreThanOneValueAllowed flag <repr> on attribute <name> of key element
  <name>`. `is_multi_coded` short-circuits on the switch first, so a bad flag is not read while the switch is off (the
  model build still validates every flag).
- Validation runs in `O3DataModel._create_key_elements` (shared by `__init__` and `from_dict`), so every construction
  path is covered.
- `py-o3 -i` printed a traceback for the new `ValueError` (the CLI caught only FileNotFound, JSONDecode and KeyError).
  `src/cli.py` (not in the plan's file list) now catches `ValueError` after those and prints `Error: Invalid input
  schema: ...`, exit 1. Test: in-process `cli.main`.
- Real schema, switch on: 79 multi-coded with and without clean; Patient Race is `StringCode` `Patient_Race`
  (ValueName `Patient Reported Race`, column `RaceId`), so the sentinel test finds it by string code, not value name.
- `value_table_name` / `parent_foreign_key_name` are in `foreign_keys.py`; no import cycle (it imports only
  helpers/sql modules, `base/` does not import it).
- The full suite takes about 11 minutes locally; run it in the background.

## review-group-1 (task-01, commit 0ee494f): PASS

- No BLOCKING or WARNING findings. The `src/cli.py` `except ValueError` (outside the plan's files) is accepted: a
  criterion needs `py-o3 -i` to fail with the message.
- Deferred NOTEs (for the PR's hardening issue):
  - `cli.py:98`: the comment is narrower than the clause, which also catches `UnicodeDecodeError`.
  - `value_table_name` silently accepts a column with no `Id` suffix.
  - Weak test assertions in `test_multi_value.py`: line 85 (substring), line 171 (`> 79`), line 188 (length only),
    lines 151-152 (`hasattr`).
  - `test_multi_value.py` imports helpers from `test_migration_diff`.

## task-08

- `TargetMapping` keeps `key_element` (the O3 key element) and `table` (the table the columns land in). A multi-coded
  attribute gets its own mapping `TargetMapping("Patient", "Patient_Race", {"RaceId": alias})`; mappings are now keyed and
  sorted by (key element, table), so the parent table's mapping sorts before its value tables. `ETLRunner` is unchanged:
  its `-- Patient` header repeats once per table and the line is `-- Patient_Race.[RaceId] <- [alias]`.
- The duplicate-target check stays per mapping, so two entries for one attribute collide on `Patient_Race.[RaceId]`.
- `is_multi_coded` is called per entry; the table name comes from `value_table_name` (the one name builder). The loader
  is MSSQL-named like before (no PostgreSQL shortening).
- Tests: `TestMultiCodedValueTables` in `tests/etl/test_loader.py` (sweeps all 79 multi-coded attributes of the 2026
  fixed schema, plus a runner render check). The MagicMock-model tests never hit the switch-on path.
## task-05

- `sql/o3_probes.py`: `check_race_value_table(cursor)`, constants `RACE_STRING_CODE`, `RACE_COLUMN` (`column_name_for`),
  `RACE_VALUE_TABLE` (`value_table_name`), `RACE_COLUMN_SQL` (`SELECT COL_LENGTH(?, ?)`), `MSG_PRE_270`. One message
  covers both rebuild cases (a Patient `RaceId` column, and no FK on `Patient_Race`); the grant case reuses
  `MSG_NOT_VISIBLE` with `Patient_Race`. The probe is unconditional (not behind the switch).
- Order: load-aria runs it after the coded FK and before `_CLOCK_SQL`; ingest-dicom after its coded FK. A missing row, or
  a SQL error, fails the step closed.
- Fakes: any fake that lists its own answer rows must now answer `COL_LENGTH` (NULL) too, or the unanswered statement
  returns no row and the probe refuses with `MSG_PRE_270` (fail closed). `aria_fakes.o3_answers` got `race_column` and
  `race_fk`; the `sys.foreign_keys` answer is now a callable keyed on the first bound parameter (the parent table),
  so `coded_fk=False` and `race_fk=False` are independent. `invisible="Patient_Race"` is the grant case.
- Outside the plan's file list: `tests/test_docs_commands.py` (the preflight message count pin 13 -> 14, because
  `preflight.MSG_PRE_270` is a re-exported `MSG_*`).
- Container tests (`test_o3_writer_mssql.py`, `test_aria_load_mssql.py`) call `check_visible` / `check_coded_fk`
  directly and are unaffected; the race probe has no container test yet (the rebuilt DDL from task-0x is needed). 
## task-02

- Exposed names (tasks 03, 04, 06 read these):
  - `AttributeToSQLColumn.required` (`not nullable`, every attribute, follows `phi_allowed`) and
    `AttributeToSQLColumn.is_multi_coded`.
  - `KeyElementTableCreator.multi_coded_attributes` (uncached; a list of `AttributeToSQLColumn`, attribute order) and
    `KeyElementTableCreator.value_table_creators()`.
  - `ValueTableCreator(sql_server_type, parent_table_name, column: AttributeToSQLColumn)` in `table_generator.py`
    with `table_name`, `parent_table_name`, `column_name`, `parent_id_column`, `primary_key_name`, `sql_table()`. It
    imports `value_table_name` inside `__init__` (foreign_keys imports table_generator).
  - `foreign_keys.parent_foreign_key_text(value_table, parent_table, sql_type)` (the parent FK statement, NO ACTION
    both dialects); the lookup FK stays `CodedForeignKey(value_table, column, sql_type)`.
  - `workflow.value_table_creators(model, sql_type, phi_allowed)`, `create_value_tables(...)` (dict by value table
    name), `value_table_parent_foreign_keys(creators, sql_type)`, `_check_value_table_names(...)`.
- DDL order: key-element tables, value tables, lookup (+ INSERTs), optional patient hash, relationship FKs, parent FKs,
  coded FKs (value-table pairs in place), owned tables. `create_tables` is unchanged (key-element tables only).
- The value table's parent id column is literally `INT` on both dialects (the criterion text), not PSQL `INTEGER`.
- `coded_columns` swaps the pair in place, so order and count are unchanged: 218 on 2026 _Fixed with the switch on and
  off; 236 on the raw 2026 file; no name collision on any buildable schema (clean or not, both dialects, with and
  without PHI), switch on.
- Collision check (`_check_value_table_names`) raises only when a value-table object is involved, so a switch-off
  build or an existing synthetic model cannot start failing. MSSQL: one object namespace (tables, history tables, PK
  and FK names), compared ignoring case. PSQL: relation namespace after shortening plus per-value-table constraint
  names; the older `_check_psql_ddl_names` also includes value tables, PK index names and parent FKs.
- Synthetic-model gotcha: a column name drops only the first `_` segment of the attribute string code, so attribute
  `X_Plan_Tag` gives column `PlanTagId`. For value table `P_Tag` use key element `P` and attribute `SYNTHETIC_Tag`.
- No dialect file or `sql/dialect.py` change was needed: the PK name comes from `dialect.identifier`, history from the
  existing `table_suffix`. `mssql_dialect.py` and `psql_dialect.py` are untouched.
- A PSQL `<T>History` for a value table is `LIKE` without constraints, so it has no PK (duplicates allowed in history,
  as D5's stamp-then-delete needs).

## review-group-2 (tasks 02, 05, 08; 9659d5a..cc43d13): PASS

- Switch off: the DDL is byte-identical to the base in all 32 combinations checked. With the switch on, every
  buildable schema builds.
- The integrated branch's full suite: 5851 passed, 110 skipped.
- **W1, a correction to the task-05 note above.** The race probe is unconditional, so before task-09/10 both writers
  refuse a database built from this branch's DDL (`Patient.RaceId` still exists). The container tests reach the probe
  through the full flow: `tests/test_o3_writer_mssql.py:157,215,249` and `tests/test_aria_load_mssql.py:260,524`.
  - They are not "unaffected": task-10 must fix them, as its criteria say.
  - Do not run `integration.yml` before task-09/10.
- N1 fixed: the `ValueTableCreator` docstring now cites `parent_foreign_key_text`.
- Deferred NOTEs:
  - N2: no test for the refusal of a value column named `<Parent>Id` (`table_generator.py:720`).
  - N3: the PSQL parent id is typed `INT`, while relationship columns use `INTEGER`.
  - N4: the sentinel pin uses a literal, not the `o3_probes` constants.
  - N5: `_check_value_table_names` reserves `<T>History` names for non-versioned owned tables.
  - N6: README and `o3_writer` line widths.

## task-07

- `coded_values.py`: `XRT_TABLE`, `DELIVERY_DEVICE_COLUMN` (`column_name_for`), `DELIVERY_DEVICE_VALUE_TABLE`
  (`value_table_name`), and `delivery_device_is_multi()`. Only the attribute is cached (`_delivery_device_attribute`,
  one extra clean model load per process, separate from `standard_value_codes()` on purpose: a test clears that cache
  and repoints `O3_SCHEMA_PATH`); the `is_multi_coded` answer is asked on every `_update_ebrt` call.
- `o3_writer._update_ebrt`: switch off keeps `_UPDATE_EBRT` byte for byte. Switch on: one `SELECT RTTreatedPlanDetailsXRTId
  ... WITH (UPDLOCK, HOLDLOCK) WHERE RTTreatedPlanId = ?` takes all the plan's XRT rows (no rows: the old "no EBRT row
  for plan, skipped" warning), then per row a set read, INSERT if missing, then stamp (UPDATE HistoryUser) and DELETE of
  each other code in sorted order. An equal set issues no write. The one lock SELECT precedes every set read (D9), rather
  than one lock per row.
- The writer opens no UPDATE of `RTTreatedPlanDetailsXRT` on this path; the stamp UPDATE targets the value table.
- Tests: `tests/test_dicom_value_sets.py` (scripted cursor that keeps the stored sets). Existing dicom tests untouched.
## task-06

- `rows.py`: `ValueTable(table, name, parent_column, column, required)` (frozen) comes from `ValueTableCreator`
  (`table_name`, `parent_id_column`, `column_name`) and `AttributeToSQLColumn.required`; nothing rebuilds a name.
  `RowSchema` API for task-13: `value_tables(table)`, `value_table(table, column)`, `is_multi(table, column)`,
  `value_table_names()`, `required_multi_columns(table)`, `coded_set(table, column, value)` (None, a name or several ->
  de-duplicated tuple of codes, first-occurrence order). Multi columns are in `column()` / `attribute_of()` but not in
  `specs()` / `required_columns()`. `RowSchema` reads `is_multi_coded` once in `__init__` (like `specs`); no
  module-level value, no `lru_cache`.
- `O3Row.sets` / `O3Row.shared_sets` (dict column -> tuple of codes, default `{}`, after `skip_reason`). `_make_row`
  is the only splitter; `TABLE_COLUMNS` and the builders are untouched. `sets` has a key for every loader-owned multi
  column of the table, an empty tuple when the loader has no value (that is what empties a stored set). `shared_sets`
  holds `DeliveryDeviceId` of the XRT details (empty tuple for an unmapped machine). Only columns in `TABLE_COLUMNS`
  get a key: the plan has 11 value tables, the loader owns one.
- `missing_required_values` appends required multi columns whose set (in `sets` or `shared_sets`) is empty or absent;
  `required_column_gaps` checks `required_columns + required_multi_columns` against `TABLE_COLUMNS` and
  `NON_NULL_SOURCES`. No written table has a required multi attribute today (checked, PHI on and off).
- `o3_writer.py`: `_compare_and_update` no longer counts; it returns `(stored, updated_bool)` and `_write_row` counts
  `updated` when the UPDATE fired or a set changed, else `unchanged`. `_write_sets(cursor, row, o3_id) -> bool` runs
  after the parent INSERT/UPDATE and before the sidecar upsert: for a row with `sets` it issues one
  `SELECT 1 FROM <parent> WITH (UPDLOCK, HOLDLOCK) WHERE <identity> = ?` (once per row, before the first read; also for
  a just-inserted row, to keep one rule), then per set `SELECT <col> FROM <vt> WHERE <parent col> = ?`, INSERT of the
  missing codes (loader order), and for each stored code not in the set (sorted) `UPDATE <vt> SET HistoryUser = ? ...`
  then `DELETE`. Task-13 builds on `_write_sets`' lock and read, `RowSchema.value_table`, `O3Row.shared_sets` and the
  `AriaSourceKey.SharedValues` handling in `_compare_and_update`/`_insert` (the shared set must not go through
  `shared`).
- `aria_fakes.MemoryO3`: `values[value table][(parent id, code)] -> {"HistoryUser"}`, `removed` (table, parent id, code,
  HistoryUser at the DELETE: what history keeps as the remover), `seed_value(value_table, parent_id, code,
  history_user=...)`, `codes(value_table, parent_id)`. A repeated (parent id, code) INSERT raises `IntegrityError`.
  The `UPDLOCK` SELECT returns no rows. The new branches sit before the existing ones in `respond`.
- Tests build the model and `RowSchema` in each test (the file of 46 tests runs in about 15 s). The required multi attribute is a synthetic schema: the Fixed one with `AllowNullValues` "No" on one
  attribute, through `O3DataModel.from_dict(..., clean=True)`.
- No new `REFUSAL_*` / `SKIP_*` constant: the required refusal reuses `REFUSAL_REQUIRED`, so `test_docs_commands`
  pins are untouched.
- For task-09: three tests in `tests/aria_load/test_value_sets.py` need the switch to exist or be off, and fail or lose
  their meaning when it goes: `test_with_the_switch_off_there_are_no_value_tables`,
  `test_with_the_switch_off_every_row_has_empty_sets`, `test_nothing_caches_the_multi_result_across_schemas`. Delete
  them (or turn them into something else) there. The `env` fixture depends on `multi_value_storage`; drop that
  parameter.
- For task-13: with the switch on, the XRT `SharedValues` is NULL until task-13 writes the shared set (the shared
  column left the parent row, so `_insert` / `_compare_and_update` no longer see it).
## task-03

- Names task-04 and task-12 build on (all in `migrations/diff.py` unless noted):
  - `ColumnDef.multi` and `ColumnDef.required` (both default False). `required` is set only on a multi entry, from
    `AttributeToSQLColumn.required`. A multi entry has `nullable=True`, `default=None`, `text` rendered NULL, and keeps
    `coded=True`, `values`, `codes`, `sql_type` (`varchar(32)`).
  - A multi entry sits at its attribute's position in `TableSnapshot.columns` (`_snapshot_columns` merges
    `creator.multi_coded_attributes` back by attribute identity; with the switch off it is `creator.columns` as before).
  - Its two `ForeignKey`s are in the PARENT's `TableSnapshot.foreign_keys`, `table` = `value_table_name(parent, column)`:
    the lookup FK (`CodedForeignKey(value_table, column)`, `referenced_table` = `StandardValuesLookup`) and the parent
    FK (`parent_foreign_key_name`, `referenced_table` = parent, `text` = `parent_foreign_key_text`). So `fk_added` /
    `fk_removed` also list value-table FKs, whose `table` is not a key in `SchemaSnapshot.tables`.
  - `Flip(table, column, direction, old_codes, new_codes)`; `direction` is `"single_to_multi"` or
    `"multi_to_single"`. `table` is the NEW table name. `ColumnDiff.flips` (so `MigrationDiff.flips`, and
    `ValidatedDecisions.diff.flips`, with accepted table renames merged in as for every column list). A flip is not
    also a toggle, rename candidate, type, nullability or value-list change.
  - `Toggle.old_multi/new_multi` and `RenameCandidate.old_multi/new_multi` (defaults False, appended last).
  - `compare_columns`: when either side is multi it reports `type_category=None` and `new_nullable = old.nullable`.
  - Decisions: `FLIP_DECISIONS = ("new_empty", "copy", TODO)` in `decisions.py`; the file key is `flips`
    (`decisions.get("flips")`, absent means none), keyed (table, column) by the NEW table name. The draft entry is
    `{table, column, decision, reason, direction, from_codes, to_codes}` (the last three are information only, and are
    my names; validation ignores them).
  - Validation refusals (messages name the entry): `missing decision: add a flips entry for T.C (single -> multi; ...)`,
    `TODO decision/reason in flips entry T.C`, `invalid decision ... in flips entry`, `stale decision: flips entry`,
    `copy toggle T.a -> b is refused: its <old|new> side is multi ...`, `rename T.a -> b is refused: ... a rename and a
    flip in one step`, `stale decision: backfills entry T.C: it is a multi column ...`.
- Oracles passed on the first run with the switch on: the 2025 -> 2026 draft is byte-identical to
  `expected_draft_20250128_to_20261106.json` (on and off); the real 0001 validates unchanged (`REAL_FLAGS`:
  `phi_allowed`, `include_patient_hash`); the 5 multi-in-both columns whose `required` differs give no
  nullability or type item.
- Reading of the criterion "a rename and a flip of the same column": only a column rename candidate whose two sides
  differ in `multi` (a decided `rename`) is refused. A flip inside a table whose parent table is renamed is NOT refused
  (the flip is keyed by the new table name); task-12's script must cope with both in one step, or refuse it itself.
- **Gap (not fixed): the same-name plain <-> multi toggle.** D11 and a task-12 criterion need a same-name plain ->
  multi `new_empty` toggle to validate, but `decisions.py` (check_decisions, "change kind 'same-name toggle' has no DDL
  mapping") still refuses every toggle whose old and new column names are equal, and no task-03 criterion covers it. I
  left it alone. In `diff_table_pair` the coded-flag check stays ahead of the flip check, so that case is a Toggle
  (with `new_multi`/`old_multi` set), never a Flip. The planner must decide who relaxes the refusal for a multi side
  (task-12 does not own `decisions.py`).
- Not covered by a test of mine: with the switch on, the existing script generator was not run (task-04's).

## review-group-3 (tasks 03, 06, 07; ac10486..5a5dd02): PASS

- W1 (WARNING): `decisions.py` still refuses a same-name coded/plain toggle, so the D11 same-name plain->multi
  `new_empty` flip cannot be expressed. Owner: task-12 (Decisions Log).
- W2 (WARNING, fixed on the branch): ingest-dicom took `UPDLOCK, HOLDLOCK` with `WHERE RTTreatedPlanId = ?` (no index),
  i.e. serializable range locks on the whole XRT table for the plan's transaction. Now per row by identity, as
  load-aria locks a parent row. A load-aria/ingest-dicom run on the same plan can still deadlock; SQL Server picks a
  victim (1205), which fails loud and rolls back that plan or patient. task-11 notes it in the README.
- NOTE task-04: `fk_added` / `fk_removed` hold value-table FKs whose table is not a key of `SchemaSnapshot.tables`.
- NOTE task-12: a flip under a renamed parent (`Flip.table` is the new name; the old storage is under the old name):
  handle or refuse. A multi->single flip onto a NOT NULL single column has no backfill: refuse or handle.
- NOTE (test-only, deferred): the `coded_values._delivery_device_attribute` cache is not cleared on an
  `O3_SCHEMA_PATH` change; coded_values loads the model once more than needed.

## task-13

- Files: `src/aria_load/o3_writer.py`, `src/aria_load/rows.py` (docstrings only: `shared_sets` is written now),
  `tests/aria_load/test_value_sets.py`, `tests/aria_load/aria_fakes.py`.
- `O3Writer._write_sets(cursor, row, o3_id, previous) -> (changed, recorded)` now handles owned and shared sets under one
  `UPDLOCK, HOLDLOCK` parent-row SELECT (once per row; none when the row has no owned set and no non-empty shared set).
  Helpers `_read_set` and `_replace_set` (INSERT missing, then stamp + DELETE each other stored code, sorted) serve both.
- Shared rule per `row.shared_sets` column: an empty loader set touches nothing (and keeps the `SharedValues` entry); else
  read the stored codes; write only when the stored set is empty or `set(stored) == set(previous[column])` (a list);
  then record `sorted(wanted)`. A set ingest-dicom changed is left alone and its `SharedValues` entry is kept, even when
  it equals the loader's new set (today's single-column corner). `_write_row` merges `recorded` into the dict it hands to
  `_upsert_sidecar`; the compare path starts from `dict(previous)`, so a kept entry carries forward.
- A non-list `previous[column]` (the pre-#270 scalar form) counts as nothing recorded: a non-empty stored set is left
  alone; an empty one is written. Neither spec nor plan names a conversion (a database is rebuilt, not migrated).
- Counting: `_write_row` runs `_write_sets` before looking at `row_changed`; a shared-set-only write counts the XRT row
  `updated` with no `UPDATE RTTreatedPlanDetailsXRT`. No new refusal or warning text.
- Gotcha: `test_the_shared_set_is_carried_and_not_written` (task-06) pinned the opposite of this task and was replaced
  by `TestSharedDeliveryDeviceSet`; it is the only existing test changed.
- `MemoryO3` gained `replace_set` (what ingest-dicom does between runs) and `shared_values` (parsed sidecar
  `SharedValues`).
- Ingest-dicom (task-07) replaces the set without reading `SharedValues`, so ingest always wins; the load-aria side
  only reads the set it last wrote.
## task-04

- Files: `src/migrations/mssql_script.py` (modify), `tests/test_migration_value_tables_script.py` (create, 26 tests, about
  9 s). `decisions.py`, `diff.py` and every other source file are untouched.
- `_Builder` names task-12 builds on:
  - `_old_vts` (value table name -> (parent, multi `ColumnDef`) of the FROM snapshot), `created_vts` (value table name ->
    (parent, `ColumnDef`) the step creates), `dropped_vts`, `kept_vts` (value tables of a column `keep` removal).
  - `_stored(table, col)` is the one resolver of where a column's values are stored (value table and its value column for
    a multi entry, else the pair itself). `_convert` (all four `_count` calls) and `_drift` read through it, so a
    pre-check on a multi column reads and TABLOCKX-locks the value table and its history. No path in task-04's scope
    sends a multi column to `_count` (a multi entry never gets a type or nullability change and a `copy` toggle with a
    multi side is refused at validation), so the lock is pinned by calling `_convert` directly in
    `TestPreCheckRouting`; drift is warning-only and takes no lock, as for a single column (not changed).
  - `_identity(name)` builds the `int NOT NULL` id `ColumnDef` the snapshot does not list (used for the table-rename PK and
    for each value table's parent id in the guard).
  - `_value_table_fk(fk, removed, drops)` plans the FKs of an existing value table. A value table is never "touched" by a
    changed parent (parent identity does not change), so its FKs are NOT dropped and re-added with the parent's (the
    55 kept value tables see no DDL at all). Only a FROM FK the TO schema lacks is dropped; a kept column keeps its parent
    FK by an explicit branch and drops its lookup FK; both FKs of a value table of a kept whole table stay.
- Emission: created value tables go in the new-tables batch, after the added key tables, rendered by
  `workflow.value_table_creators(...)` (model order); their two FKs are the snapshot's `fk_added` in the FK-add batch (so
  tables exist before FKs). A dropped multi column or a dropped parent adds its value tables to the versioning-OFF and
  DROP batches (value tables first). The parent gets no `ADD`, `DROP COLUMN` or `ALTER COLUMN` for a multi column, and is
  not touched for it.
- Guard: a row for every value table of the FROM snapshot (table, `<Parent>Id` `int` NOT NULL, value column
  `varchar(32)` NOT NULL; the multi entry itself is nullable, so the guard row uses `replace(col, nullable=False)`). No
  guard row names a multi column on its parent. AC20 is tested with a Python mirror of the guard predicate over the
  parsed `@exp` rows (no database).
- Real step, switch on (numbers): 56 old multi, 79 new multi, 55 kept, 24 created (6 on existing tables, 18 on added),
  1 gone (DiagStaging_PathologyMolecularTestName, kept). 43 CREATE TABLE statements (19 added tables plus 24 value
  tables). 161 lookup FKs before the step, 114 FK drops (the one value-table drop is the kept column's lookup FK), 125
  lookup FK adds, 214 FK adds in all; after the step the lookup holds exactly the TO model's 218 coded FKs
  (`_kept_lookup_fks` is 0). 11 batches; the script is about 402 KB.
- `_kept_lookup_fks` needed no change: a value table's lookup FK lives in the parent's `foreign_keys`, so a kept whole
  table counts it; a column `keep` drops the lookup FK, so it is not counted.
- What the generator emits today for what is NOT done here (task-12; nothing was added to refuse it): a flip is not
  planned at all and a decided flip yields only FK statements. Single -> multi: drops the parent's coded FK and adds the
  value table's two FKs with no CREATE TABLE (fails at run time, atomic). Multi -> single: drops the old value table's
  two FKs, adds the single column's FK with no `ADD COLUMN` (fails at run time, atomic). `_drift` skips a column whose
  `multi` differs between the schemas. A multi column rename or a parent table rename is not routed to the value table.
- Existing script tests are untouched and pass with the switch off (and `_Builder` output is byte-identical: every new
  branch keys on `col.multi`, `created_vts`, `_old_vts`).
- Gotchas: (1) `ALTER COLUMN [TechniqueId]` appears in the real script for `RTPhase` (a single column), so a "no ALTER for
  the 5 columns" test must key on the table too. (2) `ddl_commands` reads the schema file it is given, so a synthetic
  test passes the real path. (3) Real-step generation takes about 3 s, so the tests rebuild it per test.

## review-group-4 (tasks 04, 13; 182d8c9..f39ef99): PASS

- Integrated suite after group 4: 6019 passed, 110 skipped; ruff clean.
- W4-W1 (WARNING, owner task-12): nothing refuses a flip, a multi-column rename or a renamed parent with value tables
  at generation time. Today each emits FK statements on missing objects (fails in the FK-add batch before the version
  INSERT, so not silent; unreachable while the switch is off). Hazard: `dropped_vts` / `kept_vts` use the OLD parent
  name and the DROP batch runs after `rename_tables`; task-12 must keep that working (skip dropped/kept value tables
  when renaming, or drop before renaming) and decide whether a kept value table under a renamed parent is renamed.
  A multi-column rename currently adds a guard row for a parent column that no longer exists. task-12 fixes or refuses
  every one of these cases.
- W4-N1: a multi column's `_count`/TABLOCKX routing is pinned only by calling `_convert` directly; task-12's flip
  `copy` pre-check is its first real caller and should test it end to end.
- W4-N2 (deferred): the AC20 tests mirror the guard predicate in Python; `temporal_type = 2` and the `<VT>History`
  name are checked only in the container test.
- W4-N3 (task-11 README): a kept value table keeps its parent FK, so a later step that drops that parent fails at
  DROP TABLE (Msg 3726), as kept whole tables already do.
- W4-N4: fixed (rows.py docstring lines rewrapped to 120).
- W4-N5: replacing task-06's `test_the_shared_set_is_carried_and_not_written` accepted (it pinned the opposite of D8).
- W4-N6 (deferred): a pre-#270 scalar SharedValues entry is treated as nothing recorded and stays while the stored set
  is not empty; the SharedValues read precedes the parent-row lock (same as the single-column path). Moot under the
  D14 rebuild.

## task-12

- Files: `src/migrations/mssql_script.py`, `src/migrations/decisions.py` (scope addition), `tests/test_migration_value_tables_script.py`
  (33 new tests in the classes `TestParentRename`, `TestColumnRename`, `TestFlipSingleToMulti`, `TestFlipMultiToSingle`,
  `TestFlipUnderRenamedParent`, `TestSameNameToggle`, `TestNameRefusals`), `tests/test_migration_decisions.py` (one test:
  a same-name toggle with no multi side stays refused even with `new_empty`).
- Design: after every decision is planned, `_Builder._plan_value_tables` gives each `_old_vts` entry one fate and emits
  the `sp_rename`s into `rename_tables` straight to the final name (a parent rename plus a column rename gives one rename,
  no middle name). Order per value table: table, history table, PK (`N'OBJECT'`), the parent id column (if the parent is
  renamed), the value column (if renamed). Versioning stays ON. FKs are never renamed: the `fk_removed` / `fk_added`
  name diff already drops the old FKs and adds the new ones; only the set-aside table's parent FK and a kept value
  table's parent FK under a renamed parent are built by hand (`extra_fk_adds`, `parent_foreign_key_text`).
- Exact PK rename form (for the container tests; not runnable locally): `EXEC sp_rename '[dbo].[PK_<old>]', 'PK_<new>',
  N'OBJECT';`.
- W4-W1 drop order: value tables in `dropped_vts` (a dropped column, a dropped parent, a flip `copy`) are never renamed;
  the DROP batch still names them by their old name.
- W4-W1 kept value table under a renamed parent: it IS renamed with its parent (table, history, PK, parent id column),
  its old-named parent FK is dropped and re-added under the new names; its lookup FK is dropped as always. A kept
  value table of a kept whole table is left alone (its parent cannot be renamed).
- W4-W1 guard rows: a multi column rename no longer calls `_rename`/`_expect` (no row for a parent column that does not
  exist, the parent is not touched). The guard has VT rows by from-schema names; a renamed parent's guard row is its old
  name. Tests assert both.
- Group-3 flip under a renamed parent: HANDLED in both directions (`Flip.table` is the new name, the old storage is read
  through `_old_name`). single -> multi: the column is set aside (or dropped) in the renamed table; multi -> single: the
  value table is renamed straight to `<NewParent>_<Col>_pre_<stem>` with its parent id column renamed too.
- Group-3 multi -> single onto a NOT NULL single column: REFUSED at generation time (`MigrationScriptError` naming the
  table and column, "cannot backfill"). Validation rejects a backfill entry for a flip column as stale, so no backfill
  can exist. Applies to a same-name multi -> plain toggle too. Hazard to know: under `phi_allowed` a required attribute is
  NOT NULL, so such a flip is refused there.
- W4-N1: the flip `copy` pre-check is the first real caller of the multi routing of `_count`; the tests read the
  generated script end to end (TABLOCKX on the value table, current and history reads, THROW text), single -> multi reads
  the parent (`IS NOT NULL`), multi -> single reads the value table and its history (`1 = 1`).
- `copy` with no data: the old storage is dropped (`DROP COLUMN` / versioning OFF + DROP of the table and history), no
  set-aside name exists. The flip `copy` pre-check runs before the renames, so it uses the from-schema names.
- Same-name toggle: `decisions.py` relaxes the refusal only for a toggle with a multi side (`old_multi` or `new_multi`)
  whose entry is decided `new_empty`; a `copy` still gets the unchanged message (and the copy-with-a-multi-side message),
  every other same-name toggle stays refused. The multi -> plain direction is implemented too (same helper as the flip).
- Decisions Log vs brief: the log says "whose multi side has a `flips` entry" and mentions `copy` when empty; a same-name
  toggle is never in `diff.flips` and the spec refuses a `copy` toggle with a multi side, so the brief and spec were
  followed (decision `new_empty` on the toggle entry; no `flips` entry).
- Name checks (`_plan_value_tables`): objects that stay (kept value tables incl. those of a kept whole table, set-aside
  tables) -- table, `<T>History`, `PK_<T>`, parent FK (and both FKs for a kept whole table) -- are compared, ignoring
  case, with objects the step adds (added tables and histories, created value tables with history and PK, `fk_added`
  names, renamed value table targets, renamed table targets and their histories). A set-aside table, history table, PK or parent FK name over 128 characters is
  refused naming the kind, the parent table and the column (the stem is not repeated). Key-element PKs are system
  named, so only value-table PKs take part.
- Gotchas: `_lit` emits plain `'...'` (no `N`), `N'COLUMN'` / `N'OBJECT'` for the type argument; the test helper `_renames`
  parses that. A to-file stem of 110+ characters needs a long file name in `tmp_path`.

## review-group-5 (task-12; a450094..81d50b5): PASS

- Integrated suite after group 5: 6054 passed, 110 skipped; ruff clean. The real 0001 script is byte-identical to
  a450094 with the switch off and with it on.
- W5-W1 (WARNING, fixed): the set-aside parent FK is rendered unquoted by `parent_foreign_key_text`, so a to-stem with
  a space or hyphen broke the FK-add batch. The script now refuses to set a value table aside unless the to-stem is
  `[A-Za-z0-9_]+` (every stem in src/Resources is). Test
  `test_a_set_aside_value_table_needs_a_to_stem_of_letters_digits_and_underscores`.
- W5-W2 (task-11 README): a multi -> single flip (or same-name multi -> plain toggle) onto a NOT NULL single column is
  refused and cannot be migrated (validation treats a backfill on a flip column as stale); under `phi_allowed` every
  required attribute is NOT NULL. Also: set-aside value tables keep a parent FK, so W4-N3 (a later drop of that parent
  fails at DROP TABLE) applies to them too.
- Deferred to task-10 (container): SQL Server's acceptance, with versioning ON, of `sp_rename ... N'OBJECT'` on
  `PK_<VT>`, the history-table rename, and the column-rename propagation to the history table.
- W5-N1 (deferred): a kept value table renamed with its parent gets no 128-character check (fails at run time,
  atomically).
- W5-N2 (deferred): the collision check does not compare renamed targets with unchanged from-schema objects (sp_rename
  fails at run time, atomically).
- W5-N3 (deferred): `test_copy_with_a_multi_side_is_refused_at_validation` matches `Exception` with an alternation;
  pin `DecisionsError` and the copy-toggle message per direction.
