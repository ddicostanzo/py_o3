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

- 2026-12-23 (integration run 1 of PR #271, review-group-7 B1/B4): SQL Server skips zero-length history rows in every
  `FOR SYSTEM_TIME` form, `ALL` included, so the remover's `HistoryUser` stamp (D5) is readable only from
  `<ValueTable>History`. The writers are unchanged (the stamp is in History, as D5 intends). Spec D5 is corrected; the
  task-11 criterion "the FOR SYSTEM_TIME ALL note" is met by a README note that says `ALL` shows a removed value's
  earlier versions but not the remover, and to read `<ValueTable>History` for who removed it. The plan criterion text is
  left as written.

- 2026-12-23 (review round, SP-1): a value table's FKs are never dropped and re-added because its parent is touched;
  only a rename, a `keep` or a set-aside changes them (AC17 leaves the 55 kept value tables alone). Spec D11 corrected.
- 2026-12-23 (review round, SP-2): two refusals not in the spec, both fail closed: a multi -> single flip (or same-name
  multi -> plain toggle) onto a NOT NULL single column (no backfill path; under `--phi-allowed` every required
  attribute is NOT NULL), and setting a value table aside under a to-stem outside `[A-Za-z0-9_]+`. A backfill path is
  deferred to the hardening issue.
- 2026-12-23 (review round, SP-3): the DDL name-collision check (`_NameRegistry`) raises only when one side is a value
  table object; a collision between two non-value-table objects still fails at DDL load (no buildable schema has one).
  Widening it is deferred. (Later: #272 / PR #274 widened the check; any table, history-table or constraint name
  collision now fails every build.)
- 2026-12-23 (#272 W2, W4-N6): documented won't-fix, with a code comment at the SharedValues read in
  `src/aria_load/o3_writer.py`. Two reasons. (1) A scalar pre-#270 `SharedValues["DeliveryDeviceId"]` cannot occur: a
  pre-#270 database is refused by the probe and rebuilt (D14). (2) The read of `SharedValues` before the parent-row lock
  is a separate race: the stored set is read under the lock and only load-aria writes `SharedValues`, but two concurrent
  runs on one patient can leave a stale entry, and the loader then leaves that set alone (fail-safe, as on the
  single-column shared path).
- 2026-12-23 (#272 D4, N5): no change needed. Every `<T>History` name `_check_value_table_names` reserves belongs to a
  table that gets a history table; `O3SchemaVersion` and `AriaSourceKey` get none, so no name is reserved for them.
  Pinned by a test in a later task of #272.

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

## task-09

- The switch is gone: `is_multi_coded` is `is_coded(a) and allows_multiple_values(a)`; `_MULTI_VALUE_STORAGE` and the
  `multi_value_storage` fixture are removed from `src/` and `tests/` (the grep finds nothing). `tests/conftest.py`
  keeps only the `sys.path` line.
- Files changed outside the plan's list (each broke, or went stale, only because storage is on):
  - `src/dicom_ingest/coded_values.py`: `delivery_device_is_multi()` and the cached `_delivery_device_attribute()` are
    removed (the Delivery Device is always multi in the packaged schema, and `o3_writer` was their only caller). The
    clean-model load they cost per process is gone too. `functools` and `O3DataModel` stay (`standard_value_codes`).
  - Docstring-only edits of stale "while the switch is off" wording: `src/migrations/diff.py`,
    `src/aria_load/rows.py`, `src/sql/data_model_to_sql/table_generator.py`.
  - `tests/test_migration_mssql.py` (a task-10 container module): only the helper `_coded_attributes`, which
    `tests/test_migration_coverage_local.py` calls. A multi column now keys on (value table, column). Its
    container-only consumers (`_assert_coded_foreign_keys`, `_assert_codes_join_their_attribute`) now read value
    tables and have not run locally: **task-10 must check them**. The module's other seeds and catalog checks are
    untouched.
  - `tests/test_psql_history.py`, `tests/test_coded_foreign_keys.py`, `tests/test_dicom_o3_writer.py` are in the
    plan's list; `tests/test_value_tables.py`, `tests/test_migration_value_tables_*`, `tests/test_multi_value.py` too.
- Listed files that needed no change: `tests/test_workflow.py`, `test_table_generator.py`,
  `test_attribute_to_column.py`, `test_o3_attribute.py`, `test_foreign_keys.py`, `test_psql_identifier_length.py`,
  `test_cli.py`, `test_migration_decisions.py`, `test_migration_fixtures.py`, `test_migration_cli.py`,
  `test_migration_releases.py`, `tests/aria_load/test_runner.py`, `test_cli.py`, `test_required_columns.py`,
  `tests/test_dicom_ingest_cli.py` (they passed unchanged with storage on; none pins a multi column).
  `tests/test_migration_coverage_local.py` needed no edit of its own (fixed through the helper above).
- `src/dicom_ingest/o3_writer.py`: `_UPDATE_EBRT` and its single-column branch are removed; `_update_ebrt` calls
  `_replace_device_sets` directly. The "no EBRT row for plan, skipped" warning (an empty XRT row list) is unchanged.
- Removed switch tests (their only subject was the switch; a part that still holds was kept as a test, noted):
  - `tests/test_multi_value.py`: `test_switch_defaults_to_off`, `test_always_false_while_the_switch_is_off`,
    `test_fixture_restores_the_switch`, `test_only_the_predicate_module_reads_the_switch` (the switch is gone);
    `test_off_does_not_even_read_the_flag` (a bad flag is read now: replaced by
    `test_a_flag_that_reads_as_neither_form_raises_on_a_coded_attribute`);
    `test_no_cached_result_survives_a_switch_change` (kept as `test_no_cached_result_survives_a_flag_change`, flipping
    the attribute's flag); `test_is_coded_and_multi_when_the_switch_is_on` renamed
    `test_is_multi_coded_is_coded_and_multi`, same cases.
  - `tests/aria_load/test_value_sets.py`: `test_with_the_switch_off_there_are_no_value_tables`,
    `test_with_the_switch_off_every_row_has_empty_sets`. `test_nothing_caches_the_multi_result_across_schemas` is
    kept: it now builds two schemas (Race flag `No` and `Yes`) and asserts each answers for itself.
  - `tests/etl/test_loader.py`: `test_switch_off_maps_race_to_the_key_element_table`.
  - `tests/test_dicom_value_sets.py`: `TestSwitch.test_switch_off_keeps_the_single_update`,
    `test_the_switch_is_read_per_write_not_cached`,
    `test_the_delivery_device_attribute_is_not_multi_coded_with_the_switch_off`;
    `test_the_delivery_device_attribute_is_multi_coded_with_the_switch_on` is kept as
    `TestPackagedSchema.test_the_delivery_device_attribute_is_multi_coded` (loads the packaged model itself, since
    `delivery_device_is_multi` is gone).
  - `tests/test_migration_value_tables_diff.py`:
    `test_switch_off_leaves_a_multi_flagged_attribute_a_plain_coded_column`,
    `test_without_the_switch_the_same_schemas_have_no_flip`;
    `test_2025_to_2026_draft_is_byte_identical_to_the_expected_fixture` lost its `on=False` parameter (one case, same
    byte comparison); `test_real_0001_validates_unchanged_with_the_switch_on` renamed
    `test_real_0001_validates_unchanged`.
  - `tests/test_value_tables.py`: `test_218_lookup_foreign_keys_with_the_switch_off`,
    `test_nothing_is_refused_while_the_switch_is_off`,
    `test_with_the_switch_off_the_column_stays_and_nothing_is_exposed`; `..._with_the_switch_on` renamed
    `test_218_lookup_foreign_keys`. `TestRequired.test_required_equals_not_null_...` lost its off/on split (a multi
    column object renders the text its parent column had, so `required` is compared with that text directly).
- Tests moved from a parent column to the value-table path (same strength, new place):
  - DICOM: `tests/test_dicom_o3_writer.py` (`test_update_only` is now
    `test_the_code_is_inserted_into_the_value_table_only`; the machine-map tests read the value-table INSERT;
    `test_each_attribute_is_the_one_of_its_column` reads `multi_coded_attributes`; the schema conformance test knows
    the value tables and runs a second time with a stored other code, so the stamp and DELETE statements are
    name-checked too; the fake connection lists one XRT row, `xrt_ids=()` gives the "no EBRT row" case).
    `test_no_ebrt_row_warns_and_continues` now uses `xrt_ids=()` (it relied on `rowcount=0`).
  - load-aria: `tests/aria_load/test_rows.py` (Race, AdaptationOrRevision, XRT/Brachy Technique, IMRTLeafMotion,
    Delivery Device assertions read `sets` / `shared_sets`; the frozen stage-1 rows keep their `owned` / `shared`
    without the multi columns and a new `STAGE_1_SETS` freezes the sets), `tests/aria_load/test_o3_writer.py` (the
    `_xrt` and `_brachy` factories build `sets` / `shared_sets`; the shared Delivery Device rule is asserted on the
    value table, with a control where the stored set is the loader's last one; the sidecar `SharedValues` is a list of
    codes; the insert-order test lists the value-table INSERTs after their parent).
  - ETL: `tests/etl/test_loader.py` (the MagicMock attributes carry `more_than_one_value_allowed="No"`;
    `test_every_attribute_matches_ddl` reads each multi column from its value table, 79 of them) and
    `tests/etl/test_etl_offline_only.py` (the table map adds `create_value_tables(...)`, so
    `RTTreatedPlanDetailsXRT_Technique.TechniqueId` resolves; both assertions stay).
  - DDL and snapshots: `test_coded_predicate.py` (consumers agree: the pair is the value table's, the snapshot's
    lookup FKs equal `coded_columns`, `col.multi` and `is_multi_coded` agree on every attribute of every buildable
    schema), `test_coded_foreign_keys.py` (column-side pairs and the StandardValueCodes pairs use value tables; real
    names over 63 bytes are 44 = 9 key element tables + 35 value tables, was 9; the DDL block order is relationship
    FKs, then the 79 parent FKs, then the 218 coded FKs), `test_psql_history.py` (the history table name of a value
    table over 56 bytes is shortened: the literal `<t>history` is kept where it fits), `test_migration_diff.py`,
    `test_migration_script.py`, `test_o3_2026_ddl.py`.
  - `test_migration_script.py::test_every_coded_fk_of_the_real_target_is_re_added_when_its_table_is_touched`:
    Patient's own coded FKs are asserted as before; the value-table FK of Patient (`fk_Patient_Race_RaceId`) is
    asserted NOT in the script, because `Patient_Race` is kept by the 2025 -> 2026 step (the 55 kept value tables see
    no DDL, task-04) and its FK name is in the old schema.
- Golden allowance (`tests/test_ddl_golden.py`), applied in this order to the generated 2025 DDL:
  1. `_strip_value_tables`: each of the model's value tables is found exactly once by name and its block is removed
     (MSSQL up to the `SYSTEM_VERSIONING` tail; PostgreSQL with its `<T>History` block, before the 56 golden history
     blocks are counted). Each stripped block must equal `create_value_tables(model, server, False)[table]`, as every
     history block must equal `table_suffix`, so a changed value table is not accepted.
  2. PostgreSQL only: the existing history strip (56 blocks, `_GOLDEN_TABLES`).
  3. `_drop_multi_columns`: per table, golden columns minus generated columns must equal the model's multi-coded
     (table, column) set (by name); the generated tables must have no column the golden lacks; each dropped golden
     line is `varchar(max)` / `text`; the golden is then without those lines.
  4. `_narrow_coded_columns` runs on the single-coded set only; `_strip_coded_foreign_keys` expects one FK per coded
     column with the pair (value table, column) for a multi-coded one, none on a parent column, one contiguous block.
  5. `_strip_parent_foreign_keys`: the statements on value tables that do not reference the lookup form one contiguous
     block, each equal to `parent_foreign_key_text`, with the name set equal to `parent_foreign_key_name` of the 2025
     value tables (56 in 2025 raw and clean).
  - The comparison body is `_check_against_golden(actual, golden, flags, server, widened, build_flags)`.
    `test_a_change_outside_the_value_tables_still_fails` runs it on the unmutated text (passes) and on six mutations
    (extra parent column, dropped parent column, a line inside the parent FK block, a coded FK moved back to its
    parent, an extra table, an extra column in a value table), for MSSQL and PostgreSQL; each fails at the step named
    by its helper (checked by hand). Goldens untouched; `tests/fixtures/ddl/README.md` documents the allowance.
- `tests/test_o3_2026_ddl.py` (criterion 6): raw+edits vs Fixed. Table keys: raw minus the 4 raw-only value tables
  equals Fixed. The 5 multi rule-6 columns: snapshot `(multi, required)` is `(True, True)` raw and `(True, False)`
  Fixed, no parent column in either DDL, `raw[vt] == fixed[vt]`; the other 16 rule-6 columns as before. The 4 Energy
  attributes (XRT, Brachytherapy, Radiopharmaceutical, `HCO_SiteImgTrtUnitQA`) are exactly the 4 raw-only value
  tables; the old assertion on their former `...Id` column moved to the value table (`varchar(32)`/`text NOT NULL`
  value column, snapshot `required` True) and the plain `Energy` column is still compared as before. `diff` iterates
  the tables of Fixed.
- Real numbers: the full suite is 6053 passed, 110 skipped (before: 6054 passed, 110 skipped on the integrated branch:
  the switch tests are gone and the golden mutation test, the second conformance case and a few controls are added).
  79 multi-coded attributes in 2026 _Fixed, 56 in 2025 (raw and clean), 218 coded FKs, 44 PSQL FK names over 63 bytes
  (9 + 35). Longest table name of any buildable schema is 58 bytes, so only the history names of value tables of 57 or
  58 bytes are shortened on PostgreSQL (`HCO_SiteImgTrtUnitQA_...` ones).
- Gotchas: a python script editing a test file on Windows must open it with `encoding="utf-8"` (the default cp1252
  fails on some files); `tests/test_psql_history.py` derived `<table>history` literally and broke for two 2026 value
  tables; `FakeConnection` in `test_dicom_o3_writer.py` used to answer no XRT row, so the old EBRT path looked fine
  while the new one silently warned "no EBRT row" (the conformance test passed vacuously until the fake listed a row).
- Not changed: decisions fixtures under `src/Resources/migrations/` (the real 0001 validates unchanged).

## review-group-6 (task-09; 44ff97d..dcf4894): PASS

- Integrated suite after task-09: 6053 passed, 110 skipped in both UTF-8 modes; ruff clean. No `_MULTI_VALUE_STORAGE`,
  `multi_value_storage`, `delivery_device_is_multi` or `_UPDATE_EBRT` left; goldens unedited. Removed tests were all
  switch-only; the three flagged judgment calls accepted.
- W6-W1 (WARNING, fixed): the "required equals the old NOT NULL" pin had become tautological. `_drop_multi_columns`
  now asserts each dropped golden line's NOT NULL equals `AttributeToSQLColumn(...).required` (fails when negated).
- W6-W2 (task-10): `test_real_migrated_database_has_one_coded_foreign_key_per_coded_column` pins `total == 58` with a
  per-table comment; seeds went into parent columns that are now value tables, so the total and comments need review.
  Container modules still read parent columns (`test_aria_load_mssql.py` ~389/399/414/672, `test_o3_writer_mssql.py`
  ~45/307/317); already in task-10's criteria.
- W6-N1 (fixed): the golden README lists all 6 mutations and the required pin.
- W6-N2 (deferred): the `old.multi == col.multi` filter in `test_drift_warning_for_every_surviving_or_renamed_coded_
  column` excludes nothing (no-op; the equality stays two-sided).
- W6-N3 (task-11): stale comments naming `RTTreatedPlanDetailsXRT.DeliveryDeviceId` in `src/dicom_ingest/o3_writer.py`
  ~180, `src/dicom_ingest/coded_values.py` ~25/54, `src/aria_load/rows.py` ~17/24.
- W6-N4 (deferred): redundant list comprehension around `sql_starting(...)` in `tests/test_dicom_o3_writer.py` ~181.

## task-11

- Files: `AGENTS.md`, `README.md`, `src/Resources/migrations/README.md`, plus comment/docstring-only edits in
  `src/aria_load/rows.py`, `src/dicom_ingest/coded_values.py`, `src/dicom_ingest/o3_writer.py` (no code changed).
- AGENTS.md: a new paragraph after "Coded columns hold O3 codes (#253)" (rule, names, columns, both FKs, history,
  `required`, 253 count 218 = 139 parent columns + 79 value tables, probe, writers, migrations, ETL), the project
  structure lines (workflow, o3_standard_value, o3_probes, table_generator, foreign_keys, migrations, aria_load,
  dicom_ingest) and the six new test modules, `ValueTableCreator` in the class tree.
- README: new section "Value tables for multi-valued attributes" right after "Coded columns" (rule, name, columns, FKs,
  history, required, join example, `FOR SYSTEM_TIME ALL`, login grants, rebuild note); "Run order" now holds the
  deadlock note (1205, victim rolled back, re-run), the shared set rule and the owned-set procedure; the Delivery Device
  mapping note, the data-flow line, the refusal-table Meaning cell (Reason text unchanged, it is test-pinned), an
  ingest-dicom bullet for the Delivery Device set, the "never deletes" sentence (value table rows are deleted now), the
  "218 columns" count, the 253 sentence, the migrations pointer and the Architecture bullet. AC23: no
  `RTTreatedPlanDetailsXRT.DeliveryDeviceId` is left in README.
- Migrations README: new "Value tables" section (decisions keyed by table and column, no type/nullability/backfill for a
  multi column, pre-checks, catalog guard, 253, a table of what each change emits), "Flips", "Same-name toggles",
  "Refused combinations" (validation, then script generation: NOT NULL multi -> single, to-stem, 128 characters, name
  collisions), the kept and set-aside value tables' parent FK (Msg 3726); the shape block and decision values gained
  `flips`.
- Grants (derived from `TABLE_COLUMNS` and `RowSchema`, not from memory): load-aria writes 7 value tables
  (`Patient_Race`, `RTTreatedPlan_AdaptationOrRevision`, `RTTreatedPlanDetailsXRT_Technique`,
  `..._IMRTLeafMotion`, `..._DeliveryDevice` (shared), `RTTreatedPlanDetailsBrachytherapy_Technique`,
  `..._DeliveryDevice`); ingest-dicom writes `RTTreatedPlanDetailsXRT_DeliveryDevice`.
- Stale comments fixed (W6-N3): `dicom_ingest/o3_writer.py` `_PlanCodes.device`; `dicom_ingest/coded_values.py`
  `DELIVERY_DEVICE_ATTRIBUTE` comment and the `DELIVERY_DEVICES` comment; `aria_load/rows.py` the module docstring's
  `shared` bullet (it named the XRT `DeliveryDeviceId` as a `shared` column; it is in `shared_sets`) and `shared_sets`
  bullet, `build_patient_row` ("leaves `RaceId` NULL" -> the race set empty) and `build_plan_details_row` (the shared
  column / "NULL" wording -> shared set / empty set). A sweep of all 79 `Parent.Column` names over `src/`, `README.md`,
  `AGENTS.md`, `tools/`, `scripts/` and `docs/plans/aria-load` finds no other stale mention in `src`; the remaining hits are the
  probe's own `Patient.RaceId` sentinel text (correct). Deliberately left: `rows.py` ~70 and ~967 ("the column it feeds
  ends NULL", "leaves the technique NULL") still describe the mapped value being None, which is true for a set.
  Outside the file set, not edited: `docs/plans/aria-load/findings.md:367` names the old `shared` columns.
- Spec/code differences found while documenting (the docs follow the code):
  - a value table's FKs are not dropped and re-added with a touched parent (D11 table says the FKs are dropped and
    re-added with touched tables); only renames, `keep` and set-aside change them;
  - a flip under a renamed parent is handled, not refused;
  - a same-name plain <-> multi toggle is a `toggles` entry decided `new_empty` (no `flips` entry, `copy` refused);
  - the NOT NULL multi -> single refusal and the to-stem `[A-Za-z0-9_]+` refusal are not in the spec;
- The commit trailer follows the harness attribution reminder (`Claude Sonnet 5.5`); the brief named `Claude Opus 5.5`.
- Verify: full suite 6053 passed, 110 skipped (UTF-8 and `PYTHONUTF8=0 -X utf8=0` runs); `ruff check .` clean;
  `test_docs_commands`, `test_rt_dvh_pin_docs` pass; edited files are LF (`git ls-files --eol`).
## task-10 (container tests: value tables, set round trips, migration DDL)

No container test could run here (no Docker); each is built from src helpers and checked by collection, py_compile, ruff,
`tests/test_container_test_names.py` and `tests/test_migration_coverage_local.py`. The synthetic AC18 cases were also driven
locally as far as the SQL Server step (draft, curated decisions, `py-o3 migrate` all succeed; the generated scripts were
read for the names the tests assert). CI is the first real execution: triage in the order below.

What each module now checks:

- `tests/test_o3_writer_mssql.py`: WRITTEN_CODED reads the Delivery Device from `RTTreatedPlanDetailsXRT_DeliveryDevice`;
  `test_a_multi_coded_attribute_is_a_value_table_with_its_two_foreign_keys` (XRT DeliveryDeviceId, Patient RaceId: no parent
  column, temporal pairing, column types, `PK_<VT>`, parent FK and lookup FK by their name functions);
  `test_writer_end_to_end_and_rerun` seeds a Ring Linac row, asserts the set is replaced, the remover's `HistoryUser` is read
  from `<VT>History` (zero-length period) and with `FOR SYSTEM_TIME ALL`, and that an equal set is left alone; the restricted
  login test grants SELECT on `Patient_Race` before the `schema_refusal` positive control and adds the AC15 case (Patient and
  lookup granted, `Patient_Race` not: `MSG_NOT_VISIBLE` for `Patient_Race`).
- `tests/test_aria_load_mssql.py`: Technique, Race and Delivery Device read from value tables; `Patient.RaceId` does not
  exist; every stored code joins the lookup under its own attribute (`_written_coded_columns` now yields value tables);
  `test_a_changed_race_replaces_the_set_and_the_history_names_the_remover` (load-aria Race set round trip: unchanged load
  leaves history alone, Asian replaces White, NA empties the set, White restores it); the ingest-dicom DeliveryDevice round
  trip (`test_ingest_dicom_replaces_the_delivery_device_set_and_leaves_an_equal_set_alone`); the restricted login test has
  the Patient_Race grant and the AC15 case through `preflight._o3_checks(connection, sha, "SexAtBirthId")`; the coded FK
  probe test also checks `check_race_value_table`.
- `tests/test_migration_mssql.py`: `_coded_attributes` (task-09: keyed (value table, column)) is consumed correctly by
  `_assert_coded_foreign_keys` and `_assert_codes_join_their_attribute`; the real-pair seeds go into value tables
  (`_seed_real_value_sets`: PatientTreatmentOutcome.DiseaseStatusId, RTTreatedPlan.AdaptationOrRevisionId, Patient.RaceId, and
  DiagStaging.PathologyMolecularTestNameId, the one multi column the `keep` removal leaves behind); `_assert_same_catalog` takes
  `value_tables` (kept and set-aside value tables as extras, each asserted whole by `_assert_value_table_whole`);
  `_kept_columns` maps a multi `keep` removal and a multi -> single `new_empty` flip to value tables;
  `test_ac17_real_migration_creates_24_value_tables_and_keeps_the_55_that_stay` (24 created: 6 on existing tables, 18 on added
  ones; 55 kept; 1 gone, kept; created tables empty and temporal; two FKs each; 218 lookup FKs <= 253, so the run-time recheck
  passed because the script exited 0); starred AC18 cases, schemas and decisions generated in `tmp_path` (`_vt_run`: draft,
  `_curate`, `migrate`, seed, `sqlcmd -b`, fresh build): removal `drop`, removal `keep` on a touched parent, parent table
  rename, multi column rename, multi -> single `new_empty` set-aside; plus a synthetic drift case (a stale code in a multi
  column's value table, counted for current and history, never printed).
- No test empties a history table, so the OFF / DELETE / ON batching rule had nothing to apply to.
- `tests/mssql_logins.py` and `scripts/mssql_integration.sh` are unchanged: the step-2 counts (2026 mssql 157 tables / 371
  FKs / 218 lookup refs; psql 312 tables / 155 `History (LIKE `; 2025 mssql 115 / 272 / 161) were recomputed from the generated
  DDL and still hold.
- The optional pre-270 rebuild container case was not written.

SQL I am least sure of (check these first if CI fails):

1. Zero-length history rows. The writer stamps `HistoryUser` on a code and DELETEs it in one transaction, so the history row has
   `ValidFrom == ValidTo`. I believe SQL Server keeps such a row (the history copy is always written); every remover assertion
   (`_assert_removed_by` in the writer and aria modules, `FOR SYSTEM_TIME ALL`) depends on it. If CI shows no history row for the
   removed code, that is a product concern in D5 (the remover is not recoverable), not a test typo.
2. `sp_rename '[dbo].[PK_<VT>]', ..., N'OBJECT'` on a system-versioned table (parent rename, multi column rename, set-aside).
   It is the W5 deferred item; the scripts are generated and read, not executed.
3. History table rename and column rename propagation to history with versioning ON (parent id column `<Parent>Id` in the
   value table and its history; value column in both). `_catalog` equality with the fresh build is what asserts it.
4. The multi -> single flip: `ALTER TABLE <parent> ADD <Col>` NULL followed by the lookup FK, and the parent FK re-added under
   `fk_<aside>_<Parent>` (its name is `parent_foreign_key_name(aside, parent)`).
5. AC15: a login with SELECT on Patient and StandardValuesLookup but not on `Patient_Race`: the probe's `COL_LENGTH('Patient',
   'RaceId')` must be NULL and `OBJECT_ID`/visibility of `Patient_Race` must read "not visible" for it, which is what the test
   asserts.
6. Seeds: O3 cursors from `MSSQLConnection` are autocommit-off, so the writer and aria tests seed value rows with an
   autocommit connection or commit; an uncommitted value row would block the writer's `UPDLOCK, HOLDLOCK` parent read and hang.

The 58 -> 64 recount (W6-W2), derived and not yet read from a run:

- Old total 58 = 3 (DVHCurve) + 3 (DVHMetric) + 15 (DiagStaging) + 3 (O3Relationship) + 1 (Patient) + 6 (PatientInformation)
  + 6 (PatientTreatmentOutcome) + 3 (PerformanceScore) + 9 (ProviderReportedToxicity) + 9 (RTTreatedPlan): a seeded coded
  column counts 1 current + 2 history lookup joins.
- The two NOT NULL multi columns the seeds filled (PatientTreatmentOutcome.DiseaseStatusId 1+2 and
  RTTreatedPlan.AdaptationOrRevisionId 1+2) are value tables now: 58 - 6 = 52 in the parent columns.
- Three value tables of the 2026 schema are seeded (Patient_Race, PatientTreatmentOutcome_DiseaseStatus,
  RTTreatedPlan_AdaptationOrRevision), each 1 current + 3 history rows after migration: +12 = 64. The kept
  `DiagStaging_PathologyMolecularTestName` is not in the 2026 schema, so it is not counted.
- Confirm against the `JOIN_TOTAL` line of the first integration log; if it differs, the per-table comment in the test says
  which term to adjust.

Deviations: the commit trailer is `Co-Authored-By: Claude Sonnet 5.5`, the model that ran this task (the brief named Opus 5.5).
No `src/` change. No suspected product bug beyond the unconfirmed item 1.

## review-group-7 (tasks 10, 11; 5b679d6..3a83679): BLOCKING -> fixed in 3ce7bf8

- W7-B1: the `FOR SYSTEM_TIME ALL` assertions (writer test, two aria tests) and the README/spec D5 guidance assumed ALL
  returns the remover's zero-length row; it does not. Fixed: the tests pin that ALL returns exactly the non-empty
  history periods of the removed code (`_assert_all_skips_the_remover`), the remover is read from `<VT>History`
  (`_assert_removed_by`); README and spec D5 corrected.
- W7-B2: `test_ac11_synthetic_catalog_equals_fresh_build` called `_kept_columns` with the old signature. Fixed.
- W7-B3: the synthetic AC18/drift schemas had no `DVHCurve` for the owned `DVHIngestSource` FK. Fixed (an unchanged
  DVHCurve in both schemas).
- W7-B4: recorded in the Decisions Log (criterion met by the corrected note).
- W7-W1: `sp_rename ... N'OBJECT'` on `PK_<VT>` of a versioned table now proven in CI (vt_ptab, vt_col, vt_flip pass).
- Integration run 2 (51293482910, head 3ce7bf8): 99 passed; every required check green.

## review-loop-pass-1 (PR #271, head 62ea984): CLEAN (no BLOCKING)

- Bug review (code-review, high) and spec axis (plan.json + spec) over `master...HEAD`. Integration seams checked by the
  spec reviewer: names, counts and semantics agree across DDL, snapshot/script, both writers, probe, ETL and docs.
- Fixed (trivial): CR-1 README "Generate SQL tables" example now builds the value tables and their parent FKs (the old
  example emitted lookup FKs on value tables it never created); SP-1 spec D11 value-table FKs; SP-4 tautological
  `_kept_lookup_fks(..., set()) == 0` pin removed (the `after == target == 218` pin is the real one); SP-5 aria-load
  spec 7.4 shared-set note. SP-2 and SP-3 recorded in the Decisions Log.
- Deferred (hardening issue): CR-2 exact-case code comparison in both writers vs the database collation; SP-2 backfill
  path for a NOT NULL multi -> single change; SP-3 widen the name-collision check; plus the earlier wave NOTEs.
- No BLOCKING fix was made, so no verification pass is needed.
