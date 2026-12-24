# #272: PR #271 deferred findings (all except SP-2)

- Date: 2026-12-23
- Branch: `feat/272-deferred-findings`
- Status: REVIEWED
- Issue: #272 (label `hardening`). Source of each item: `docs/plans/multi-value-coded-270/findings.md` (`review-*`
  sections). Parent spec: `docs/specs/2026-12-22-multi-value-coded-270.md` (D1-D15).

## Background

PR #271 (#270) moved the 79 multi-coded attributes of `O3_20261106_Fixed` into value tables. Its review round was
clean, and the edge cases, polish and extra tests it found went into #272. This is that hardening batch, and adds no
new feature. The user chose to take every #272 item except SP-2, in one PR, through `/dev` with the normal
auto-merge.

## Problem

- **Writers.** Both writers compare stored and wanted codes byte-exactly in Python, while the value table's PK and
  lookup FK use the database collation. That collation usually ignores case, and varchar `=` always ignores trailing
  spaces. A stored code that differs only that way (entered by hand) looks missing, so the INSERT hits a PK violation
  and the patient (load-aria) or plan (ingest-dicom) is refused on every run.
- **Migrations.** Two name problems are found only at run time, where they fail atomically: a kept value table
  renamed with its parent has no 128-character check, and renamed targets are not compared with unchanged from-schema
  objects. `_object_names` rebuilds the `PK_<VT>` rule itself.
- **DDL generator.** `_NameRegistry` skips a collision unless a value-table object is involved, which falls short of
  spec D6. A few small inconsistencies: the PSQL value-table parent id is `INT`, while relationship columns use
  `INTEGER`; `value_table_name` silently accepts a column without an `Id` suffix; and a stale `cli.py` comment.
- **Tests.** Some assertions are weak or mirror the code, one filter is a no-op, one test file imports helpers from
  another, and some lines are over 120 characters.

Who it serves: the physicist or engineer who runs `py-o3 load-aria`, `py-o3 ingest-dicom` and `py-o3 migrate`, and
the maintainers.

## Status quo and its cost

Each problem fails closed today: a refusal, a rolled-back migration or a DDL-load error. The cost is a patient or
plan that can never be loaded until someone fixes the row by hand, plus migration failures that show up only on a
real database and not at generation time.

## Constraints

- **Safety.** The writers write coded clinical data (race, delivery device and the other multi-coded attributes).
  After CR-2, a collation-equal code is replaced by its canonical spelling: the same value under the database's own
  equality, now with the canonical bytes. The replacement adds no message (user). It is recorded in temporal history
  (`<VT>History`: the loader removed the old spelling and added the canonical one) and in the row's `updated` count.
  Every other refusal stays loud.
- **PHI.** No new PHI path. Messages name tables, columns and counts only, never a stored value or patient
  identifier. Tests use SYNTHETIC_/FAKE_ data only.
- **FHIR.** Not applicable.
- **Audit.** Temporal history keeps recording the remover through the stamp (D5). On MSSQL the stamp row is
  zero-length and visible only in `<ValueTable>History` (vault [[for-system-time-all-skips-zero-length-history-rows]]).
- **Compatibility.**
  - The MSSQL DDL text stays byte-identical, and so do the committed decisions files (`ColumnSpec.sql_type` is
    persisted).
  - The 2025 DDL goldens are never edited.
  - The packaged migration `0001` script stays byte-identical, unless a change is explained in the findings.

## Premises (confirmed by the user)

- One PR covers everything but SP-2. SP-2 (backfill for a NOT NULL multi -> single change) moves to a new issue, and
  the PR closes #272.
- CR-2 is fixed by the order of statements, not by a collation query.
- #34 and the 49 plain multi attributes are out of scope.

## Approaches considered (CR-2)

- **Chosen: remove, then insert** (user). The stamp and DELETE of each stored code not in the wanted set run before
  the INSERT of each wanted code not stored. The byte-exact compare stays. A mis-cased or space-padded stored code is
  deleted, then the canonical code is inserted; after one run the set is byte-equal and later runs write nothing. No
  collation query; D5 gave no reason for the INSERT-first order.
- Rejected: matching in SQL under the collation and leaving the stored code alone. Mis-cased codes would stay in the
  data, and Python-side consumers that join by code would miss them.
- Rejected: matching in SQL and an UPDATE of the PK column in place. More SQL for the same result.
- Rejected: keep refusing, with a clearer message. The patient stays unloadable.

## Decisions

### Writers

- **W1 (CR-2).**
  - load-aria `O3Writer._replace_set` (`src/aria_load/o3_writer.py`): first, for each stored code not in `wanted`
    (sorted), UPDATE `HistoryUser` then DELETE. Then INSERT each code of `wanted` not in `stored`, in the loader's
    order.
  - ingest-dicom `_replace_device_sets` (`src/dicom_ingest/o3_writer.py`) does the same per XRT row.
  - An equal set still emits no INSERT, UPDATE or DELETE. The lock (D9) and the shared-set rule (D8) are unchanged.
  - The D8 check `set(stored) == set(last_written)` stays byte-exact. A mis-cased stored shared code can come only from
    a person (both writers write canonical codes), so the loader leaves it alone, as D8 intends.
- **W2 (W4-N6, user: documented won't-fix with the corrected reason).** No behaviour change. A code comment at the
  SharedValues read (the sidecar read in `src/aria_load/o3_writer.py`, before the parent-row lock in `_write_sets`)
  explains both halves:
  - A scalar pre-#270 `SharedValues["DeliveryDeviceId"]` cannot occur: a database built before #270 is refused by the
    probe and must be rebuilt (D14).
  - The unlocked read is a separate race. The stored set itself is read under the lock, and only load-aria writes
    SharedValues. Two concurrent runs on one patient can leave a stale entry, and then the loader only leaves that
    set alone. That is fail-safe, the same as the single-column shared path.

  The won't-fix goes into the findings Decisions Log.
- **W3 (the XRT parent-id literal, user: every user plus output pins).** One function,
  `value_table_parent_column(parent_table)` in `src/sql/data_model_to_sql/foreign_keys.py`, returns a value table's
  parent-id column name (`<Parent>Id`). Every place that builds that name uses it:
  - `ValueTableCreator`;
  - `parent_foreign_key_text` (`foreign_keys.py`);
  - ingest-dicom's `_XRT_ID_COLUMN`, whose value is unchanged (`RTTreatedPlanDetailsXRTId`);
  - the migration script's value-table rename of the parent-id column, and its catalog-guard columns for value
    tables (`mssql_script.py`).

  Each user's output is pinned equal to the function. There is no repo-wide grep test, because many legitimate
  `...Id` builds are not value-table parent ids.

  Two concepts are split (user). A key-element table's own identity column (`<Table>Id`, the dialect's identity rule:
  `mssql_dialect.py` ~121, `psql_dialect.py` ~211) is not the value table's parent-id column, though the two names
  are equal by design because the FK references the identity:
  - ingest-dicom gets two constants: the XRT identity, used in `_SELECT_XRT_ROWS` and `_LOCK_XRT_ROW`, and the value
    table's parent column, `value_table_parent_column(XRT_TABLE)`, used in the set statements;
  - `parent_foreign_key_text` takes the FK column from `value_table_parent_column` and the referenced column from the
    parent's identity rule, `get_dialect(t).identity_column(parent).split()[0].strip('"[]')`. The `SQLDialect` protocol
    is unchanged.

  A test pins that the two are equal. Not users of W3, because they are other concepts: `mssql_script.py` ~593/597
  (table identity), and `decisions.py` ~396 and `foreign_keys.py` ~79 (relationship columns).

### Migrations (`src/migrations/mssql_script.py`)

- **M1 (W5-N1).** A kept value table renamed with its parent (`name in self.kept_vts and new_parent != parent`): the
  script refuses at generation time, with `MigrationScriptError`, when its new table, history table, PK or parent FK
  name is over 128 characters.
  - The message names the new parent, the column and the first over-long object, checked in the order table,
    history, PK, FK. It follows the set-aside check.
  - A non-kept renamed value table takes its names from the to-schema, the same names a fresh DDL build emits. A fresh
    build has no 128 check either (the longest name today is 101 characters), so the gap is the same as on a fresh
    build and stays out of scope.
- **M2 (W5-N2, user: everything present when the renames run, compared conservatively).** Every rename target joins
  the collision check:
  - a renamed table and its history table;
  - a renamed value table's table, history table and PK, kept and set-aside value tables included (today those go
    only to `kept_names`).

  The rename batch runs after the FK drops and before the DROP batch (`mssql_script.py` ~979-987). Each target is
  compared, ignoring case, with every object present at the start of the rename batch. The rename order inside the
  batch is not simulated (user, conservative). The set:
  - every from-snapshot table and its history table, the ones the step later drops included;
  - every from-snapshot value table, its history table and its PK, renamed ones included under their old names;
  - every from-snapshot FK that is not in the `drops` batch;
  - the py_o3-owned objects outside the snapshot: `StandardValuesLookup`, `DVHIngestSource`,
    `PatientIdentifierHash` and their history tables, `O3SchemaVersion`, `AriaSourceKey`, and their constraints
    (`_owned_fks`, `AK_NumericCode`, `UQ_AriaSourceKey_*`);
  - every other rename target (target against target).

  Only the target's own old name is excluded, so a case-only rename (`Foo` -> `FOO`) is not refused.
  - A match raises `MigrationScriptError` naming both objects.
  - Being conservative, the check refuses a few constructed orderings SQL Server could run, for example a value-table
    target equal to the old name of a table renamed earlier in the batch. Such a step is split into two.
  - Leftovers of earlier steps (a `_pre_` table or column, a table kept by an earlier step) are not in the snapshot
    and are not seen. A clash with one still fails at run time, where `sp_rename` rolls the whole step back
    (`XACT_ABORT`).
  - `diff.py` pairs removed and added names exactly (case-sensitively). So same-kind collisions reach this check only
    by case or across kinds, for example table `X` renamed to `P_Col` while parent `P` is renamed and its value table
    `P_Col` follows. An exact same-kind fixture (a table target equal to another table's exact name) cannot be built;
    tests use a case variant or a cross-kind collision.
  - Where the names come from (plan review): existing symbols where one exists (`LOOKUP_TABLE_NAME` /
    `LookupTableCreator`, `DVHIngestSource(...)`, `PatientIdentifierHash(...)`, `ARIA_SOURCE_KEY_CONSTRAINTS`).
    The literals `AK_NumericCode`, `O3SchemaVersion` and `AriaSourceKey` are allowed, as `_check_value_table_names`
    uses them, each pinned equal to the generated DDL; the script does not import `aria_load`.
    `PatientIdentifierHash`, its history table and its FK are always in the set, whatever the build flags
    (conservative). The check runs at the end of `_plan_value_tables`, after the existing kept/added check, which
    stays as it is.
  - Deferred: targets are not compared with objects the step adds (added tables,
    created value tables). That is outside this spec and goes into the PR's deferred-findings issue.
- **M3 (`_object_names`).** The PK name of a value table comes from one function shared with `ValueTableCreator`
  (the same rule `PK_<table>` through the MSSQL identifier), never rebuilt in `mssql_script.py`. That function lives
  in `foreign_keys.py` next to `value_table_name` (for example `value_table_primary_key_name(table, server)`). It
  takes the server type, because PostgreSQL shortening runs through the dialect's `identifier`.

### DDL generator

- **D1 (SP-3, user: any collision, always).** `_NameRegistry.add` raises on every collision in its namespace,
  value-table object or not. `_check_value_table_names` runs even when a build has no value tables. Verified before
  this spec: every packaged schema that builds today builds with the widened check, on both dialects, with and without
  `--clean`, `--phi-allowed` and `--include-patient-hash`. `O3_20240918` fails before the check on its `Decimial`
  type, which was already the case. The function and docstring wording are updated, and the `value_table` keyword is
  removed if nothing still needs it. The set of names registered is unchanged; only the value-table condition and the
  early return go. The `ddl_commands` Raises docstring and the AGENTS.md "Build-time name checks" sentence state the
  widened rule.
  - On MSSQL, two tables whose names differ only in case now fail the build (user, 2026-12-23). The existing test
    `test_ddl_commands_on_mssql_is_not_checked` pinned the opposite; it is inverted. A case-sensitive database could
    have loaded such a schema; no packaged schema has one.
- **D2 (N2).** A test pins the refusal of a value column named `<Parent>Id` (`ValueTableCreator`, today
  `table_generator.py` ~303).
- **D3 (N3).** The value table's parent id is typed by `dialect.integer_type.upper()`, as relationship columns are:
  `INT` on MSSQL (text unchanged), `INTEGER` on PostgreSQL. The `ValueTableCreator` docstring and AGENTS.md say so,
  and `tests/test_value_tables.py` pins both.
- **D4 (N5, verify + pin).** The current code reserves `<T>History` only for tables that get a history table (every
  key-element table, the lookup, `DVHIngestSource`, `PatientIdentifierHash` when included). `O3SchemaVersion` and
  `AriaSourceKey` get none. No code change. A test pins that every `<T>History` name the check reserves is created in
  the generated DDL, on both dialects.
- **D5 (no `Id` suffix).** `value_table_name` raises `ValueError` naming the column when the column does not end with
  `Id` (user). Every caller is guarded by `is_multi_coded` (a coded attribute has standard values, which give the `Id`
  suffix):
  - `diff.py` sets `ColumnDef.multi` from `column.is_multi_coded`, and the migration script calls it only for
    `c.multi` columns;
  - the ETL loader calls it under `is_multi_coded(attr)`;
  - the DDL, probe and ingest constants pass `...Id` names.
- **D6 (`cli.py` comment).** The comment on `except ValueError` (~98) says it also catches `UnicodeDecodeError` (a
  `ValueError` subclass) from reading the schema, as well as an unrecognized `MoreThanOneValueAllowed` flag.

### Tests and polish

- **T1 (W5-N3).** `test_copy_with_a_multi_side_is_refused_at_validation` pins `DecisionsError` and the copy-toggle
  message per direction, not `Exception` with an alternation.
- **T2 (W4-N2).** The generated guard already checks `temporal_type <> 2` and `h.name <> e.T + N'History'`
  (`mssql_script.py` ~289-291), so T2 needs no script change. The AC20 unit tests pin that guard text, and that each
  value table has a table-level guard row (`C` NULL), so the predicate is asserted in the script itself and not only
  in the Python mirror. Whether `_refused` stays as a supplement is the implementer's call.
- **T3 (W6-N2).** The no-op `old.multi == col.multi` filter in
  `test_drift_warning_for_every_surviving_or_renamed_coded_column` is removed, or replaced by a condition that
  excludes something and is pinned.
- **T4 (`tests/test_multi_value.py`).**
  - The substring match (~85) becomes an exact check.
  - `count > 79` (~171) becomes `count == 128` (79 coded plus 49 plain multi attributes in the packaged schema),
    with and without `--clean`.
  - The length-only check (~188) checks the name.
  - The `hasattr` test (`test_is_multi_coded_has_no_cache`, ~130-132) is deleted. The behavioural no-cache test
    `test_no_cached_result_survives_a_flag_change` (~122) already covers the point.
- **T5.** `_attr`/`_ke` move from `tests/test_migration_diff.py` to a shared `tests/schema_builders.py`, and every
  module that imported them from `tests/test_migration_diff.py` (eight today, `tests/test_multi_value.py` among them)
  imports them from there.
- **T6 (N4).** The D10 sentinel pin uses the `src/sql/o3_probes.py` constants (`RACE_STRING_CODE`, `RACE_COLUMN`,
  `RACE_VALUE_TABLE`, `CODED_FK_PARENT_TABLE`), not literals. In particular, the `string_code == "Patient_Race"`
  check uses `RACE_STRING_CODE`.
- **T7 (W6-N4).** The redundant list comprehension around `sql_starting(...)` in `tests/test_dicom_o3_writer.py`
  (~181) is removed.
- **T8 (N6).** The prose lines PR #271 added over 120 characters are rewrapped: README and
  `src/dicom_ingest/o3_writer.py`. Markdown table rows are left alone, because they cannot wrap, and so are the older
  lines. `tests/test_docs_commands.py` still passes.

### Docs

- `src/Resources/migrations/README.md`'s list of generation-time refusals gains one bullet each for M1 and M2.

- README, AGENTS.md and spec #270 D5/D7 describe the new order: stamp and DELETE the codes not wanted, then INSERT
  the missing ones.
- Docstrings and comments that state the old order are updated:
  - `src/aria_load/o3_writer.py` ~16-18, ~649-651 (`_write_sets`), ~691 (`_replace_set`);
  - `src/dicom_ingest/o3_writer.py` ~399-401 (`_replace_device_sets`);
  - `tests/test_o3_writer_mssql.py` ~8 and ~419.
- Tests that pin INSERT before UPDATE/DELETE are re-pinned to the new order, never deleted:
  `tests/test_dicom_value_sets.py` ~164, ~182, ~193, plus any load-aria value-set test that pins the order
  (`tests/aria_load/test_value_sets.py`).
- The #270 findings Decisions Log records W2 (won't-fix) and D4 (N5: no change needed).

## Acceptance criteria

1. load-aria: when the stored set holds `SYNTHETIC_abc` and the loader wants `SYNTHETIC_ABC`, `_replace_set` runs the
   UPDATE and DELETE of `SYNTHETIC_abc` before the INSERT of `SYNTHETIC_ABC` (mocked cursor, statement order pinned).
   An equal set emits no write statement. Two codes added and one removed: every removal precedes every insert.
2. ingest-dicom: the same order per XRT row in `_replace_device_sets` (mocked cursor). An equal set writes nothing.
3. Container (CI `integration.yml`):
   - On SQL Server, a value-table row whose code differs from the wanted one only in case, and one that differs only
     by trailing spaces, are each replaced: the write succeeds, the stored set then equals the wanted code byte for
     byte, and a second run writes nothing.
   - Both writers are covered: load-aria through an owned set (`Patient_Race`), because a mis-cased shared Delivery
     Device code is left alone by design (D8), and ingest-dicom through the Delivery Device set. The remover stamp is
     in `<ValueTable>History`.
   - The existing container tests stay green.
   - How to write it (no local Docker; the first run is in CI):
     - Precondition: assert that the database collation ignores case (`DATABASEPROPERTYEX(DB_NAME(), 'Collation')`
       holds `_CI_`), so the test proves what it claims.
     - Seed the bad row by a direct INSERT into the value table: the canonical code lower-cased, and the canonical
       code plus a trailing space. The lookup FK accepts both under the collation.
     - Assert "byte for byte" on the value fetched into Python, or with `DATALENGTH` or a `_BIN2` collate. A plain SQL
       `=` would pass trivially.
4. `value_table_parent_column` exists, and all five users named in W3 call it.
   - A test pins each user's output equal to `value_table_parent_column(parent)`: the ValueTableCreator column, the
     parent FK text, ingest-dicom's value-table parent constant, the migration rename and the guard columns.
   - A source check per site (AST or text) confirms the call, because an output pin alone cannot.
   - A test pins that the value-table parent column equals the parent's identity column (the W3 split).
5. The W2 comment is at the SharedValues read in `src/aria_load/o3_writer.py` and gives both reasons. The findings
   Decisions Log has the won't-fix entry.
6. Migration script:
   - A kept value table renamed with its parent, with an over-long name, is refused at generation with
     `MigrationScriptError`. The message names the new parent, the column and the first over-long object (order:
     table, history, PK, FK). Tests cover an over-long table, history and FK. The PK can never be first, because it
     is shorter than the history name.
   - A rename target equal, ignoring case, to an object in M2's set is refused at generation, with both objects
     named. Tests cover:
     - a table the step later drops;
     - an unchanged value table's history table;
     - another renamed object's old name (for example table `X` -> `P_Col` while parent `P` is renamed);
     - an owned object (for example `StandardValuesLookup`);
     - two targets equal to each other.
   - Legitimate synthetic steps are not refused (the real 0001 step renames nothing, so it cannot show this):
     - a case-only table rename (`Foo` -> `FOO`) that carries a value table;
     - a parent rename whose value table follows it;
     - a kept value table under a renamed parent.
7. No code string in `mssql_script.py` builds `PK_` (docstrings excepted). A test pins that the script's PK name
   equals `ValueTableCreator(...).primary_key_name` for a value table, on MSSQL, and that `ValueTableCreator` uses
   the shared function on both dialects.
8. `_NameRegistry` refuses a collision between two objects neither of which is a value table, and the check runs
   with no value tables. Synthetic tests cover the cases below; the implementer picks the concrete synthetic names
   that produce each collision:
   - on MSSQL, two non-value-table objects with the same name, for example a relationship FK name equal to a
     key-element table name;
   - on PostgreSQL, a key-element table named like another table's `<T>History`;
   - a schema with no multi-coded attribute that still has a collision.
9. Every packaged schema that builds on master still builds:
   - 2025-01-19, 2025-01-28, 2025-01-28 _Fixed, 2025-07-09, 2026-11-06 and 2026-11-06 _Fixed;
   - on both dialects, with and without `--clean`, `--phi-allowed` and `--include-patient-hash`;
   - pinned by a test.
10. The value-column-named-`<Parent>Id` refusal has a test.
11. On PostgreSQL the value table's parent id column renders `INTEGER` (a pytest pin). The MSSQL DDL output and the
    committed decisions files are byte-identical to master's, for `O3_20261106_Fixed` with and without `--clean`.
    Since no 2026 golden exists and a test cannot see master, the byte-identity half is an orchestrator step in final
    verification: generate on the master checkout and on the branch with the same commands, then diff (see Delivery).
12. A test pins that every `<T>History` name `_check_value_table_names` reserves is created in the generated DDL. It
    runs on both dialects against the packaged schema, with `--include-patient-hash`, so `PatientIdentifierHash` is
    covered.
13. `value_table_name("T", "Note")` raises `ValueError` naming `Note`. The existing names are unchanged.
14. The `cli.py` comment names `UnicodeDecodeError`.
15. T1-T7 are done as described. The wave reviewer checks that each strengthened assertion fails when its subject is
    broken (a mutation by hand); this is a review step, not a task criterion.
16. T8: no prose line PR #271 added to README or `src/dicom_ingest/o3_writer.py` exceeds 120 characters, and
    `tests/test_docs_commands.py` passes.
17. README, AGENTS.md, spec #270 D5/D7 and the docstrings and comments listed under Docs describe the
    remove-then-insert order. The order pins in `tests/test_dicom_value_sets.py` (and any load-aria equivalent) pin
    the new order.
18. Full suite green in both UTF-8 modes (`PYTHONUTF8=0 ... -X utf8=0`), and `ruff check .` clean.
19. The real migration script is byte-identical when generated on master and on the branch. Inputs: the decisions
    file `tests/fixtures/migrations/real/0001_O3_20250128_Fixed_to_O3_20261106_Fixed.json` and the flags the tests
    use (`REAL_FLAGS`: `--phi-allowed`, `--include-patient-hash`). Nothing planned changes its text, so any
    difference is a bug. The existing tests that generate the real script stay green (a pytest check); the
    byte-identity is an orchestrator step in final verification (see Delivery). The real step renames nothing, so it
    is not a false-positive check for M1 or M2; AC6's legitimate synthetic steps are.
20. AGENTS.md's `foreign_keys.py` line names `value_table_parent_column` and the shared PK-name function next to
    `value_table_name`, so the one-name-function rule stays documented.

## Failure handling

- Writers: any other database error still rolls the patient or plan back, with the existing refusal messages.
- Migrations: the new refusals are generation-time `MigrationScriptError`s, and nothing is written.
- DDL: a collision is a build-time `ValueError` naming both objects. The CLI prints it and exits 1.

## Delivery and validation

- One PR into `master`, labelled `integration`. The `/dev` auto-merge needs every required check and a completed
  successful `integration.yml` run on the PR head SHA. Otherwise the run halts without merging (user).
- Order (as #271's merge gates did):
  - The plan puts the writer and container-test tasks first. The labelled PR opens as soon as they are merged into
    `feat/272-deferred-findings`, so the blind-written AC3 container tests get their first CI run early.
  - A red `integration.yml` is handled like a failing test: read the log, fix the root cause and push. Three failed
    attempts on the same failure is a safe halt.
  - The merge gate text is copied into the new findings file.
- Final verification, orchestrator steps (AC11, AC19): on a master checkout and on the branch, generate:
  - `py-o3 -i src/Resources/O3_20261106_Fixed.json -o <out> --phi-allowed --include-patient-hash`, with and without
    `--clean`;
  - the real migration script from the 0001 decisions file with `REAL_FLAGS`;

  then `diff` each pair. The two outputs must be byte-identical. (The decisions files are committed, and the branch
  does not touch them.)
- The PR body says `Closes #272`. Before merging, a new issue is opened for SP-2 (backfill for a NOT NULL multi ->
  single flip or multi -> plain toggle), linked from #272 (user).
- Real databases: no schema change. The writers' new order needs no rebuild beyond the one #270 already requires.

## Deferred

- SP-2 (the new issue), #34, and the 49 plain multi attributes (spec #270, Deferred).
