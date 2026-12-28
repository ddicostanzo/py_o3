# #270: value tables for coded attributes that allow several values

Status: REVIEWED (stress-test rounds 1-2 and the advisor findings applied; user approved, 2026-12-22)

- Issue: #270. This PR closes it.
- Branch: `feat/270-multi-value-coded`.
- Background reading: `docs/triage/lookup-id-columns-store-text.md` (it first counted these attributes),
  `docs/specs/2026-12-03-o3-schema-migrations.md` (the DDL-only premise),
  `docs/specs/2026-12-21-coded-hardening-258-pr2.md` (the probes and the 253 guards).

## Background

The O3 schema gives each attribute a `MoreThanOneValueAllowed` flag. Nothing reads it except the stored field
`O3Element.more_than_one_value_allowed`. Since #253, each coded attribute is one `...Id varchar(32)` column (`text` in
PostgreSQL). The column holds a single `NumericCode`, with an FK to `StandardValuesLookup(NumericCode)`.

So a database built by py_o3 cannot hold what O3 allows, such as a patient's races or a plan's image guidance
methods. #253 and #258 left this out on purpose.

Why now (user, 2026-12-22): schema fidelity. There is no incident. The database should hold what O3 allows before more
writers fill these columns (#159, #160, later loaders). The writers keep writing one value each.

## Problem

- On `O3_20261106_Fixed.json`, 78 coded attributes have `MoreThanOneValueAllowed = Yes`, spread over 29 key elements.
  With the flag rule below (D2), ReirradiationEvaluation_RegistrationBasis is a 79th. The counts are the same with
  and without `--clean`.
- Of the 79 columns, 22 are `NOT NULL` today, because their attributes are Required (21 of the 78, plus
  RegistrationBasisId). Examples: `PatientTreatmentOutcome.DiseaseStatusId`, `SysTherCycleDrugsChemo.DrugNameId`,
  `HCO_SiteStaff.SiteStaffTypeId`.
- The writers fill 7 of the 79, one value each:
  - load-aria: Patient Race, XRT Technique, XRT DeliveryDevice (shared), Brachytherapy Technique.
  - load-aria writes NULL to AdaptationOrRevision, XRT IMRTLeafMotion and Brachytherapy DeliveryDevice.
  - ingest-dicom: XRT DeliveryDevice.
- On `O3_20250128_Fixed.json`, 56 attributes are multi. Against 2026 (matched by table and attribute StringCode):
  - 55 are kept.
  - 24 are added: 6 on tables that exist in 2025 (the toggle below included) and 18 on tables added in 2026.
  - 1 is removed, and none flips.
- The real 2025 -> 2026 decisions fixture (`tests/fixtures/migrations/real/0001_*.json`) has two entries on multi
  attributes:
  - a toggle `HCO_SiteStaff SiteStaffSubspecialization -> SiteStaffSubspecializationId` (`new_empty`, with the old
    column kept by its removals entry);
  - a removal `DiagStaging PathologyMolecularTestNameId` (`keep`).
- The real 2025 -> 2026 diff also has, on multi columns:
  - 5 NOT NULL -> NULL changes: `RTTreatedPlan.AdaptationOrRevisionId`, and TechniqueId and DeliveryDeviceId on both
    XRT and Brachytherapy;
  - 4 value-list changes, one of them a removed code.

## Users and workflow step

- **Analysts** query O3 in SQL. They join a value table to its parent and to `StandardValuesLookup`.
- **The load-aria operator and the ingest-dicom operator** run the writers against a rebuilt O3 database.
- **A curator** writes migration decisions files for later AAPM releases.

## Constraints

- **Safety (user, 2026-12-22).** O3 is a research database, not a clinical system of record. The failure that
  matters is silent: a writer drops or duplicates a value, or an old database gets past the probes. Every such case
  must fail loudly: a probe refusal, a required-value refusal, or a build-time check. The container tests prove each
  writer's set round trip.
- **PHI.** No new PHI flow. A value table holds a parent id, a NumericCode and `HistoryUser`. It holds no MRN.
  Messages name tables, columns and counts only, never a stored value.
- **FHIR.** Not applicable.
- **SQL Server limit.** SQL Server refuses a MERGE into a table that more than 253 FKs reference (Msg 10927). Each
  value table carries the lookup FK its attribute's column carried before. So the lookup FK count stays at 218 on
  2026 _Fixed.
- **Cascades.** Every new FK is `ON DELETE NO ACTION ON UPDATE NO ACTION`. A cascade fails with Msg 1785 (vault:
  [[on-update-cascade-multiple-cascade-paths-msg-1785]]).
- **Temporal teardown.** In container tests that empty a history table, OFF, DELETE and ON run as separate batches
  (vault: [[temporal-history-table-test-and-teardown-traps]]).
- **PostgreSQL history copies.** A PostgreSQL `<T>History` is a `LIKE <T>` copy, so its columns match only at creation
  (vault: [[like-including-all-guarantees-column-order-once]]). Value tables use the same `table_suffix` path as
  every other table, so their history is built the same way.
- **Migrations stay DDL only** (premise of `2026-12-03-o3-schema-migrations.md`, kept by the user on 2026-12-22).
  Apart from the `StandardValuesLookup` MERGE, the script never INSERTs, UPDATEs or DELETEs an O3 data row.
- **Goldens.** The 2025 DDL goldens are never edited. `tests/test_ddl_golden.py` gains an allowance for the change
  instead (`tests/fixtures/ddl/README.md`).
- **Decisions fixtures** change only via `migration-draft`. This design keeps the real fixture valid as written (D11).

## Decisions (made with the user, 2026-12-22)

- **D1. Coverage.** Every coded attribute whose flag reads as multi (D2) gets value-table storage. This covers all
  schemas py_o3 builds, not a hand-kept list. Reason: one rule, as with the coded predicate.
- **D2. Flag rule**, in `base/o3_standard_value.py` next to `is_coded`. Every consumer derives from it.
  - The flag is read trimmed and lower-cased.
  - Multi: `yes`, `yes, if isplansum = true`, and the RegistrationBasis text
    `no for component reirradiation value type, yes for cumulative reirradiation value types`. RegistrationBasis is
    multi because some rows need several values.
  - Single: blank, and `no`.
  - Any other text fails the build, naming the key element, the attribute and the text (user: fail loud). These six
    forms are every form in every buildable schema. Every attribute's flag is validated when the model is built for
    DDL, a snapshot or a writer, plain attributes included, so the rule holds for the whole model.
  - A coded value table exists only when the attribute is both coded (`is_coded`) and multi.
- **D3. Storage: one table per attribute (option a).**
  - The table is named `<ParentTable>_<Column without the Id suffix>`, for example `Patient_Race`,
    `RTTreatedPlan_ImageGuidance` and `HCO_SiteStaff_SiteStaffType`.
  - Its columns are `<ParentTable>Id INT NOT NULL` and `<Column> varchar(32) NOT NULL` (`text` in PostgreSQL; the
    column keeps today's name, e.g. `RaceId`), plus `HistoryUser` and the dialect's history columns.
  - Its primary key is named `PK_<ValueTable>` (shortened on PostgreSQL) and covers (`<ParentTable>Id`, `<Column>`).
  - It has two FKs, both NO ACTION:
    - to the parent table's identity column;
    - to `StandardValuesLookup(NumericCode)`.
  - The attribute's column leaves the parent table.
  - Rejected: (b) one generic table, because it has no FK to the parent, so orphans are possible. Rejected: (c) a
    column plus a side table, because 218 + 78 lookup FKs is 296, over 253.
- **D4. Required.** The 22 Required multi attributes lose their database `NOT NULL`. A value table cannot enforce "at
  least one". The writers enforce it instead:
  - A multi attribute is *required* when the current rule would have made its column `NOT NULL`.
  - A writer refuses a row whose set for a required multi attribute is empty, as `required value missing` does today.
- **D5. History and audit.**
  - Value tables carry history like every generated table: MSSQL system versioning, and the PostgreSQL `<T>History`
    table with its triggers.
  - To remove a value, a writer first UPDATEs the row's `HistoryUser` to its own user, then DELETEs the row. History
    then records who removed the code, at the cost of one extra history row per removed value. In a set replacement
    every removal runs before the first INSERT (#272 CR-2).
  - On MSSQL every statement in a transaction gets the transaction's begin time. So the stamped history row has
    `ValidFrom = ValidTo`, and every `FOR SYSTEM_TIME` form skips it, `ALL` included (confirmed by the first
    integration run of PR #271). Only a direct read of `<ValueTable>History` shows who removed a code. The README says
    so.
- **D6. Names.**
  - One function names a value table, `value_table_name(parent table, column)`. The DDL, `coded_columns`, the
    migrations, the writers, the ETL and the tests all use it.
  - One new function names the parent FK. The lookup FK is named by the existing `coded_foreign_key_name`. Nothing
    else rebuilds either name.
  - The build fails when a value table's name, or its history table's name, equals any other table's name in the
    build (key-element, owned, lookup or another value table), compared case-insensitively.
  - The build fails when two constraint names (PK or FK) collide on MSSQL, where the names are schema-wide.
  - PostgreSQL names go through the existing 63-byte identifier shortening and the relation and FK-name checks (#80).
  - Later widening: #272 / PR #274 widened the build-time collision check. Any table, history-table or constraint name
    collision now fails every build, whether or not a value table is involved.
  - At script time, the build fails when a kept or set-aside value table's name, or one of its constraint names,
    equals a table or constraint name the step adds. There is a precedent: the 2025 attribute `ReirradiationEvaluation.DVHMetric` against the 2026 table
    `ReirradiationEvaluation_DVHMetric`.
- **D7. load-aria sets are owned and replaced.**
  - `O3Row` gains a separate field, `sets`, that maps a multi column to a de-duplicated tuple of codes. Today that is
    one code, or none when the loader has no value.
  - Multi columns never appear in `owned` or `shared`, and never reach the parent row's SQL.
  - An empty set counts as missing for the required check.
  - A write makes the stored set equal to the loader's set: it stamps and DELETEs the codes not in the set (D5), then
    INSERTs the missing codes, on that value table only. The removals come first because the database collation
    usually ignores case, so a stored code that differs from the wanted one only in case would trip the primary key
    on an INSERT-first order (#272 CR-2).
  - An unchanged set is not touched, so there is no history row.
  - In `TableCounts`, a change to a set counts the parent row as `updated` when the row is otherwise unchanged.
  - Rejected: add-only, because a corrected Aria value would leave the old code behind.
- **D8. Shared set (XRT DeliveryDevice).** Today's rules, applied to the set:
  - ingest-dicom replaces the set with {its code} on every `RTTreatedPlanDetailsXRT` row of the plan (normally one),
    as its UPDATE does today. It leaves an equal set untouched. When the machine is not in the map it skips with a
    warning, as now.
  - load-aria replaces the set only when its own set is not empty and the stored set is either empty or equal to the
    set it last wrote. An empty load-aria set never changes a shared set, just as today it never writes NULL to a
    shared column. Otherwise load-aria leaves the set alone.
  - `AriaSourceKey.SharedValues` stays a per-column dict and records the last-written set as a sorted list:
    `{"DeliveryDeviceId": ["O3_..."]}`.
  - Rejected: a union of both writers, because it changes today's "ingest wins" behaviour.
- **D9. Concurrency.** Before it reads a set, a writer locks the parent row with `UPDLOCK, HOLDLOCK` inside its
  transaction. Two writers on the same set then serialise rather than merge.
- **D10. Probe.** One new shared probe in `sql/o3_probes.py`, run by both writers after the existing probes:
  1. `COL_LENGTH('Patient', 'RaceId')` is not NULL: the database predates #270, and the probe asks for a rebuild.
     `Patient` is already probed visible.
  2. `Patient_Race` is not visible: the probe asks for `SELECT` on it to be granted.
  3. `Patient_Race.RaceId` has no FK to `StandardValuesLookup(NumericCode)`: the probe asks for a rebuild. This check
     comes last, because `sys.foreign_keys` is also filtered by permission.

  Rejected: probing every value table (more queries and messages), and a BuildFlags entry (churn in the flag checks).
- **D11. Migrations (MSSQL; full support in this PR).**
  - **Snapshot.**
    - A multi attribute stays a column entry of its parent table's snapshot, with a new `ColumnDef.multi` field
      (value-table storage).
    - A multi entry is always `nullable=True`. A separate `ColumnDef.required` field carries D4.
    - Toggles, removals, renames, added columns, value-list comparison by code and relabels keep working per
      (table, column).
    - Nullability changes, type changes and backfills never apply to a multi entry. The draft emits none for one.
    - Each multi entry adds two `ForeignKey`s to its parent's `TableSnapshot.foreign_keys`, both with table = the
      value table: the lookup FK (`CodedForeignKey(value table, column)`, the same pair `coded_columns` returns) and
      the parent FK. `fk_added` and `fk_removed` then cover both. A value table's FKs are not dropped and re-added
      because its parent is touched (neither key can change); only a rename, a `keep` or a set-aside changes them
      (as built, PR #271; AC17 leaves the 55 kept value tables alone).
  - **Decisions files** keep naming (table, column). Entries keep today's format, plus one new optional key (below).
    The script resolves an entry to the value table when the column is multi.
  - **Pre-checks on a multi column** read the value table and its history, not the parent: drift, membership, the
    removed-code checks, and the TABLOCKX lock list.
  - **The two real-fixture entries keep their meaning.**
    - The `new_empty` toggle creates the value table `HCO_SiteStaff_SiteStaffSubspecialization` empty. The old plain
      column is kept by its removals entry.
    - The `keep` removal keeps `DiagStaging_PathologyMolecularTestName`, with its history and its parent FK. Its
      lookup FK is dropped, as a kept column's is today.
  - **What each change emits.**

    | Change | DDL emitted |
    |---|---|
    | Added multi column on an existing table | CREATE TABLE for the value table (with history), and both FKs in the FK-add batch |
    | Added table | Also its value tables, and both FKs of each |
    | Removal `drop` | Versioning OFF, then DROP of the table and its history |
    | Removal `keep` of a multi column | The table, its history and its parent FK stay; the lookup FK is dropped. The 253 counts are unchanged. The parent FK is kept by an explicit branch, even when the parent is a touched table |
    | Removal `keep` of a whole table | Its value tables stay with both FKs, like the kept table's own coded columns; `_kept_lookup_fks` counts their lookup FKs |
    | Dropped parent table | Also drops its value tables |
    | Renamed parent table | `sp_rename` of each value table, its history table, its parent-id column and its PK to the new names. Its FKs are dropped and re-added, as touched tables' FKs are today |
    | Renamed multi column | `sp_rename` of the value table, its history table, its value column and its PK. Its FKs are dropped and re-added |

    Renames work with versioning ON (vault: [[temporal-history-table-test-and-teardown-traps]]).
  - **Flip** (the same column, single in one schema and multi in the other) is a new diff category. It needs a
    decision under the new optional key `flips: [{table, column, decision, reason}]`. `version` stays 1, and a missing
    key means no flips, so the real fixture stays valid.
    - `new_empty`: the old storage is set aside and nothing is destroyed. Single -> multi renames the column to
      `<Column>_pre_<to-stem>` and makes it nullable, then creates the value table. Multi -> single renames the value
      table, its history table and its PK to `<name>_pre_<to-stem>`. Its parent FK is dropped and re-added under the
      set-aside table's name (the one FK convention: FKs are dropped and re-added, never renamed). Its lookup FK is
      dropped, as for a kept value table. Then the column is added. New names let a later step recreate
      `<ValueTable>`, because MSSQL constraint names are schema-wide. A set-aside name over 128 characters is refused,
      as `_aside` refuses a column name.
    - `copy`: allowed only when there is nothing to move. A pre-check THROWs on any non-NULL value (single -> multi)
      or any value row (multi -> single) in the current or the history table. With no data, `copy` emits the same
      DDL as `new_empty`, except that the old storage is dropped instead of set aside.
    - `TODO` is refused.
  - **Refused at validation**, with a message naming the entry:
    - a `copy` toggle whose either side is multi, because it would need a data write;
    - a backfill on a multi column;
    - a rename and a flip of the same column in one step (curate it as two steps).
  - A same-name plain <-> multi toggle with `new_empty` sets the old storage aside, as a flip does.
  - **Guards.**
    - The probe sentinel is pinned: a test asserts that `Patient` Race is multi-coded in `PACKAGED_SCHEMA_FILE`, so
      the D10 probe cannot go stale unnoticed.
    - The catalog guard has a row for every value table of the from-schema (the table and both id columns). A
      pre-#270 database therefore stops at the guard.
    - The 253 guards (50001, 50002, and the build-time count) count value-table lookup FKs. `coded_columns` returns
      value-table pairs, so every count derives from it.
- **D12. ETL (experimental, offline).** A crosswalk entry for a multi attribute maps, in the commented target mapping,
  to its value table and value column, for example `Patient_Race.RaceId`. The ETL stays offline-only.
- **D13. Readers.** No views. README documents the value tables and gives an example join.
- **D14. Rebuild.** Nothing is deployed. The user's O3 database is rebuilt from the new DDL and reloaded, and there is
  no move of data from columns to value tables. The O3 login needs:
  - `SELECT`, `INSERT`, `UPDATE` and `DELETE` on the value tables the writers use (`UPDATE` is for the D5 stamp);
  - `SELECT` on `Patient_Race`, for the probe.
- **D15. Delivery.** One PR, labelled `integration`, so `integration.yml` (DDL loads in both dialects, the writers and
  migrations) runs before merge. Rejected: two PRs, because a migrate that refuses value-table differences would make
  the real-fixture tests assert the refusal.

## Design

### Model and predicate

- `allows_multiple_values(attribute)` (D2) and `is_multi_coded(attribute)` (`is_coded` and multi) live next to
  `is_coded` in `base/o3_standard_value.py`. Consumers never re-parse the flag.
- `value_table_name` and the parent-FK name function live with the FK names in
  `sql/data_model_to_sql/foreign_keys.py`.

### DDL (`sql/data_model_to_sql/`, `api/workflow.py`, dialects)

- `KeyElementTableCreator` leaves out multi-coded attribute columns. It exposes the multi-coded attributes, so the
  writers and the snapshot can find them through it.
- A new `CustomTable` subclass, `ValueTableCreator`, builds the value table from (parent key element, attribute). It
  emits the table through the dialect's `table_suffix`, which adds the history.
- `ddl_commands` emits the value tables after the key-element tables, and emits their FKs as follows:
  - the parent FKs right after the relationship FKs;
  - the lookup FKs with the other coded FKs.
- `coded_columns` returns (value table, value column) for a multi-coded attribute instead of (parent, column). This
  keeps the 253 check, the PostgreSQL FK-name checks and the migration counts on one source.
- The build-time name checks (D6) run for both dialects. `_check_psql_ddl_names` and `_check_psql_relations` include
  the value tables, their history tables, their PKs and their FKs.

### Writers

- **load-aria** (`aria_load/rows.py`, `aria_load/o3_writer.py`):
  - `RowSchema` knows each table's multi columns and their value tables.
  - `O3Row.sets` carries the sets. `coded_value` resolves each name in a set.
  - After the row's INSERT or UPDATE, in the patient's transaction, the writer:
    1. locks the parent row (D9);
    2. reads the set;
    3. applies D7, or D8 for the shared set.
  - `missing_required_values` and `required_column_gaps` cover required multi attributes (D4).
- **ingest-dicom** (`dicom_ingest/o3_writer.py`): replaces the `RTTreatedPlanDetailsXRT_DeliveryDevice` set of each
  of the plan's `RTTreatedPlanDetailsXRT` rows, in the plan's transaction, with the lock (D9) and the stamp (D5).
  When there is no EBRT row it warns as today.
- **Both writers** run the D10 probe.

### Migrations (`migrations/diff.py`, `decisions.py`, `mssql_script.py`, `cli.py`)

- As in D11. `migration-draft` lists flips under `flips` with `TODO`, and lists their value lists by code.
- The script-time 253 count (`_kept_lookup_fks`) is unchanged in meaning: a kept value table has no lookup FK.
- `tests/test_migration_mssql.py`: `_assert_same_catalog` allows the kept value tables and the aside value tables of
  multi -> single flips as extras (the table, its history, its columns, its parent FK and its PK index).
  `_kept_columns` maps a multi removal to its value table. The "one lookup FK per coded column" check keeps holding.

### ETL (`etl/pipeline/loader.py`)

- As in D12.

### Tests

- Unit and DDL tests for every acceptance criterion below, with SYNTHETIC_ and FAKE_ data only.
- The golden allowance in `tests/test_ddl_golden.py`:
  - strips the value tables (and, on PostgreSQL, their history blocks) from the generated 2025 DDL;
  - checks, by name and not by count, that the parent columns missing against the golden are exactly the
    multi-coded set;
  - checks that their coded FKs moved to the value tables;
  - strips the parent-FK block as one contiguous block, whose set of names equals the parent-FK names of the 2025
    value tables, as `_strip_coded_foreign_keys` does.

  `_GOLDEN_TABLES = 56` (the count of PostgreSQL history blocks) happens to equal the 2025 multi count, so the
  allowance asserts names. `_strip_coded_foreign_keys` and `_narrow_coded_columns` move to value-table pairs.
- `tests/test_coded_predicate.py`: its pin that `coded_columns` equals the snapshot's coded FKs holds, with
  value-table pairs.
- `tests/test_docs_commands.py`: the new probe messages are in the README's preflight message list.
- Container tests (`scripts/mssql_integration.sh`, CI only) move from parent columns to value tables:
  - `tests/test_aria_load_mssql.py`: TechniqueId, RaceId, DeliveryDeviceId;
  - `tests/test_o3_writer_mssql.py`: `WRITTEN_CODED`, DeliveryDeviceId;
  - `tests/test_migration_mssql.py`: seeds such as `PatientTreatmentOutcome.DiseaseStatusId`.

  They also add:
  - a load-aria and an ingest-dicom set round trip;
  - the 2025 -> 2026 migration creating value tables;
  - a removal `drop` of a value table.

### Docs

- AGENTS.md: the Coded columns paragraph, the project structure and the multi rule.
- README: value tables, an example join, the login grants (D14), the probe messages, the `FOR SYSTEM_TIME ALL` note
  (D5) and the rebuild note. The shared-column text (README:566) and the delivery-device text (README:644) name
  `RTTreatedPlanDetailsXRT.DeliveryDeviceId`; they move to the value table. No script under `scripts/` and no
  `docs/plans/aria-load/*.sql` reads a multi column (checked 2026-12-22).
- `src/Resources/migrations/README.md`: value tables in decisions, `flips`, the kept value table's FKs, and the
  refused combinations.

## Acceptance criteria

Each criterion can be checked by a test. Where a number is given, it is for `O3_20261106_Fixed.json`.

### Predicate and DDL

1. `allows_multiple_values` is True for each multi form in D2 and False for blank, `No` and `no`. Any other text
   raises, naming the key element, the attribute and the text, on a coded or a plain attribute alike. The 2026 _Fixed schema has 79 multi-coded attributes,
   with and without `--clean`.
2. The MSSQL and PostgreSQL DDL contain one value table for each of the 79, named by `value_table_name`.
   - The parent table no longer has the column.
   - The value table has:
     - `<Table>Id INT NOT NULL`;
     - `<Column>` `varchar(32) NOT NULL` (`text` on PostgreSQL);
     - `HistoryUser`;
     - a PK `PK_<ValueTable>` on both id columns;
     - history: MSSQL `SYSTEM_VERSIONING = ON`, and on PostgreSQL the `table_suffix` block for that table.
3. Each value table has two NO ACTION FKs:
   - to its parent's identity column, named by the parent-FK function;
   - to `StandardValuesLookup(NumericCode)`, named by `coded_foreign_key_name`.
4. The MSSQL DDL has 218 FKs to `StandardValuesLookup`, as before this change. `check_lookup_foreign_key_limit`
   counts value-table FKs: a synthetic model with 254 coded columns, some of them multi, is refused.
5. Each of these synthetic collisions fails the build with a message naming both objects:
   - a value-table or history-table name equal to another table's name, compared case-insensitively;
   - two MSSQL constraint names (PK or FK) that are equal;
   - PostgreSQL value-table names that are equal after 63-byte shortening.
6. The generated PostgreSQL DDL parses with `pglast` (`tests/test_psql_history.py`), value tables included.
7. The 2025 golden test passes with the allowance, and the allowance accepts no other difference. A mutated generator
   output outside the value tables still fails it.

### Writers (mocked cursors in `tests/aria_load/` and the dicom tests; round trips also in the container tests)

8. For Patient Race, load-aria behaves as follows:
   - It writes the set into `Patient_Race`.
   - A re-load with the same value writes nothing and adds no history row.
   - A re-load with a different value stamps `HistoryUser` on the old code and DELETEs it, then INSERTs the new code.
   - A re-load with no value stamps and empties the set.
   - The container test checks the remover by reading `<ValueTable>History` directly (or `FOR SYSTEM_TIME ALL`).
9. XRT Technique and Brachytherapy Technique behave as in 8. AdaptationOrRevision, XRT IMRTLeafMotion and
   Brachytherapy DeliveryDevice are always empty sets from the loader. Their test seeds a stored code and shows that
   the loader stamps and empties it.
10. For the shared XRT DeliveryDevice:
    - load-aria writes its set when the stored set is empty or equals `SharedValues`.
    - load-aria leaves alone a set that ingest-dicom changed.
    - An empty load-aria set never changes the shared set.
    - `SharedValues` holds `{"DeliveryDeviceId": [sorted codes]}`.
11. ingest-dicom replaces the `RTTreatedPlanDetailsXRT_DeliveryDevice` set of each XRT row of the plan with its one
    code, and leaves an equal set untouched. A plan with no EBRT row warns, as today.
12. A required multi attribute with an empty set makes the writer refuse the row with `required value missing`. A
    duplicate name in a set is written once. Both are shown on a synthetic schema, because no written table has a
    required multi attribute today.
13. Every set read is preceded by a `UPDLOCK, HOLDLOCK` SELECT on the parent row, in the same transaction. Checked on
    the mocked cursor's statement order.
14. Multi columns never appear in a parent table's INSERT, UPDATE or SELECT that the writers emit.
15. The probe gives these results:
    - A database whose `Patient` has a `RaceId` column gets the rebuild message.
    - A database where `Patient_Race` is not visible gets the grant message.
    - A database whose `Patient_Race.RaceId` has no FK to `StandardValuesLookup(NumericCode)` gets the rebuild
      message.

    Both writers refuse before any write in each case.

### Migrations

16. A snapshot marks multi columns `multi = True` and `nullable = True`, with `required` set per D4. The real fixture
    validates unchanged.
17. The real 2025 -> 2026 script does the following:
    - It creates 24 value tables: 6 on existing tables, `HCO_SiteStaff_SiteStaffSubspecialization` included, and 18 on
      added tables.
    - It leaves the 55 kept value tables alone.
    - It keeps `DiagStaging_PathologyMolecularTestName` and drops only that table's lookup FK.
    - It adds both FKs of each created table.
    - It emits no `ALTER COLUMN` for the 5 multi columns that were NOT NULL in 2025.
    - It runs the drift and value-list pre-checks of multi columns against the value tables.

    Its run-time 253 recheck passes.
18. Synthetic migrations cover each change below. Each is checked on the script text, and the starred ones in the
    container test:
    - a removal `drop` of a multi column (*);
    - a removal `keep` of a multi column on a touched parent (*);
    - a removal `keep` of a whole table that has value tables (both FKs stay and are counted);
    - a parent table drop;
    - a parent table rename (*);
    - a multi column rename (*);
    - a single -> multi flip with `new_empty`, and with `copy`, whose pre-check aborts on data;
    - a multi -> single flip with `new_empty` (table, history and PK renamed aside, parent FK re-added) (*), and with
      `copy`, whose pre-check aborts on any value row;
    - a same-name plain -> multi toggle with `new_empty`;
    - a kept value table whose name equals a table the step adds (refused).
19. `migration-draft` lists a flip under `flips` with `TODO`. Validation refuses each of these, with a message naming
    the entry:
    - `TODO` on a flip;
    - a `copy` toggle with a multi side;
    - a backfill on a multi column;
    - a rename and a flip of the same column.
20. The catalog guard refuses a database where any from-schema value table or its id columns are missing. A database
    built before #270 is refused this way.

21. A test asserts that `Patient` Race is multi-coded in `PACKAGED_SCHEMA_FILE` (the D10 sentinel).

### ETL and docs

22. The ETL maps a multi attribute's crosswalk entry to `Patient_Race.RaceId` (and the like).
23. `tests/test_docs_commands.py` passes with the new probe messages listed in the README. The README's value-table
    section and grants are present.

## Gates (not tests)

- These pass on Windows, plus the `PYTHONUTF8=0 ... -X utf8=0` run:
  - `uv run --extra dev pytest`;
  - `uv run --extra dev ruff check .`.
- All seven required CI checks pass.
- `integration.yml` passes on the PR's final head SHA, after any review fixes. The PR carries the `integration`
  label. `integration.yml` is not a required check and there is no local Docker, so the run enforces this itself: a
  red, missing or stale run halts the `/dev` run at its safe halt (2.11), with no merge.

## Failure handling

| Failure | Handling |
|---|---|
| Unknown flag text, name or constraint collision, more than 253 lookup FKs | The build fails, naming the objects |
| Old database (`Patient.RaceId` present, or no `Patient_Race` FK) | The writers refuse before any write, with the rebuild message |
| Old database at migrate time | The catalog guard THROWs |
| `Patient_Race` not visible | The grant message |
| Required multi attribute with an empty set | The row is refused, as today |
| Unknown value name | `StandardValueCodes` raises, as today |
| Migration flip or copy with data | The pre-check THROWs, the transaction rolls back and nothing changes |
| `TODO` or an unsupported decision | Refused at validation; no script is written |
| Concurrent writers on one set | Serialised by the parent-row lock |

Nothing is swallowed.

## Delivery and validation

- One PR. CI: the seven required checks plus `integration` (label).
- Merge (user, 2026-12-22): `/dev` auto-merges after a clean review round, only with `integration.yml` green on the
  final head SHA; otherwise it halts with the PR open.
- After merge, the user:
  1. rebuilds the O3 database from the new DDL;
  2. grants the login access to the value tables (D14);
  3. reloads.

## Deferred (not missing work)

- Loading more than one value per attribute from Aria. Each writer adds that in its own issue.
- Plain (not coded) multi attributes: 49 under D2, including the two `Yes, if IsPlanSum = True` UID attributes.
- #34 (code_remaps).
- Views over value tables.
- A data-moving migration from columns to value tables (DDL-only premise).

## Open questions

None.
