# Plan: nullable backfill for coded NOT NULL additions with no sentinel (#26)

## Goal

A migration that adds a new NOT NULL **coded** column whose target value list has no
Unknown / Not documented / Not specified / Other member must not invent a clinical
value for existing rows. Policy (user, 2026-12-03): the curator records a `nullable`
backfill with a reason; the column is added **nullable**, existing current and history
rows hold NULL, and the migrated database deviates from the fresh build on that one
column (as a `keep` removal already does). New writes still supply a value.

Real case: 2026 `DiagStaging.MarginStatusId` (Negative/Positive).

## Decisions-file format

A `backfills` entry carries either `value` or `nullable: true`, never both:

```json
{"table": "DiagStaging", "column": "MarginStatusId", "nullable": true,
 "reason": "No unknown-like member; rows before 2026 did not record it"}
```

## Steps

1. **Validator** (`src/migrations/decisions.py`, `backfills_kept` loop near line 569).
   For an entry with a `nullable` key:
   - refuse unless `nullable is True`;
   - refuse when the entry also has a `value` key ("set value or nullable, not both");
   - refuse unless the column is coded and `_sentinel(col.values) == TODO`
     (message names the table.column and says nullable is only for a coded column
     whose list has no Unknown/Not documented/Not specified/Other member);
   - skip the value checks. The reason check (`TODO` reason refused) already runs in `audit`.
   Entries without `nullable` keep today's checks. Value backfills stay legal for any member
   (the real fixture backfills `DVHMetric.ComparisonTypeId` with `"="`).
   Update the `check_decisions` docstring refusal list.
2. **Draft** (`draft_decisions`): unchanged. A coded column with no sentinel still drafts
   `"value": "TODO"`; the README tells the curator about the nullable form.
3. **Generator** (`src/migrations/mssql_script.py`):
   - load: `self.backfill` keeps only entries with a value; a new `self.nullable_adds` set
     holds the `(table, column)` keys of `nullable: true` entries (today the dict
     comprehension raises `KeyError` on an entry without `value`);
   - `_add`: when the key is in `self.nullable_adds`, emit
     `ALTER TABLE <t> ADD <col> <sql_type> NULL;` built explicitly (not `col.text`, which
     carries the fresh build's NOT NULL); if `col.default` is set, also emit
     `ALTER TABLE <t> ADD CONSTRAINT <df> DEFAULT <default> FOR <col>;` into
     `ddl_defaults` (no `WITH VALUES`, so existing rows stay NULL). One-line comment citing #26.
   - History: versioning stays ON for an add (it is turned OFF only for a table drop), so
     SQL Server propagates the added column to the history table, the same route as the
     existing nullable add (`ADD {col.text}`). No separate history statement.
   - The validator's refusal for a `"TODO"` value on a coded column with no sentinel gains one
     clause pointing to the nullable form (`… or set "nullable": true (no Unknown-like member)`).
4. **Spec** (`docs/specs/2026-12-03-o3-schema-migrations.md`): amend the `backfills`
   paragraph (nullable form, when it is allowed, the deviation from the fresh build), the
   refusal list (a nullable backfill on a column that is not coded or has a sentinel; both
   `value` and `nullable`), the generated-script mapping (nullable backfill → `ADD … NULL`),
   **AC6** (the catalog equals the fresh build except kept columns *and nullable-backfill
   columns, which differ only in nullability*) and **AC7** (nullable-backfill columns hold
   NULL in current and history rows).
5. **README** (`src/Resources/migrations/README.md`): the format line and the backfills
   bullet gain the nullable form and when to use it.
6. **Real fixture** (`tests/fixtures/migrations/real/0001_*.json`): replace the
   `DiagStaging.MarginStatusId` entry (`"Negative"`, FIXTURE ONLY) with the nullable form
   and a real reason.
7. **Container tests** (`tests/test_migration_mssql.py`):
   - `_kept_columns` stays as is; add a helper returning the nullable-backfill keys from the
     decisions file;
   - `_assert_same_catalog` gains a second allowed deviation, passed as an explicit set that
     defaults to empty (so the synthetic-pair call stays strict): a nullable-backfill column
     (and its history copy) is present in both catalogs, identical except `is_nullable`
     (1 in migrated, 0 in fresh); assert exactly current + history rows match per key;
   - `_real_seeds` backfills list: `MarginStatusId` becomes a NULL expectation;
     `test_ac7_real_values_and_periods` compares value backfills against the decisions'
     value entries and asserts NULL in every current and history row for the nullable ones
     (row counts as before the migration).

## Acceptance tests

Unit: AT1–AT6 in `tests/test_migration_decisions.py` (via `check_decisions`, helpers `_dec`,
`_bf`, `_pair`, `_a`); AT7 in `tests/test_migration_script.py` through the public path the
existing backfill tests use (`_small(old, new, backfills=[...])`), never `_add` directly.
Existing assertion to update: `test_backfill_adds_with_values_then_drops_the_temporary_default`
expects the real script to hold 10 `WITH VALUES;` and 10 `DROP CONSTRAINT DF_mig_`; the
nullable `MarginStatusId` makes both 9. `tests/test_migration_fixtures.py` must still pass
(every real-fixture entry carries a reason). `expected_draft_*.json` is unchanged (draft unchanged).
- AT1: nullable backfill on a coded NOT NULL addition with no sentinel member validates.
- AT2: nullable backfill on a coded column whose list has `Unknown` is refused, naming the column.
- AT3: nullable backfill on a plain (not coded) column is refused.
- AT4: an entry with both `value` and `nullable: true` is refused.
- AT5: `nullable: false` (or any non-`true`) is refused.
- AT6: a nullable entry with reason `"TODO"` is refused.
- AT7: the generated script adds the column as `NULL`, without `WITH VALUES` and without
  a temporary default; with a fresh-build default, a separate `ADD CONSTRAINT … DEFAULT … FOR` follows.

Container (`scripts/mssql_integration.sh`, real pair on SQL Server 2022):
- AT8: AC6 catalog parity passes with `DiagStaging.MarginStatusId` nullable in the migrated
  DB and NOT NULL in the fresh build, and nothing else differs.
- AT9: every pre-existing current and history `DiagStaging` row has NULL `MarginStatusId`.
- Full unit suite and container suite pass.

## Deferred

- Snapshots still read the column as NOT NULL, so a later step that touches the column
  (rename, convert, removal, `new_empty`) is refused by its guard before any DDL
  ("nullability differs from the from schema"). Safe failure, but that step cannot run
  until the guard knows about the deviation. File as a `hardening` issue.
- No tool to tighten the column to NOT NULL once real values are filled in.
- PostgreSQL (#33).
