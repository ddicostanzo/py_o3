# #47 Structured ColumnSpec instead of regex-parsing generated DDL: triage notes

Base origin/master f8d31e0. Worktree `py_o3-column-spec`, branch `fix/47-column-spec`.
Master baseline: `uv run --extra dev pytest -q` -> 1671 passed, 34 skipped, 0 failures.

## Pass 0: feedback loops

This is a refactor, so there are two loops: a red-capable probe for the coupling, and a byte-identity check.

### Probe: perturb only the formatting of generated column text

Scratch script (outside the repo): wraps `AttributeToSQLColumn.column_creation_text` and
`RelationshipToColumn.column_creation_text` with a formatting-only rewrite (each variant is DDL SQL Server accepts
with the same meaning), then runs `migrations.diff.snapshot_schema` on `O3_20261106_Fixed.json` and compares
name/sql_type/family/length/precision/scale/nullable/default of every column with the unperturbed snapshot.

```
LOUD          lowercase null               ValueError: Unparseable generated column text in table 'Patient': 'MRN varchar(max) null'
LOUD          DEFAULT before NOT NULL      ValueError: Unparseable SQL type "varchar(max) DEFAULT '='"
LOUD          named DEFAULT constraint     ValueError: Unparseable generated column text in table 'ReirradiationEvaluation_DVHMetric': ...
LOUD          COLLATE on varchar           ValueError: Unparseable SQL type 'varchar(max) COLLATE Latin1_General_CI_AS'
SILENT-WRONG  CHECK after DEFAULT          1 columns differ, e.g. ('ReirradiationEvaluation_DVHMetric', 4): {'default': ("'='", "'=' CHECK (1 = 1)")}
SILENT-WRONG  double-quoted identifiers    1 columns differ, e.g. ('RTTreatedPlanQAMeasurement', 2): {'name': ('References', '"References"')}
SILENT-WRONG  decimal(19, 9)               101 columns differ, e.g. ('Patient', 6): {'sql_type': ('decimal(19,9)', 'decimal(19, 9)')}
OK            tab separators
```

- LOUD: `migration-draft` / `migrate` stop with a ValueError that blames "unparseable generated column text".
- SILENT-WRONG (CHECK): the trailing clause is swallowed into `default`; `mssql_script._add` then emits
  `ADD CONSTRAINT DF_mig_n DEFAULT '=' CHECK (1 = 1) FOR [col]`.
- SILENT-WRONG (quotes): the column name keeps its quotes; the guard looks up `"References"` in `sys.columns` and
  `_q` emits `["References"]`.
- `decimal(19, 9)` is a type-text change, not a line-format change. ColumnSpec does not fix it (see below).

Second probe: with `MSSQLDialect.type_map["Decimal"] = "decimal(19, 9)"`, the committed real decisions file stops
validating: `type_changes entry DiagStagingHN.HPVStatus says decimal(19,9) -> varchar(max) but the diff has
decimal(19, 9) -> varchar(max)`. The type text is a persisted contract (decisions `from_type`/`to_type`), so
`ColumnSpec.sql_type` must be exactly today's type text, including the uppercase `INT` of relationship columns.

### Byte-identity snapshot

Scratch script `snapshot_47.sh <outdir>` (run from the repo root) writes 20 artifacts:
- 16 DDL files: 4 buildable schemas (O3_20250128_Fixed, O3_20250709, O3_20261106, O3_20261106_Fixed) x
  {mssql, psql} x {no flags, `--clean --phi-allowed --include-patient-hash` (+ `--include-lookup` except 2025, #20)};
- `migrate` for `tests/fixtures/migrations/real` and `.../synthetic` (one .sql each);
- `migration-draft` 2025 _Fixed -> 2026 _Fixed (byte-equal to `expected_draft_20250128_to_20261106.json`);
- `migrate --adopt-build-flags`.

Run twice on master: `diff -r` empty (deterministic).

## Investigation (inline; no Explore agents)

The code involved is ~1,000 lines in five files and every consumer was found by grep, so agents were not spawned.

- `migrations/diff.py::_column_def` matches `_COLUMN_RE` on `column.column_creation_text` to recover name, type,
  NULL/NOT NULL and DEFAULT. `parse_sql_type` then splits the type text into family/length/precision/scale.
- Producers:
  - `AttributeToSQLColumn` stores nullability as a SQL fragment: `column_nullable` is `'NULL'`, `'NOT NULL'` or
    `"NOT NULL DEFAULT '='"` (the DEFAULT rides inside the "nullable" string).
  - `RelationshipToColumn` (base) / `ChildRelationshipToColumn` (only subclass since #48): name from
    `getattr(relationship, element_field)`, type `dialect.integer_type.upper()`, nullable fixed `"NOT NULL"`.
- Consumers of the parsed fields: `diff.compare_columns`, `decisions` (type texts persisted as
  `from_type`/`to_type`), `mssql_script` (`col.text` verbatim for nullable ADD; `col.sql_type`, `col.default`,
  `col.nullable` for NOT NULL ADD, ALTER, guard rows).
- `KeyElementTableCreator.sql_table` joins `column_creation_text`; the same text is what the regex reads back, so the
  DDL is rendered from fields and then parsed back into the same fields.
- Not consumers: owned tables (`CustomTable` static strings: lookup, PatientIdentifierHash, DVHIngestSource,
  O3SchemaVersion) are excluded from the snapshot by construction.
- Dead: `SQLDialect.alter_table_add_column` (both dialects) has no caller since #48 deleted `add_columns.py`; only
  `tests/test_sql_dialect.py` (4 tests) uses it.
- Tests pin: `column_nullable` strings (~20 asserts in `test_attribute_to_column.py`), `column_creation_text`
  (33 uses in 5 files), `ColumnDef(...)` built directly (3 places). The plan keeps all three surfaces.

Why the tests did not catch it: every producer and the regex agree today, and no test changes the text format.

## Vault

- [[diagnose-refactor-regression]]: a refactor can pass the suite while weakening an invariant; drives the
  before/after `diff -r` gate on all 20 artifacts, not only the four goldens.
- [[stale-test-seeds-internal-shape-after-refactor]]: tests construct `ColumnDef` directly; keep its field set
  unchanged so they do not rot.

## Coordination

- #44 (fix/44-psql-history, in flight) edits `sql/dialect.py` (adds `history_preamble`, `table_suffix` docstring),
  `psql_dialect.py` (top of file and `table_suffix`), `mssql_dialect.py` (near `table_suffix`),
  `table_generator.py` (`table_suffix` docstring), `test_ddl_golden.py`, `test_sql_dialect.py`,
  `test_table_generator.py`, `test_reserved_words.py`.
- #49 (being triaged) moves owned tables (O3SchemaVersion, DVHIngestSource) into the dialects or an owned-tables
  module and touches `api/workflow.py`, `table_generator.py` (DVHIngestSource), `mssql_dialect.table_suffix`.
- #47 boundary: ColumnSpec and its renderer live in a new module `sql/column_spec.py`, not as dialect methods, so #47
  does not edit any dialect method #44/#49 touch. #47 does not edit `table_generator.py`, the goldens or
  `test_ddl_golden.py`. Its only `sql/dialect.py` edit is the `ColumnGenerator` protocol at the bottom (plus,
  optionally, deleting `alter_table_add_column`, a separate hunk at the bottom of each file). Owned tables stay
  string-built; #49 may adopt `ColumnSpec` later but does not need to.

## advisor

No advisor tool in the triage session; no advisor-driven changes.

## Posted

Triage posted as a comment on #47 (TDD plan, byte-identity method, boundaries, owner decisions).
