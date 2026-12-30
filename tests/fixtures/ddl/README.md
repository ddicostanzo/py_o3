# Golden 2025 DDL

Golden DDL for `src/Resources/O3_20250128_Fixed.json`, generated from master
commit `b58a6a8` (`src/` unchanged from that commit when these were captured).
Default flags (the lookup is always emitted). Used to prove later generator changes
leave the 2025 output unchanged apart from the widened (and, on MSSQL, nvarchar, #255) lookup `StandardValueItemName`
and the trailing `O3SchemaVersion` statements (see `tests/test_ddl_golden.py`).

The goldens' `StandardValuesLookup` INSERT rows are incomplete: they were captured
while attributes sharing a ValueName overwrote each other's standard value lists
(#40). The test checks that every golden row is still generated and that the row
count equals the number of distinct NumericCodes (1055 raw, 1053 with `--clean`): the
lookup holds one row per NumericCode (#20), so the 2025 schema's one repeated value
(`O3_0030070_00015`, listed twice) is written once, while the goldens repeat it.

Run from the repo root:

```bash
uv run python src/cli.py -i src/Resources/O3_20250128_Fixed.json -o tests/fixtures/ddl/o3_20250128_fixed_mssql.sql       -s mssql
uv run python src/cli.py -i src/Resources/O3_20250128_Fixed.json -o tests/fixtures/ddl/o3_20250128_fixed_mssql_clean.sql -s mssql --clean
uv run python src/cli.py -i src/Resources/O3_20250128_Fixed.json -o tests/fixtures/ddl/o3_20250128_fixed_psql.sql        -s psql
uv run python src/cli.py -i src/Resources/O3_20250128_Fixed.json -o tests/fixtures/ddl/o3_20250128_fixed_psql_clean.sql  -s psql  --clean
```

Each command was run twice and the outputs were byte-identical (generation is
deterministic). `--clean` emits a UserWarning on stderr; that is expected.

PostgreSQL history (#44): the PostgreSQL goldens predate trigger-based history, so
the test strips the trigger functions at the top of the generated DDL and the
`<T>History` table plus its triggers (three on `<T>`, two on `<T>History`, #92) after each table's `;`, checking each
block is exactly `PSQLDialect.table_suffix` for that table and that there are 56
(one per golden table). Do not regenerate the goldens to absorb this.

Value tables (#270): the goldens predate them, and the generator now stores each multi-coded attribute (56 in the 2025
schema) in its own table `<Parent>_<Column without Id>` instead of a parent column. The test allows exactly this change
and nothing else, and the goldens stay unedited (do not regenerate them to absorb it):

- the value tables are stripped from the generated DDL, each found once by name (on PostgreSQL together with its
  `<T>History` block, before the 56 golden history blocks are counted);
- the parent columns the generated tables lack against the golden are compared by name with the model's multi-coded
  set (they must be equal, and the generated tables must have no column the golden lacks), then dropped from the golden;
  each dropped line's NOT NULL must equal the attribute's `required` (D4);
- the coded foreign keys are checked as moved: one per coded column, on the value table for a multi-coded attribute
  and on no parent column;
- the value tables' parent foreign keys are stripped as one contiguous block whose set of names equals the parent-FK
  names of the 56 value tables.

Foreign key indexes: the goldens predate them. The test strips one `CREATE INDEX` per relationship foreign key (one
block, right after those foreign keys) and the one on `DVHIngestSource.DVHCurveId`, each by its exact text. Do not
regenerate the goldens to absorb them.

`test_a_change_outside_the_value_tables_still_fails` mutates the generated text (an extra parent column, a dropped
parent column, a line inside the parent foreign key block, a coded FK moved back to its parent, an extra table, an
extra column in a value table) and requires the comparison to fail.
