# Golden 2025 DDL

Golden DDL for `src/Resources/O3_20250128_Fixed.json`, generated from master
commit `b58a6a8` (`src/` unchanged from that commit when these were captured).
Default flags plus `--include-lookup`. Used to prove later generator changes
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
uv run python src/cli.py -i src/Resources/O3_20250128_Fixed.json -o tests/fixtures/ddl/o3_20250128_fixed_mssql.sql       -s mssql --include-lookup
uv run python src/cli.py -i src/Resources/O3_20250128_Fixed.json -o tests/fixtures/ddl/o3_20250128_fixed_mssql_clean.sql -s mssql --include-lookup --clean
uv run python src/cli.py -i src/Resources/O3_20250128_Fixed.json -o tests/fixtures/ddl/o3_20250128_fixed_psql.sql        -s psql  --include-lookup
uv run python src/cli.py -i src/Resources/O3_20250128_Fixed.json -o tests/fixtures/ddl/o3_20250128_fixed_psql_clean.sql  -s psql  --include-lookup --clean
```

Each command was run twice and the outputs were byte-identical (generation is
deterministic). `--clean` emits a UserWarning on stderr; that is expected.

PostgreSQL history (#44): the PostgreSQL goldens predate trigger-based history, so
the test strips the trigger functions at the top of the generated DDL and the
`<T>History` table plus its triggers (three on `<T>`, two on `<T>History`, #92) after each table's `;`, checking each
block is exactly `PSQLDialect.table_suffix` for that table and that there are 56
(one per golden table). Do not regenerate the goldens to absorb this.
