# Findings: coded columns store O3 codes (#253)

Spec: issue #253 (plan.json supersedes its TDD sketch where they differ). Triage: docs/triage/lookup-id-columns-store-text.md.
Plan: docs/plans/coded-columns-numeric-code/plan.json. Run 1 = PR A = task-01, task-02 (closes #19, #20).

Environment: the repo is on a network share; numpy fails to load from a venv there. Run everything with
`UV_PROJECT_ENVIRONMENT=<local-disk venv dir>` (local disk), e.g.
`UV_PROJECT_ENVIRONMENT=<local-disk venv dir> uv run --extra dev pytest -q --tb=short`.

Facts:
- 2026 _Fixed: 1350 values, codes unique, no empty codes; '=' for DVHMetric_ComparisonType is O3_0430040_00011.
- 2025 _Fixed: O3_0030070_00015 (DiagStaging_Histology, "Adenosquamous carcinoma") appears twice, identical.
  Distinct codes: 1055 raw, 1053 clean.
- Lookup labels today pass through leave_letters_numbers_spaces_underscores_dashes (table_generator insert_commands,
  mssql_script _lookup_merge_lines); 125 of 1350 2026 labels change, symbols become ''.
- mssql_script._lit already escapes for T-SQL (quotes doubled, non-ASCII via NCHAR, pure ASCII output).
- One 2025 value contains a curly quote (non-ASCII) -> MSSQL renders N'..' + NCHAR(8220) + ...
- Golden 2025 DDL files are never regenerated (tests/fixtures/ddl/README.md); deltas live in tests/test_ddl_golden.py.

## task-01
Files: src/sql/dialect.py, src/sql/dialects/{mssql,psql}_dialect.py (new `string_literal`), src/sql/data_model_to_sql/table_generator.py,
src/migrations/mssql_script.py, tests/test_lookup_labels.py (new), tests/test_ddl_golden.py, tests/test_migration_script.py, tests/test_cli.py.
Decisions:
- `MSSQLDialect.string_literal` holds the former `_lit` body; `mssql_script._lit` now delegates to it (output unchanged).
  PSQL: `'` doubled only; backslashes stay literal (standard_conforming_strings), non-ASCII passes through (DDL file is UTF-8).
- insert_commands and `_lookup_merge_lines` write the raw value name; key-element, attribute and NumericCode keep their sanitizers.
- test_ddl_golden matches golden rows to generated rows by NumericCode (golden rows a set; actual rows a list so the total
  still equals the model's count).
Gotchas:
- PostgreSQL output can now contain non-ASCII, so tests reading the generated file must open it with encoding="utf-8"
  (the Windows default cp1252 raised UnicodeDecodeError): fixed in test_ddl_golden.py and tests/test_cli.py.
- tests/test_migration_script.py row regexes assumed `'label'`; a label with a quote or NCHAR is an expression, so the label
  group is now `(.+)`.
- Labels can contain `(`, `,` and `'`; anything that parses lookup INSERT rows must not split on commas.

## review-group-1 (task-01)

Verdict: PASS (no BLOCKING). Full suite on integration branch: 5033 passed, 93 skipped; ruff clean.
MSSQL string_literal byte-identical to old _lit (200k fuzz inputs).
- WARNING 1: PSQL DDL now contains non-ASCII (U+201C/U+201D in O3_0030070_00026) and assumes a UTF-8 client and
  standard_conforming_strings; fix candidates: SET client_encoding/standard_conforming_strings preamble, or ASCII
  U&'' escapes in PSQLDialect.string_literal.
- WARNING 2: README.md (~901) custom-dialect sentence must name string_literal() (SQLDialect is runtime_checkable).
- NOTE 3: lookup label column varchar(1024): NCHAR outside the DB code page becomes '?'. None in 2025/2026.
- NOTE 4: no NUL/backslash/newline/$( in schemas.
- NOTE 5: next --refresh-lookup rewrites ~125 labels on an existing DB (history rows); document in migrations README.
- NOTE 6: owned_tables._string_literal duplicates quoting; mssql_script builds MSSQLDialect() directly;
  test_ddl_golden lacks explicit `assert golden_rows`.
