# #48 Dead code in the DDL generator: triage notes

Worktree `py_o3-generator-dead-code`, branch `fix/48-generator-dead-code`, base origin/master 1557cf1.
Master baseline: `uv run --extra dev pytest -q` -> 1642 passed, 32 skipped, 0 failures.

## Pass 0: feedback loop

This is a chore, not a bug, so the loop is a byte-identity check on generated DDL rather than a red symptom.
`snap.sh <worktree> <outdir>` (session scratchpad, not committed) runs `src/cli.py` for 4 buildable schemas
(O3_20250128_Fixed, O3_20250709, O3_20261106, O3_20261106_Fixed) x {mssql, psql} x {no flags,
`--clean --phi-allowed --include-lookup --include-patient-hash`} = 16 files. Baseline captured from master.
After the change: rerun into a second directory and `diff -r baseline after`; it must be empty.
`tests/test_ddl_golden.py` covers only the 2025 _Fixed schema via the CLI; the 16-file diff covers the rest.

## Item-by-item verification (grep of src/, tests/, scripts/, tools/, README.md, pyproject.toml)

| Item | Production callers | Test callers | Exported? | Verdict |
|---|---|---|---|---|
| `sql/data_model_to_sql/add_columns.py` (`add_column_sql_command`, `add_foreign_key_column_sql_command`) | none | `tests/test_add_columns.py` only | no (`sql/__init__` exports only SQLDialect, get_dialect) | dead: delete module and its test file |
| `InstanceRelationshipToColumn` (relationship_to_column.py) | only `_create_instance_based_columns` | none | no | dead |
| `KeyElementTableCreator._create_instance_based_columns` | none (call is commented out in `_create_columns`) | none | no | dead |
| `O3KeyElement.instance_of_relationships` | only `_create_instance_based_columns` | MagicMock attribute set in `tests/test_table_generator.py` `_mock_key_element` and `tests/test_reserved_words.py` `_key_element` (no assertions) | class exported from `base`, property not documented | dead once the two above go; filter on predicate contradicts docstring (subject). Delete rather than fix |
| `if not check_sql_server_type(...): raise ValueError("Unsupported SQL Server Type")` | n/a | n/a | n/a | unreachable: `check_sql_server_type` returns True or raises its own ValueError. Sites at 1557cf1: relationship_to_column.py:42, foreign_keys.py:34, table_generator.py:50 (not listed in the issue), add_columns.py:33 and :67 (go with the module). Issue's line numbers (foreign_keys:164, add_columns:264, attribute_to_column:175) are stale |
| `AttributeToSQLColumn.__init__` isinstance check (attribute_to_column.py:69) | n/a | `test_attribute_to_column.py::TestUnsupportedSQLServer` (ValueError, no message match) | n/a | duplicate of `check_sql_server_type`, same message text; replace with a call |
| `api.workflow.create_tables` | `src/cli.py:101`, `src/main.py:27` (#50 deletes main.py) | test_workflow, test_dicom_o3_writer, test_o3_writer_mssql, tests/etl/test_loader | yes: `api.__all__` and top-level `src/__init__.__all__`; documented in README.md:31-38 | NOT dead: it is the documented public entry. Keep (user decision) |

Not found anywhere: no `InstanceAssociated-with` consumer in src besides the dead property. Migrations' ALTER ... ADD
rendering lives in `migrations/mssql_script.py` and does not use add_columns.py.

Error contract after removing the wrappers: every site still raises `ValueError("Provided SQL server X is not
supported. Only MSSQL and PSQL are supported.")` from `check_sql_server_type` (also called again inside
`get_dialect`). The dead `"Unsupported SQL Server Type"` string never surfaced, and no test matches it.

## Conflicts with in-flight work

- #45 edits `StandardListTableCreator` in table_generator.py. #48 touches the import line, `SQLTable.__init__`
  and `KeyElementTableCreator` only; textual conflict unlikely, rebase on whichever lands second.
- #50 deletes src/main.py (a `create_tables` caller). No interaction if create_tables is kept.
- CLAUDE.md "Project Structure" lists add_columns.py and test_add_columns.py; update it.

## Notes for follow-ups

- #47 (ColumnSpec): after #48, `RelationshipToColumn` has a single subclass, `ChildRelationshipToColumn`, and the
  base's `element_field`/`nullable` parameters exist only for the deleted instance subclass. Leave the collapse to
  #47, which rewrites these classes as ColumnSpec producers. The column renderers #47 must cover shrink to
  `AttributeToSQLColumn` and `ChildRelationshipToColumn`; add_columns.py is no longer a consumer. Migration ADD
  COLUMN text is built in `migrations/mssql_script.py` from diff.py's parsed columns, so #47 should route that
  through ColumnSpec too.
- #49 (owned tables): `create_tables` is the natural seam for composing O3 tables with owned tables
  (DVHIngestSource, O3SchemaVersion), which the CLI currently appends by hand. Another reason to keep it.
  Server-type validation is now one place (`check_sql_server_type`, reached via `get_dialect`); owned tables
  moved behind the dialect layer get it for free.

## advisor

No `advisor` tool in this session; step skipped.
