# Findings: coded columns store O3 codes (#253)

Spec: issue #253 (plan.json supersedes its TDD sketch where they differ). Triage: docs/triage/lookup-id-columns-store-text.md.
Plan: docs/plans/coded-columns-numeric-code/plan.json. Run 1 = PR A = task-01, task-02 (closes #19, #20).

Environment: the repo is on a network share; numpy fails to load from a venv there. Run everything with
`UV_PROJECT_ENVIRONMENT=C:/Users/dico01/AppData/Local/py_o3_venv` (local disk), e.g.
`UV_PROJECT_ENVIRONMENT=C:/Users/dico01/AppData/Local/py_o3_venv uv run --extra dev pytest -q --tb=short`.

Facts:
- 2026 _Fixed: 1350 values, codes unique, no empty codes; '=' for DVHMetric_ComparisonType is O3_0430040_00011.
- 2025 _Fixed: O3_0030070_00015 (DiagStaging_Histology, "Adenosquamous carcinoma") appears twice, identical.
  Distinct codes: 1055 raw, 1053 clean.
- Lookup labels today pass through leave_letters_numbers_spaces_underscores_dashes (table_generator insert_commands,
  mssql_script _lookup_merge_lines); 125 of 1350 2026 labels change, symbols become ''.
- mssql_script._lit already escapes for T-SQL (quotes doubled, non-ASCII via NCHAR, pure ASCII output).
- One 2025 value contains a curly quote (non-ASCII) -> MSSQL renders N'..' + NCHAR(8220) + ...
- Golden 2025 DDL files are never regenerated (tests/fixtures/ddl/README.md); deltas live in tests/test_ddl_golden.py.
