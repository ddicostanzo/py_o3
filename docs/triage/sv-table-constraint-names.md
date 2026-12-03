# Triage notes: #45 individual standard-value tables reuse constraint/index names

Base: origin/master e537459 (post-#40). Baseline full suite: 1 failed (#52 owner_only), 1504 passed (pre-#40 74d5e87).

## Pass 0: feedback loop
Scratch script over O3_20261106_Fixed (pre-#40 keys, 165 tables):
- MSSQL `create_individual_standard_value_tables`: `CONSTRAINT AK_NumericCode` x165.
- PSQL: the dialect drops the constraint name (`Unique(NumericCode)`, PG auto-names `<table>_numericcode_key`), so no constraint collision.
- Both dialects via `StandardListTableCreator.insert_commands()`: `IX_StandardValueLookup_NumericCode` x165 (the workflow never calls insert_commands, so its output only collides on MSSQL).
- Full CLI build (`--include-lookup --include-patient-hash`, both servers): 76 / 75 constraint+index names, 0 duplicates.
RED file (scratchpad t45/test_sv_constraint_names.py) on post-#40 master: 6 failed / 4 passed (the 4 are guards).

## Reachability
Only `api.workflow.create_individual_standard_value_tables` (exported from `api/__init__`) and tests call it. Not reachable from `cli.py` or `main.py`. It emits `sql_table()` only: no INSERTs, no index.

## PostgreSQL 63-char note (pre-existing, #40 naming)
Post-#40 table names are attribute string codes up to 69 chars. 2026_Fixed: 3 table names and 19 `IX_<table>_NumericCode` names exceed 63 (PG truncates with a NOTICE) but none collide after truncation. 2025-07 has one truncation collision, in the table names themselves. Out of scope for #45.

## Prototype
`StandardListTableCreator(..., unique_constraint_name=None, index_name=None)` defaulting to `AK_{table_name}_NumericCode` / `IX_{table_name}_NumericCode`; `LookupTableCreator` passes the legacy names. Full suite with prototype + RED file: 1 failed (#52), 1521 passed. Goldens unchanged.

## Vault
[[generated-index-name-truncation-breaks-constraint-specific-catch]] (efcore): relevant only to the PG 63-char note. No direct hit.

## Explore agents / advisor
None spawned (direct measurement answered the questions). No advisor tool in this session.

## Implementation note (63-char check)
With the fix, the individual-tables check folded to 63 chars passes on O3_20261106_Fixed and O3_20250128_Fixed but fails on PSQL for O3_20261106, O3_20250709, O3_20250128, O3_20250119 and O3_20240918: two `IX_InterventionalProcedure_DistanceToPatientPrimaryResidenceDri...` index names share a 63-char prefix. Per the owner's decision the test does not model PG truncation; that is left to #80.
