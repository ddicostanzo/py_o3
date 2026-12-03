# Triage: StandardValuesLookup drops standard values (value_name key collision), #40

Worktree: `py_o3-lookup-key-collision`, branch `fix/40-lookup-key-collision` (from origin/master `98b0c0d`).

## Vault

`vault-find` (py_o3 standard value lookup collision NumericCode; body search "dict key collision overwrite"):
no relevant notes.

## Pass 0: feedback loop

Scratch script (not committed) loads every schema in `src/Resources` with `clean=False/True` and compares the
values in the model against `create_standard_value_lookup_table(...).items`, then counts duplicate sanitized
NumericCodes in the current lookup and in the full value set.

```
O3_20240918.json        lists_in_dict=129 total_values=1021 lookup_rows=861  dropped=160 dup_codes_lookup=1 dup_codes_all=1
O3_20250119.json        lists_in_dict=130 total_values=1047 lookup_rows=883  dropped=164 dup_codes_lookup=1 dup_codes_all=1
O3_20250128.json        lists_in_dict=133 total_values=1068 lookup_rows=900  dropped=168 dup_codes_lookup=0 dup_codes_all=0
O3_20250128_Fixed.json  lists_in_dict=129 total_values=1056 lookup_rows=895  dropped=161 dup_codes_lookup=1 dup_codes_all=1
O3_20250709.json        lists_in_dict=137 total_values=1093 lookup_rows=914  dropped=179 dup_codes_lookup=0 dup_codes_all=0
O3_20261106.json        lists_in_dict=183 total_values=1384 lookup_rows=1143 dropped=241 dup_codes_lookup=0 dup_codes_all=0
O3_20261106_Fixed.json  lists_in_dict=165 total_values=1350 lookup_rows=1121 dropped=229 dup_codes_lookup=0 dup_codes_all=0
O3_20220908 / OORO_20220908 (do not build, #35): dropped=82, dup codes 64 -> 86 if fixed
O3_20240221 (does not build, #35): dropped=133, no dup codes
```
(clean=False shown; clean=True has the same drop pattern, e.g. 2025_Fixed 1054/893, 2026_Fixed 1350/1121.)

The issue's numbers reproduce exactly: 2026 _Fixed has 218 coded attributes but only 165 distinct ValueNames,
so 53 lists (229 values) are overwritten. In 2026 _Fixed, 22 ValueNames collide across 75 attributes
("String Code"/"Numeric Code" x6, "Value Type"/"Key Element"/"Summary Time Point Type" x5, "Residence During
Treatment" and the distance attributes x4, ...).

Red test (scratch copy, see TDD plan): 16/16 fail on master, 16/16 pass with the prototype fix.

### Baseline caveat (Windows checkout, #41)

On this Windows worktree (`core.autocrlf=true`, no `.gitattributes`) master's suite is already red:
23 failed / 68 errors, all from CRLF in the checked-out schema files (decisions SHA-256 mismatch, #41) and
CRLF-vs-LF DDL output. On an LF export (`git -c core.autocrlf=false archive HEAD`) master has 7 failures, all
CRLF output vs LF goldens (`test_ddl_golden` x4, `test_o3_2026_ddl::test_fixed_ddl_identical_with_and_without_clean`
x2, one dicom_ingest permission test). /dev must diff against this baseline, or work from an LF checkout.

## Root cause (confidence HIGH)

`O3DataModel.__read_standard_values` builds `standard_value_lists` as `{attribute.value_name: list}`. ValueName
is a display label and is not unique across key elements (or even within one), so later attributes overwrite
earlier ones. Every consumer of `standard_value_lists` inherits the loss.

Introduced with the dict in the earliest commits (last touched `b04770a`, 2025-02-26 "Update names"); never
tested with colliding names: `tests/test_workflow.py` mocks the dict with distinct keys, `tests/test_integration.py`
only asserts "non-empty" / "CREATE TABLE present", and the synthetic migration schemas (SYNTHETIC_O3_A/B) have no
repeated ValueNames.

## Consumers of `standard_value_lists`

| Consumer | Effect today | Effect of the fix |
|---|---|---|
| `api.workflow.create_standard_value_lookup_table` (used by `cli.py --include-lookup`, `main.py`, migrations) | lookup missing 161 (2025 _Fixed) / 229 (2026 _Fixed) rows | all values present |
| `migrations.mssql_script.MigrationScript.lookup_merge` (via the above) | MERGE source missing the same rows; duplicate-code check blind to them; on a real DB, rows never inserted | MERGE inserts the missing rows (`WHEN NOT MATCHED BY TARGET`); no new duplicates in any buildable target |
| `api.workflow.create_individual_standard_value_tables` (public API only; no CLI path) | one table per distinct ValueName, data from the last attribute | needs a new table-name source: dict key is no longer a name |
| `migrations.diff` | not a consumer (reads `attribute.standard_values_list` per attribute) | none |
| `dicom_ingest`, `etl` | not consumers (no lookup decode path) | none |

## Knock-on checks (done on an LF scratch export with the prototype fix)

Prototype: key `(ke.string_code, attr.string_code)`, iterate key elements then attributes;
`create_individual_standard_value_tables` names tables by the attribute string code.

- Duplicate NumericCodes: the fix surfaces **no new duplicates** in any buildable schema. 2025 _Fixed's
  `O3_0030070_00015` (#20) is already in today's lookup and stays the only one; 2024-09 and 2025-01-19 have one
  pre-existing duplicate each, unchanged. Only the non-building 2022 schemas would gain duplicates (64 -> 86).
- Attribute string codes are unique among coded attributes in every buildable schema (sanitized too), so they
  are safe individual-table names. They are not always key-element-prefixed (`RTPhaseTarget_DoseUnit` in 2025),
  so the pair is the safer dict key.
- Golden DDL (`tests/fixtures/ddl`, 2025 _Fixed + `--include-lookup`): only the StandardValuesLookup INSERT rows
  change. Old golden rows (895) are a strict subset of new rows (1056 = model total); everything outside the
  lookup INSERT batches is byte-identical. `test_ddl_golden` fails as written (row order changes too, because
  dict order follows attribute order now).
- Migration fixtures (`tests/fixtures/migrations/real/0001_*.json`, synthetic, expected_draft): unchanged; the
  decisions file carries no lookup rows. `TestLookupMerge` compares against `create_standard_value_lookup_table`
  and passes with the fix (2026 MERGE source = 1350 rows, 14 batches).
- Other tests broken by the prototype: `test_workflow::TestCreateIndividualStandardValueTables::test_creates_table_per_standard_value_list`
  (mock keys are strings) and `test_integration::TestStandardListIntegration::test_standard_list_table_creation` /
  `test_standard_list_insert_commands` (pass the dict key as a table title).
- Container tests (`test_migration_mssql`) use the synthetic schemas: no collisions, so unaffected.

## Pass 1 / Pass 2 agents

None spawned. The issue already named the line; direct measurement and a prototype run answered every open
question (consumers, fixtures, duplicate codes) with HIGH confidence, so the parent's cap of 2 Explore agents was
not used.

## advisor

No `advisor` tool in this session; skipped.

## Decisions for the user

1. **Public type of `O3DataModel.standard_value_lists`.** Recommended: `dict[tuple[str, str], list[O3StandardValue]]`
   keyed `(key element string code, attribute string code)`, as the issue says. Alternative: key by attribute
   string code alone (keeps `dict[str, ...]`; unique today but not guaranteed by the schema).
2. **Individual standard value tables** (`create_individual_standard_value_tables`, public API, no CLI flag):
   names change from sanitized ValueName (165 tables, e.g. `ValueType`) to attribute string code (218 tables,
   e.g. `RTCourse_ResidenceDuringTreatment`). Recommended; nothing in the repo builds them.
3. **Existing databases.** A DB built with `--include-lookup` from 2026 _Fixed is missing 229 lookup rows and
   there is no 2026 -> 2026 migration to repair it. A 2025 DB migrated with 0001 + `--include-lookup` will now
   get the missing rows inserted by the MERGE (correct, but more rows than before). Recommended: out of scope
   here; file a follow-up for a lookup refresh path (e.g. reuse `lookup_merge` behind a `migrate --refresh-lookup`).
4. **Golden DDL policy.** Recommended: keep the goldens unedited and teach `test_ddl_golden` one more allowed
   delta (lookup INSERT rows: old rows are a subset, count equals the model total), matching the README's
   "goldens stay unedited" policy. Alternative: regenerate the four goldens.
