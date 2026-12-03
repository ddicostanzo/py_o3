# Triage #46: nullability falls back to NULL on unrecognised AllowNullValues wording

Branch `fix/46-nullability-unknown-wording`. Related: #21 (`'No, Default to EqualTo'` on non-string columns, out of scope here).

## Pass 0: feedback loop

Command (scratch script that builds `AttributeToSQLColumn` from a MagicMock attribute):

```
uv run --extra dev python <scratchpad>/t46/repro.py
phi=True  No for systems alloing PHI. Yes for systems n -> NOT NULL  warnings=0
phi=True  No for systems that allow PHI. Yes otherwise  -> NULL      warnings=1   <- reworded upstream: silently nullable
phi=False Yes for systems allowing PHI. No for systems  -> NOT NULL  warnings=0
phi=False Yes for systems that allow PHI. No otherwise  -> NULL      warnings=1   <- same, opposite direction
```

Red-capable: the RED test in Cycle 1 (pytest.raises on an unknown wording) fails today because the constructor
returns a NULL column instead of raising.

Baseline `uv run --extra dev pytest -q` in this worktree: 23 failed, 68 errors, 1364 passed. All of them are
line-ending artefacts of the Windows checkout (`core.autocrlf=true`; e.g. `SHA-256 mismatch for 'from' schema
file O3_20250128_Fixed.json`, golden DDL `\r\n` vs `\n`). None touch nullability; the same files hash identically
in the main checkout. /dev should compare against this baseline, not against zero.

## Survey: every distinct AllowNullValues value per schema

Raw JSON walk over `src/Resources/*.json` (script `survey_allow_null.py`), compared with the recognised sets
`_ALWAYS_NULLABLE`, `_ALWAYS_NOT_NULL`, `_NOT_NULL_DEFAULT_EQUALS`, `_PHI_DEPENDENT`:

| Schema | Buildable | Values not in any set |
|---|---|---|
| O3_20250119, O3_20250128, O3_20250128_Fixed, O3_20250709, O3_20261106, O3_20261106_Fixed | yes | only `There must be either a PatIDAnon value, a PatientMRN value or both. Both cannot be blank.` on `Patient_MRN` and `Patient_AnonPatID` |
| O3_20240918, O3_20240221 | no (`Decimial` type -> ValueError) | same patient-identifier rule, on `Patient_MRN` / `Patient_AnonPatID` |
| O3_20220908, OORO_20220908 | no | the patient-identifier rule on `PatientMRN` / `AnonPatID` (no underscore), and `Yes, if  diagnosis is for secondary cancer` (double space) on `StagingM` |

Values that are recognised everywhere: `Yes`, `No`, `True` (string), `Yes, if diagnosis is for secondary cancer`,
`Yes, except when intervention is TURP`, `No, Default to EqualTo` (2025-07 onward), and the three PHI-dependent
sentences (the upstream still ships the `alloing` typo; the corrected spelling is pre-registered).

Building every attribute through `AttributeToSQLColumn` for phi_allowed True and False, plain and `--clean`
(script `allschemas.py`):

- All six buildable schemas: **0 fallback hits**. The patient-identifier rule wording reaches the fallback check
  but the `Patient_MRN` / `Patient_AnonPatID` string-code overrides set the value first, so no warning fires.
- O3_20240918, O3_20240221: 0 fallback hits; they already fail on data type.
- O3_20220908, OORO_20220908: 3 fallback hits: `PatientMRN`, `AnonPatID`, `StagingM`. This is the issue's risk,
  observed: the 2022 string codes do not match the `Patient_MRN` override, so with phi_allowed=True the MRN
  column would be emitted `NULL` (should be `NOT NULL`) and AnonPatID `NULL` under phi_allowed=False (should be
  `NOT NULL`), with only a warning. These schemas already fail the build on data type, so nothing ships today.

## Pass 1 (done inline; no Explore agents spawned: the question set was answerable with a handful of reads)

Hypothesis: `__set_nullable` matches literal wording and, on no match and no string-code override, warns and
defaults to `NULL`. Confidence: HIGH.

Evidence:
- `AttributeToSQLColumn.__set_nullable`: four set lookups, then the two string-code overrides, then
  `warnings.warn("No SQL nullable field set ... Defaulting to NULL for {self}")` (the message prints the object
  repr, not the attribute, so it does not even say which column).
- Data-type resolution in the same class already fails closed (`ValueError: Could not determine SQL data type`);
  nullability is the only fail-open path.
- `TestNullableFallbackWarning.test_unknown_allow_null_warns` pins the fail-open behaviour as intended.
- Consumers: `KeyElementTableCreator._create_attribute_columns` (DDL), `migrations.diff` snapshots
  (`migration-draft`, `migrate`). Both CLIs catch `ValueError` and exit 1 with the message
  (`src/cli.py`, `migrations/cli.py` draft path).

Contributing factors (why tests did not catch it):
- No test asserts that every wording in the shipped schemas is recognised; only the 2026 `_Fixed` DDL test
  checks for the warning text (`test_fixed_generation_has_no_type_or_nullability_warnings`).
- `test_migration_releases`, `test_migration_diff`, `test_migration_decisions`, `test_ddl_golden` and
  `test_cli` run the builder under `warnings.simplefilter("ignore")`, so a fallback warning on any older release
  is invisible there.
  (Vault: `[[lenient-decrypt-allow-plaintext-silences-fallback-warning]]`, same shape: a fallback whose only
  signal is a warning becomes dead once callers suppress warnings.)

## Decision: fail the build vs explicit override map

Fail the build (raise `ValueError`) after the string-code overrides. Reasons:
1. Consistent with the data-type chain in the same class, which already raises.
2. Zero breakage: no buildable schema hits the fallback; the only non-buildable schemas that hit it already raise
   on data type. `migration-draft` over the four release pairs in `test_migration_releases` is unaffected.
3. The module-level sets *are* the explicit override map. A new upstream wording becomes a one-line addition to
   the right set plus a test, reviewed in a PR. A user-facing override (CLI flag / config) would let an operator
   silence exactly the PHI-nullability mismatch this guard exists for, and has no current consumer (YAGNI).
4. Keep the patient-identifier rule wording unregistered: it carries no NULL/NOT NULL meaning on its own, and the
   string-code overrides are what resolve it. Leaving it out means a renamed MRN string code (as in 2022:
   `PatientMRN`) fails loudly instead of going nullable.

Not in scope: whitespace normalisation (`if  diagnosis` double space, 2022 only), #21's `DEFAULT '='` type guard.

## Validation

Re-read `attribute_to_column.py` `__set_nullable` and its callers; overrides run after the map and before the
fallback, so a raise placed where the warning is today keeps MRN/AnonPatID working. `warnings` import becomes
unused in the module (ruff F401) once the warning goes.

## advisor

No advisor tool in this session; step skipped.

## Plan check

Extracted the three TDD-plan code blocks into a scratch test file and ran it against current master code:
3 failed (Cycle 1 x2, Cycle 2 renamed-code raise), 22 passed (Cycle 2 overrides, Cycle 3 pins). As intended.

Triage posted as a comment on #46 (no new issue, per parent-session override).
