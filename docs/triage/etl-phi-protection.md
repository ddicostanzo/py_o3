# Triage: #42 ETL has no PHI protection

Branch `fix/42-etl-phi-protection`, worktree `py_o3-etl-phi-protection`. Scope: the short-term fix
listed in #42. The live-mode redesign (separate connections, transform step, MRN hashing via
`PatientIdentifierHash`) is deferred to #43. Per-key-element routing and identifier escaping are #18.

No patient values appear in this file. Column names only.

## Pass 0: feedback loop

Script (scratchpad, not committed): load the real `model_registry.json` and both semantic manifests,
run `Crosswalk.generate_suggestions(min_confidence=0.0)` against a one-attribute O3 stub (or the real
2026 model), mark every suggestion `confirmed` (worst-case curator), run `Extractor.generate_query`
for every registry entry point, and grep the SQL for patient-identifier column names.

Result on `98b0c0d` (redacted to column names):

```
identifier names in suggestions: BirthPlace, PatientAddressComment, PatientDOB, PatientDateOfBirth,
  PatientDeathDate, PatientEmergencyContactAddress, PatientFirstName, PatientFullName, PatientId,
  PatientId2, PatientLastName, PatientMiddleName, PatientName, PostalCode, TransportationPhone
billing           identifier names in SQL: PatientFullName, PatientId
scheduling        identifier names in SQL: PatientFullName, PatientId, PatientId2
activity          identifier names in SQL: PatientFullName, PatientId, PatientId2
treatment_history identifier names in SQL: DateOfBirth, PatientDOB, PatientFullName, PatientId
RESULT: LEAK
```

The loop is the basis of TDD Cycle 1's RED test. Every RED test in the posted plan (cycles 1-4,
11 tests) was run from the scratchpad against this worktree, importing the real test helpers
`_make_entry`/`_mock_manifest`, and fails for the intended reason. Baseline:
`pytest tests/etl tests/test_datatable.py tests/test_patient*.py` gives 124 passed.

## Vault

`[[auth-gate-must-precede-every-phi-read-not-just-the-named-one]]` (fastapi pattern): audit every
PHI-bearing path, not only the one named in the issue. Here that rule turned up the alias/expression
gap and the case-sensitivity gap. Adding the names the issue lists would have left `PatientDOB`
(expr `DateOfBirth`), `PatientName` (concatenated name expr) and `PatientId2` flowing.

## Deny-list enforcement (own investigation)

- `FieldPolicy.deny_list` is a plain list. It is enforced in exactly two places:
  - `Crosswalk.generate_suggestions` checks table `col.name` and model `select.alias` against
    **`field_policy_defaults` only**. It ignores the per-model `fieldPolicy.denyList`.
  - `Extractor.generate_query` checks `e.dwh_column` and `e.model_alias or e.dwh_column` against
    defaults plus the model's list.
- Both checks are exact, case-sensitive string membership. **`model_expr` is never checked.** For
  model selects the crosswalk stores `dwh_column=alias` and `model_expr=expr`, and the extractor emits
  `{model_expr} AS [{alias}]`. So any alias missing from the list, for example `PatientDOB` whose expr
  is `DateOfBirth`, or `PatientAge` whose expr is `FLOOR(datediff(dd, PatientDateOfBirth, getdate()) / 365.25)`,
  passes even when the column it reads is denied.
- `Crosswalk.load_curated` / `merge` do not filter, so a hand-edited crosswalk can hold denied entries.
  The extractor still filters them, so the extractor is the real gate. The crosswalk filter only
  limits suggestions.
- Conclusion: adding names to the deny list **is necessary but not sufficient**. It also needs a
  case-insensitive match and an expression check, both applied through one shared predicate.

### Registry state

- Current `fieldPolicyDefaults.denyList`: PatientAddressLine1/2, PatientEMailAddress,
  PatientEmergencyContactFullName/HomePhone/MobilePhone/WorkPhone, PatientFullAddress, PatientHomePhone,
  PatientMobilePhone, PatientPagerNumber, PatientSSN, PatientWorkPhone, UniversalPatientId.
- Every model's `fieldPolicy.denyList` is `["PatientSSN"]`.

### Identifier column names in the Variance DWH manifests (names only)

- `DWH.DimPatient`: PatientId (MRN; also in 9 other tables), PatientId2, PatientFirstName,
  PatientLastName, PatientMiddleName, PatientFullName, PatientDateOfBirth, PatientDeathDate,
  BirthPlace, PatientAddressComment, PatientEmergencyContactAddress, TransportationPhone,
  UniversalPatientId, plus the address/phone/email columns already denied.
- `DWH.DimLocation.PostalCode` (selected as `PostalCode` by dwPatientModel).
- Model aliases whose expression differs from the alias:
  - `PatientDOB` <- `DateOfBirth` (Treatment*Model)
  - `PatientName` / `PatientFullName` <- `dbo.Patient.LastName + ... FirstName` (Treatment*Model)
  - `PatientFirstName` <- `FirstName`, `PatientLastName` <- `LastName` (TreatmentModel)
  - `PatientHomePhone` <- `HomePhone`, `PatientWorkPhone` <- `WorkPhone`, `PatientSSN` <- `SSN`
  - `PatientAge` <- expression on `PatientDateOfBirth` (dwPatientModel)
- Not patient identifiers, and left allowed: `DimPatientID`, which is the DWH surrogate key used for
  joins. Doctor, staff and resource names, which are workforce rather than patient PHI. Bare
  `FirstName`/`LastName` are shared by doctor exprs, so they must not be added to the deny list
  (doing so would block `OncologistFirstName`); patient use of them is covered by denying the alias.

## Explore agent: Aura queries, Datatable, crosswalk.json, PatientIdentifierHash, docs

Hypothesis / Confidence / Evidence (summarised):

- **Aura queries are unreachable from any entry point** (HIGH). The only references are
  `Patient._QUERY_FILE` and `PatientInformation._QUERY_FILE`. Nothing in `src/` imports `Patient`,
  `PatientInformation` or `Datatable`. Only `tests/test_patient*.py` and `tests/test_datatable.py`
  import them, and they use tmp_path SQL files. `src/main.py` opens an unused Aura connection. `cli.py`
  (the `py-o3` entry point) does not touch aria_integration.
- **Cursors are never closed** (HIGH). `Datatable.__data_generator` and `__data_rows` call
  `self.connection.cursor()` with no `finally`/`close`. An abandoned generator keeps its cursor until
  GC. No test asserts `close`. The same pattern is in `etl/pipeline/runner.py` live mode, which belongs
  to #43.
- **crosswalk.json** (HIGH): it holds mapping metadata only (column names to O3 attributes, confidence,
  status) and no row data. `etl_main.py` writes it to `src/Resources/crosswalk.json` when absent. It is
  neither tracked nor ignored today, so a `git add -A` would commit it.
  `docs/specs/2026-12-02-o3-2026-schema.md` already says no curated crosswalk is committed.
- **PatientIdentifierHash is DDL only** (HIGH). It produces the columns PatientId, MRNHash, AnonPatID
  and SetName, with an FK to Patient. Its docstring says to hash at the application layer, but no
  hashing exists anywhere and `src/etl` never references it. The ETL has no Python row path: live mode
  is `INSERT ... SELECT` on one connection, and offline mode only exports SQL. Hashing therefore needs
  the #43 transform step. **Out of scope for #42.**
- **Docs** (HIGH): README.md and CLAUDE.md do not mention `src/etl` or `etl_main` at all.
- **History** (HIGH): Aura SQL dates from 2025-04, the ETL from 2026-03-08, and the PHI hardening
  commit is `aacb6ab`. Every historical version of both Aura `.sql` files was scanned for literals
  without printing values. One example-comment literal exists in `c60479c`. It is a 14-character
  placeholder (no digits, contains a placeholder word), so the public history is clean.

## Pass 2

There were no contradictions between the agent findings and the deny-list trace. The root cause is
HIGH confidence: a name-only, case-sensitive deny list that is missing the core Safe Harbor identifiers
and never inspects `model_expr`. The tests never exercise the real registry or manifests, which is why
nothing caught it: every ETL test injects a mock registry with `deny_list=["PatientSSN"]`.

## advisor

There is no `advisor` tool in this session, so Step 5b was skipped.

## Decisions for the user

1. Aura patient queries: parameterize `patient.sql` by MRN, as the plan does, or delete
   `Patient`/`PatientInformation` and both `.sql` files, since nothing but tests reaches them.
2. `PatientAge` (derived from DOB) is blocked by the expression check. Keep it blocked (fail-closed),
   or add an explicit allow-list later with age capping at 90 (Safe Harbor).
3. Safe Harbor extras: `PatientDeathDate`, `PostalCode`, `BirthPlace`. The plan denies them.
