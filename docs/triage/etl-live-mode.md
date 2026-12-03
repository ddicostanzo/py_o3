# Triage: ETL live mode (#43)

Worktree: `py_o3-etl-live-mode`, branch `fix/43-etl-live-mode`, from origin/master 1557cf1.

## Pass 0: feedback loop

No database is used. The probe builds the real O3 model (`O3_20261106_Fixed.json`), the real
`model_registry.json` and both semantic manifests, takes the crosswalk auto-suggestions, confirms all
of them (the worst-case curator from `tests/etl/test_phi_guard.py`), and then:

1. runs `Extractor.generate_query` and `Loader.generate_insert` for every registered entry point;
2. runs `ETLRunner.run` for one entry point against a `MagicMock` connection;
3. prints the NOT NULL lines of the generated DDL for the tables the loader targets.

Command (scratch script, not committed):

```
UV_PROJECT_ENVIRONMENT=<scratch venv> uv run python -I <scratch>/probe43/probe.py <worktree>
UV_PROJECT_ENVIRONMENT=<scratch venv> uv run python -I <scratch>/probe43/cols.py  <worktree>
```

Output (schema names only; no patient data exists in any of these artifacts):

```
suggestions=1460
[billing]           key_elements=10 distinct   target=GenomicsFile                  mapped_cols=11
[scheduling]        key_elements=9 distinct    target=GenomicsFile                  mapped_cols=8
[activity]          key_elements=9 distinct    target=GenomicsFile                  mapped_cols=8
[treatment_history] key_elements=21 distinct   target=DiagStagingTreatmentOverview  mapped_cols=18
live run: connections used = 1 ; executes on same cursor = ['SELECT TOP 1000', 'INSERT INTO GenomicsFile (...']
live result: [('billing', 2, 7, [])]      # rows_extracted from the discarded fetchall, rows_loaded = cursor.rowcount

Genomics File -> PatientId INT NOT NULL, AgeAtRecord decimal(19,9) NOT NULL, HistoryUser NOT NULL
Diagnosis and Staging -Treatment Overview -> DiagStagingId INT NOT NULL, AgeAtRecord NOT NULL,
                                             RadTher/SysTher/SurgAsPartOfTreatmentId NOT NULL
Patient Encounter -> PatientId INT NOT NULL, AgeAtRecord NOT NULL
Patient -> MRN varchar(max) NULL, AnonPatID NOT NULL, PatIDS NOT NULL, DateOfBirth NOT NULL,
           YearOfBirth NOT NULL, AgeAtDeath NOT NULL, SexAtBirthId NOT NULL
```

What this shows:

- Live mode runs the extract and the load on one cursor of one connection. The fetched rows are
  counted and dropped; the load re-runs the extract inside `INSERT ... SELECT`. Confirmed.
- The loader sends every mapped column to the alphabetically first key element (#18, bullet 1).
  With unpruned suggestions, billing columns from 10 key elements land in `GenomicsFile`.
- Even with a perfectly pruned crosswalk, no generated INSERT can succeed. Every child key-element
  table has a NOT NULL parent FK (`ChildRelationshipToColumn` is `NOT NULL`) and a NOT NULL
  `AgeAtRecord`. The ETL has no way to fill either:
  - The parent FK needs the O3 `Patient.PatientId`, which needs a patient identity. The DWH
    patient identifier (`PatientId`, the MRN) is on the #42 deny list, so the extract SQL can't carry
    it. Only the DWH surrogate key `DimPatientID` passes, and O3 has nothing to map it to.
  - `AgeAtRecord` needs the date of birth, which is also denied.
  - `Patient` itself needs DOB, AnonPatID and others as NOT NULL, so the ETL can't create Patient
    rows either.
- The same INSERT text is written into the offline export (`-- ===== LOAD =====`), so the exported
  load SQL is also not runnable. Only the EXTRACT half of the export is usable.

## Pass 1 (done inline, no subagents needed)

### Symptom trace

Hypothesis: live mode cannot work as designed. Confidence: HIGH.

- `ETLRunner.__init__` takes one `connection`. `__run_entry_point` calls `cursor.execute(query.sql)`,
  `fetchall()`, then `cursor.execute(load_cmd.sql)` on the same cursor and commits. No transform
  step. `rows_loaded = cursor.rowcount`.
- `Loader.__build_column_map` returns `sorted(target_elements)[0]` as the only target table, and
  later entries silently overwrite earlier ones in `column_map` (#18, bullets 1 and 3).
- `src/etl_main.py` uses only `export_sql`. `src/cli.py` has no ETL subcommand. `ETLRunner.run` is
  called only from `tests/etl/test_runner.py`, all with `MagicMock` connections.
- No ETL code imports `pyodbc`, `MSSQLConnection` or `PatientIdentifierHash`.

### History and context

- `git log` on `runner.py` and `loader.py`: initial feature (eab968b, 18a4222), then review fixes
  for error handling, and #17 (schema support). Live mode has never been run against a database.
- Design doc `docs/plans/2026-03-08-etl-mapping-design.md` goal 3 says "live execution and offline
  SQL export". It never designed patient linkage, MRN hashing, a transform layer, or a second
  connection. Its data flow diagram has one `MSSQLConnection` feeding the runner.
- PR #70 (#42) made the registry deny list (`FieldPolicy.denies`) the only PHI gate and README says
  live mode is unfinished, MRNs are not hashed, and `PatientIdentifierHash` is DDL only, with
  both tracked in #43.
- Related open issues: #18 (loader routing, identifier escaping, duplicate columns), #73 (per-entry
  deny list), #74 (driver message can echo a bound MRN), #75 (whitespace MRN validation). #74 and
  #75 matter only if live mode or patient queries run.
- Elsewhere in the repo: `dicom_ingest/o3_writer.py` matches patients with
  `SELECT PatientId FROM Patient WHERE MRN = ?`, so the O3 database it writes to stores the plaintext
  MRN (`Patient.MRN` is NULL-able only when `phi_allowed` is false). No code in the repo populates
  `PatientIdentifierHash` or creates `Patient` rows.

### Project rules (project-profile.yml, hipaa)

- No real PHI in committed files, logs, tests or fixtures; synthetic data uses SYNTHETIC_/FAKE_.
- No MRN, patient name or DICOM UID in log lines, error strings or CLI output.
- Review: SQL is parameterized.

The profile itself does not mention MRN hashing or separate connections. Those requirements come
from the `PatientIdentifierHash` docstring ("MRN must be hashed at the application layer ...
plaintext MRNs must never be stored") and the README ETL section.

## Vault

- `[[mssql-server-image-doubles-as-pyodbc-test-client]]`: relevant only to option A (container
  integration tests). `scripts/mssql_integration.sh` already uses this setup.
- Nothing else relevant.

## Options

### A. Finish live mode (effort L, realistically several PRs)

Scope:
- Two connections: source (`ServerToConnect.AURA`) and target (`ServerToConnect.O3`), opened by
  the CLI and never the same object.
- Transform layer in Python: fetch rows with `fetchmany`, group columns per key element (#18),
  convert types and coded values to lookup IDs, compute `AgeAtRecord` from DOB without emitting it,
  and insert with parameterized `executemany`.
- Patient resolution: a dedicated, bound query that maps `DimPatientID` to MRN on the source, a
  keyed hash (HMAC with a secret from env, not plain SHA-256, because MRN space is small),
  lookup or insert in `PatientIdentifierHash` and `Patient`. This needs a decision on how the
  NOT NULL `Patient` columns (DOB, AnonPatID, PatIDS, SexAtBirth) get filled, and on whether the
  target O3 stores the plaintext MRN (dicom_ingest assumes it does).
- Parent FK resolution beyond Patient (for example `DiagStagingId`), which needs a natural-key
  matching strategy per key element.
- Prereqs: #18, #73, #74, #75.
- New CLI subcommand, run log, idempotency (MERGE keys per key element), and container
  integration tests for SQL Server.
- Files: `src/etl/pipeline/*`, new `src/etl/transform/`, `src/etl/patient_link.py`,
  `src/cli.py`, `src/sql/connection/mssql.py`, `tests/etl/*`, `scripts/mssql_integration.sh`.

Risks: the largest PHI surface in the repo. It moves MRNs through Python, needs a key-management
story, conflicts with the dicom_ingest plaintext-MRN assumption, and has no real DWH to test
against in CI. The design doc never specified any of it, so this is new design work, not finishing.

### B. Split the ETL into its own repo (effort M, fixes nothing)

Scope: move `src/etl/`, `src/etl_main.py`, `tests/etl/`, `model_registry.json`, both semantic
manifests and the two plan docs to a new repo that depends on py_o3 for `O3DataModel`,
`column_name_for` and `leave_only_letters_numbers_or_underscore`.

Risks: py_o3 ships as `packages = ["src"]` with top-level modules (`api`, `helpers`, `sql`), so a
clean dependency needs packaging work first. New CI, hooks and PHI guard setup. The live-mode problem
moves with the code. Only worth doing after A or C settles what the ETL is.

### C. Freeze offline-only, delete live mode (effort S to M, one PR) - recommended

Scope:
- `src/etl/pipeline/runner.py`: delete `run`, `__run_entry_point`, the `connection` argument,
  `ETLResult` and `EntryPointResult`. Keep `export_sql`.
- `src/etl/pipeline/loader.py`: delete `generate_insert`, `generate_merge` and `LoadCommand`.
  Replace with a target map that groups mapped columns per O3 key element table and raises on a
  duplicate target column. That fixes #18 bullets 1 and 3 and removes the `src.[alias]`
  interpolation from bullet 2.
- Export writes the EXTRACT SQL plus a commented TARGET MAPPING block (table, column, source alias)
  instead of an unrunnable INSERT. The file then contains no executable DML.
- A static guard test: no module under `src/etl/` imports `pyodbc` or `sql.connection`, or calls
  `.cursor(`, `.commit(` or `.execute(`.
- A real-artifact test: real O3 model, registry and manifests, worst-case curator, `export_sql`
  into `tmp_path`; asserts one file per entry point, no INSERT/MERGE/UPDATE/DELETE outside comments,
  every mapped table and column exists in the generated DDL, no patient identifier anywhere.
- Docs: README ETL section, CLAUDE.md, design doc status (goal 3 limited to offline export), and
  remove the "tracked in #43" wording for `PatientIdentifierHash`.
- Tests: `tests/etl/test_runner.py` (drop `TestRunDryRun` and `TestRunLive`), `tests/etl/test_loader.py`
  (rewrite INSERT/MERGE tests as target-map tests), new `tests/etl/test_etl_offline_only.py`.

Risks: low. Nothing outside tests calls the deleted API. Loses a feature nobody can run today.
Live loading can come back later as a deliberate design (option A) with its own spec.

Out of scope for C: CLI wiring for the offline export (optional follow-up), #18 bullet 2 escaping in
the extractor, #73, #74, #75.

## Recommendation

C. Live mode isn't a half-finished feature. It can't work in principle under the #42 PHI gate,
because the extract can't carry the patient identity that every O3 child table's NOT NULL FK needs.
Freezing removes the misleading API and the unrunnable LOAD SQL and gives the offline tooling its
first real-artifact test. A later live loader should start from a spec that answers the patient
identity and hashing questions first.

## advisor

No advisor tool in this session; the plan was not advisor-reviewed.
