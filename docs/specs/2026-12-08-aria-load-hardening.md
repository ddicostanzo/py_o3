# load-aria hardening batch (#167, #168, #169, #174, #175, #183)

- Date: 2026-12-08
- Branch: `feat/aria-hardening` (from `origin/master` e45e75e)
- Status: REVIEWED
- Amends: `docs/specs/2026-12-04-aria-load.md` (base spec) where behaviour changes; section numbers below are the
  base spec's.

## Background

After #199 (PR #202) the load-aria follow-ups were five older issues (#167, #168, #169, #174, #175) and #183. The
user asked for a fan-out triage of all six against e45e75e and then one autonomous PR covering everything that fits
(user, 2026-12-07). The triage found most items still present, a few already fixed or by design, and two that need
evidence or a spec decision first. Scope and decisions below were settled with the user in question rounds before
and after a fresh-context spec review.

## Problem

Each item is a small correctness, report or guard gap in `py-o3 load-aria` (the Aria DWH to O3 loader), found in
earlier reviews and deferred. Individually low risk; together they leave plausible-but-wrong values in O3 (negative
ages, `E00`/`P000` energies, a NULL modality for a photon plan), miscounted report sections, a CLI that can truncate
or re-permission its own MRN input file, and a preflight that misses missing DWH columns until after the user has
confirmed the run. The user is the physicist running the loader against the clinical DWH.

## Constraints

- **Clinical output.** Columns changed: `PatientInformation_AgeAtRecord`, `RTCourse_AgeAtRecord`,
  `Patient_AgeAtDeath`, the `RTTreatedPlan` modality, `RTTreatedPlanDetailsXRT_Energy`, and site classification via
  `target_site_keywords.json`. Every change turns a silent wrong value into NULL (plus a report count where the base
  spec counts NULL outcomes), or a NULL into the correct value; no change invents a value.
- **PHI.** No new PHI surface. #168-8 protects the `--mrn-file` input from being overwritten or re-permissioned.
  Messages stay fixed text (names of tables, columns, flags and exception classes only). Fixtures and tests use
  `SYNTHETIC_`/`FAKE_` values only. The StructureId export the user supplied as evidence for #167-3 stays out of the
  repository; only aggregate counts are quoted (here and on #157).
- **FHIR.** Not applicable.
- **DB writes.** No change to what the writer writes (#168-1 dropped, see below).
- **Schema.** `O3_20261106_Fixed.json` must stay byte-identical (preflight checks its SHA); only the `.md` manifest
  is regenerated.
- **Container tests** cannot run on the Windows workstation; the PR carries the `integration` label and the
  `integration.yml` run must pass before merge (user decision).

## Premises (confirmed)

- The triage on e45e75e is the starting point (user accepted the batch table).
- The INFORMATION_SCHEMA probe is sufficient: the Aria DWH objects are tables or views, not synonyms (user).
- One PR, auto-merged by `/dev` once every required check and the labelled integration run are green and the one
  review round is clean (user).

## Approach

One branch, one PR, tasks grouped by file so they can run in parallel. Rejected: splitting the container items into
a second PR (user chose one PR with the `integration` label); leaving #183 for its own PR (user chose all six).

## Decisions and acceptance criteria

### #167 derivation-rule edge cases

1. `rules.age_years` returns None when the record date is before the date of birth (user: NULL, not 0; a data error
   must not become a plausible value). No report count is added for it. Base spec age rule amended.
   - AC: `age_years(d, dob)` with `dob` one day after `d` is None; the same day gives 0; the patient-information,
     course and age-at-death columns are NULL for that input.
2. `plan_modality` ignores NULL or blank `RadiationType` values before deciding (matches `xrt_energy`).
   - AC: records `["X", None]` give the Photon modality; `[None, None]` give None; `["X", "E"]` still give None.
3. `gtvmet` and `gtvmets` become brain tokens in `target_site_keywords.json` (user, on evidence: of 219,267 Aria
   StructureIds, adding both changes the classification of 2 names; the existing `GTV`+`met` sequence already counts
   as brain). `ptvmet` is not added (a PTV for a rib or lung met exists in the data).
   - AC: `SYNTHETIC_GTVmet` and `GTVmets` classify as brain; `PTVmet` stays unknown.
   - Out of scope, moved to #157 with aggregate evidence: the spine tokens `C1`-`C7`, `T1`-`T12`, `L1`-`L5`, `S1`
     match organ laterality (`Breast_L1`) and MRI labels (`T1+C`, `T2`); 3,493 of 8,725 spine matches in the export
     carry no spine word (an upper bound: the export is all structures, the fallback reads only plan VolumeIds).
4. Guard: the patient row never records an ethnicity outcome in `unmapped`.
   - AC: a race label that maps to no ethnicity leaves no `ethnicity` entry in the row's unmapped counts.
5. "Unmapped" means the column ended NULL (user decision; matches the `UnmappedCounter` docstring).
   - The existing `counter.record(...)` calls are gated on the final column value, so the recorded label (an allowed
     input or `<other>`) is unchanged.
   - AC: a course whose intent label is unmapped but whose objective is filled by the schedule fallback records no
     `course_intent` count; a plan on a machine with a technique override (Mobetron) and an unmapped
     `RTTreatmentTechnique` records no `xrt_technique` count; both still count when the column ends NULL.
6. An unknown facility is counted.
   - AC: a course whose hospital name is set but has no facility map entry records one `facilities <other>` count
     (`RTCourse_Facility` keeps the name; the postal code and address end NULL). `FacilityMap.is_known` and
     `FacilityMap.report_label` (unused outside tests) are removed.

### #168 writer, runner and CLI hardening

1. (item 8) `--report`, `--private-report` and `--mrn-file` must name three different files.
   - The check runs first in `_run`, before the MRN file is read and before the private report is claimed
     (`open_private` sets the owner and DACL even without truncating).
   - Two paths are the same file when their `normcase(resolve())` forms are equal, or, when both exist, when
     `os.path.samefile` says so and the inode is not 0 (an SMB share can report 0).
   - AC: any colliding pair exits 2 with a fixed message naming both flags; nothing is opened or written; the MRN
     file's content and permissions are unchanged. The existing two-report message and its test are updated.
2. (item 5) An error outside the DWH read gets its own abort label.
   - AC: an exception from fact aggregation or the progress `emit` sets `aborted` to `run failed (<ErrorClass>)`; an
     exception from the reader, including bundle assembly, keeps `DWH read failed (<ErrorClass>)`. Both labels are
     documented where the README lists the abort labels.
3. (item 4) Internal-error refusals are visible.
   - AC: `LoadReport` gains `internal_errors` (patients refused with `internal error: ...`), written to the JSON
     report (additive; `schema_version` stays 1) and shown in the summary's `patients:` line.
   - AC: when at least one patient was read and every patient read was refused as an internal error, the CLI prints
     `Error: every patient was refused with an internal error` to stderr and exits 1, in write and dry runs alike
     (user). Otherwise the exit code is unchanged.
   - Docs: README exit codes and report fields, the `cli.py` module and `main()` docstrings, the runner docstring and
     the base spec exit-code line say exit 1 also covers this case.
- Dropped (user): item 1, co-owning a shared value the loader merely agrees with. ingest-dicom writes the shared
  columns without an ownership check, so co-owning would let a later Aria change overwrite a value ingest-dicom set,
  breaking the README "Run order" promise. The current rule (SharedValues holds only values the loader wrote) is
  kept by design.
- Not changed: item 6 (already fixed by the `(table, source table, key)` orphan exclusion), item 7 (`clean` does not
  change column specs), item 2b (PlanUID is unique in the DWH; refusing is correct). Deferred to a new `hardening`
  issue: item 2a (EBRT/brachy class flip skips the details row) and item 3 (stateful second-run unit fake; the
  container test covers it).

### #169 docs and fixture hygiene (no behaviour change)

1. Public `maps.py` methods get NumPy `Parameters`/`Returns`; `load_maps` parameters get types.
2. Rule-6 reason for `SexAtBirth` in `tools/fix_o3_schema.py` says the loader maps current gender through `sex.json`
   when known; `O3_20261106_Fixed.md` is regenerated by the tool, the Fixed JSON is unchanged.
   - AC: `tests/test_fix_o3_schema.py` and `tests/test_line_endings.py` pass; the Fixed JSON bytes are unchanged.
3. `dicom_ingest/coded_values.py` no longer calls the shipped delivery-device map empty.
4. Base spec 7.2 states that `required_columns` excludes parent foreign keys (the writer sets them) and NOT NULL
   columns with a DEFAULT (the database fills them). The `rows.py` column-name scan in `tests/aria_load/test_rows.py`
   documents that it sees exact string literals only (user: document, do not extend to f-strings; vault note
   invariant-test-sees-metadata-not-dataflow).
5. Base spec 5.7 rule 2 says credited or deleted charges are ignored; section 9 step 3 says the second run reports
   every row unchanged; step 5 says the test patches `MSSQLConnection.create_connection`.
6. README: `py-o3 migrate` does not create `AriaSourceKey`.
7. The container fixture runner sets `NOCOUNT` and `XACT_ABORT`, drains every result set before commit, and rolls
   back on error. It moves to a helper module importable without pyodbc, so a unit test with a fake cursor (checking
   the drain, the commit and the rollback) runs in the default test job; the container module imports it.

### #174 electron and proton energies below 500 keV

- An electron or proton record whose energy rounds to 0 whole MeV is dropped from the energy text: it no longer
  becomes `E00` or `P000`, and it no longer pulls a proton range down. Photons are unchanged (below 1 MeV they already
  render as kV). Base spec 5.6 amended.
- Counting follows #167-5 (user): `xrt_energy <other>` is counted once per plan only when the energy column ends NULL
  and the plan had at least one dropped record; a partial drop is not counted; a machine energy override (which
  fills the column) suppresses it. `rules` exposes a predicate (records with a dropped electron or proton energy) so
  `rows.py` can decide; `xrt_energy` keeps its `str | None` return.
  - AC: `[E 300 keV]` gives NULL energy and one `xrt_energy <other>` count; `[E 300 keV, E 6 MeV]` gives `E06` and no
    count; `[P 200 keV, P 226 MeV]` gives `P226` and no count; `E 500 keV` gives `E01`; a plan with no energy at all
    (NULL energies only) gives NULL and no count.

### #175 coverage

1. A runner test drives a real `O3Writer` (on the writer test's fake database, moved into
   `tests/aria_load/aria_fakes.py` under names that do not clash with the existing `FakeCursor`/`FakeConnection`) into
   the PatIDS refusal.
   - AC: one patient refused with the PatIDS reason, `Patient` refused count 1, the MRN appears only in the private
     report, the other patient commits.
2. The case and whitespace variants (`aria`, `ARIA`, `Aria `, ` Aria`, `Aria  `, empty, None) are refused on the
   adopt-by-MRN path as well as the sidecar path.
3. Container: a PatIDS refusal on SQL Server without new data: after the first run, `load-aria --mrn-file` naming
   one seeded `SYNTHETIC_` MRN with `--patids aria` (O3 holds `Aria`; the compare is exact).
   - AC: exit 0, the patient refused with the PatIDS reason, no inserts or updates, history and sidecar row counts
     unchanged. It runs before the changed-DWH-row section, which stays last.
- The FFF half of #175 is already covered (`SYNTHETIC_PLAN_G` in the container test).

### #183 DWH column preflight

- After the Aura connection opens, and before the dry-run return, preflight reads
  `INFORMATION_SCHEMA.COLUMNS` for schema `DWH` (a bound parameter) and compares table and column names,
  case-insensitively, with `queries.DWH_COLUMNS`. A missing table or column fails preflight (exit 2, nothing
  written), including the add-on, brachy and billing tables (user: fail, not warn; the queries read them
  unconditionally). The schema name `DWH` is fixed. Documented limits: synonyms are not resolved (user: the DWH uses
  tables or views); the compare is case-insensitive, so a case mismatch on a case-sensitive DWH is not caught.
- Messages: `MSG_DWH = "the DWH lacks {table}.{column}, which load-aria reads"`, naming the first missing column in
  `DWH_COLUMNS` order, with the suffix ` (and N more)` appended outside the constant when more are missing;
  `MSG_DWH_READ = "the DWH schema cannot be read ({error_class})"` when the probe fails. README preflight table, base
  spec 7.1 and `tests/test_docs_commands.py` (message count) updated.
- Test fakes: `aria_fakes.py` gains a healthy-DWH answer built from `DWH_COLUMNS`, used by every preflight and CLI
  test that opens an Aura connection.
  - AC: all columns present passes; a missing table fails naming its first column; a missing column fails naming it;
    two missing columns add `(and 1 more)`; the probe raising gives the class name only; the dry run runs the probe;
    the Aura connection is closed on failure; the container run passes unchanged (the fixture DDL is generated from
    `DWH_COLUMNS`).

## Failure handling

All new failures are loud: preflight exit 2, CLI exit 2 for colliding paths, exit 1 for an all-internal-error run, a
distinct abort label. Data edge cases become NULL: a sub-MeV energy that leaves nothing is also counted as
`xrt_energy <other>`; a negative age is not counted.

## Delivery

One PR to `master`, `integration` label, closes all six issues after merge. The #167 spine-token evidence (aggregate
counts only) goes to #157 as a comment; #168 items 2a and 3 become one new `hardening` issue.
