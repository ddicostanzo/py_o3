# Findings: load-aria test/QA patient exclusion (#162)

Spec: `docs/specs/2026-12-11-aria-load-test-patients.md` (decisions 1-18, acceptance criteria 1-18).
Plan: `docs/plans/aria-load-162/plan.json` (11 tasks, 6 groups).

Summary: a pure classifier (`src/aria_load/patient_class.py`, rules in `src/Resources/aria_maps/patient_class_rules.json`)
sorts each SQL-cohort patient into real / qa / archived / unsure by rules R0-R15 in order; only `real` loads. A local,
owner-only override file (`--exclusions`, default `./aria_exclusions.json`) excludes or includes MRNs. Counts go to
`--report`, MRNs only to `--private-report`; names never leave memory.

Guardrails for every task:
- Use `UV_PROJECT_ENVIRONMENT` pointing at a local-disk venv (Windows share venvs fail numpy).
- Lint tracked files only: `uv run --extra dev ruff check $(git ls-files '*.py')`.
- No 9-digit valid-MRN-shaped literal in any committed file: build such IDs at runtime (e.g. `"9" + "0" * 8`).
  Bash input with long digit runs is blocked by a hook.
- MRNs and IDs in tests: SYNTHETIC_/FAKE_. Plain invented names that must pass the person-style test live only in
  `tests/fixtures/patient_class_cases.json`.
- Names never reach stdout, stderr, reports, logs or exception messages.
- Every negative test asserts the specific rule/step that fired (no vacuous green).
- NumPy-style docstrings on new public APIs; SQL parameterized.
- Do not push.

Append your section below as `## task-NN` (files changed, decisions, gotchas). Append only.

## task-01

Files: `src/aria_load/patient_class.py` (new), `src/Resources/aria_maps/patient_class_rules.json` (new, LF),
`tests/aria_load/test_patient_class.py`, `tests/fixtures/patient_class_cases.json` (plain invented names and
`{MRN}` / `{LEGACY}` placeholders expanded at runtime), `tests/aria_load/test_maps.py` (the aria_maps glob assertion
skips `patient_class_rules.json`; it is not in `MAP_FILES`).

Public API for task-02: `DEFAULT_RULES_PATH`, `load_patient_class_rules(path=DEFAULT_RULES_PATH) -> PatientClassRules`
(raises `MapError`), `normalize_text`, `tokenize`, `clean_first_name`, `is_valid_mrn`,
`term_matches(rules, text, *, field, kinds=QA_KINDS, valid_mrn=False) -> tuple[TermMatch, ...]` (`TermMatch.kind`,
`.term`), `find_qa_term`, `name_term_matches(rules, last, first, ...)` (last name + cleaned first name),
`id_term_matches(rules, patient_id, ...)`, `person_style_failed_step(rules, last, first, *, valid_mrn, through="S7")`
(first failing step `"S1"`-`"S7"` or None; R3 passes `through="S6"`), `last_name_failed_step(rules, last, *,
valid_mrn=False)` (R7: `"S1"`, `"S4"`, `"S5"`, `"S7"` or None), `has_r8_prefix`, `is_interface_account`,
`is_r2b_last_name`. Kinds: `KIND_STRONG`, `KIND_COMPOUND`, `KIND_MULTIWORD`, `KIND_DISTINCTIVE`, `KIND_WEAK`,
`KIND_PREFIX` (these six are `QA_KINDS`) and `KIND_DO_NOT_USE` (R2c; `ALL_KINDS` adds it). Fields: `FIELD_ID`,
`FIELD_LAST`, `FIELD_FIRST`.

Decisions:
- A "QA term" is `QA_KINDS`; `term_matches` returns one match per list, so `Study` is reported as strong and, for a
  non-MRN ID, also as weak. `valid_mrn=True` drops weak matches only. R2c strong check: `kinds=(KIND_STRONG,)`;
  R2c term check: `kinds=(KIND_DO_NOT_USE,)`.
- Plural `s` applies to distinctive and strong terms only. Compound (`DQAs`), multi-word, weak and do-not-use terms
  (`Dups`, `Do Not Uses`) take digits but no `s` (face-value reading of decision 4; pinned by tests).
- The JSON adds `s2_organization_tokens` (`OSU`) and `r2b_last_names` beside the keys named in the spec. Distinctive
  terms exclude every term that is weak or strong (disjoint lists; `Study` is the one weak + strong term).
- Loader messages carry the file name and a fixed key name only, never a value. Blank entries are refused (a blank
  prefix would start every ID; a term with no letters or digits would match everything).
- `person_style_failed_step` takes the raw names and cleans them itself. Step order is the contract, so earlier steps
  shadow later ones: a blank pair with a legacy ID fails S3 before S4; surname `Test` fails S4, not S7.
- The first name is cleaned before S7 and before the first-name prefix check.
- Tokens are case-folded after splitting (not before), so a letter whose fold adds a combining mark does not split.

Gotchas: tests build valid-MRN IDs as `"9" + "0" * 8`; the fixture holds only the `{MRN}` / `{LEGACY}` tokens. S1
fails on `_`, so synthetic `SYNTHETIC_` names cannot be used where a name must pass; those cases are in the fixture.
The `phi-guard` hook flags a patient-name key with a two-word value, so the fixture uses `case` labels instead.

## task-03

Files: `src/dicom_ingest/private_output.py` (modified), `src/aria_load/exclusions.py` (new),
`tests/aria_load/test_exclusions.py` (new), `tests/test_private_output.py` (modified), `tests/owner_only_commands.py` (new,
the shared command constants).

Decisions:
- `is_owner_only(file)` is public in `dicom_ingest.private_output`. It takes an open fd (preferred) or a path (opened
  read-only, closed again). POSIX: `st_mode & 0o077 == 0` and `st_uid == os.geteuid()`. Windows: the unchanged
  `_win_is_owner_only` (protected DACL, one allow ACE, owner == token user == ACE SID). `_verify(path, fd)` keeps its
  signature and now only calls `is_owner_only(fd)`. New side effect on POSIX: the output check also requires ownership
  by the current uid (a file owned by another user, e.g. written as root, is refused).
- `read_exclusions(path) -> Exclusions(exclude: frozenset[str], include: frozenset[str])` (frozen dataclass). Entries are
  `normalize_mrns` output, then `casefold()`ed, so callers match `PatientId.strip().casefold()`.
- Order inside one open: `os.open` (O_RDONLY|O_BINARY|O_NONBLOCK, so a FIFO cannot block) -> `fstat` regular-file check
  -> `is_owner_only(fd)` -> read through `os.dup(fd)` (same open file) -> parse. A loose file is therefore never parsed:
  its content cannot influence which error is shown. An `OSError` from the owner check (cannot read the ACL) counts as
  not owner-only. A UTF-8 BOM is tolerated; a non-UTF-8 file is "malformed".
- Four fixed messages (`MSG_UNREADABLE`, `MSG_MALFORMED`, `MSG_OVERLAP`, `MSG_NOT_OWNER_ONLY`). The parser error is
  replaced with `from None` (a JSONDecodeError message can quote content). The not-owner-only message says
  "as the README describes (section on excluding test and QA patients)"; the README section itself is a later task, and
  the docs test must check that wording against the real heading.

The sequence that works on Windows (verified on a local-disk tmp_path and on the U: SMB share; user name is the real
`%USERNAME%`, filled in at runtime in `tests/owner_only_commands.py`):

    icacls <file> /inheritance:r /grant:r "%USERNAME%:F"
    icacls <file> /setowner "%USERNAME%"

POSIX: `chmod 600 <file>` (not runnable on this machine; the POSIX half is covered by CI on ubuntu).

Gotchas:
- After the sequence `icacls` lists exactly one ACE, `(F)` for the user, and the DACL is protected: that is what
  `_win_is_owner_only` accepts. `/grant:r` alone is not enough on an elevated shell when the file is owned by
  Administrators; hence `/setowner`.
- On the U: SMB share the new Windows tests pass. The existing `TestWindowsOwner::test_refuses_when_the_owner_cannot_be_set`
  FAILS there at baseline too (the share lets the owner be set to BUILTIN\Users, so nothing is refused); it passes
  on local disk. Not caused by this task. Run the suite with `--basetemp` on a local disk.
- pytest param ids of a 100000-char string overflow the 32767-char environment variable limit on Windows
  (`PYTEST_CURRENT_TEST`); the deep-nesting case is a separate test, not a parametrize value.
- Windows has no `os.geteuid`; the POSIX branch only runs on POSIX.

## task-04

Files: `src/aria_load/queries.py`, `tools/gen_dwh_fixture_ddl.py`, `tests/fixtures/aria_dwh/dwh_schema.sql` (regenerated by
the tool), `tests/aria_load/test_queries_columns.py`, `tests/test_gen_dwh_fixture_ddl.py`.

Decisions:
- `queries.COHORT_COLUMNS` (new tuple) is the single source of the cohort SELECT order: DimPatientID, ctrPatientSer,
  PatientId, PatientLastName, PatientFirstName, PatientType, HstryUserName. `cohort_query` joins them as `p.<col>`;
  `limit`/`TOP`, WHERE filters and parameters are unchanged (task-05 removes `limit`). `DWH_COLUMNS["DimPatient"]` gained
  the four new columns.
- `VDT_USERNAME` -> `nvarchar(64)` in `VDT_TYPES` (the export gives no length; same family and width as VDT_ID, VDT_UID,
  VDT_ACTIVITYCODE; documented in a comment). The stale-entry test requires every VDT_TYPES alias to be used, and it is
  (DimPatient.HstryUserName).
- Regenerated DDL: `PatientLastName`, `PatientType` and `HstryUserName` are NOT NULL (`PatientFirstName` is NULL). The
  container seed (task-10, `tests/fixtures/aria_dwh/seed_synthetic.sql`) must fill all three for every DimPatient row.

Known failures this task leaves for the owning tasks (not edited here, by instruction):
- `tests/aria_load/test_queries_columns.py::test_the_seed_supplies_every_required_column`: seed lacks the three NOT NULL
  columns (task-10).
- 11 tests in `tests/aria_load/test_dwh_reader.py` (TestCohort, TestParameters::test_no_input_value_is_formatted_into_any_sql,
  TestChunking::test_mrn_lookups_are_chunked_too): the FakeConnection classifier matches the cohort query by the substring
  `p.DimPatientID\nFROM DWH.DimPatient p` (line 49) and one test asserts `startswith("SELECT TOP (?) p.DimPatientID")`
  with 1-tuple rows; the SELECT now lists seven columns. Task-05 owns that file: change the classifier to match
  `\nFROM DWH.DimPatient p\nWHERE ISNULL(p.IsMOTestPatient` (or the `p.HstryUserName\nFROM` ending) and feed 7-tuples.

## review-group-1

No BLOCKING. Fixed in 43dd891: W1 multi-word terms take the plural `s` on the last token (spec decision 4 sentence);
W4 a repeated key in the override JSON is malformed (last value would silently win); W7 `term_matches` field error is
fixed text. Deferred for the user: W2 POSIX `_verify` now also requires `st_uid == geteuid()` for ingest-dicom outputs
(new behaviour on squashed-uid mounts); N3 combining marks (Mn) are not letters in S1/tokens; N5 import-cycle risk
`exclusions` -> `dwh_reader` (task-05: use a TYPE_CHECKING import or move `normalize_mrns`); N6 README icacls must be
given for PowerShell (`$env:USERNAME`) or say cmd.exe (task-11); N8 owner-before-parse proven only on POSIX; N9 `field`
parameter shadows `dataclasses.field`.

## task-02

Files: `src/aria_load/patient_class.py` (classify and friends), `tests/aria_load/test_patient_class.py`,
`tests/fixtures/patient_class_cases.json` (new `classify` section: 230 records, each tagged `rule` + `role`).

Public API for task-05 / task-09: `classify(record: PatientRecord, rules: PatientClassRules) -> Classification`;
`PatientRecord(dim_patient_id, patient_id, last_name, first_name, patient_type, hstry_user_name)` (frozen, positional in
that order; `patient_id`, names and `hstry_user_name` are `repr=False`, so a traceback or pytest diff never prints them);
`Classification(group, rule)` (frozen); `GROUP_REAL/QA/ARCHIVED/UNSURE`, `GROUPS`; `RULE_R0 ... RULE_R15` (`RULE_R2A`,
`RULE_R2B`, `RULE_R2C`), `RULE_UNSURE`, `RULE_LABELS` (rule order, 19 labels), `EXCLUDING_RULE_LABELS` (every label but R4 and R11; exactly the decision 12 `by_rule` keys R0, R1, R2a, R2b, R2c, R3, R5-R10, R12-R15, unsure). Only R4 and R11 give `real`.

Decisions and readings of decision 8 (all pinned by fixture cases):
- `NA` (R0) and `DeletedPatient` (R2a) are compared trimmed and case-insensitively (decision 3).
- R2a: person-style uses the ID's valid-MRN flag (weak terms ignored for a valid MRN); "QA term in the ID" is any QA
  kind incl. prefixes, `valid_mrn` applied. R1 uses the name only (a 20-digit ID is never a valid MRN).
- R2c: do-not-use term in ID or name; strong term in ID or name -> qa. R3: strong term in the name AND
  `person_style_failed_step(..., through="S6")` is None, valid MRN only.
- R6 is "S1 failed" (the first failing step is S1). R7 uses `last_name_failed_step(valid_mrn=False)`, so only the last
  name matters (first name `Unknown` still gives R7).
- R9: month-day-year and year-month-day (4-digit year, 1-2 digit month and day), one back-referenced separator out of
  `_ - / .`; every start offset is tried, so an out-of-range candidate does not hide a later valid date; digits are
  `[0-9]` only. A 2-digit year is any 00-99; month 1-12, day 1-31 with no per-month check; a 4-digit year 1900-2099.
- R12: the ID rule is `@` anywhere or `[0-9]{1,8}`; the account check is `is_interface_account` (case-insensitive).
- R13: full ID = one of the three date shapes plus 0-3 further characters that are Unicode letters or ASCII digits
  (`01022020e-acute` matches); or the first character is `z`/`Z`. No explicit all-zero guard is needed: an all-zero ID
  fails the year range in every shape (pinned for 8 and 10 digits).
- R14: a letter (`str.isalpha`) and no run of 6 ASCII digits.
- Consequences of the specified order that look odd but are what decision 8 says (each is a fixture case): a date plus
  one digit with a nonzero first digit is 9 digits and loads at R11; a date ID starting `1112` is R8; an 8-digit date
  ID with an interface modifier is R12; a valid-shape ID with the last R8 prefix and an S2/S4/S5 name is R8.
- `unsure` is unreachable: the final fall-through is coded but cannot be hit (the R15 test pins that an R0-R14
  exhausting record is R15). `classify` computes `person_style_failed_step` once per record and reuses it for R2a, R4,
  R6, R10 and R15.
- Test placeholders added: `{ID19}`, `{ID20}`, `{ID21}`, `{MRN_R8}`, `{SAME9}`, `{LEAD0_9}`, `{DATE9}`; the fixture holds
  no 9-digit literal (asserted). Mutation spot checks (R3 through S7, R7 without the non-MRN condition, R9 year/offset
  loop, month range, R11 same-digit and leading-0, R12 case, R6 step, R2c strong, R1 qa, R14 run length, date suffix
  length) each fail at least one test.

Known failures left to later tasks: the 11 `test_dwh_reader.py` tests and `test_the_seed_supplies_every_required_column`.

## task-06

Files: `src/aria_load/preflight.py`, `tests/aria_load/test_preflight.py`, `README.md` (preflight table row),
`tests/test_docs_commands.py` (preflight message count 10 -> 11).

Decisions:
- `run_preflight(..., patient_class_rules_path=DEFAULT_RULES_PATH)` loads the rules right after the maps (a bad maps
  dir wins over a bad rules file) and before any connection is opened, in a dry run too. A `MapError` becomes
  `PreflightError(MSG_PATIENT_CLASS.format(detail=str(exc)))`; `MSG_PATIENT_CLASS = "the patient class rules file does
  not validate: {detail}"`. The detail is the loader's text (file name plus a fixed key name, never a value); the
  `MapError` is not chained (raised outside the except block, as for `MSG_MAPS`).
- `Preflight.patient_class_rules: PatientClassRules | None = None` is the last field, with a default so every existing
  positional construction still works (only `run_preflight` constructs it; it always sets it). task-07 reads
  `preflight.patient_class_rules`.
- The DWH column check needed no change: `DWH_COLUMNS["DimPatient"]` already lists ctrPatientSer, PatientLastName,
  PatientFirstName, PatientType and HstryUserName (task-04); a parametrized test drops each and expects `MSG_DWH`.
- README row: `the patient class rules file does not validate: <file>` (the docs test maps `{detail}` to `<file>`).

Tests: tests/aria_load + line endings + hygiene: 2194 passed, 2 skipped, 12 failed (the 11 known test_dwh_reader.py
failures plus test_the_seed_supplies_every_required_column; none new).

## review-group-2

No BLOCKING. Fixed: W1 valid-MRN weak-term suppression at R5 now pinned (valid MRN + surname with a digit + first
name Lucy is R6; the same with a legacy ID is R5; valid MRN + Doe + Lucy is R10); W2 module docstring matches the
multi-word plural. Deferred for the user: N3 `ZZ` prefix is case-insensitive per decision 3, so a valid-MRN surname
starting `Zz` is R5 (confirm intent); N4 preflight rules message repeats "patient class rules file"; N5 combining
marks NFC cannot compose fail S1 (valid MRN -> R6). Spec-order consequences for the user: a 9-digit date-plus-digit ID
loads at R11 before R13.

## task-05

Files: `src/aria_load/dwh_reader.py`, `src/aria_load/queries.py` (`cohort_query` has no `limit`/`TOP`),
`src/aria_load/cli.py` (passes `rules=pre.patient_class_rules`, nothing else; task-08 wires the rest),
`tests/aria_load/test_dwh_reader.py` (11 failing tests fixed, new classes `TestClassification`, `TestOverrides`,
`TestPhi`), `tests/aria_load/test_queries_columns.py` (the `limit` assertion), `tests/aria_load/test_cli.py` (the
no-options test drops `rules` before comparing). `aria_fakes.py` needed no change: the cohort rows live in the local
`FakeConnection` of `test_dwh_reader.py` (its classifier now matches `SELECT p.DimPatientID, p.ctrPatientSer, ` plus
`\nFROM DWH.DimPatient p\nWHERE ISNULL(`), and `FakeReader.select_cohort(**kwargs)` already takes `rules`/`overrides`.

API for task-07 / task-08 (all in `aria_load.dwh_reader`):
- `DwhReader.select_cohort(*, rules, limit=None, since=None, mrns=None, overrides: Exclusions | None = None) -> Cohort`.
  `rules` is a required keyword. `overrides=None` means no file was read (`override_file` False); an empty
  `Exclusions()` still gives `override_file` True.
- `Cohort(dim_patient_ids: tuple[int, ...], unknown_mrn_count: int = 0, excluded: tuple[ExcludedPatient, ...] = ()
  [repr=False], exclusion_summary: ExclusionSummary = ExclusionSummary.empty())`.
- `ExcludedPatient(mrn: str [repr=False], ctr_patient_ser: str, group: str, rule: str, valid_mrn: bool)`, frozen.
  `rule` is a rule label (`R0` ... `R15`, `unsure`) or `OVERRIDE_RULE == "override"`. `mrn` is `PatientId` stripped.
- `ExclusionSummary(by_group, by_rule, excluded_valid_mrn, overrides, rules_version, override_file)`, frozen, dict
  fields zero-filled: `by_group` keys `qa`, `archived`, `unsure`; `by_rule` and `excluded_valid_mrn` keys are exactly
  `patient_class.EXCLUDING_RULE_LABELS`; `overrides` keys `exclude`, `include`, `include_unneeded`, `not_in_cohort`
  (also `dwh_reader.OVERRIDE_KEYS`). `ExclusionSummary.empty(rules_version="", override_file=False)` builds the zero one.
  `already_in_o3` (decision 14) is not here; task-07/09 add it to the report.

Decisions:
- Group/rule counts use rule exclusions the file does not lift. A file `exclude` of a rule-excluded patient is listed
  with `rule="override"` and keeps the rules' `group` (so `group` is `real` only for a real patient the file excludes);
  it counts in `by_group`/`by_rule`/`excluded_valid_mrn` as the rule exclusion, not in `overrides.exclude`.
- A file `include` of a rule-excluded patient: loaded, not in `excluded`, counted `overrides.include` only (not in
  by_group/by_rule/excluded_valid_mrn). `overrides.*` count rows (patients); `not_in_cohort` counts distinct file MRNs
  that match no fetched row. If an `Exclusions` ever lists an MRN in both sets (the reader refuses that), exclude wins.
- Rows are deduplicated by `DimPatientID` (first row wins) and sorted ascending in Python, so the MRN-file chunks and
  the `--since` second stage give the same order. The `--mrn-file` + `--since` path classifies the stage-2 rows (the
  window); `unknown_mrn_count` is still `requested - found before the window`, floored at 0 (unchanged).
- `limit` is validated first, applied to the included list after classification; SQL gets no row limit.
- An empty `--mrn-file` list still returns a summary (zero counts, `rules_version`, `not_in_cohort` from the file).
- Import cycle: `dwh_reader` imports `Exclusions` under `TYPE_CHECKING` only (`exclusions` imports `normalize_mrns`).
- `ExcludedPatient.mrn` is `repr=False` as well, so a pytest diff of the tuple never prints an MRN.

Tests: real rows use valid-MRN IDs built at runtime (`mrn_for`) with `Hartwell` / `Fionn` (also used by the
task-02 fixture and not flagged by the hook); excluded rows use `SYNTHETIC_MRN_<n>` with no names (qa, R10) or
`DeletedPatient` (archived, R2a).

## task-09

Files: `scripts/patient_class_counts.py` (new), `tests/test_patient_class_counts.py` (new, 17 tests).

Run: `uv run python scripts/patient_class_counts.py [--rules PATH] [--private-csv PATH] [--batch N]` (needs the `AURA_*`
keys in `.env`; `--batch` default 5000).

Decisions:
- Connection: `MSSQLConnection.create_connection(ServerToConnect.Aura).connection()`, the same call preflight uses.
  `main(argv, connect=None)` takes a zero-argument callable returning a DB-API connection (the test seam).
- One statement: `QUERY` (parameterless `SELECT` of the six columns `FROM DWH.DimPatient`), fetched with `fetchmany`;
  cursor closed and `rollback()` (read transaction) in `finally`, then `connection.close()`. Nothing is committed.
- stdout: `rules_version`, `total`, `group <g>` for all four groups, `rule <label>` for all 19 labels (zeros
  included). Nothing else; the test checks each line against a fixed-label pattern.
- `--private-csv`: `open_private`, header `DimPatientID,group,rule`, LF line ends. The file is opened before the
  connection, so a refusal exits 2 with nothing read; a failure later leaves a partly written owner-only file.
- Errors: a bare `Exception` handler prints `Error: counting failed (<ClassName>)` and exits 2 (also for a bad rules
  file, refused CSV, connection failure); argument errors use a quiet parser (`Error: bad arguments (see --help)`).
  `--help` exits 0 and states the activity-true assumption (also in the module docstring).

Gotchas: `PrivateOutputError()` takes no arguments (fixed message). The script lives outside the wheel; it imports
`aria_load`, `dicom_ingest`, `helpers` and `sql.connection` as `site_keyword_counts.py` does, so run it with `uv run`.

## review-group-3

No BLOCKING. Fixed: W1 `ExcludedPatient.ctr_patient_ser` is `str(int(row[1]))`, the `AriaSourceKey.PatientSourceKey`
form (a driver `Decimal("7.0")` became `"7.0"` and would miss decision 14's lookup); W2 the parity CSV is closed on the
success path so a failed final flush exits 2. For task-08: N3 cli.py still handles only `DwhReadError` around
`select_cohort` and does not pass `overrides`; N6 build the report from `cohort.exclusion_summary` explicitly, never
`dataclasses.asdict(cohort)` (asdict ignores `repr=False` and would carry MRNs). Deferred for the user: N4
`unknown_mrn_count` counts DimPatientIDs, so one MRN on two cohort rows under-counts unknowns (pre-existing); N5 the
`--mrn-file` SQL match uses server collation and trailing-space rules while overrides use Python strip + casefold.

## task-07

Files: `src/aria_load/report.py`, `src/aria_load/runner.py`, `tests/aria_load/test_report.py` (new),
`tests/aria_load/test_runner.py` (new `TestExclusions`, header and key-set assertions), `tests/aria_load/test_cli.py`
(header and row assertions), `tests/test_aria_load_mssql.py` (container tests: header and 5-column compare).

API for task-08 (CLI):
- `run_load(...)` parameters are unchanged. It copies `cohort.exclusion_summary` (dict copies, field by field) into
  `report.exclusions` and puts `cohort.excluded` on `RunResult.excluded`.
- `RunResult(report, refused, skipped, no_longer_approved, excluded, excluded_in_o3)`: `excluded` and
  `excluded_in_o3` are `list[ExcludedPatient]` (MRNs: private report only). `excluded_in_o3` is non-empty only after a
  completed full write run whose orphan count ran.
- `write_private_report(handle, refused, skipped=(), no_longer_approved=(), excluded=(), already_in_o3=())`; call it
  with `excluded=result.excluded, already_in_o3=result.excluded_in_o3`.
- `count_orphans(connection, run_start, refused_patients, skipped_entities, excluded_patients) -> (orphans,
  AlreadyInO3)`; `AlreadyInO3(patients, rows, patient_keys[repr=False])`, `.as_report()` is the report object.
- `LoadReport.exclusions: ExclusionSummary` (default zero summary) and `LoadReport.already_in_o3: dict | None`;
  `to_dict()["exclusions"]` has by_group, by_rule, excluded_valid_mrn, overrides, rules_version, override_file (bool),
  already_in_o3 (None, or `{"patients", "rows": {every WRITTEN_TABLES table}}`). `REPORT_SCHEMA_VERSION` stays 1.
- `summary_lines()` always carries `excluded patients by group: archived N, qa N, unsure N` and
  `exclusion overrides: exclude N, include N, include_unneeded N, not_in_cohort N` (labels sorted), before the
  course-objectives line. The header cohort line (included and excluded counts) is task-08's.

Decisions:
- Reason texts are `report.EXCLUDED_REASON` (`excluded: {group} ({rule})`), `EXCLUDED_OVERRIDE_REASON`,
  `EXCLUDED_IN_O3_REASON`. They are deliberately not named `REASON_*`: `tests/test_docs_commands.py::
  test_readme_lists_every_ingest_reason` scans every `src/**/*.py` for `REASON_*` and checks the INGEST table ("Plan
  outcomes and reasons"), so a `REASON_*` name in report.py would fail it. Task-11: add the three texts to the load-aria
  README table (the "Load Aria data into O3" section; the template shows as `excluded: {group} ({rule})`) and to the
  names list in `test_readme_lists_every_load_aria_reason_and_preflight_message` (reasons count is 23 now).
- `valid_mrn` is also filled (`yes`/`no`) on the `excluded patient already in O3` row.
- A rule-excluded patient the file also excludes has rule `override`, so its row reads `excluded: override file`.
- Excluded keys take precedence over the refused/skipped checks in `count_orphans`. already_in_o3 counts only rows with
  `LastSeenAt < run_start` (all of an excluded patient's rows, since it is never written).
- `already_in_o3` is None whenever `report.orphans` is None (dry, partial, aborted, failed orphan query).
- The private-report row order: refused, skipped, no longer approved, excluded, already in O3.

Tests: tests/aria_load + docs, hygiene, line endings: 2551 passed, 2 skipped, 1 failed (task-10's
`test_the_seed_supplies_every_required_column`). A mutation (excluded branch disabled in `count_orphans`) fails 6 tests.

## review-group-4

No BLOCKING. For task-10: W1 tests/test_aria_load_mssql.py asserts every private-report row has an empty `valid_mrn`
and a fixed row count; once the CLI writes excluded rows, the container runs need the include `--exclusions` file (or
filter `excluded` rows). Deferred for the user: N1 `count_orphans` lets an excluded key win over a loaded key sharing
one ctrPatientSer (unlikely); N3 private-report CSV does not escape formula-leading characters (pre-existing).

## task-08

Files: `src/aria_load/cli.py`, `tests/aria_load/test_cli.py`, `README.md` (the synopsis line and the `--exclusions` option
bullet only; task-11 writes the section).

Behaviour:
- `--exclusions PATH`. `_effective_exclusions_path`: the explicit path, else `Path.cwd() / aria_exclusions.json` when
  `os.path.lexists` (a directory or dangling link named like the default is refused as unreadable, not ignored), else
  none. `_run` stores the effective path back in `args.exclusions`, so `_first_collision` (pair order: report, private,
  mrn-file, exclusions) sees it and a default file named by `--report` collides.
- `--exclusions` joins the empty-path (`Error: --exclusions needs a file path`) and NUL (`Error: --exclusions is not a
  valid file path`) checks. Order in `_run`: empty, NUL, effective path, collision, `--mrn-file` read,
  `read_exclusions`, `--report` folder check, private-report claim, preflight. `ExclusionsError` prints
  `Error: <fixed MSG_*>` and exits 2 (a non-owner-only default file too).
- `select_cohort(limit, since, mrns, rules=pre.patient_class_rules, overrides=<Exclusions or None>)`. New handler for any
  other `Exception`: `Error: cannot select the cohort (<ClassName>)`, exit 2; the `DwhReadError` handler is unchanged.
- Header cohort line: `cohort: N patient(s) (M excluded: test/QA, archived or unsure)`, M = `len(cohort.excluded)` (rule
  exclusions and file exclusions of real patients; counts only).
- `write_private_report(..., result.excluded, result.excluded_in_o3)`. The report gets `exclusions` through `run_load`
  (task-07); nothing in cli.py touches `dataclasses.asdict(cohort)`.

Tests: `test_cli.py` gets an autouse `monkeypatch.chdir(tmp_path)`; new classes `TestExclusionsOption`,
`TestExclusionsRefusals` (11 failure kinds, explicit and default, each: exit 2, exact stderr, preflight spy not called, no
`--report` or `--private-report` file), `TestExclusionsPathChecks`, `TestCohortLineAndReports`,
`TestCohortSelectionFailures`, `TestTheRealReaderWithOverrides` (real `DwhReader.select_cohort` on the
`test_dwh_reader.FakeConnection`; only `read_bundles` is replaced by a subclass; include, exclude, rule exclusions and
`not_in_cohort` in one run). tests/aria_load + docs, hygiene, line endings: 2600 passed, 2 skipped, 1 failed (task-10's
`test_the_seed_supplies_every_required_column`).

Gotchas: the loose-file tests skip when files made by the platform default are already owner-only (umask 077). The
container tests (`tests/test_aria_load_mssql.py`) still pass no `--exclusions` file: task-10 (review-group-4 W1).

## review-group-5

No BLOCKING, no WARNING. For task-11: N2 reword spec decision 13 to "a non-owner-only default file blocks every run
that uses it" (an explicit `--exclusions` wins, plan criterion); N3 README option bullet: "exits 2 before the
preflight, and before any output file is created". Deferred: N1 no CLI test passes overrides together with
`--mrn-file` / `--since` / `--limit` (wiring is unconditional today).

## task-10

Files: `tests/fixtures/aria_dwh/seed_synthetic.sql`, `tests/test_aria_load_mssql.py`,
`tests/aria_load/test_queries_columns.py` (`EXPECTED_MRNS` gains `SYNTHETIC_MRN_Q`; new offline test
`test_the_seed_patients_classify_as_the_container_test_expects`). `scripts/mssql_integration.sh` needed no change.

Seed: every DimPatient row fills PatientLastName, PatientType and HstryUserName (and PatientFirstName). Patients A to G,
MO and TEST carry `SYNTHETIC_LAST_x` / `SYNTHETIC_FIRST_x` / `SYNTHETIC_TYPE` / `SYNTHETIC_USER` (the underscore fails S1,
so A to G classify qa / R10); the placeholder row uses `NA`. All values are SYNTHETIC_ or `NA`, so the seed vocabulary
test needed no new entries. New QA patient Q: DimPatientID 10, ctrPatientSer 110, `SYNTHETIC_MRN_Q`, last name
`SYNTHETIC_SURNAME`, first name `SYNTHETIC_PHANTOM`; FactPatient 11 (RO), course 18, treated plan 19
(`SYNTHETIC_PLAN_Q`, `SYNTHETIC_UID_Q`, dated 2024-03-01), delivered record 45. Classification: qa / R5 (the token
PHANTOM is a strong term in the first name; the ID `SYNTHETIC_MRN_Q` holds no QA term, so the name alone decides).

Container test: `_load_aria` writes an owner-only `include_fixture_patients.json` (`open_private`, `{"include":
[MRN_A..MRN_G]}`) in its `tmp_path` and always passes `--exclusions`. New test
`test_the_synthetic_qa_patient_is_excluded_at_r5_...` asserts, for both full runs, `by_rule` R5 == 1 (sum 1), `by_group`
qa 1, `excluded_valid_mrn` all 0, `overrides` include 7 / others 0, `override_file` True, `already_in_o3` zeros.
`test_only_the_cohort_is_loaded` also asserts Q's MRN, course and plan UID are absent from O3. Review-group-4 W1: the
first-run private report separates `excluded` rows (exactly one: `[SYNTHETIC_MRN_Q, "excluded: qa (R5)", "", "", "",
"no"]`) from the skip rows (valid_mrn still empty, count and set still exact); `_read_private_report` (revision test)
does the same and returns the skip tuples, so those assertions are unchanged. No existing assertion was weakened; the
loaded counts (`LOADED`, cohort_size 7, patients read 7) are unchanged.

Verified offline: the seed-required-columns test and the rest of `test_queries_columns.py`, `test_gen_dwh_fixture_ddl.py`,
collection of `tests/test_aria_load_mssql.py` (35 skipped); ruff clean. A throwaway script fed the parsed seed's cohort
rows (DimPatient 1-7 and 10) to the real `DwhReader.select_cohort` (fake connection) with the include set A to G:
`dim_patient_ids == (1..7)`, `excluded == (ctr 110, qa, R5, valid_mrn False)`, by_group qa 1, by_rule R5 1 only,
overrides include 7, override_file True.

NOT verified (no Docker): the container run itself: the seed loading on SQL Server (new row syntax, explicit ids 10/11/18/
19/45), the cohort SQL picking Q up, owner-only file creation on the CI runner, the private-report row, `already_in_o3`
zeros after the real orphan query. The `--since` tests were reasoned through (Q's dates are 2024, so no cutoff selects
it) but not run.

## task-11

Files: `README.md` (new subsection "Excluding test and QA patients" in the load-aria section, plus edits to the cohort
step, the `--exclusions` and `--private-report` option bullets, the different-files paragraph, the header paragraph,
the refusal table and the report contents), `tests/test_docs_commands.py`, `.gitignore`,
`docs/specs/2026-12-04-aria-load.md` (Deferred line), `docs/specs/2026-12-11-aria-load-test-patients.md` (decision 13),
`docs/plans/aria-load/findings.md` (2026-12-11 re-run note), `AGENTS.md` (project structure and the load-aria command
comment).

Decisions:
- The README heading is `### Excluding test and QA patients`, matching `MSG_NOT_OWNER_ONLY` unchanged; a docs test
  extracts the phrase from the message and checks a heading of that title exists.
- Owner-only commands: the cmd.exe block equals `tests/owner_only_commands.py` with the file name filled in; the
  PowerShell block is the same lines with `%USERNAME%` written `${env:USERNAME}` (checked by hand in PowerShell: both
  icacls calls succeed and leave one `(F)` entry). The docs test derives the PowerShell form from the constants and also
  fails on any other `icacls` / `chmod` line in the README code blocks.
- The three reasons are listed in the Refusal reasons table as `excluded: <group> (<rule>)`, `excluded: override file`
  and `excluded patient already in O3`; the docs test maps `{group}` and `{rule}` to `<group>` / `<rule>` (reason count
  23 -> 26). A new test checks that the four `exclusions.MSG_*` texts are in README table rows.
- Spec decision 17 already said nameless fixtures are excluded as qa (R10); unchanged. Decision 13 reworded (N2); the
  option bullet reworded (N3, "before the preflight, and before any output file is created").

Gotcha: `docs/plans/aria-load/findings.md` is LF in the working tree and in the index (`.gitattributes`: `* text=auto
eol=lf`; no CRLF byte in it before or after), not CRLF as the task said. The note was appended with LF, so the file
stays uniformly LF.

Tests: tests/aria_load + docs, hygiene, line endings: 2603 passed, 2 skipped, 1 failed (task-10's
`test_the_seed_supplies_every_required_column`).

## review-integration

Final verification on the merged branch: build OK, ruff clean (tracked files), full suite 4987 passed, 93 skipped
(container tests skip: no Docker locally). Bug review (whole branch, cross-module seams) and spec-axis review (plan.json
criteria, spec AC1-18): no BLOCKING; every criterion MET or MET in substance.

## review-loop-pass-1

No BLOCKING findings, so no verification pass. Doc fixes made: `--limit` help and README say N loadable patients after
exclusion; README R2a/R2b/R2c summary corrected (R2c is qa only with a strong term). Deferred (listed for the user, not
filed: public repo, user decides): header label "M excluded: test/QA, archived or unsure" also counts file-excluded real
patients and covers the whole cohort under `--limit`; collision message names `--exclusions` for the default file;
override match key not NFC-normalized; rules-file error message carries a key name and exception class besides the
file; when rules and file both exclude, the private-report reason is `override file` (rule label lost there, kept in
`by_rule`); seed patient Q's surname is not person-style (R5 still fires first); the handoff's "findings.md is CRLF"
was wrong (LF); plus the per-group deferred items above.

## post-review: loaded_by_rule

- User decision after the review round: `--report` `exclusions.loaded_by_rule` (`R4`, `R11`, `include`) counts the
  patients kept for loading, so a dry run shows how many load through R11 (its "clinical activity" test is
  approximated: every cohort patient has a treated plan). Same scope as the other counts (whole cohort, before
  `--limit`); an include of a patient the rules load counts under its rule; file exclusions are not counted. One
  console line `loaded patients by rule: R4 n, R11 n, include n`. Field has a default so existing constructors stand.

## ci-windows: icacls /reset

- Windows CI failed the icacls round trip: the runner's temp files carry explicit (not inherited) SYSTEM,
  Administrators and OWNER RIGHTS ACEs, and `/inheritance:r` removes inherited ACEs only. The documented sequence
  now starts with `icacls <file> /reset` (every entry becomes inherited, then dropped). Reproduced locally with
  `/inheritance:d`; `test_windows_commands_also_clear_explicit_aces` pins it.

## follow-up: deferred real-patient findings

- Fixed: a combining mark NFC cannot compose now counts with the letter it follows (S1 allows it there; it stays in
  that letter's token), so a valid MRN with such a name is R4, not R6. A mark that follows no letter still fails S1.
- Fixed: override-file MRNs and cohort `PatientId` are matched through one key, `dwh_reader.override_key` (NFC,
  trimmed, case-folded); the both-lists check runs on those keys.
- Kept by user decision: the `ZZ` last-name prefix stays case-insensitive (decision 4); a real `Zz` surname is loaded
  through the override file's `include` list.
- `rules_version` stays `v5`: the rules file is unchanged; the two fixes are text handling, not rule lists.

## follow-up: remaining deferred findings

- Header cohort line: `(excluded: R by the rules, F by the override file)`, from the exclusion summary; with
  `--limit` it ends `, counted before --limit` (the counts cover every returned row).
- Collision message: without `--exclusions` the default file is named `the default exclusions file
  (./aria_exclusions.json)`, not `--exclusions`.
- Rules-file message: the loader's detail no longer repeats "patient class rules file"; README row says the detail
  is the file name plus a fixed problem (key name or exception class name).
- A file exclusion of a rule-excluded patient keeps the rule: `ExcludedPatient.rules_rule` (trailing, default None);
  reason `excluded: override file (rules: <group> (<rule>))`. A real patient the file excludes keeps
  `excluded: override file`.
- `unknown_mrn_count` subtracts the distinct `PatientId` keys found, not DimPatientIDs (one MRN on two rows counts
  once). The `--mrn-file` match stays in SQL under the DWH collation (no COLLATE or function on `p.PatientId`); the
  README states the difference from the override file's Python match.
- Private-report cells starting `=`, `+`, `-`, `@`, tab or CR get a leading apostrophe (every row kind).
- `count_orphans` gets the excluded keys minus the `ctrPatientSer` of every patient read, so a loaded patient sharing
  a serial with an excluded one keeps its orphans.
- CLI tests: overrides with `--mrn-file`, `--since`, `--limit`, and all three together.
- Kept by user decision: R11 before R13 (a 9-digit date-plus-digit ID loads); README R11 bullet says why.
