# Findings: load-aria #165

Spec: docs/specs/2026-12-05-aria-load-165.md (amends docs/specs/2026-12-04-aria-load.md). Plan: plan.json here.

Summary: XRT Energy moves to the O3 format (X06, X10FFF, E06; kV kept as <n>kV; protons P070-226; whole numbers
rounded half up; FFF matched on the unrounded energy; numeric ordering). The Patient natural key stays MRN; a
resolved Patient whose stored PatIDS is not exactly the run's value refuses the patient ('PatIDS differs from this
run'). PatientInformation.AgeAtRecord is computed with rules.age_years.

Environment: UV_PROJECT_ENVIRONMENT must point at a local-disk venv (C:/Users/dico01/.venvs/...). Write files
with LF endings. Synthetic SYNTHETIC_/FAKE_ values only. Baseline: tests/aria_load + test_docs_commands 834 passed.

Append your task's findings below under `## <task-id>` (append only).

## task-01
Files changed: src/aria_load/rules.py (xrt_energy, new _whole_mev helper, removed unused _DECI, docstring rewritten),
tests/aria_load/test_rules.py (energy parametrization rewritten to the new format, plus mixed/ordering/rounding cases),
tests/aria_load/test_rows.py (Energy "X06" and "P150").
Decisions: each value is collected as a (group, rounded energy, FFF flag, text) tuple and sorted on the tuple, so the
order is numeric and never on the text (kV by raw keV, MV by rounded MV with plain before FFF, then E, then P);
duplicates removed by text after the sort. FFF is matched with the unrounded Decimal MV (kev / 1000) against the
existing _fff_for, so 6500 keV with 6X-FFF is X07 and 6.5X-FFF gives X07FFF. Rounding: Decimal quantize ROUND_HALF_UP.
Format: f"{n:02d}" (X, E) and f"{n:03d}" (P) keep all digits above the padding width.
Gotchas: 2500 keV now gives X03 (2.5 rounds half up); 1000 to 1499 keV give X01. Not touched (outside task-01): the
container test tests/test_aria_load_mssql.py and README, which belong to other tasks (spec criterion 15).

## task-02

Files changed: `src/aria_load/o3_writer.py`, `src/aria_load/rows.py` (docstring), `tests/aria_load/test_o3_writer.py`,
`tests/aria_load/test_runner.py`, `README.md`, and `tests/test_docs_commands.py` (not in the plan's file list: the
reason-count pin `len(reasons) == 9` became 10 because `REFUSAL_PATIDS` is a new reason; the pin guards that the README
table keeps up, so it was raised, not relaxed).

Decisions:
- `REFUSAL_PATIDS = "PatIDS differs from this run"`; `O3Writer._check_patids` is called from `_write_row` only, when
  `row.table == PATIENT and current is not None`, after the sidecar / adopt / stale re-resolve current read and before
  `_compare_and_update` or `_insert`. A new Patient (no current row) is never checked. The refusal is raised with table
  Patient, so `counts['Patient'].refused` increments through the existing handler (runner/report unchanged).
- Comparison is `current[PatIDS] != self._stored_text(cursor, row.owned[PatIDS])`, exact in Python. A NULL or blank
  stored PatIDS also refuses (it differs from the run's value, which is never blank).
- `_compare_and_update` still lists PatIDS among the owned columns; after the check it can never differ, so no PatIDS
  UPDATE is ever issued.
- README: refusal table row plus a note on `--patids` (set on insert, never overwritten, one O3 from one DWH under one
  `--patids`; a dry run cannot predict the refusal).

Gotchas:
- Two existing writer tests used a differing PatIDS ("Other", "Old") as the example of an updated column; they would now
  refuse, so they were switched to `DateOfBirth` (their intent, compare-and-update of a differing column, is unchanged).
- A refused-patient test must check no later row was resolved: assert no statement carries the later table name in its
  parameters (the sidecar SELECT passes the O3 table name as a parameter).

## review-1
PASS (no BLOCKING, no WARNING). NOTEs: electrons/protons below 500 keV give E00/P000 (unrealistic, deferred);
the runner PatIDS test uses FakeWriter (plumbing only; writer tests cover the refusal); container test energies
are task-04's scope.

## task-03
- `build_patient_information_row` now sets `PatientInformation_AgeAtRecord` = `rules.age_years(DateOfRecord, DOB)` (Decimal,
  4 places). It checks `DateOfRecord` for None first (`age_years` does not accept `on=None`); `age_years` itself returns
  None for a NULL DOB. The column is in the PatientInformation owned tuple, so a re-run fills it.
- Pins updated: `test_columns_of_spec_5_2` (owned dict) and `test_declared_columns_of_spec_5` in `tests/aria_load/test_rows.py`.
  `tests/aria_load/test_required_columns.py` pins only NOT NULL columns (AgeAtRecord is nullable), so it needed no change.
- No other test file pins the PatientInformation owned columns (grep of tests/).
- Gotcha: the first expected AgeAtRecord literal in test_columns_of_spec_5_2 was off; the test now pins 26.1629 (9556 days / 365.25).

## review-2
PASS. NOTEs: O3 defines AgeAtRecord "to 7 decimal places" but the loader keeps 4 (same as RTCourse; out of scope).
task-04 must add a non-NULL PatientInformation.AgeAtRecord check to tests/test_aria_load_mssql.py (e.g. in
test_patient_demographics); the second-run tests there are the real check that the Decimal compares unchanged.
