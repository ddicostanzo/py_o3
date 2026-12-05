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
