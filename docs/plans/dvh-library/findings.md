# Findings: DVH library extraction (#55), Phase A

Shared notes for tasks 01-07 (append only). Plan: `plan.json` / `plan.md` in this folder.

## task-01

- Corpus builder `tests/dvh_golden.py`, test `tests/test_dvh_golden.py`, goldens `tests/fixtures/dvh_golden/*.json`
  (5 files, about 620 KB). Generated at baseline 98b0c0d with `DVH_GOLDEN_REGEN=1`; written with `newline="\n"`.
- The test compares the parsed JSON case by case (`==` on float.hex strings), so CRLF checkouts (`core.autocrlf=true`)
  do not matter.
- numpy scalars are encoded with an `np.<type>:` prefix, so a refactor that leaks numpy types into `compute_slot`
  results also fails the golden test.
- Doses are kept low (mostly under 1000 cGy) so curve strings stay short; two cases use up to 7600 cGy for the
  template objectives.
- Eclipse errors are recorded as the script's stdout/stderr/exit code (not `str(ExportError)`), because task-06
  moves structure names out of the exception text while the script output must stay the same.
- Sensitivity check (scratch run, not committed): `dvh.SAMPLE_MM = 0.5000001` changes 23 of 29 compute_slot cases
  and 2 of 5 CLI fields. Perturbing `metrics._BIN_EPS` by 10 % changes nothing (it only affects doses within 1e-6 bin
  of an edge), which is expected.
- Suite: 644 passed, 1 failed (baseline 638 + 6 new; the failure is the known Windows owner_only test).
