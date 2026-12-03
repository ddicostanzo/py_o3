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

## review-task-01 (PR #67)

- No BLOCKING findings. Applied before merge, all on baseline src (the earlier golden values are unchanged;
  only cases were added):
  - The test now compares the canonical JSON text (key order kept, no sort), so a reordered dict or a bool that
    turned into 0/1 fails. Per-case diffs are still reported.
  - The CLI case patches `logging.basicConfig` and wraps `warnings.catch_warnings()`, so it neither depends on
    pytest's log handlers (passes with `-p no:logging`) nor leaks the pydicom warnings filter.
  - Added cases: MetricParseError text, the `ref=""` warning label, short (<3 point) contours passed straight to
    compute_slot, missing ImageOrientationPatient, accepted i16 / i8 / big-endian u16 pixels, and the remaining
    Eclipse script inputs (ratio-in-cm3 header, bad or missing json-out, missing export, a row echoing a header
    value).
