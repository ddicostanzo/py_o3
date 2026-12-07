# Findings: load-aria #188/#189/#190

Spec: `docs/specs/2026-12-07-aria-load-188.md`. Plan: `docs/plans/aria-load-188/plan.json`.

Summary: three-state fluence (FFF / other / none) and rounded-MV FFF matching in `rules.xrt_energy` (#188);
element-first brachy isotope parse with wider separators, punctuation-only rows skipped, `brachy_energy` removed
(#189); container cases (decoy fluence veto on plan G, Deleted-filter case N), predicate test scope, docstrings,
docs, docs/** LF guard, R35 SQL saved (#190, #188).

Order: task-01 -> (task-02 || task-03) -> task-04.

Environment notes:
- Set `UV_PROJECT_ENVIRONMENT=<a local-disk venv dir>/py_o3-aria188-<task>` (local disk; the U: share breaks numpy).
- Docker is not installed locally: container tests (`tests/test_aria_load_mssql.py`) skip; CI runs them with the
  `integration` label.
- LF endings; open text files with `encoding="utf-8"`. Synthetic `SYNTHETIC_` values only.

Append-only sections below: `## <task-id>`, `## review-<group>`, `## review-integration`, `## review-loop-pass-<n>`.

## task-01

Files: `src/aria_load/queries.py`, `models.py`, `dwh_reader.py`, `rules.py`; `tests/aria_load/test_rules.py`,
`tests/aria_load/test_dwh_reader.py`.

Decisions:
- `_FFF_FLAG` became `_FLUENCE_STATE`: one `COALESCE((SELECT MAX(CASE WHEN AddOnId = 'FFF' THEN 2 ELSE 1 END) ...
  AddOnType = 'PrimaryFluenceMode'), 0)` subquery over `DimActualAddOnID1-10`. A NULL or blank `AddOnId` is not
  `'FFF'`, so it gives 1. One subquery instead of two EXISTS keeps one scan of `DimAddOn` per record.
- `dwh_reader._record` reads the column with `_int` (NULL -> None -> both flags False): `is_fff = (v == 2)`,
  `has_fluence_mode = v in (1, 2)`. `TreatmentRecord` has no `__post_init__`.
- `xrt_energy` buckets photons >= 1000 keV by rounded whole MV as `(any FFF, any other)`; `_fff_segments` now holds
  whole-MV ints (token rounded half up after the keV/MV reading), `_fff_for` takes a whole MV. kV photons are a
  separate keV set and never join an MV.
- Old tests that pinned unrounded behaviour were updated, not removed: `5.8X-FFF, 6X` with 5800 and 6000 keV is now
  `X06FFF` (one MV, one text); `test_a_record_flag_is_per_unrounded_energy` became `..._per_rounded_mv` (`X06FFF`).
  The query-text test for the old 1/0 flag became the 2/1/0 fluence-column test.

Gotchas: README and spec 5.6 still say "plain before FFF at the same energy" / "judged on the energy before
rounding" (AC13, a later task). `sql.count("DimAddOn")` also matches `ao.DimAddOnID`; the query test counts
`"DWH.DimAddOn "`.

## review-group-1

PASS (opus). No BLOCKING or WARNING. NOTEs (deferred): N1 `test_a_900_kev_record_stays_kv_beside_a_1000_kev_x01`
duplicates a parametrized row; N2 `AddOnId = 'FFF'` follows the DWH collation (unchanged; R35a shows only `FFF`);
N3 `_fff_for`: an EnergyMode naming one MV twice lets the FFF part win, undocumented.

## task-02

- `resolve_brachy_isotope`: element-plus-mass parse first; letters that are not an `_ELEMENT_MASS` key fall through
  to the map; a known element with the wrong mass gives None without the map. Separators `[\s _.\-–—]*`,
  `re.ASCII` kept; source stays ASCII (escapes).
- `dominant_brachy_isotope` skips rows whose `_iso_key` is empty and counts unresolved spellings on that key.
- Duplicate-key `MapError` says "case or surrounding whitespace"; `brachy_sources.json` description names
  `FactBrachyTreatment.SourceIsotopeName` and the element-first order.
- `brachy_energy` removed; `test_rows.py` untouched (its Energy-column test never called it).
- Gotcha: a Python heredoc turns ` ` into the literal character; write regex lines from a raw string.

## task-03

- Rows exactly as planned (ids 41-44, course 17, plan 18, diagnoses 12-13 were free). Plan G EnergyMode `15X FFF`
  (added to `VOCABULARY`).
- Patient E's only 77373 charge is on 2024-05-07; plan N's records on 05-06/07/08 match plans H-L.
- Side effect: course C7's NSessionsInCourse goes from 2 to 3 (plan G's new record is a third day); not asserted.
- Container tests are traced statically; CI runs them with the `integration` label.

## review-group-2

PASS (opus). No BLOCKING. Deferred: W1 vendor model names that start with a known element and a non-mass number
(`Co0.A86`, `Ir2.A85-2`) parse as wrong mass and return None, so a `brachy_sources.json` entry for them never
applies (unresolved, never a wrong isotope; a spec decision to revisit). N1 leading `\s*` is ASCII-only, so a
leading NBSP is not skipped. N2 C7 NSessionsInCourse 2 -> 3 is unasserted. N3 `test_rows.py` untouched (correct).

## review-group-3 / review-integration

PASS (opus). No BLOCKING. Fixed before the PR (0e0804f): W `2026-12-05-aria-load-165.md` had no pointer to the
#188 rule change (Amended by line added); N `test_rules.py` stale "unrounded energies" comment; N README kV ordering
wording. Seams checked: docs match `_FLUENCE_STATE`, `dwh_reader`, `TreatmentRecord`, `BrachySources`; plan G
`X06FFF, X10, X15` and plan N `SBRT` follow from the final code; no `_FFF_FLAG` or `brachy_energy` left.
Merge gotcha: the squash merge kept the stray CR in `aria-load-166/findings.md` (git saw it as binary, `i/-text`);
fixed in 551eb39 and now guarded by `tests/test_line_endings.py`.

## review-loop-pass-1

`/code-review high` on PR #191 plus the spec axis (all 31 plan criteria and 17 ACs met). BLOCKING, fixed in
2a5ee99: fluence codes compared as written followed the DWH collation (a lowercase `fff` on a case-sensitive DWH
would veto an EnergyMode FFF -> `X06` for an FFF beam); now UPPER(LTRIM(RTRIM(...))) on both codes, with a class
test over every comparison in the fluence expression. Fixed alongside: ISNULL over COALESCE (subquery once); docs
state that names like `Co0.A86` cannot be mapped; README "no ASCII letter or digit". Deferred: #193, #194.

## review-loop-pass-1-verify

PASS (opus): both fixes verified; the class test fails on the pre-fix SQL; no test weakened.
