# aria-load-166 findings

Spec: docs/specs/2026-12-07-aria-load-166.md. Plan: docs/plans/aria-load-166/plan.json.

Summary: (1) brachy SourceIsotopeName resolves to a canonical isotope (brachy_sources.json substring map, then a
fixed element-mass parse); Energy stores the canonical name; modality follows it. (2) courses_query drops Deleted
primary diagnoses and prefers Active. (3) FFF comes from the DimAddOn PrimaryFluenceMode add-on on the delivered
records (FFF wins per energy), with EnergyMode as fallback reading tokens of 1000 or more as keV.

Order: task-01 || task-02, then task-03, then task-04.

Guardrails: synthetic SYNTHETIC_/FAKE_ values only (the PHI gate flags the word DOB next to a date: reword);
LF line endings; open files with encoding="utf-8"; UV_PROJECT_ENVIRONMENT on a local disk; no Windows user-profile
path in tracked files (tests/test_repo_hygiene.py). Append your notes under `## <task-id>` only.

## task-01

- Files: src/Resources/aria_maps/brachy_sources.json (new, `entries` object, shipped `gammamed plus hdr` -> `Ir-192`), src/aria_load/maps.py
  (`BrachySources`, `BRACHY_ISOTOPES`, `_brachy_sources`, `AriaMaps.brachy_sources`), src/aria_load/rules.py, src/aria_load/rows.py,
  tests test_maps / test_rules / test_rows. Same as the task `files`.
- rules: new `resolve_brachy_isotope(name, maps)` (map substring, longest wins, then element+mass regex over a fixed
  element -> (isotope, mass) table), `dominant_brachy_isotope(records, maps) -> DominantIsotope(name, resolved) | None`
  (counts on the canonical name, unresolved on folded text; ties to first row), `brachy_energy(records, maps)`.
  `_HDR_ISOTOPES` / `_LDR_ISOTOPES` now hold canonical names.
- rows: the brachy details row calls `dominant_brachy_isotope` once, stores its name as Energy and counts
  `brachy_sources` / `<other>` once per plan when it is unresolved (it no longer calls `brachy_energy` itself).
- maps: a duplicate key differing only in case/spacing is rejected too; error messages name the file, never a value.
- Gotcha: a foreground `uv run pytest` over the whole suite takes ~150 s, past the 120 s tool timeout; run it in the
  background or per directory. Full suite: 2939 passed, 60 skipped; ruff clean.
