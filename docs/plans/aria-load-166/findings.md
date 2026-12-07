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
## task-02

- `courses_query` now LEFT JOINs `DimLookup ds` on `FactCourseDiagnosis.DimLookupID_DiagnosisObjectStatus`, skips a
  primary whose trimmed `LookupDescriptionENU` is the deleted status, and orders Active first, then
  `FactCourseDiagnosisID`. `queries.DELETED_STATUS` / `ACTIVE_STATUS` are module constants; the billing query uses
  `DELETED_STATUS` (its SQL text is unchanged). Alias `ds` is in the alias docstring and `test_dwh_reader.ALIASES`.
- `DWH_COLUMNS` gained only `FactCourseDiagnosis.DimLookupID_DiagnosisObjectStatus` (`VDT_SERIALNUMBER`, so no new
  VDT type; `VDT_TABLENAME` belongs to the DimAddOn task). `dwh_schema.sql` was regenerated with the tool.
- Seed: DimLookup 7 Deleted / 8 Active; five more courses (11-15) with plans H-L, all on existing patient E (id 5), so
  no new patient, no new billing rows and `EXPECTED_MRNS` / cohort size stay at 7. Each plan is a treated 3-fraction
  plan dated 2024-05-06..08, the days of E's 77373 charge, with DimDxSiteID 0 ('NA' -> unknown) and VolumeId
  `SYNTHETIC_PTV` (no brain/spine token). Container pins changed: LOADED courses 12, plans 12, XRT details 11, target
  doses 11; plan-name and UID sets A-L; XRT set A-L minus C. Patient / snapshot counts unchanged.
- Expected DoseDeliveryCategoryId, checked against `rules.dose_delivery_category` with the shipped maps in a scratch
  simulation: C71.9 -> SRS, C34.9 -> SBRT, no code -> None (path `site_unknown`, counted in
  `stereotactic_unknown_site`, not an error). Before the fix H, I and L would have loaded SBRT, SBRT and SRS.
- Container edits are UNVERIFIED locally: `docker` is not available on this machine, so
  `scripts/mssql_integration.sh` was not run (the integration job in CI covers it).

## review-1

PASS (Opus, group 1: task-01, task-02). No BLOCKING.
- W1 `test_delivered_record_predicate` (tests/aria_load/test_dwh_reader.py:208) now skips courses_query entirely;
  exempt only the one Active status use. Deferred.
- N1 a punctuation-only SourceIsotopeName now counts as an unresolved isotope and can win (rules.py:370). Deferred.
- N2 `Ir192` / `Iodine125` resolve (spec allows no separator). Note only.

## task-03

- Files: the task `files` list exactly; no extras. `queries.py` gains `FLUENCE_ADDON_TYPE` / `FLUENCE_ADDON_FFF` /
  `FLUENCE_ADDON_SLOTS` and `_FFF_FLAG` (the CASE WHEN EXISTS, last column of `treatment_records_query`, row[9]).
  `DWH_COLUMNS` gained `DimAddOn` and `FactTreatmentHistory.DimActualAddOnID1-10`; alias `ao` is in the alias docstring
  and `ALIASES`. `TreatmentRecord.is_fff` (default False); the reader does `bool(row[9])`, so NULL reads as False.
- `rules.xrt_energy`: `flagged` collects the unrounded keV of X treatment records (TREATMENT / CONTINUATION, delivered)
  of 1000 keV or more with `is_fff`; an energy is FFF when it is in `flagged` or the EnergyMode fallback names it.
  `_token_mev` reads an EnergyMode number of 1000 or more as keV, below as MV. Per-energy, unrounded: 6000 flagged does not
  flag 6400 (both round to X06, listed as `X06, X06FFF`).
- `VDT_TABLENAME` is `nvarchar(64)`: `schema_columns.csv` gives no length for it (and none for the other semantic VDT
  types, which the generator maps to 16). 16 would truncate `PrimaryFluenceMode` (18 chars), so 64 was chosen. The
  fixture DDL is only a stand-in for the real DWH, so the length is a fixture choice, not a claim about Aria.
- Seed: `DimAddOn` rows (1 PrimaryFluenceMode/FFF, 2 a decoy type with id FFF, 3 PrimaryFluenceMode with a decoy id);
  plan G (existing, DimPlanID 8) record 21 gets `DimActualAddOnID3 = 1` (6000 keV, flagged, third slot), record 22 becomes
  10000 keV with `DimActualAddOnID3 = 2` (an add-on of another type, so unflagged). No new patient, plan or record, so
  cohort size, LOADED, MRNS, plan-name, UID and XRT sets are unchanged. Only new pin: `xrt["SYNTHETIC_PLAN_G"][1] ==
  "X06FFF, X10"` in `test_modality_energy_and_details`. Plan G's other loaded values do not read NominalEnergy
  (fractions, sessions, dose come from plan / record counts and times), so no other pin moves. Seed VOCABULARY admits
  `PrimaryFluenceMode` and `FFF`.
- Tests: test_rules (add-on flag table, EnergyMode fallback with keV tokens, per-energy flag, default False),
  test_dwh_reader (query text, `is_fff` mapping, DWH_COLUMNS), existing `record_row` helper gained a flag column.
- Container edits are UNVERIFIED locally: `docker` is not available on this machine, so `scripts/mssql_integration.sh`
  was not run (the integration job in CI covers it). `tests/test_gen_dwh_fixture_ddl.py` (checks the committed DDL
  against a fresh build) and `tests/aria_load/test_queries_columns.py` (seed vs DDL) pass locally.
- Gotcha: Python `Path.write_text` on Windows writes CRLF; write bytes or `sed -i 's/\r$//'` (tests/test_line_endings).

## review-2

PASS (Opus, group 2: task-03). No BLOCKING, no WARNING.
- N3 `1000X` in EnergyMode now reads as 1 MV (was 1000 MV, never matched). Optional extra fallback test.
- N4 FFF is matched on the unrounded keV, per spec: 6000 keV flagged + 6400 keV unflagged gives `X06, X06FFF`.
  Real nominal energies are discrete, so the pair is unrealistic; reported to the user.
- N8 `AddOnId` compared as exact `FFF` under the DWH collation; R35 re-check before the first real load covers it.

## task-04

- Seed: brachy plan M (DimPlanID 17, PlanSetupId SYNTHETIC_PLAN_M) in a new course 16 of existing patient C (id 3),
  `TreatmentType` Brachy, `TreatmentTechnique` PERMANENT, one delivered record (id 40, machine 3, 2024-07-16) and one
  `FactBrachyTreatment` row `Pd-103 Model 200`. A new course rather than a second plan in C's course 3, so C3's
  session count and first-record date (course row values) do not move. No new patient: `EXPECTED_MRNS`, `MRNS`,
  `cohort_size` (7) and the patient / snapshot counts are unchanged. Plan M has no VolumeId, so no target dose row.
- Container pins moved: LOADED courses 12 -> 13, plans 12 -> 13, brachy details 1 -> 2 (XRT details 11 and target
  doses 11 unchanged); `PLAN_LETTERS` gains M (plan-name and UID sets); the XRT set excludes C and M.
- Assertions: the brachy check now selects by plan name (`{name: (technique, energy)}`, set == {C, M}); M is
  `("INSTIT", "Pd-103")`, ModalityId `LDR-PERM`, DoseDeliveryCategoryId NULL; a new `test_brachy_isotopes_and_techniques_are_all_mapped`
  reads `report["unmapped"]` of both runs and requires no `brachy_sources` / `brachy_technique` entries (the report
  already carries the unmapped list; it is not empty cohort-wide, so the check filters on those two map names).
  Values checked against `rules` / the shipped maps in a scratch run: `Pd-103 Model 200` -> `Pd-103`, PERMANENT ->
  INSTIT (map name `brachy_technique`).
- VOCABULARY admits `Pd-103 Model 200` and `PERMANENT`.
- Docs: spec 2026-12-04 section 5.6 (Energy formatting: add-on source, EnergyMode fallback with keV tokens, brachy
  isotope resolution, Energy, modality) and section 5.7 source 2 (Deleted ignored, Active first, fall through), plus an
  "Amended by" header line; README load-aria notes gained FFF source, brachy Energy / modality and the primary
  diagnosis rule (the Energy sentence no longer says FFF comes from `EnergyMode` alone).
- Container edits are UNVERIFIED locally: `docker` is not available, so `scripts/mssql_integration.sh` was not run
  (the integration job on the PR, label `integration`, covers it).

## review-3 and review-integration

PASS (Opus, group 3 task-04 plus cross-task seams over b3c13fa..8c47f9f). No BLOCKING.
- W1 (review-1, still open) test_delivered_record_predicate exempts the whole courses_query. Deferred.
- N brachy_sources.json description names DimBrachyPlan; the code reads FactBrachyTreatment.SourceIsotopeName.
- N rules.brachy_energy is now called only from tests (rows uses dominant_brachy_isotope).
- N README says an unresolved spelling is "stored as written"; the code trims it.
- N1 (review-1, still open) punctuation-only spellings collapse to one unresolved key.
- Container edits of task-02/03/04 unverified locally (no Docker); the integration CI job verifies them.
