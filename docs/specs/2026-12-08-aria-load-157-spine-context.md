# load-aria: context rule for spine tokens in the target-name site fallback (#157)

**Date:** 2026-12-08
**Issue:** #157 (target-name site keywords)
**Parent spec:** `docs/specs/2026-12-04-aria-load.md`, section 5.7, site source 3
**Amended by:** `docs/specs/2026-12-08-aria-load-site-groups.md` (bone and lung groups, group order, new tokens and vetoes).

## 1. Problem

Spec 5.7 places a stereotactic plan by anatomic site: brain at any fraction count, or a single fraction to bone or
spine, is SRS; any other known site is SBRT; an unknown site leaves the Dose Delivery Category NULL and is counted.
The site comes from the course diagnosis site, then the primary ICD code, then (source 3, a heuristic) the tokens of
`DimPlan.VolumeId` through `src/Resources/aria_maps/target_site_keywords.json`.

Source 3 calls a name spine when any token is a vertebral level (`C1`–`C7`, `T1`–`T12`, `L1`–`L5`, `S1`) or `spine`.
Real names misfire: organ laterality and numbering suffixes (`_L1`, `_L2` on breast, bowel, bronchus, brachial plexus),
MRI sequence labels (`T1+C`, `T2`), helper contours (rings, avoidance and optimization structures). Genuine vertebral
targets (`PTV T12`, `GTV_T5`, numbered `PTV1_T12`) are common, so the level tokens stay but need context.

Evidence (aggregate only; the export stays out of the repository). A local StructureId export of 212,992 distinct
names (all structures, not only plan targets, so an upper bound): the current rule calls 8,515 names spine; a first
version of the rule below called about 5,160 spine (a prototype check; the shipped map, counted with
`scripts/site_keyword_counts.py`, gives 5,512 spine and 1,348 brain). Commonest co-tokens of the new matches: `ptv`
2,438, `ctv` 1,168, `gtv` 856, `spine` 599, `eval` 574, `sacrum` 448, `vb` 189. Old matches the exclusions veto include `ring` 197,
`avoid` 172, `flair` 46, `mri` 36, `post` 35, `breast` 22, `lung` 15. Old matches dropped for lack of a context token
include organs at risk (`cord`, `root`, `nrv`, `spinalcord`, `prv`) and `x`/`z`-prefixed structures, which at this
clinic are optimization or trainee structures, not clinical targets. 50 names hold `c` and `spine` (C-spine targets,
all with a target token) and 43 hold `rib` with a level or `spine` (rib targets, site class bone either way); the
decisions below keep both.

## 2. Decisions (agreed with the user)

1. **Always-spine tokens:** `spine`, `vb`, `vert`, `vertebra`, `vertebral`, `sacrum` (whole tokens, exact). `body` is
   not one: it is the External contour.
2. **Vertebral-level tokens** (`C1`–`C7`, `T1`–`T12`, `L1`–`L5`, `S1`, exact) count only when the name also holds a
   **context token** anywhere: `ptv`, `gtv`, `ctv`, `itv`, `sbrt`, `pptv`, `pgtv`. (`p`-prefixed targets are clinical;
   `x`/`z`-prefixed ones are not and get no context.) An always-spine token next to a level already matches by rule 1.
3. **Excluding tokens** veto the whole spine group (rule 1 and rule 2) when present anywhere in the name: organ words
   `breast`, `bowel`, `bronch`, `bronchus`, `brachial`, `plexus`, `lung`, `lungs`, `kidney`, `kidneys`; MRI and helper
   words `post`, `gad`, `flair`, `mr`, `mri`, `tri`, `triangle`, `ring`, `opt`, `avoid`. `rib` is not excluded (a rib
   target is bone, the class a spine match resolves to).
4. **Excluding sequences** veto the spine group when the adjacent tokens appear: `t1`,`c` and `t2`,`c` (`T1+C`,
   `T2 C`). A lone `c` does not veto, so `PTV_C-Spine` stays spine.
5. **Trailing digits:** context and excluding tokens are compared with the name token's trailing ASCII digits
   (`[0-9]+$`) removed (`PTV1` is `ptv`, `Ring2` is `ring`). A name token equal to one of that group's
   `qualified_tokens` is never stripped (`C2` stays `c2`); an all-digit token stays as it is. Always-spine tokens,
   qualified tokens, brain tokens and every sequence (match and exclude) compare exact tokens, as today.
6. **No glued forms:** `PTVT12` stays unknown.
7. **Brain:** add the token sequence `gtv`,`mets` (`GTV_mets`, `GTV mets`). No numbered `gtvmetN`, no bare `PTV#`/`GTV#`
   rule, no `ptvmet`. Reason: brain-met courses carry ICD C79.3, which `icd_site.json` already maps to brain at
   source 2, so the fallback is not needed for this clinic's `GTV#`/`PTV#` naming.
8. Brain still wins over spine (groups in file order); a spine match still resolves to site class `bone`; a vetoed or
   unmatched name is unknown.

## 3. Map format and matching

`target_site_keywords.json` holds `groups` in file order; the group names allowed are `brain` and `spine` (the only
ones `resolve_site` understands). Each group has the required lists `tokens` and `token_sequences` (either may be
empty) and four optional lists, default empty: `qualified_tokens`, `context_tokens`, `exclude_tokens` (single tokens)
and `exclude_sequences` (lists of two or more tokens).

Matching one group against a name's tokens (`re.split(r"[\W_]+", name.casefold())`, empty tokens dropped):

- **triggers:** each `tokens` entry present; each `token_sequences` run present; and, when at least one
  `context_tokens` entry is present (after stripping), each `qualified_tokens` entry present;
- **vetoes:** each `exclude_tokens` entry present (after stripping) and each `exclude_sequences` run present.

The group matches when it has at least one trigger and no veto. `classify` returns the first matching group, else
None. A public `TargetSiteKeywords.explain(name)` returns the per-group triggers and vetoes, in file order, and
`classify` is built on it, so the counting script and the loader share one implementation.

Loader validation (`MapError` naming the file, as for the other maps):
- `groups` is a non-empty object whose keys are a subset of `brain`, `spine`, with `brain` first when both are
  present (decision 8; #217); no other key in a group than the six
  lists above; each list holds the stated shape (sequences: lists of at least two entries);
- every entry, single or inside a sequence, is a non-empty string that casefolds to letters and digits only
  (`re.fullmatch(r"[^\W_]+", entry.casefold())`), so it survives the tokenizer as one token;
- `context_tokens` and `exclude_tokens` entries do not end in an ASCII digit (they are compared stripped);
- `qualified_tokens` and `context_tokens` are both empty or both non-empty;
- a group has at least one of `tokens`, `token_sequences`, `qualified_tokens`;
- within a group, no casefolded entry appears twice across `tokens`, `qualified_tokens`, `context_tokens` and
  `exclude_tokens`, and no casefolded run appears twice across `token_sequences` and `exclude_sequences` (#214).

Constructed directly, `TargetSiteKeywords` raises `ValueError` for a group key that is not one of the six lists and
treats a missing list as empty; the other rules are checked only by the loader.

## 4. Validation aids

- **Script** `scripts/site_keyword_counts.py <names file> [--maps DIR]`:
  - Input: one name per line. UTF-8 (with or without BOM) or UTF-16 with BOM. A file ending in `.rpt` (SQL Server
    results-to-file) must have a non-blank header line then a dash rule (`-` and spaces only), both skipped; in it,
    lines `(N rows affected)` / `(N row affected)` / `(N row(s) affected)`, lines starting `Completion time:` and
    lines that are exactly `NULL` are dropped (#215). Other files are read as they are. Every line is stripped;
    blank lines are skipped.
  - Output (aggregate only): lines read, distinct names, then over distinct names: names per group and unknown;
    per map token, how many names it triggered a match in and how many names it vetoed (a token counts once per
    name; "vetoed" means the group had a trigger but a veto). Rows run group by group in file order; in a group,
    in kind order (`tokens`, `token_sequences`, `qualified_tokens`, `exclude_tokens`, `exclude_sequences`), then
    file order; counts are kept per kind, so a run listed as a trigger and an exclude is counted apart. Every token printed comes from the map; no input name
    is printed.
  - `--maps DIR` loads only `target_site_keywords.json` from DIR, through a public
    `load_target_site_keywords(directory)` in `aria_load/maps.py` (also used by `load_maps`), for before/after runs.
  - Errors (missing file, decode error, bad `.rpt` header, map error) print fixed text naming the error class only,
    never input bytes, and exit 2.
- **DWH query** `docs/plans/aria-load/validation_queries_r8.sql`, R36: the VolumeId tokens of stereotactic candidates
  (the R16 candidate definition) whose site falls through to source 3 (no Dx site or Dx site `NA` / `Other Sites`,
  and no primary ICD code), plus a second block for those whose site is bone. VolumeId is split by `TRANSLATE`-ing
  `_-+.,/()[]#:` to spaces and `STRING_SPLIT` on space (database compatibility level 130 or later; an approximation of
  the Python tokenizer). Output: token, count of plans, count of distinct patients, with
  `HAVING COUNT(DISTINCT DimPatientID) >= 10`, so a token unique to a few patients (a name fragment) never appears.
  No VolumeId or patient key is output. Run by the user.

## 5. Out of scope / deferred

- Agreement between the keyword result and known diagnosis sites (needs per-plan output; a later round).
- Structure-set target names from ingest-dicom as a site source.
- Glued forms (`PTVT12`), `x`/`z` prefixes, numbered brain-met names.

## 6. Acceptance

- `classify` gives:
  - spine: `PTV T12`, `PTV1_T12`, `GTV_T5`, `GTV_C2`, `PTV_C7`, `pPTV_L3`, `ctv_s1`, `PTV_T12_2`, `l5-ptv`,
    `Spine`, `VB_T7`, `sacrum`, `PTV_C-Spine`, `C_Spine`, `PTV_Rib_T7`;
  - None: `Breast_L1`, `PTV_Breast_L1`, `T1+C`, `PTV_T1+C`, `T2`, `C1`, `S1`, `L1`, `Ring_PTV_T12`, `Ring2_T5`,
    `zPTV_T12`, `xPTV_L1`, `PTVT12`, `Spine_avoid`, `Sacrum_Ring`, `PTV_C2_opt`, `PTV1`, `GTV2`, `GTVmet1`, `C8`,
    `PTV`, `""`, None;
  - brain: `GTV_mets`, `GTV mets`, `GTV_met`, `GTVmets`, `Cav`, `Brain`, `GTV_brain_C1`.
  The existing `test_target_keywords` cases `C1` and `S1` change from spine to None.
- `resolve_site`: a source-3 spine name gives site class `bone` with source `target`; a vetoed name gives `unknown`.
- The loader rejects each malformed case in section 3 and loads the shipped file.
- The script, on a synthetic name list (`SYNTHETIC_`/`FAKE_` names, `.rpt` and plain, UTF-8 and UTF-16), prints no
  input name and no non-map token; its group counts equal `classify` over the distinct names; error paths print
  fixed text and exit 2.
- Spec 5.7 source 3, README (site fallback paragraph and the script), and `docs/plans/aria-load/findings.md` describe
  the new rule; `uv run --extra dev pytest` and `uv run --extra dev ruff check .` pass.
