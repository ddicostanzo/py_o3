# load-aria: bone and lung groups in the target-name site fallback (R36 review)

**Date:** 2026-12-08
**Parent spec:** `docs/specs/2026-12-04-aria-load.md`, section 5.7, site source 3
**Amends:** `docs/specs/2026-12-08-aria-load-157-spine-context.md` (decisions 1, 3, 7 and 8, section 3 loader
validation). Everything there not changed below still holds.

## 1. Problem and evidence

Spec 5.7 sets a stereotactic plan's Dose Delivery Category from its site: brain is SRS at any fraction count, bone is
SRS at one fraction, any other known site is SBRT, and an unknown site leaves the category NULL (counted as
`stereotactic_unknown_site`). Source 3, the plan `VolumeId` tokens, knows only brain and spine (spine resolves to bone).

R36 (`docs/plans/aria-load/validation_queries_r8.sql`, run on the DWH 2026-12-08; aggregate counts of distinct
patients per token, tokens held by fewer than 10 patients suppressed; counts overlap and are not additive):

- R36a (stereotactic candidates whose site reaches source 3): brain lobe and lesion words the map lacks: `frontal` 48,
  `front` 42, `fron` 41, `parietal` 36, `avm` 34, `occipital` 21, `temporal` 20, `cereb` 18, `cere` 12, `cerebell` 11,
  `cerebellum` 11. Non-spine bone: `hip` 39, `rib` 11, `pelvis` 10. Lung: `lul` 18, `rll` 17, `rul` 17, `lung` 17.
- R36b (candidates whose site is bone, a view of how bone targets are named): sacral levels `s2` 38, `s3` 27, `s4` 11;
  `femur` 104, `hip` 102, `rib` 89, `ribs` 22, `pelvis` 81, `pelv` 10, `iliac` 71, `ilium` 18, `ischium` 13,
  `shoulder` 49, `humerus` 48, `sternum` 35, `scapula` 32, `skull` 13, `calvarium` 10.
- Left out as ambiguous: `temp` (temporary), `par`, `bed` (resection bed, brain or spine), `srt` (312 bone patients in
  R36b), `bos` (base of skull: bone or a skull-base tumour).

## 2. Decisions (agreed with the user)

1. **Fixed group names** `brain`, `spine`, `bone`, `lung`. The loader accepts any non-empty subset, in that relative
   order. `resolve_site` maps a source-3 match: `brain` -> `brain`, `spine` and `bone` -> `bone`, `lung` -> `other`,
   always with source `target`. No `site_class` field in the file.
2. **Order wins:** `classify` still returns the first group (file order) with a trigger and no veto, so brain > spine >
   bone > lung.
3. **Brain** adds the tokens `frontal`, `parietal`, `occipital`, `temporal`, `cereb`, `cere`, `cerebell`,
   `cerebellum`, `avm` (`front` and `fron` were dropped after the PR #220 code review: they are also direction words,
   and `PTV_rib_front` would be brain, SRS at any fraction count), and gets its first vetoes: exclude tokens `ring`, `opt`, `avoid` (helper contours
   such as `frontal_ring`, `PTV_frontal_avoid`). This also makes `Brain_ring` or `cav_opt` unknown where they were
   brain. A skull bone named with a lobe word (`PTV_temporal_bone`) stays brain: accepted as rare.
4. **Spine** adds the qualified tokens `S2`, `S3`, `S4` (they need a context token, as the other levels) and the
   exclude tokens `lul`, `lll`, `rul`, `rml`, `rll` (lobes veto spine, as `lung` and `lungs` already do) and `liver`,
   `seg`, `segment` (liver segments are named S2-S8: `GTV_liver_S4` is not spine).
5. **Bone** (new): tokens `hip`, `femur`, `rib`, `ribs`, `pelvis`, `pelv`, `iliac`, `ilium`, `ischium`, `humerus`,
   `shoulder`, `scapula`, `sternum`, `skull`, `calvarium`; no qualified or context tokens (the `VolumeId` is the plan's
   target, and R36a holds bare names such as `R hip`). Exclude tokens: spine's original organ and helper words except
   `post` (on a bone target `post` is usually posterior): `breast`, `bowel`, `bronch`, `bronchus`, `brachial`,
   `plexus`, `lung`, `lungs`, `kidney`, `kidneys`, `gad`, `flair`, `mr`, `mri`, `tri`, `triangle`, `ring`, `opt`,
   `avoid`, plus the lobes `lul`, `lll`, `rul`, `rml`, `rll`, and (after the PR #220 code review) `liver`
   (`PTV_Liver_rib` is not bone) and `base` (`PTV_skull_base` is not bone, as `bos` was left out). Exclude sequences
   `t1`+`c` and `t2`+`c`, as spine. So a rib target named with a lung word goes to lung, not bone.
6. **Lung** (new): tokens `lung`, `lungs`, `lul`, `lll`, `rul`, `rml`, `rll`; exclude tokens `ring`, `opt`, `avoid`.
   No organ or MRI vetoes.
7. **Unchanged:** the tokenizer; trigger tokens (`tokens`, `qualified_tokens`, sequences) match exact name tokens, so
   `PTV_Rib6`, `RUL1`, `Lung2` stay unknown (known limit, section 6); trailing-digit stripping for context and exclude
   tokens; the entry and duplicate rules within a group; `explain` / `classify` semantics; `TargetSiteKeywords` direct
   construction (checks list keys only, not group names or order); the counting script's format and privacy rules.

## 3. Behaviour changes

- `load_target_site_keywords`: first, group names must be a subset of `brain`, `spine`, `bone`, `lung` (message: "a
  group name is not brain, spine, bone or lung"); then the groups present must appear in that relative order (message:
  "groups must appear in the order brain, spine, bone, lung (the first matching group wins)"). The unknown-name check
  runs first, so a map with both faults reports the name. Messages name the file and the rule, never an entry. The
  existing "brain before spine" check is replaced by the general order rule.
- `resolve_site` source 3: the mapping in decision 1. A group name other than the four (possible only from a directly
  constructed `TargetSiteKeywords`) gives `SiteResult("unknown", None)`, with no fall-through to later groups (a
  hand-built `{"liver", "brain"}` map and a name triggering both give unknown), so the
  `site_unknown` count stays consistent.
- `dose_delivery_category` is unchanged: a lung match is a known `other` site, so a stereotactic lung plan is SBRT
  (previously NULL / site_unknown, deliberately); a bone match at 1 fraction is SRS.
- `scripts/site_keyword_counts.py`: no code change; its headline is built from the map's groups, so `bone` and `lung`
  lines appear.

## 4. Documentation

- `target_site_keywords.json` `description`: names the four groups and the order ("brain wins over spine, spine over
  bone, bone over lung"), and keeps the context-rule sentence that `test_description_states_the_context_rule` pins
  (that test is updated with it).
- Parent spec 5.7 source 3 (also states precisely that qualified tokens are left unstripped only within their own
  group), README site-fallback paragraph (README.md ~line 200-206) and the script paragraph's group list (README.md
  ~line 499, "brain, spine, unknown"), `docs/plans/aria-load/findings.md` (R36 outcome), the 157 spec header (a
  pointer to this amendment).
- `TargetSiteKeywords` / `classify` / `load_target_site_keywords` / `resolve_site` docstrings name the four groups and
  the order.

## 5. Tests (synthetic names only)

New:
- Shipped map: groups `brain`, `spine`, `bone`, `lung` in that order.
- Classification of the shipped map: `PTV_Frontal` brain, `AVM` brain, `cerebellum_GTV` brain; `frontal_ring` unknown,
  `PTV_frontal_avoid` unknown; `PTV_S3` spine, `S3` alone unknown, `GTV_liver_S4` unknown; `R hip` bone, `PTV_rib_6`
  bone, `PTV_Femur_L` bone, `PTV_rib_post` bone; `PTV_RUL` lung, `LLL_GTV` lung, `Lungs` lung; `PTV_RLL_T10` lung
  (lobe vetoes spine); `PTV_rib_LUL` lung (lobe vetoes bone); `PTV_T12_rib` spine (order); `PTV_frontal_skull` brain
  (order); `Lung_ring` unknown; `hip_avoid` unknown; `PTV_rib_breast` unknown (breast vetoes bone, nothing else
  matches); after the PR #220 code review: `PTV_rib_front` bone, `PTV_Liver_rib` unknown, `PTV_skull_base` unknown,
  `PTV_skull` bone.
- Loader: an unknown group name, and each out-of-order pair, are `MapError`s with the section 3 messages; a map with
  an unknown name and a wrong order reports the name; a subset in order (`["bone"]`, `["spine", "lung"]`) loads.
- `resolve_site`: source-3 `bone` -> `bone`, `lung` -> `other`, `spine` -> `bone`, `brain` -> `brain`, all with
  source `target`; an unlisted group name from a hand-built map -> `("unknown", None)`.
- `dose_delivery_category`: a stereotactic plan with no Dx site or ICD code and `VolumeId` `PTV_RUL` is SBRT; `R hip` at
  1 fraction is SRS and at 3 fractions SBRT.
- Counting script: headline includes `bone` and `lung` counts on the shipped map (names that hit each).

Changed expectations (deliberate, from decisions 1, 3-6):
- `tests/aria_load/test_maps.py` ~383: `PTV_T3_lung` becomes `lung` (was None).
- `tests/aria_load/test_rules.py` ~684: `("NA", None, "PTV_Lung")` becomes `("other", "target")` (was unknown).
- `test_maps.py` ~146: the shipped group-name set becomes `{"brain", "spine", "bone", "lung"}`.
- `test_maps.py` ~400, ~431: group lists become `["brain", "spine", "bone", "lung"]`.
- `test_maps.py` ~657: the order-rule message.
- `test_maps.py` ~496-508 `test_vocabulary`: spine's qualified and exclude lists, brain's exclude list, plus the new
  groups' vocabularies.
- `test_maps.py` ~520: the description test.

## 6. Out of scope / deferred

- Trailing digits on trigger tokens (`PTV_Rib6`, `RUL1`, `Lung2` stay unknown); changing it alters matching for every
  group and needs its own evidence.
- Per-name before/after counts on a real `VolumeId` export (the user's to run with `scripts/site_keyword_counts.py
  --maps DIR`).
- More site groups (liver, prostate, head and neck, ...).
- A new DWH round re-running R36 after the change.
