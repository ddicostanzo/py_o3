# Findings: load-aria bone and lung site groups

Spec: `docs/specs/2026-12-08-aria-load-site-groups.md`. Plan: `docs/plans/aria-site-groups/plan.json`.

Summary: `target_site_keywords.json` gets four fixed groups (brain, spine, bone, lung; loader enforces names and
relative order). `resolve_site` source 3 maps brain -> brain, spine/bone -> bone, lung -> other, anything else ->
(unknown, None). Brain gains lobe/AVM tokens and ring/opt/avoid vetoes; spine gains S2-S4 levels and lobe/liver
vetoes; bone (new) has 15 tokens and spine's vetoes minus `post` plus lobes; lung (new) has 7 tokens and
ring/opt/avoid vetoes. task-01: code, map, tests. task-02: counting-script headline test and docs.

Decisions log:
- Tasks run sequentially in the session worktree (one task per group, no parallelism to isolate).

Append findings below under `## <task-id>`.

## task-01

Files: `src/aria_load/maps.py`, `src/aria_load/rules.py`, `src/Resources/aria_maps/target_site_keywords.json`,
`tests/aria_load/test_maps.py`, `tests/aria_load/test_rules.py`.

Decisions:
- `maps.py` gets a public `TARGET_GROUP_NAMES = ("brain", "spine", "bone", "lung")`; the loader checks the name subset
  first, then `list(groups) == [g for g in TARGET_GROUP_NAMES if g in groups]` (replaces the "brain before spine"
  check). Docstrings of `TargetSiteKeywords`, `classify` and `load_target_site_keywords` name the four groups.
- `rules.py`: module-level `_TARGET_SITE_CLASS` dict; `resolve_site` returns `("unknown", None)` for an unlisted group
  name (no fall-through). Docstring updated.
- The shipped JSON omits empty optional lists for the new groups (as `brain` already did); the loader fills them.
  `bone` exclude list = spine's list minus `post`, `liver`, `seg`, `segment` (24 tokens: the 19 originals plus 5 lobes).
- Description keeps "brain wins over spine" and continues ", spine over bone, bone over lung; no match is unknown".
- Tests: classification cases from spec section 5, loader order/name/subset tests (through `_rejected` with `rule=`),
  `resolve_site` mapping and no-fall-through tests with hand-built maps, stereotactic category tests for `PTV_RUL` and
  `R hip`. The "changed expectations" of spec section 5 are applied (`PTV_T3_lung`, `PTV_Lung`, group sets and lists,
  vocabulary, description).

Gotchas:
- `TestExplain` group-list assertions also changed (four groups in file order), including the blank-name test.
- Vocabulary tests assert the optional lists are absent for bone and lung (the file omits them).
