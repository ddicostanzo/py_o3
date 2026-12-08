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

## task-02

Files: `tests/test_site_keyword_counts.py`, `README.md`, `docs/specs/2026-12-04-aria-load.md`,
`docs/specs/2026-12-08-aria-load-157-spine-context.md`, `docs/plans/aria-load/findings.md`. The script is unchanged.

Decisions:
- New test `test_headline_counts_each_of_the_four_groups_and_unknown` with a module-level `GROUP_NAMES` list (14
  synthetic names, one repeated and a blank line added in the file): headline brain 3, spine 2, bone 4, lung 2, unknown
  3, plus bone `hip` / `rib` and lung `rul` / `lul` rows and the bone `lul` veto row. It includes the order cases
  (`PTV_T12_rib` spine, `PTV_frontal_skull` brain, `PTV_rib_LUL` lung) and `PTV_Rib6` unknown.
- README site paragraph and parent spec 5.7 source 3 list the four groups, tokens, vetoes and order; the parent spec
  states that a name token equal to one of the group's own qualified tokens is left unstripped only within that group
  (the loader builds the keep set per group), and that trigger tokens are never stripped.
- The R36 section in `docs/plans/aria-load/findings.md` carries the spec section 1 aggregate counts only.

Gotchas:
- The test passed on its first run (task-01 had already shipped the map); counts were hand-checked beforehand.
- `rib` trigger count is 3, not 2: `PTV_T12_rib` counts for bone although spine wins the name; `PTV_rib_LUL` does not
  (vetoed).

## review-loop-pass-1

- /code-review (high): no code bugs; 5 heuristic findings. User decided: drop brain `front`/`fron`; add `liver` and `base` to bone vetoes; keep brain ring/opt/avoid and S2-S4 as decided. Description now states the own-group no-strip rule. Spec-axis review: no BLOCKING; wording/test nits deferred to one hardening issue.
