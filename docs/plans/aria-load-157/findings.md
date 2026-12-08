# #157 spine-context rule: shared findings

Spec: `docs/specs/2026-12-08-aria-load-157-spine-context.md`. Plan: `docs/plans/aria-load-157/plan.json` (three
tasks, run in order: task-01 matching and loader, task-02 counting script, task-03 docs and R36 query).

Summary: the spine group of `target_site_keywords.json` gains context-qualified level tokens, context tokens compared
with trailing digits stripped, excluding tokens and excluding sequences (`t1`+`c`, `t2`+`c`); brain gains the
`gtv`+`mets` sequence. `TargetSiteKeywords.explain()` is the single matching implementation; `classify` and the
script use it. Codebase facts from the plan review: the script can import `aria_load` without sys.path changes (as
`scripts/probe_real_exports.py` imports `dicom_ingest`); preflight only calls `load_maps`; map JSON is LF with a
trailing newline; `test_docs_commands.py:152` collects README lines starting with a backticked `--` in the load-aria
section.

Append findings per task below (append only).

## task-01

Files changed: `src/aria_load/maps.py`, `src/Resources/aria_maps/target_site_keywords.json`,
`tests/aria_load/test_maps.py`, `tests/aria_load/test_rules.py` (as planned; no divergence).

Decisions:
- `TargetSiteKeywords.explain(name)` returns `dict[group, GroupMatch]` (new frozen dataclass with `triggers` and
  `vetoes` tuples), in file order; entries are the map entries as written (str, or tuple of str for a sequence).
  Triggers are listed tokens, then token_sequences, then qualified tokens (only with a context token present);
  vetoes are exclude_tokens, then exclude_sequences. `classify` is the first group with a trigger and no veto.
- Stripping (`[0-9]+$`) is applied only to the context/exclude comparison; a name token equal to one of the group's
  qualified tokens (casefolded) is kept, and an all-digit token stays (the stripped form would be empty). Sequences
  and always-spine tokens compare exact tokens.
- `TargetSiteKeywords.__post_init__` tolerates a missing optional list (counts as empty); the loader always fills
  all six keys (`TARGET_GROUP_LISTS` order). `load_target_site_keywords(directory=None)` reads only
  `target_site_keywords.json`; `load_maps` calls it.
- Loader messages name `target_site_keywords.json` and the rule, never an entry (tests use the marker
  SYNTHETICX). The qualified tokens stay uppercase in the file (C1..S1) as before; matching casefolds.
- The map description string states the new rule (context, vetoes, trailing digits).

Gotchas: the `dict` value of `groups` is a `Mapping` of tuples, so two `TargetSiteKeywords` compare equal when
their six lists are equal (used by the loader test). Writing the file with `json.dumps(indent=2) + "\n"` and
`newline="\n"` keeps LF and the trailing newline.
