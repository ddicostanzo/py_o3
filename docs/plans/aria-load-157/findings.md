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

## task-02

Files changed: `scripts/site_keyword_counts.py`, `tests/test_site_keyword_counts.py` (as planned; no divergence).

Decisions:
- Output is `lines read: N`, `distinct names: N`, one `<group>: N` line per map group (file order) and `unknown: N`,
  then a `group kind entry triggered vetoed` header and one row per entry. Context tokens get no row.
- `triggered` and `vetoed` follow the plan criteria literally: a token-kind entry (tokens, sequences, qualified) can
  only have a triggered count, an exclude entry only a vetoed count (an entry is in triggers or in vetoes, never
  both, because the loader rejects duplicates). A trigger that a veto cancelled shows in the veto row's count.
- Triggered counts use every group's own explain() result (a name won by brain still counts its spine triggers).
- Input is split on `\r\n|\r|\n` (not `str.splitlines`, which also splits on form feed and Unicode separators);
  a final empty piece is dropped so `Name\r\n` is one line. The `.rpt` check runs on raw lines before blank
  skipping: line 2 stripped must match `[- ]*-[- ]*`.
- Errors: missing/unreadable file `Error: cannot read the names file (<OSError subclass>)`, decode error,
  bad `.rpt` header, `MapError` (`cannot load the keyword map (MapError)`), anything else
  `counting failed (<class>)`; all exit 2, none quote the path, a name or a map entry. The map loads before the
  names file is read.

Gotchas: the first full run takes about two minutes (`tests/aria_load` plus 39 script tests, most of which start a
subprocess). Run the script with the package installed (uv run); it makes no sys.path changes.

## task-03

Files changed: `docs/specs/2026-12-04-aria-load.md` (5.7 source 3), `README.md` (site-fallback rule paragraph, script
paragraph after the probe paragraph), `docs/plans/aria-load/findings.md` (target-keywords section, site-classes
bullet), `docs/plans/aria-load/validation_queries_r8.sql` (new, R36a and R36b), `CLAUDE.md` (scripts/ tree). No
divergence from the plan.

Decisions:
- R36 is two result sets (R36a source 3, R36b bone) that each repeat the R16 candidate CTE, as the other rounds do.
  The primary diagnosis is "a code that is neither blank nor `NA`" as in `courses_query` (the criterion says
  "non-blank"; the loader also treats the `NA` placeholder as no code). R36b picks the primary with the loader's
  OUTER APPLY (not Deleted, Active first, lowest id) so the code it tests is the one the loader would use.
- `DimDxSiteID` is NOT NULL in the DWH (default 0); "course DimDxSiteID NULL" is the LEFT JOIN miss, covered by
  `SiteDescENU IS NULL`.
- The review-1 note N3 in `findings.md` is a historical record of the old rule and is left as written.
- README mentions `--maps` only in prose (the load-aria option lines in `tests/test_docs_commands.py` are untouched).
