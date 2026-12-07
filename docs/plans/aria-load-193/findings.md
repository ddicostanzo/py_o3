# Findings: load-aria #193 + #194

Spec: `docs/specs/2026-12-07-aria-load-193.md`. Plan: `docs/plans/aria-load-193/plan.json`.

- task-01 (#193): on a known element with the wrong mass, consult `brachy_sources.json` (trusted, any isotope);
  parse on the name stripped of Unicode whitespace, U+200B and U+FEFF; docs and the 188/2026-12-04 specs amended.
- task-02 (#194): fold the 900 keV named test into the three-state table; `_fff_for` docstring; EOL parser tests run
  without git; container C7 `NSessionsInCourse == 3`.
- Tests write invisible characters as Python escapes only.

## task-01

- Files: `src/aria_load/rules.py` (`_strip_name`, `_SURROUNDING_BLANKS`, `_ELEMENT_MASS_TOKEN` without the `\s*`
  prefix, wrong mass falls through to the map), `tests/aria_load/test_rules.py`, `brachy_sources.json` description,
  README brachy paragraph, `2026-12-04-aria-load.md` (Amended by + isotope list), `2026-12-07-aria-load-188.md` notes.
- The map lookup gets the stripped name too: `maps._norm` uses `str.strip()`, which leaves U+200B / U+FEFF.
- Gotcha: the Edit and Write tools turn `\uXXXX` escapes typed in their content into the literal characters. After
  writing a test with escapes, grep the diff for the UTF-8 bytes and rewrite them as escapes from a script (byte
  replace, the backslash built with `chr(92)`).
- Gotcha: the permission classifier blocked a subagent's Edit adding these escape tests; the user approved writing
  them from the main session.

## task-02

- Files: `tests/aria_load/test_rules.py` (900 keV case is now a row of the three-state table, AC2 comment; named
  test removed), `src/aria_load/rules.py` (`_fff_for` docstring only), `tests/test_line_endings.py` (`needs_git`
  marker on the three repository tests, no module `pytestmark`, new test in `TestEolLineParser` proving no skipif
  reaches the parser tests; RED first), `tests/test_aria_load_mssql.py` (`SYNTHETIC_C7` `NSessionsInCourse == 3`).
- Decision: the marker is a named module constant `needs_git` applied per test function, not a class, because the
  repository tests are module-level functions.
- Gotcha: the container assertion cannot run locally (skipped); verified by reading.
