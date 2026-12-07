# Findings: load-aria #193 + #194

Spec: `docs/specs/2026-12-07-aria-load-193.md`. Plan: `docs/plans/aria-load-193/plan.json`.

- task-01 (#193): on a known element with the wrong mass, consult `brachy_sources.json` (trusted, any isotope);
  parse on the name stripped of Unicode whitespace, U+200B and U+FEFF; docs and the 188/2026-12-04 specs amended.
- task-02 (#194): fold the 900 keV named test into the three-state table; `_fff_for` docstring; EOL parser tests run
  without git; container C7 `NSessionsInCourse == 3`.
- Tests write invisible characters as Python escapes only.
