# Findings: load-aria #188/#189/#190

Spec: `docs/specs/2026-12-07-aria-load-188.md`. Plan: `docs/plans/aria-load-188/plan.json`.

Summary: three-state fluence (FFF / other / none) and rounded-MV FFF matching in `rules.xrt_energy` (#188);
element-first brachy isotope parse with wider separators, punctuation-only rows skipped, `brachy_energy` removed
(#189); container cases (decoy fluence veto on plan G, Deleted-filter case N), predicate test scope, docstrings,
docs, docs/** LF guard, R35 SQL saved (#190, #188).

Order: task-01 -> (task-02 || task-03) -> task-04.

Environment notes:
- Set `UV_PROJECT_ENVIRONMENT=C:/Users/dico01/.venvs/py_o3-aria188-<task>` (local disk; the U: share breaks numpy).
- Docker is not installed locally: container tests (`tests/test_aria_load_mssql.py`) skip; CI runs them with the
  `integration` label.
- LF endings; open text files with `encoding="utf-8"`. Synthetic `SYNTHETIC_` values only.

Append-only sections below: `## <task-id>`, `## review-<group>`, `## review-integration`, `## review-loop-pass-<n>`.
