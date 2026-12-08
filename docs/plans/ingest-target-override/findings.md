# Findings: ingest-dicom --target

Spec: docs/specs/2026-12-08-ingest-target-override.md. Plan: docs/plans/ingest-target-override/plan.json.
Summary: repeatable `--target NAME` (dry-run only) fills PTV/CTV/GTV target slots from named ROIs when a plan's RTPLAN
dose references produced no target slot. SlotResult gains target_source (rx/cli/None). Writer refuses cli slots.
Baseline: 3694 passed, 64 skipped on 5dce5f2.
Env: UV_PROJECT_ENVIRONMENT=$LOCALAPPDATA/venvs/py_o3-target, UV_LINK_MODE=copy.
Decision: tasks run sequentially in the session worktree (one shared venv), not per-task worktrees.

## task-01

Files: src/dicom_ingest/models.py (SlotResult.target_source, docstring), src/dicom_ingest/slots.py (cli_targets,
`_add_cli_targets`, module and assign_slots docstrings), tests/test_dicom_slots.py (+39 tests, 67 total),
CLAUDE.md (golden rule amended first), tests/fixtures/dvh_golden/cli_dry_run.json (regen only).

Decisions:
- CLI fallback lives in a module-level helper `_add_cli_targets(...)`, called after the Rx loop only when
  `cli_targets` is non-empty; the trigger is "no slot with target_source == 'rx'". `add()` gained an optional
  `target_source` argument.
- Matching key is `name.strip().lower()` on both the ROI names and the `--target` values, so the dedup key and the
  match key are the same; "two values resolving to the same ROI" is therefore covered by the dedup alone.
- M in "matched M ROIs" counts every ROI with that key, regardless of type or contours (checked before type).
- Check order for the single match: type, then contours, then slot name (same as the Rx rules).
- The "K target slot(s) from --target" INFO is logged only when at least one slot was added; the "Rx gave target
  slots" INFO only when cli_targets is non-empty. `structure_set is None` still returns [] before either.

Golden: regenerated with `DVH_GOLDEN_REGEN=1 uv run --extra dev pytest tests/test_dvh_golden.py` (project venv,
numpy as locked, no separate interpreter flag is needed here). Only cli_dry_run.json changed: 4 slots gained
`"target_source"` (null x3 group slots, "rx" x1), last key; the preceding line gains a comma. The other 16 golden
files were not touched. Passes normally and with DVH_GOLDEN_EXACT=1.

Gotchas:
- Working-tree files are CRLF (autocrlf; .gitattributes stores LF). Python edits via text mode keep CRLF on Windows.
- A ROI can fill only one template group ("earlier group wins"), so collision tests need one distinct ROI per group.
