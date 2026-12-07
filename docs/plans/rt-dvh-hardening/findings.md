# Findings: rt_dvh v0.1.5 phantoms API and py_o3 boundary hardening

Shared notes for this run (append only). Spec: `docs/specs/2026-12-07-rt-dvh-hardening.md`. Plan: `plan.json` here.

## Summary

- rt_dvh (worktree `../rt_dvh-phantoms-public`, branch `feat/phantoms-public`): task-01 public, pinned phantoms API
  (`new_dataset` keyword-only after `path`, `save_dataset`, `__all__`); task-02 golden test hardening (#5-#7);
  task-03 README Planes correction + Limits section, v0.1.5 metadata; task-04 PR, review, merge, tag v0.1.5.
- py_o3 (`feat/rt-dvh-hardening`): task-05 pin v0.1.5 and public helpers; task-06 boundary rules; task-07 pin guard
  blob/tree + README link; task-08 #180 cleanups + informational exact-golden CI step; task-09 PR, review, merge.
- No numeric change. Golden JSON is never edited or regenerated in either repo.

## Guardrails

- Verify runs set `UV_PROJECT_ENVIRONMENT` to a local-disk venv (never on the U: share), and that path never appears
  in a committed file (py_o3 `test_repo_hygiene` rejects user-profile paths).
- LF-only. Write content with backslashes via Edit/Write, not heredocs; check for CR after scripted writes.
- Synthetic test data only.
