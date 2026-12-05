# Handoff: load-aria (feat/dwh-etl-plan, PR #164)

**Goal:** merge PR #164 (`py-o3 load-aria`, spec `docs/specs/2026-12-04-aria-load.md`, plan `docs/plans/aria-load/plan.json`).

**State:**
- Tasks 01-10 are complete.
- Wave reviews 1-6, the integration review, `/code-review high` and the spec-axis review are done (findings.md: `review-*` and `review-loop-pass-1`).
- One BLOCKING finding (CR1, a sidecar-resolved row moved to another parent) was fixed in f67b4e6. An opus verification pass returned PASS on all items.
- Deferred findings are filed as hardening issues #165-#169.
- On f67b4e6, these passed locally: `tests/aria_load`, the docs and fixture tests, ruff, and `tests/test_aria_load_mssql.py` against LocalDB (14/14).
- The full suite on f67b4e6 was stopped by Claude Code (low system memory), so it did not finish. f67b4e6 is not pushed. CI on the previous head ed4435d was fully green, including `integration` (Linux SQL Server 2022 container).

**Why halted:** the full-suite gate (dev Step 2.6/3.5) has not passed on the head SHA.

**Next:**
1. Run `uv run --extra dev pytest` and `ruff check .` in this worktree.
2. If they pass, run `CLAUDE_SKIP_TESTS=1 git push`.
3. Wait for CI on #164, including `integration`.
4. Run `/dev merge`.
