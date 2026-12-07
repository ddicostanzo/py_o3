# Findings: rt-dvh-boundary-pin

Spec: `docs/specs/2026-12-07-rt-dvh-boundary-pin.md` (REVIEWED). Plan: `docs/plans/rt-dvh-boundary-pin/plan.json`.

Summary: close py_o3 #186 (boundary test: `__import__` spellings incl. importlib/builtins/`__builtins__`, literal
fromlist and level, literal relative `import_module`, dunder allowlist, allow `from rt_dvh.testing import phantoms`)
and #187 (pin-docs: shared TAG pattern with suffix capture, owner anchor and leading boundary, four-form message), then
bump the rt_dvh pin to v0.1.6.

Groups: [task-01, task-02] in parallel, then task-03.

Environment for every task (shared venv `py_o3_venv` is in use by another session; do NOT use it):

```bash
export UV_PROJECT_ENVIRONMENT="$LOCALAPPDATA/py_o3_boundary_pin_venv" UV_LINK_MODE=copy
uv run --frozen --no-sync --extra dev pytest -q <files>
uv run --frozen --no-sync --extra dev ruff check <files>
```

Never `uv sync`/`uv lock` in task-01/02. Never write a venv or user-profile path into a committed file. LF only.

Append task notes below under `## <task-id>` (append only).

## task-01

- Only tests/test_rt_dvh_boundary.py changed (240 -> 313 tests; full suite 3101 passed, 62 skipped).
- New: ALLOWED_DUNDERS, TESTING, `_Bound` NamedTuple from `_bound_names`, `_dynamic_kind`, `_dynamic_import_problems`,
  literal-arg / fromlist / relative import_module helpers.
- Gotcha: ruff SIM300 flags `ALLOWED_DUNDERS == {...}`; write the literal on the left.
- `import_module` with `*args`/`**kw` ignores the package argument (strict `_call_arg`): a Limit.

## task-02

- Only tests/test_rt_dvh_pin_docs.py changed (12 -> 29 tests; full suite 3045 passed, 62 skipped).
- One shared TAG constant; lookahead inside the captured group; PIN_RE unchanged; four-form message.
- Docstring now says "at least one reference in each file" (matches the existing per-file code).
- `ruff format --check` flags the file, but HEAD did too: formatting is not enforced in this repo.

## review-group-1

PASS (no BLOCKING). 342 tests in the two files pass.
- WARNING W1: tests/test_rt_dvh_boundary.py docstring (~lines 56, 61) says `*args`/`**kwargs` make fromlist and level
  non-literal, but the `import_module` package is hidden too (`importlib.import_module('.compute', 'rt_dvh', *a)` -> []).
- NOTE N1: `type(level.value) is int` skips bool; `__import__('rt_dvh', level=True)` passes (spec says literal integer).
- NOTE N2: `x = rt_dvh.testing` accepted (alias is a documented Limit; matches decision 5).
- NOTE N3: blob/tree patterns have no boundary before `github.com` (`notgithub.com/ddicostanzo/...` counts; strict).

## task-03

- pyproject, README (x2), CLAUDE.md marker + test descriptions; uv.lock rev 2, exactly 3 rt-dvh lines (50077ee).
- Full suite 3118 passed / 62 skipped; golden 17 passed plain and EXACT; packaging 10 passed; ruff clean.
- Added an unplanned CLAUDE.md bullet on rt_dvh's input limits (see W-a).

## review-group-2

PASS (no BLOCKING).
- WARNING W-a: CLAUDE.md ~259-260, the unplanned Limits bullet duplicates README.md:445-446's four-item list.
- NOTE N-a: CLAUDE.md ~254 "allows only the dunders in ALLOWED_DUNDERS" can read as "only dunders allowed".

## review-integration

PASS. No stale doc lines ("dunders pass", old blob links, v0.1.5 only in fixtures/examples). Docs and docstrings agree.
- W1 (group 1) now also echoed in CLAUDE.md ~146/256-257: `import_module` package under `*args`/`**kwargs` is
  unchecked but not listed as a limit.
- N3 unchanged (strict side). N-b: plan.json names `$LOCALAPPDATA/...` as a placeholder, not a path (AC22 holds).
