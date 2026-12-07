# Findings: rt-dvh-guard-hardening

Spec: `docs/specs/2026-12-07-rt-dvh-guard-hardening.md` (REVIEWED). Plan: `plan.json` in this folder.

Summary: harden two guard tests and CLAUDE.md, with no src/ or pin change.
- task-01 (#196) pin-docs: malformed candidates (loose twin of each strict form, leading `_` run allowed), owner and repo
  case-insensitive in URLs, `github.com` boundary, stronger AC17.
- task-02 (#195) boundary: explicit args next to `*args`/`**kwargs`, target by the same rule, bool level, mixed
  fromlist, per-file phantoms Limit, ordered exact messages.
- task-03 (#197) CLAUDE.md: drop the duplicate Limits list, fix the dunder wording, describe the new rules without
  writing any tag candidate.

Gotchas known before execution:
- `rt_dvh` contains a `v`, so derive the malformed-message prefix from the match offsets, never `candidate.index('v')`.
- CLAUDE.md is scanned by the pin guard, so any example tag in it is itself checked. Use `vX.Y.Z` or words.
- Use a per-task venv on local disk (`$LOCALAPPDATA/py_o3_rt_dvh_hardening_venv_<task-id>`) with `UV_LINK_MODE=copy`, and
  never put that path in a committed file.

Append under `## <task-id>` below (append only).

## task-01

- The malformed-message prefix is cut by offset (`text[m.start():m.start(1)].lstrip("_")`), so the reader's casing
  is kept (`github.com/DDiCostanzo/rt_dvh@...`).
- Strict uses `(?<![\w./-])rt_dvh` and loose uses `(?<![\w./-])_*rt_dvh`. A leading `_` blocks the strict match only;
  `my_rt_dvh` is neither strict nor loose.
- `zip(DOC_REF_RES, LOOSE_DOC_REF_RES, strict=True)`: the two tuples must stay the same length and order.
- Known limit, found by a 200k-string fuzz: the loose tail allows `.` and `-`. A malformed candidate glued with no space
  to a previous reference (`rt_dvh@v0.1.4..github.com/...`) can be swallowed by the non-overlapping loose finditer.
  Strict mismatches are never lost. No repo file has glued references.
- The full suite takes about 3 minutes, so run it in the background.

## task-02

- `_call_arg`: an explicit keyword, else the positional before the first Starred, else None. `_literal_target` uses it
  (index 0, `name`).
- `_fromlist(node) -> (string entries, complete)` replaces `_literal_fromlist`. The testing target needs
  `complete and entries`.
- The level check uses `isinstance(..., int)`, so bool counts.
- A bash heredoc mangled `\n` in Python edit scripts; use the Edit tool for snippets that contain `\n`.

## review-group-1

The wave review (opus) met every task-01 and task-02 criterion. It found 1 BLOCKING, 1 WARNING and 1 NOTE, and all
three were fixed in 830fab9 with the user's approval:
- BLOCKING: `_` is a word character, so `(?<![\w-])` hid a schemeless link in italics (`_github.com/...`), a silent
  stale-tag pass. The URL lookbehind is now `(?<![^\W_]|-)`, and spec P1/P6 are amended.
- WARNING: a malformed candidate glued to a valid tag (`..`, `.-`) was swallowed by the non-overlapping finditer. The
  loose search now resumes after each strict match.
- NOTE: the boundary docstring Limits regained "an argument not given explicitly that *args/**kwargs could supply",
  with an accept-list snippet.

## task-03

- Squash 065ed27, CLAUDE.md only. The C3 guard grep finds one line (the marker). AC18 uses "case-insensitively", which
  contains the criterion's "case-insensitive".

## review-group-2

The orchestrator read the 21-line CLAUDE.md diff against C1-C3 and AC17/AC18 instead of dispatching an opus wave
reviewer, because the diff is docs only and the 2.9 /code-review covers the whole PR. No findings.
