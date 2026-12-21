# Plan review: coded-hardening-258-pr2

Reviewer: a fresh-context Opus agent (round 1), 2026-12-21. It traced AC1-AC29 and D1-D11 to task criteria or orchestrator
steps. There are no stray tasks and no file overlap within a group.

| Lens | Task | Finding | Severity | Edit made |
|---|---|---|---|---|
| Eng | task-06 | The integration run uses `pytest -q -rs` without `-s`, so a print in a passing test never reaches the log. | BLOCKING | task-06 criterion 4: emit `JOIN_TOTAL:` inside `capsys.disabled()`, breakdown built in Python. Orchestrator step 1 greps for it. |
| Scope | task-01 | The pre-COMMIT 50002 message text was not fixed, though task-06 asserts it and task-09 documents it. | BLOCKING | task-01 criterion 4 pins the exact THROW line; `{limit}` comes from `MSSQL_MAX_LOOKUP_FOREIGN_KEYS`. |
| Eng | task-06 | `_connect` uses autocommit, so "rolled back" was a no-op. | WARNING | Criterion: `autocommit = False`, rollback in `finally`, Patient count is 0 afterwards. |
| Eng | task-06 | The FAKE_ FK construction was open. | WARNING | Criterion: a `FAKE_LookupRefs` table with typed columns and FKs; the count comes from `sys.foreign_keys`. |
| Scope/DX | task-01 | The flag message did not say `include_lookup` is required. | WARNING | Exact message pinned. |
| Scope | task-05 | `NOT_CODED_FUNCTIONS` membership was open. | WARNING | Pinned to `{'_fold', 'classify_plan'}`; `attribute_of` raises `KeyError` on an unknown column. |
| Scope | task-04 | The parameter name was only an example. | WARNING | Pinned to `has_values`. |
| Scope | task-08 | The hygiene scan scope for non-.py files was undefined. | WARNING | Every text file under `tests/` is scanned; a match in a non-.py file fails. |
| Eng | task-07 | AC18 had no test; the script handles both mssql and psql. | WARNING | A pytest regex check; the heredoc passes the server type. |
| Eng | task-07 | Profile rule "SQL is parameterized" for the new `_insert` read. | WARNING | `OBJECT_ID(?)`. |
| Eng | task-03/07 | The container modules already import `tests.*` helpers, so the "first tests.* import" claim was wrong. | WARNING | task-03 keeps those names importable; task-07 resolves the existing imports. |
| Eng | plan | `groups[0]` held 5 tasks, but `max_parallel_worktrees` is 4. | WARNING | task-04 moved to group 2. |
| Eng | task-06 | The vault trap appeared only in `test_approach`. | WARNING | It is a criterion naming the note. |
| DX | task-09 | Neither message said how to recover. | WARNING | The README states the recovery steps. |
| Eng | task-01/03 | New public exceptions. | NOTE | NumPy docstrings; `SnapshotError` in `diff.__all__` (applied). |
| Eng | plan | The base was 24c8f5e, but master is at 4e474a0. | NOTE | The branch was fast-forwarded to 4e474a0 before the commit. |
| Scope | plan | D8's load-aria landing was untested; there was no step for the PR body's "Closes" lines. | NOTE | task-02 gains a preflight test; orchestrator step added. |

Lenses:
- **Scope:** traced both ways.
- **DX:** ran (migrate CLI and library error behaviour).
- **Design:** skipped (no visual surface).
- **Engineering:** dependencies and file ownership verified.

Structural validation (Step 1.4.1) re-run after the edits: no errors.

## Re-review (fresh Opus, engineering)

PASS: both BLOCKING edits are correct and sufficient, the pinned 50002 line is valid T-SQL in the last batch, and no group
has a file overlap. Two WARNINGs were applied:
- **task-01:** the guard batch declares no `@n int` (inline `IF (SELECT COUNT(*) ...)` form).
- **task-06:** `JOIN_TOTAL:` is printed with a leading newline and flush, before any pinned assert.
