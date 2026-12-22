# Plan review (Step 1.4.2): 265-deferred-findings

Fresh-context Opus reviewer, read-only. No BLOCKING finding; 5 WARNINGs (all applied), 5 NOTEs (no edit).

| Lens | Task | Finding | Severity | Edit applied |
|------|------|---------|----------|--------------|
| Engineering | task-05 | The GIT_* env drop is described but not tested; an inherited GIT_INDEX_FILE could make the real-repo scan check nothing. Vault trap only in test_approach | WARNING | New criterion: a test sets GIT_DIR / GIT_INDEX_FILE to missing tmp_path paths and `_tracked_test_paths()` still lists `test_repo_hygiene.py` ([[tests-driving-git-inherit-hook-git-dir]]) |
| Engineering | task-06 | Vault trap on unstaged new files only in test_approach | WARNING | New first criterion: `git status --porcelain -- tests src` shows no `??` before the runs ([[git-ls-files-tests-miss-new-files-before-git-add]]) |
| Scope | task-03 | Failure type of `_the_function` and the duplicate result shape left open | WARNING | `pytest.fail` naming the function and the def count, tested with `pytest.raises(pytest.fail.Exception, match=...)`; two `dup` defs give exactly `["dup", "dup"]` |
| Scope / Engineering | task-02 | Plain attribute unnamed; "no JSON round trip" ambiguous for the check; "created no connection" prose; caplog without a level | WARNING | `Patient_MRN` named; read-only `json.loads` allowed for the check; `fake_db.created == []`; `caplog.set_level(logging.DEBUG)` first |
| Scope | task-05 | Comment above `_FLAG_PATTERN` and the self-test name say "both spellings" | WARNING | Criterion 1 requires both to describe three spellings; also pins a leading word boundary (`no_include_lookup=True` does not match) |
| Engineering | task-05 | Vault note lists more GIT_* vars; ls-files reads only the index, three suffice | NOTE | none |
| Scope | task-05 | Word boundary unspecified | NOTE | folded into the WARNING edit above |
| Engineering | plan | Group 1 has 5 tasks, max parallel 4; no shared file in group 1 | NOTE | none |
| DX | task-01 | New text does not say which part is malformed; user rejected per-kind messages | NOTE | none |
| Engineering | task-01 | New tests must not pass `include_lookup=True` to `canonical_build_flags` (hygiene scan) | NOTE | none |

Lenses: scope (every AC maps to a task, none stray); design skipped (no UI); DX ran (library exception text and the
migrations README; nothing breaking); engineering (no file overlap in group 1, failure paths covered, no PHI, safety
not applicable, utf8=0 covered).
