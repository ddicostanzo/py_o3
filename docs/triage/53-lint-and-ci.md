# Triage #53: lint debt and no CI

Base: origin/master c306501. Investigated 2026-12-04.

## Pass 0: feedback loops

- `uv run --extra dev ruff check . --statistics` (ruff 0.15.5): 25 errors = 12 F401, 12 I001, 1 SIM401; 24 auto-fixable.
  All in the ETL subtree (src/etl lineage, manifest, mapping; tests/etl) plus one I001 in tests/test_datatable.py.
  The issue's original 40 (incl. SIM117) are partly gone after later PRs.
- `ruff check --fix --diff`: every fix is a safe import removal or reorder. `LineageNode` (lineage_report) and the
  unused test imports have no other consumers. SIM401 in src/etl/mapping/crosswalk.py `merge()` is a manual rewrite to
  `merged[key] = curated_by_key.get(key, entry)`.
- `ruff format --check .`: 129 files would reformat. Formatting is not adopted; keep it out of CI.
- known-first-party: with `src = ["src", "tests"]`, ruff already finds first-party modules from the directories.
  Setting the full list or `[]` gives the same 12 I001. Adding the full list is for documentation only and changes no result.
  Top-level modules under src/: api, base, cli, dicom_ingest, dvh_core, etl, etl_main, helpers, migrations, sql.
- pytest py3.13 (numpy 2.5, Windows): 1914 passed, 34 skipped, about 2.5 min on a network-share worktree.
- pytest py3.10 (numpy 2.2.6, Windows): 3 failed, 1911 passed, 34 skipped.
  - tests/dvh_core/test_golden_core.py and tests/test_dvh_golden.py: eclipse_parser 'parsed' differs (#104).
  - tests/test_fix_o3_schema.py::test_run_rejects_raw_the_encoder_cannot_reproduce: TypeError,
    `Path.read_text(newline=...)` exists only on 3.13+. This is new and not tracked by #104. It is a test-only bug.
    `write_text(newline=)` is fine on 3.10, so the src/ and tools/ uses are safe.
- All 34 skips: tests/test_o3_writer_mssql.py and tests/test_migration_mssql.py (`PY_O3_IT_MSSQL_HOST` unset).
  Nothing else skips on a normal checkout.

## Platform notes

- pyodbc is a runtime dependency; sql/connection/mssql.py and sql/aria_integration/* import it at module level. On
  Linux the wheel needs libodbc.so.2 (unixODBC). Install it explicitly on the ubuntu job.
- tests/owner_only.py uses `icacls` and `USERNAME` on Windows. GitHub Windows runners have both, with the user
  `runneradmin`. Check this on the first run.
- .gitattributes `* text=auto eol=lf` overrides the runner's `core.autocrlf=true`; tests/test_line_endings.py
  checks that on Windows.
- .gitignore has `[Ss]cripts` and `[Ll]ib` (venv template). They don't affect `.github/workflows/`.

## Existing checks

- semgrep: not configured in the repo. It runs only on demand through the user's global `/review-pr` skill
  (`semgrep --config auto` on the PR's changed files). No hook, no CI, and not installed on the PATH here.
- The global commit gate `~/.claude/hooks/pre-commit.sh` runs the PHI/secret scan, the blocked-files check and the
  new-dependency report. It is called by the /dev skill, not by a git hook. It does **not** run ruff, although the repo
  CLAUDE.md says "the pre-commit hook runs it". There are no git hooks in .git/hooks and no core.hooksPath.

## Vault

- github-actions/ubuntu-latest-2604-drops-python-39 and ubuntu-latest-26-04-breaks-playwright: ubuntu-latest is
  now 26.04. Pin `ubuntu-24.04` to avoid image drift.
- github-actions/uncapped-timeout-minutes-hangs-dominate-actions-bill: set `timeout-minutes` on every job.
- sql-server/mssql-server-image-doubles-as-pyodbc-test-client: confirms the integration script's client design runs
  as-is on a Docker host.

## Agents

No Explore agents spawned. Every question had a direct command or file read, and the parent allowed at most 1.

## Advisor

No advisor tool in this session.
