# Findings: conductor-env-run-record

Spec: `docs/specs/2026-12-23-conductor-env-run-record.md`. Plan: `docs/plans/conductor-env-run-record/plan.json`.

Summary: Part A (rt-warehouse #11) lets `MSSQLConnection.create_connection` take `O3_*`/`AURA_*` from the process
environment per prefix (environment wins entirely, never mixed), adds `ConfigError`, the `PY_O3_SETTINGS=environment`
switch and a `settings_source` the load-aria header prints. Part B (rt-warehouse #12) adds `load-aria --run-id` /
`--run-record`, writing the shared PHI-free run record (contract vendored into `tests/contracts` only), and bumps
the version to 0.2.0. The PR stops before merge; the owner merges and tags.

Guardrails: no PHI (SYNTHETIC_/FAKE_ values only); no new dependency; never modify/loosen existing tests (plan
names the exceptions: none); NumPy docstrings on public APIs; venv on D: (`UV_PROJECT_ENVIRONMENT`).

Each task appends `## <task-id>` below (append only).

## orchestrator-baseline
- Baseline on ad08c3f: 6053 passed, 121 skipped (full suite ~12 min on the share). CI lint is `ruff check .` over the whole repo, so vendored files under tests/ are linted too.
## task-04

- Vendored rt-warehouse commit b93842f2047d864a8b43498fa70bc178de1994dd into `tests/contracts`: `run_record.py`, `samples/valid` (3), `samples/invalid` (24), `samples/invalid_expected.json`. Extracted with `git show` redirected to files; sha256 compared against `git show` for all 28 files, no mismatch; `run_record.py` has no CR bytes. `.gitattributes` already has `*.json -text` (samples stay byte-exact) and `* text=auto eol=lf` (run_record.py is LF).
- `run_record.py` imports only the standard library (no relative import), so the new py_o3 `__init__.py` is a docstring only. `item_results.py`, `samples/item_results` and rt-warehouse's `__init__.py` not copied.
- Tests import the copy as `from . import run_record` (tests/ is a package). The red step was a collection ImportError (the package did not exist yet). Green: 36 passed in `tests/contracts`. `ruff check src tests` clean; `compileall -q src` exit 0. The vendored file needed no ruff ignore and `pyproject.toml` is unchanged.
- Wheel: `only-include` lists `src/...` entries only, so tests/contracts is not shipped (a test asserts this). Another test greps `src/` for imports of the vendored module.
- Conformance follows the contract README: `load_run_record` per sample (not `json.load` + `validate_run_record`), invalid errors contain the map's substring, invalid/ file set equals the map keys, `forbidden_char_count() == FORBIDDEN_CHAR_COUNT`.
- Note for later tasks: use `from tests.contracts import run_record` or a relative import from `tests/`; `load_run_record`, `build_run_record`, `write_run_record` are all available in the copy.
- Slow share: file operations over the network share are slow (copy+verify took several minutes).
## task-01

Files: `src/sql/connection/mssql.py`, `tests/test_mssql_settings_source.py` (new), `tests/conftest.py`.

Decisions
- `ConfigError(ValueError)`, `SOURCE_ENVIRONMENT`/`SOURCE_DOTENV` and `PY_O3_SETTINGS` constants live in `mssql.py`.
  `MSSQLConnection.__init__(config, settings_source=SOURCE_DOTENV)`: the source is a keyword so that the messages
  can name it and the "empty string" rules (required `''` raises, optional `''` = unset) apply only to the
  environment. `create_connection` passes the source; direct construction keeps `.env` semantics.
- Order in `create_connection`: server -> prefix; `PY_O3_SETTINGS` (invalid value raises with a fixed message);
  collect `os.environ` keys with `startswith(prefix)`; switch set and none found -> ConfigError naming only that
  prefix (`O3_*` or `AURA_*`) and never opens `.env`; else environment if any found; else today's `.env` lookup.
- `startswith` matching of the empty-suffix name (a variable called exactly `O3_`) switches the prefix, per the
  spec's "any variable that starts with the prefix"; its empty key name is ignored by validation (no effect).
- Missing-key and invalid-AUTH paths do not use `except ... from e`: the missing list is computed up front and AUTH is
  checked by membership before `SQLAuthentication(...)` (whose ValueError quotes the value). No exception is chained.
- The unsupported-server error is now a ConfigError with the same text (still a ValueError).
- `__init__` order is unchanged: empty/None keys, then missing, then AUTH. Existing messages kept
  (`Missing required config key 'KEY'`, `Required keys are:`, `O3_* or AURA_*`), with `in the .env file` replaced by
  `in the environment` / `in the .env file`.

Gotchas
- On Windows `os.environ` upper-cases names, so a lower-case lookalike (`o3_server`) is not a distinct variable;
  not tested. Tests use no lower-case names.
- The conftest fixture removes only names starting `O3_`/`AURA_` plus exactly `PY_O3_SETTINGS`; a substring match
  would delete `PY_O3_IT_MSSQL_*`, `PY_O3_PACKAGING_TEST`, `PY_O3_REPO`, `PY_O3_ACL_PATH`.
- Docs (README, AGENTS.md, `.env.example`), the header `settings:` line and preflight `_open` printing a
  ConfigError's text are NOT in task-01; later tasks. Nothing in `tests/test_docs_commands.py` pins `mssql.py`.
- No `load_dotenv` call exists in src/scripts, so `.env` never leaks into `os.environ`.

## orchestrator-task-01-gate
- task-01 implemented and staged (not committed) in ../worktrees/env-config-task-01. ~/.claude/hooks/pre-commit.sh exit 1: phi-guard SECRET rule `password = <3+ chars>` on `self.__password = config[...]` (pre-existing line moved out of a try block) and a test passing `PASSWORD=None`. Both are not credentials. Held for the owner: waive, reshape, or fail the task. Not bypassed.

## review-group-1 (task-04)
- PASS. NOTE: tests/contracts/test_vendored_contract.py:96 flags any `run_record` import under src/ by a broad regex; import the new module only as `from aria_load.run_record import ...` (absolute). NOTE: tests/contracts/README.md:4 "Nothing here ships" true of the wheel, maybe not the sdist (deferred). task-01 review pending the owner gate decision.
## task-05

Files: `src/aria_load/run_record.py`, `tests/aria_load/test_run_record.py` (both new). Import form for other code: `from aria_load.run_record import ...` only (the task-04 test greps src/ for other forms).

API (for task-06)
- `start_clock() -> RunStart(wall, monotonic)`: call once at the top of `_run`, before the option checks.
- `build_run_record(run_id, tool_version, report, start) -> dict`: mode comes from `report.mode` (not a parameter). `finished_at` is computed when this is called (reads the monotonic seam then), so call it after `run_load` returns.
- `write_run_record(path, record)`: mkstemp in the target folder (prefix `.`, suffix `.tmp`), write, fsync, `os.replace`; any BaseException closes and unlinks the temp file and re-raises. Temp file mode is 0600 (mkstemp) and stays so; an existing target's mode is not copied.
- `serialize_run_record(record) -> bytes`, `format_timestamp(aware_dt)`.
- Seams: `aria_load.run_record._wall_clock` (function) and `_monotonic` (module attribute); tests replace them with `monkeypatch.setattr`.
- Failures task-06's `except Exception` (B7) must cover: `OSError` (folder, replace), `ValueError` (naive start, NaN in report via `allow_nan=False`), `TypeError`. A `KeyboardInterrupt` propagates after cleanup.
- The builder does not validate against the contract; B4 tests validate real output with the vendored `load_run_record`, including a fully populated report (all optional report sections), so every real `to_dict()` shape passed.

Decisions
- `status` is `completed` only if `report.aborted is None` (`""` counts as aborted).
- reasons: refusals -> `refused`, skips -> `skipped`, count >= 1, sorted by (outcome, code). Real reason codes contain spaces and colons (`internal error: ValueError`); the contract accepts them.
- The write loop is in `_write_all` outside the `try`, as in the contract's writer; serialisation happens before the temp file exists.

Process note: the module was written before its tests; red was produced by moving the module aside (collection ImportError, 1 error), then 2 failed / 47 passed (one wrong expectation in my own test, one real bug: a naive datetime was silently treated as local time by `astimezone`, now `ValueError`), then green. Final: 112 passed (run_record 50, report, contracts); `ruff check .` clean; compileall exit 0.

## review-group-2 (task-05)
- PASS (86 tests, ruff clean). Deferred to the review round:
  - WARNING: test_run_record.py make() gives internal_errors and database_errors the same value, so a swap of the two counts goes undetected; use distinct values and assert the whole counts dict.
  - WARNING: run_record.py _write_all short-write loop and the zero-progress OSError branch are untested.
  - NOTE: aborted="" would give an invalid record (unreachable: every abort text is non-empty); test :247 uses truthiness.
  - NOTE: no Raises sections on build/serialize/write_run_record; one-line interrupt window after os.replace; dead branch in test helper build().
### task-01 Q8 update

Owner confirmed: under AUTH=INTEGRATED, USERID and PASSWORD are not required (reverses py_o3 #83 for Integrated only).
- `mssql.py`: `__init__` picks the required list from AUTH (`_INTEGRATED_REQUIRED_KEYS` = the five non-SQL keys when AUTH
  is a string equal to INTEGRATED case-insensitively, else all seven, so absent/empty/invalid AUTH keeps the full list
  and the AUTH checks below name it). USERID/PASSWORD are read with `.get`, never reach the Integrated string.
  `Required keys are:` text now `DRIVER, ..., USERID, PASSWORD (USERID and PASSWORD only when AUTH is SQL)`; it still
  contains the old list as a prefix, so the existing regexes match. Class docstring updated.
- Tests: `tests/test_mssql_connection.py` changed only inside `TestNoneValueRaisesValueError` (SQL x all keys raise;
  Integrated x DRIVER/SERVER/DATABASE/SCHEMA/AUTH raise; Integrated x USERID/PASSWORD accepted, no UID/PWD).
  `test_all_none_keys_are_named` untouched. New-file placeholder/empty-raises Integrated tests replaced by
  absent/None/empty (env and .env) -> accepted; SQL still raises (env absent/empty, .env bare).
- The README/.env.example wording "set a placeholder" must not be written by later docs tasks.

- Gate waiver approved by the owner for the two SECRET false positives (mssql.py password attribute assignment; test passing a None password). task-01 committed.

## review-group-1 (task-01)
- PASS (148 + 187 + 162 targeted tests, ruff clean). Deferred to the review round:
  - WARNING: A7 env path not regression-proof (no env var with a second underscore, e.g. O3_SERVER_OLD alongside a full O3_* set).
  - WARNING: A5 AURA lookalike only checked while creating O3; parametrize server/prefix.
  - NOTE: __init__ settings_source lacks a Parameters docstring; class docstring `settings_source: str` -> `settings_source : str`; connection() docstring still says ".env file"; settings_source accepts any string; A2 asserts only host/database/schema; sentinel check missing on 3 fixed-text paths; pre-existing non-string AUTH AttributeError and an unreachable bare ValueError.
## task-02

Files: `src/aria_load/preflight.py`, `src/aria_load/cli.py`, `tests/aria_load/test_preflight.py`, `tests/aria_load/test_cli.py`, `tests/aria_load/aria_fakes.py`.

- `_open` has a new `except ConfigError` branch before the generic one: `label = str(exc)`; every other exception still gets the class name. The `PreflightError` is raised after the try, so there is no `__cause__`/`__context__`. The branch covers the whole try (`create_connection` and `config.connection()`); `connection()` raises no ConfigError today. No MSG_* constant added, `sql/o3_probes.py` untouched; `test_docs_commands.py` (`len(messages) == 14`) passes. The module docstring sentence "never a value" now notes the ConfigError exception.
- `Preflight` has trailing `aura_settings_source`, `o3_settings_source` (None default). `run_preflight` fills them with `getattr(config, "settings_source", None)` (a config object without the attribute, e.g. a third-party fake, gives None and the header would print `None`; the real `MSSQLConnection` and `FakeConfig` always have it). A dry run leaves `o3_settings_source` None.
- Header: the dry run does print a `target O3 (server / database): none (dry run: no O3 connection)` line, so the settings line follows it in both modes: `settings: Aura from <s>, O3 from <s>` (write) or `settings: Aura from <s>` (dry run, no O3 mention).
- `FakeConfig(..., *, settings_source=".env")`. The CLI tests set `world.aura_cfg.settings_source` / `world.o3_cfg.settings_source` after building `World`, so `World` is unchanged.
- Red: 18 failed / 260 passed on the two files before the source change (one of the 18, a ConfigError-at-connect test, was dropped afterwards as over-specifying). Green: 369 passed, 1 skipped on the four target files; `ruff check .` clean; `compileall -q src` exit 0.
- Working-copy files are CRLF on this checkout; git normalises to LF.

## review-group-2 (task-02)
- PASS (378 passed, ruff clean). Deferred to the review round:
  - WARNING: no CLI end-to-end test of the A12 stderr line (`Error: preflight failed: cannot open the DWH (Aura) connection (<ConfigError text>)`, exit 2) for Aura and O3.
  - WARNING: test_preflight `test_no_sentinel_value_reaches_stdout_or_stderr` cannot fail for kind=config (sentinel never in the ConfigError) and run_preflight prints nothing; drive a real ConfigError with sentinel env values through the CLI.
  - NOTE: preflight.py:305,310 getattr(..., "settings_source", None) should read the attribute directly; trivial test helpers.
- For task-03: README.md:435 preflight table row still says `(<ClassName>)` for the DWH/O3 open failure; it now prints the ConfigError text for settings errors. README.md:625 header description needs the settings line.
## task-03

Files: `README.md`, `AGENTS.md`, `tests/test_docs_commands.py`. `.env.example` NOT changed (see below).

- Red first: 8 of the 8 new docs tests failed before the doc edits (22 collected, 14 old ones passing); green after: 22 passed in test_docs_commands.py; with `test_mssql_settings_source.py` and `aria_load/test_cli.py` 259 passed, 1 skipped; `ruff check .` clean. No existing assertion edited.
- README Environment setup rewritten: sources (per prefix, environment wins entirely, never mixed, exact case-sensitive prefix), `PY_O3_SETTINGS=environment`, literal env values, empty-value rules, Integrated key table rows (`with AUTH=SQL`, "not required under `INTEGRATED`"; no placeholder advice), header line paragraph, ingest-dicom sentence, upgrade note (rt-warehouse #11) for the exact prefix change and Integrated. Preflight rows for DWH/O3 open now say `<ClassName>` is the ConfigError text for setting errors. Load-aria header description names the settings line (three example lines). Three other README mentions of "`.env`" (lines 15, 275, 783) now say environment or `.env`.
- AGENTS.md Database Connectivity bullets rewritten to match; mssql.py tree comment updated.
- Docs test pins: switch name/value and SOURCE_* from `sql.connection.mssql`; the README header lines are checked against the real `aria_load.cli._header` output (stub args/pre/cohort); the README preflight rows against `MSG_AURA`/`MSG_O3`; a behaviour check that `MSSQLConnection` accepts Integrated without USERID/PASSWORD and that SQL still requires them; ingest-dicom pinned by a source grep for `create_connection(ServerToConnect.O3)` in `dicom_ingest/cli.py`.
- `.env.example`: a bash `wc` on it was blocked by the permission deny rule (`Read(./.env.*)`), so per the task it was not read, edited or written another way. The owner adds the comment lines (see the task report).
- `_SETTINGS_SWITCH` / `_SETTINGS_SWITCH_VALUE` are private names in mssql.py; the docs test imports them anyway (renaming them breaks the docs test on purpose).

- Orchestrator: .env.example left for the owner (permission deny rule). Its content seen earlier this session holds only O3_/AURA_ example keys with placeholder values and no Integrated wording, so only the comment lines need adding.

## review-group-3 (task-03)
- BLOCKING B1 (fixed): AGENTS.md said O3_SERVER_OLD is ignored in the environment; it selects the environment as the O3 source. Class "doc overstates the exact-prefix / switch scope": fixed in AGENTS.md, README upgrade note (W1), README and AGENTS.md PY_O3_SETTINGS scope (W2), and the spec; test_documented_prefix_and_switch_scope_match_the_code pins the class against the code.
- .env.example: comment lines written at the owner's instruction without reading the file (deny rule on reading .env.*); the diff is 10 added comment lines only. Owner reviews.
- Deferred: W3 (most docs tests are string checks; behaviour is covered in test_mssql_settings_source.py), N1 (not every ConfigError names a key and source), N2 Windows wording, N3 awkward ingest-dicom sentence, N4 long prose lines.
## task-06

Files: `src/aria_load/cli.py`, `tests/aria_load/test_cli_run_record.py` (new), `README.md`, `tests/test_docs_commands.py`.

- cli.py: `from aria_load.run_record import build_run_record, start_clock, write_run_record`; `start = start_clock()` is the first line of `_run`. Check order: pairing (`is None` compare) -> run-id rule -> empty/NUL (now with `--run-record`) -> collisions (`--run-record` right after `--report` in `_first_collision`'s tuple) -> MRN file -> exclusions -> `--report` then `--run-record` folder check -> package version (only with the flags; `importlib.metadata.version("py-o3")` via the module attribute so tests patch it) -> private-report claim -> preflight. Fixed messages are module constants (`RUN_ID_PAIRING`, `BAD_RUN_ID`, `BAD_VERSION`, `RUN_RECORD_FOLDER`, `RUN_RECORD_FAILED`). `_valid_run_id` / `_valid_version` mirror the contract with `re.ASCII` + `fullmatch` (not `$`: a trailing newline must fail); the version rule has no trailing-dot/device-name rule.
- The record is written inline after the `--report` block and before the private report, `except Exception` -> `Error: cannot write the --run-record file (<ClassName>)`, code 1. A test walks the `_run` AST: no `finally`, no callback mentioning the record.
- Tests: `argv` values starting with `-` (e.g. `-lead`) are parsed by argparse as options (exit 2 "invalid arguments"), so that run id is in the function-level agreement list only. `pyproject.toml` is still 0.1.0 (B13 is a later task): tests compare `tool.version` with `importlib.metadata.version("py-o3")`, never a literal.
- Red: 137 failed / 2 passed (CLI file, before cli.py); docs tests 4 failed (3 new + parser_flags) against the old README. Green: 408 passed, 1 skipped on the verify set; `ruff check .` clean; `compileall -q src` exit 0.
- Slow share: `rm -rf` of a stray `.venv` (made by a `uv run` without UV_PROJECT_ENVIRONMENT) took minutes; always export it in each shell call.

## review-group-4 (task-06)
- PASS (360 passed, ruff clean; conductor argv accepted end to end with the fake World). Deferred to the review round:
  - WARNING: cli.py _package_version catches only PackageNotFoundError; a dist-info without Version raises KeyError -> exit 1 not BAD_VERSION exit 2.
  - WARNING: check order not pinned for run-id before empty/NUL, and MRN/exclusions reads before the --run-record folder check.
  - WARNING: README.md:688 "a failed write leaves neither the file nor the temporary one" is false when a file already existed.
  - NOTE: README run-id device names are case-insensitive; aborted_reason null for completed; zero-count reasons omitted; AST guard covers _run only; weak assert at test :98; tool_version typed str | None.

## task-07
- Done by the orchestrator directly (3-file mechanical change). pyproject 0.2.0; uv lock changed only the py-o3 version line; uv lock --check ok; AGENTS.md lists aria_load/run_record.py and tests/contracts/; test_the_release_version_is_0_2_0 red then green; the existing test_the_record_carries_the_installed_version covers tool.version == importlib.metadata.version. 168 targeted passed, ruff clean.

## final-verification
- HEAD 369436e: ruff check . clean; compileall ok; pytest in four chunks (a background full run was stopped by the host for low memory): 3015+1748+1648 = 6411 passed, 2+51+68 = 121 skipped, 0 failed (baseline 6053 passed, 121 skipped).

## review-loop-pass-1
- Code review (opus) on the PR #276 diff: no BLOCKING finding, no WARNING. One NOTE deferred (an AUTH value with a trailing space is reported as a missing USERID).
- Spec-axis review (opus) against plan.json: the implementation meets the spec. 19 mutants, all killed. A B8 probe's output was byte-identical to master apart from the settings line.
- BLOCKING R1, fixed in 30378ff. The class is "run-record docs do not match the code". The README said a failed write leaves no file at the path; an existing file is in fact kept. Every instance of the class was fixed: --run-record added to the README collision list, "both reports" changed to "the reports", PY_O3_SETTINGS for the load role marked pending (rt-warehouse #95), and the spec's tests/contracts/__init__.py sentence corrected. test_readme_run_record_statements_match_the_writer_and_the_collision_check pins the class.
- Deferred findings are filed in py_o3 #277: the wave-review WARNINGs and NOTEs plus the review-round NOTE.

## review-loop-pass-1-verify
- VERIFIED (opus, read-only). Every new statement in 30378ff matches the code. The new test fails on each of three mutations: the false sentence restored, the false sentence added next to the new one, and --run-record removed from _first_collision. The commit touches docs and one test only. 78 passed (docs and run_record tests).
- Non-blocking: if unlinking the temporary file after a failed write itself fails, the error is swallowed and the temporary file is left behind. This predates the commit and is added to #277.
