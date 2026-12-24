# Spec: environment-variable connection settings and the load-aria run record

- Date: 2026-12-23
- Branch: `feat/env-config` (py_o3)
- Tracking issues: rt-warehouse #11 (environment variables) and #12 (`--run-id` / `--run-record`, release tag)
- Status: APPROVED — owner decisions recorded 2026-12-23 (see "Owner decisions"); Q8 confirmed by the owner (not required under Integrated).

## Background

rt-warehouse is the conductor of the RT data warehouse pipeline. Its worker runs `py-o3 load-aria` as a
subprocess, with the run directory as the working directory and the connection settings in the process
environment. The conductor side is built (adapter, worker, ledger, API, web UI), but it can drive only a stub
tool:

- py_o3 reads connection settings only from a `.env` file. A container or scheduler would have to write the
  credentials to disk for every run.
- The conductor's `load_aria` adapter passes `--run-id <id> --run-record run-record.json`, and py-o3 rejects
  both flags today (exit 2).

The conductor's Phase 1 outcome, "Aura → O3 runs nightly and is visible", needs both changes and a release tag
that the deployment (rt-warehouse #15) can pin. The owner chose this as the next feature work on 2026-12-23.

## Problem

1. Connection settings must be able to come from environment variables, without a `.env` file on disk.
2. `load-aria` must write the shared PHI-free run record (rt-warehouse
   `docs/specs/2026-12-14-run-record-contract.md`, validator `packages/contracts/src/rtw_contracts/run_record.py`)
   so the conductor can store the run's counts and reasons, raise issues and advance its watermark.

## Status quo

- `MSSQLConnection.create_connection` (`src/sql/connection/mssql.py`) reads `dotenv_values` from the working
  directory's `.env`, else `find_dotenv()`. It selects keys with `'O3' in k` / `'AURA' in k` (a substring match)
  and strips the prefix with `k.split('_')[1]`.
- `load-aria --report` writes `LoadReport.to_dict()`. It has no run id, no tool identity and no timestamps.

## Constraints

- **PHI:** none is introduced. The run record carries counts, fixed reason text, the tool name and version,
  the conductor-issued run id and UTC timestamps. Nothing from `--private-report`, `--mrn-file` or
  `--exclusions` enters it. Error messages name keys and flags, never values or paths.
- **No new dependency.** The contract validator is copied into py_o3's tests (a conformance check). py_o3 takes
  no runtime dependency on rt-warehouse.
- **Additive only:** existing `.env` users, `--report` content, console output and exit codes are unchanged.
- **Clinical output:** none is touched. No row written to O3 changes.

## Decisions

### Delivery

- One `/dev` run with one spec, one plan and one squash-merged PR covering both issues. (owner, Q1: neither change is usable by the conductor alone, and the two touch different files)
- `/dev` stops after the review round, before merge. The owner merges and cuts the release tag. (owner, Q1) The PR bumps `pyproject.toml` `version` to `0.2.0` (and `uv.lock` with it) so that the tag `v0.2.0` and the package
  metadata agree.

### Part A — connection settings from the environment (#11)

- Per prefix (`O3_`, `AURA_`): when **any** process environment variable starts with that prefix, the whole
  key set for that prefix comes from the environment. Otherwise it comes from `.env`, found exactly as today.
  The two sources are never mixed for one prefix (issue #11).
- The prefix match is case-sensitive, against `O3_` and `AURA_` exactly. A key whose name merely contains `O3`
  or `AURA` is ignored, in the environment and in `.env` alike. (On Windows `os.environ` names are already
  upper case.)
- The prefix is stripped by length (`O3_TRUSTSERVERCERTIFICATE` → `TRUSTSERVERCERTIFICATE`), not by
  `split('_')[1]`.
- When neither the environment nor any `.env` supplies a prefix, the existing missing-key error is raised.
- A required key that is present but empty (empty string in the environment, or a bare key in `.env`) raises
  `ConfigError` naming the key and the source (environment or `.env`), never the value. Today an empty string
  from `.env` (`O3_PASSWORD=`) passes as an empty value. Treating `""` as empty applies to the environment
  only, so `.env` behaviour is unchanged. (owner, Q6)
- An empty **optional** key in the environment (`O3_ENCRYPT=`, `O3_TRUSTSERVERCERTIFICATE=`) counts as unset,
  so the secure default (`yes` / `no`) applies. `.env` is unchanged. (owner, Q9)
- Under `AUTH=INTEGRATED`, `USERID` and `PASSWORD` are not required: they may be absent, a bare `.env` key
  or empty, from either source. The connection string never uses them under Integrated auth (`mssql.py`). Under
  `AUTH=SQL` they stay required. This reverses py_o3 #83 for Integrated auth only, so the Integrated
  USERID/PASSWORD cases of the #83 test (`tests/test_mssql_connection.py`, `TestNoneValueRaisesValueError`) change
  to assert acceptance; its SQL cases are unchanged. (owner, Q8, confirmed 2026-12-23)
- **Environment-only switch.** `PY_O3_SETTINGS=environment` makes the environment the only source for each connection
  the command opens.
  A prefix with no variable there raises `ConfigError`, and `.env` is never read. When unset, the behaviour is
  the per-prefix rule above. Any other value raises `ConfigError` with a fixed message naming
  `PY_O3_SETTINGS`, so it fails closed. The conductor sets it for the load role (rt-warehouse #15).
  (owner, Q7)
- **Source line.** The load-aria header prints one PHI-free line naming the source of each connection the run
  opened, e.g. `settings: Aura from environment, O3 from environment` (a dry run opens only Aura). The
  connection config exposes its source for this. (owner, Q7)
- `.env` is read only when at least one prefix needs it, so a process with both prefixes in the environment
  never opens a `.env`.
- Environment values are literal: no quote stripping, no comments, no `${VAR}` expansion. `.env` values keep
  python-dotenv's parsing. The docs say so.
- **Configuration errors reach the operator.** Missing or empty keys raise a dedicated `ConfigError` (a
  `ValueError` subclass) whose text is key names plus the source (`environment` or `.env`), never a value. The
  messages that today say "in the .env file" name the actual source. The preflight's `_open` prints a
  `ConfigError`'s text, while every other exception still prints only its class name. Today an operator sees
  only `cannot open the DWH (Aura) connection (ValueError)`.
- `.env` behaviour changes only for keys that don't use the exact prefix or have a second underscore: today
  `PRODO3_SERVER` or `O3_SERVER_OLD` would map to `SERVER`; after this change `PRODO3_SERVER` is ignored and
  `O3_SERVER_OLD` becomes `SERVER_OLD`, which nothing reads. In the environment `O3_SERVER_OLD` still selects the
  environment as the O3 source. The README notes it.
- Part A also applies to `ingest-dicom`, which opens O3 through the same `create_connection`
  (`dicom_ingest/cli.py`, `dicom_ingest/o3_writer.py`). The README says so.
- Docs: README "Environment setup", the AGENTS.md "Database Connectivity" bullets and `.env.example` (a comment
  saying the same keys may be set as environment variables). `tests/test_docs_commands.py` pins documented
  behaviour to the code, so both are updated together.

### Part B — `load-aria --run-id` / `--run-record` (#12)

- **Options:** `--run-id ID` and `--run-record PATH` are given together or not at all; one without the other is
  a usage error (exit 2, fixed message, nothing echoed). `ID` must pass the contract's `run_id` rule (pattern,
  not ending in `.`, no Windows device name), else exit 2 with a fixed message that does not echo it.
  `--run-record` gets the same checks as `--report` (non-empty, no NUL, existing folder, not a folder) and joins
  the "must be different files" check with `--report`, `--private-report`, `--mrn-file` and the exclusions
  file. In the collision pair order `--run-record` comes right after `--report`, so the order is report,
  run-record, private, mrn, then each with the exclusions file. The package version is also resolved and
  checked against the contract's version rule here: a missing or invalid version exits 2 with a fixed
  message. A write run therefore never commits to O3 and then fails to produce its record for that reason.
  All of these checks run before the private report is claimed and before the preflight.
- **When it is written:** at exactly the points where `--report` is written, i.e. after `run_load` returns,
  completed or aborted. No record on a usage, preflight or confirmation failure (exit 2), or on an interrupt or
  unexpected error before `run_load` returns (exit 1). This matches `--report`, and the conductor already
  stores "non-zero exit, no record" as a failure. (owner)
- **Content:**
  - `run_record_version` 1; `run_id` from `--run-id`.
  - `tool`: name `py-o3`; version from `importlib.metadata.version("py-o3")`, resolved during the option
    checks (above); commit `null`.
  - `components` `[]` (load-aria uses no versioned library that produces data).
  - `command` `load-aria`; `mode` `write` or `dry-run`.
  - `started_at`: the host's UTC clock, read once at the start of `_run` (before option checks).
    `finished_at`: `started_at` plus the `time.monotonic()` time elapsed since then, so a wall-clock step
    (an NTP correction during a long run) can never put it before `started_at`. Both are formatted with
    `%Y-%m-%dT%H:%M:%S.%fZ` (6 fraction digits, literal `Z`); `isoformat()` would write `+00:00`, which the
    contract refuses. The O3 server's clock (`pre.run_start`) is not used, because host and
    server skew could put `finished_at` before `started_at` and make the record invalid. The conductor's
    watermark uses `started_at`, and the 7-day `--since` overlap absorbs any skew. (owner)
  - `status` `aborted` with `aborted_reason` = `LoadReport.aborted` (the fixed text) when set, else `completed`
    with `aborted_reason` `null`.
  - `counts`: `cohort_size`, `patients_read`, `patients_committed`, `patients_refused`, `internal_errors`,
    `database_errors`. All six are always present, since all six are always counted.
  - `reasons`: one `refused` entry per `LoadReport.refusals` reason, and one `skipped` entry per
    `LoadReport.skips` reason, each with its count (zero counts omitted). The listed-only categories
    (exclusions, prescriptions no longer approved, orphans) are not reasons: they are in `report` and would
    otherwise become a conductor issue on every nightly run. (owner)
  - `report`: `LoadReport.to_dict()`, unchanged.
- **Building and writing:** a small module in `src/aria_load/` builds the plain dict and writes it as JSON
  (ASCII, sorted keys, LF) to a `tempfile.mkstemp` file in the target folder, then `os.replace`s it into place,
  so the conductor never reads a half-written record. The temp file is unlinked on any `BaseException` before
  the replace. py_o3 does not vendor the 1,300-line validator into `src/`. The
  conformance test validates real output with the copy in `tests/`. (owner)
- **Write failure:** any `Exception` while building or writing the record (not only `OSError`) prints
  `Error: cannot write the --run-record file (<ClassName>)` and sets exit 1, after the summary, like
  `--report`. The `--private-report` write is still attempted.
- **Order of writes:** `--report`, then `--run-record`, then `--private-report`. The record is still written
  when the `--report` write failed. (owner: exit 1 already makes the conductor store a failure, and the record's
  counts stay useful)
- **Contract copy:** `tests/contracts/run_record.py` and the run-record samples
  (`samples/valid`, `samples/invalid`, `samples/invalid_expected.json`; not `samples/item_results`, which
  belong to the separate item-result contract) are copied byte for byte from rt-warehouse at a recorded commit
  (named in a README in that folder); `tests/contracts/__init__.py` is a new py_o3 file (docstring only). A test
  runs the vendored samples through the copy, so a bad copy fails.
  Another test asserts `forbidden_char_count() == FORBIDDEN_CHAR_COUNT`, as the contract README requires.
- Docs: the README load-aria usage line, the "Options" list, the "Exit codes" section, a new "Run record"
  section, and `tests/test_docs_commands.py`, all updated together.

## Approaches considered

- **Chosen:** hand-build the record in py_o3 and validate it in tests against the vendored contract copy.
  Small runtime code, no runtime coupling.
- Rejected: vendor `run_record.py` into `src/` and call `build_run_record` / `write_run_record`. It gives
  validation at write time, but brings 1,300 lines of another repo's code into the shipped package, plus a sync
  burden. A record that would fail validation already fails safely: the conductor stores the run as rejected.
- Rejected: separate `/dev` runs per issue (see Delivery).

## Acceptance criteria

### Part A

- A1. Environment only (no `.env` anywhere reachable): both prefixes are configured from the environment.
- A2. `.env` only (no `O3_*` / `AURA_*` in the environment), with keys using the exact prefixes: the result is
  the same as today's for that `.env`, including the cwd-first lookup.
- A3. Both sources present for one prefix: the environment wins entirely. A key that only `.env` has is not
  used (for example, `O3_ENCRYPT` set only in `.env` yields the default `yes`).
- A4. `O3_*` from the environment and `AURA_*` from `.env` in the same process: each prefix is configured from
  its own source.
- A5. An environment variable whose name contains `O3` or `AURA` without the exact prefix (e.g.
  `SYNTHETIC_O3_X`, `MYAURA_DB`) is ignored and does not switch the prefix to the environment. The same holds
  for such a key in `.env`.
- A6. A required key that is empty in the environment raises `ConfigError` naming the key and the source; the
  message holds no value.
- A7. Prefix stripping by length: `O3_TRUSTSERVERCERTIFICATE` reaches the config as `TRUSTSERVERCERTIFICATE`.
- A8. No configured value appears in any exception message, preflight line or log line on any path. A test with
  a `SYNTHETIC_` sentinel value checks every error path, including the printed preflight line.
- A9. When both prefixes come from the environment, no `.env` file is opened.
- A10. Tests are isolated from the developer's shell and `.env`: every test clears `O3_*` / `AURA_*` from the
  environment and points the `.env` lookup at a temporary folder (vault:
  `pydantic-settings-env-file-leaks-local-dotenv-into-tests`).
- A11. README, AGENTS.md and `.env.example` describe the precedence, the literal environment values and the
  `ingest-dicom` scope, and `tests/test_docs_commands.py` pins them.
- A13. `PY_O3_SETTINGS=environment`: with both prefixes in the environment, the result equals A1. With one
  prefix missing from the environment, `ConfigError` names that prefix even when a `.env` supplies it, and no
  `.env` is opened. Any other value of `PY_O3_SETTINGS` raises `ConfigError` with a fixed message that does not
  echo the value.
- A14. The load-aria header prints the source line for each opened connection: write run (Aura and O3) and dry
  run (Aura only), for environment and `.env` sources.
- A15. Under `AUTH=INTEGRATED`, a config without `USERID`/`PASSWORD` (absent, a bare `.env` key, or empty in
  either source) builds a Trusted_Connection string without UID/PWD. Under `AUTH=SQL`, their absence or
  emptiness still raises.
- A16. An empty optional key in the environment yields the default (`ENCRYPT=yes`,
  `TRUSTSERVERCERTIFICATE=no`).
- A12. A missing or empty key reaches load-aria's stderr as the preflight line with the key name and source,
  not only `(ValueError)`. Any other connection failure still prints only its class name.

### Part B

- B1. `--run-id` without `--run-record`, or the reverse: exit 2, fixed message, nothing written, preflight not
  run.
- B2. An invalid `--run-id` (pattern, trailing `.`, device name): exit 2 with a fixed message that does not
  contain the value.
- B3. `--run-record` equal to `--report`, `--private-report`, `--mrn-file` or the exclusions file: exit 2 with
  the existing "must be different files" message, naming the first colliding pair in the stated order.
- B4. A completed write run, a completed dry run and an aborted run each produce a record that validates with
  the vendored `run_record.py` (`load_run_record` on the written file), with the field values listed under
  Content.
- B5. `counts` and `reasons` match the `--report` file of the same run (cohort size, patients
  read/committed/refused, internal and database errors; refusals as `refused`, skips as `skipped`).
- B6. The record contains no MRN, name or other value from the `--private-report`, `--mrn-file` or
  `--exclusions` inputs (a test with `SYNTHETIC_` MRNs searches the record bytes for each).
- B7. A run-record failure, whether an `OSError` or any other `Exception` while building or writing it, prints
  `Error: cannot write the --run-record file (<ClassName>)` and exits 1. `--report` and `--private-report` are
  still written.
- B8. Without the two flags, output files, console output and exit codes are unchanged. Existing tests stay
  green without edits, except tests that assert the old "in the .env file" message text, which A12 changes.
- B9. The record is written atomically: if the write fails part way, there is no file at the target path and
  no temp file is left behind.
- B10. Both timestamps match the contract's `...Z` format; `started_at` is taken before the preflight; and
  `finished_at >= started_at` holds even when the wall clock steps backwards during the run (a test with a
  stepped clock).
- B11. The vendored contract copy validates its own samples (the valid ones pass, the invalid ones fail with
  their expected messages), and `forbidden_char_count() == FORBIDDEN_CHAR_COUNT`.
- B12. README and `tests/test_docs_commands.py` document both options, the record and the exit-code behaviour.
- B13. `pyproject.toml` and `uv.lock` give version `0.2.0`, and the record's `tool.version` equals it.
- B14. A missing or invalid package version exits 2 with a fixed message, before the private report is
  claimed and before the preflight.

## Failure handling

- Missing or empty connection settings: `ConfigError` naming the key and source, printed by the preflight
  (exit 2).
- Bad option combination, run id or package version: exit 2 before anything is opened (surfaced).
- Record build or write failure: exit 1, the other reports still written (surfaced).
- Interrupt or crash before `run_load` returns: no record, exit 1. The conductor stores a failure.
- Interrupt during `run_load`: `run_load` already turns it into an aborted report, so the record says
  `aborted` and the run exits 1. A record never says `completed` for an interrupted run (vault:
  `status-file-finally-reports-interrupted-run-as-ok`).

## Delivery and validation

- py_o3 CI (required checks) green. The PR stops before merge. The owner merges, then tags `v0.2.0` and names
  the tag in rt-warehouse #12.
- After the tag, rt-warehouse #15 pins `py-o3` at `v0.2.0`. Owner-run checks with environment-only settings and
  the conductor's arguments:
  - a dry run, which proves the Aura settings and the record;
  - a small write run (`--limit` or `--mrn-file`) against a test or QA O3, which proves the O3 settings. A
    dry run never opens O3.

## Conductor-side follow-up (rt-warehouse, not this spec)

One small rt-warehouse issue (owner, Q11). It covers:
- the worker checking that `record.tool.name == "py-o3"` and `record.command == "load-aria"`;
- setting `PY_O3_SETTINGS=environment` for the load role (also noted on #15);
- a note that an exit-0 run advances the watermark past patients it refused. An incremental `--since`
  re-selects them only if they change within 7 days, otherwise on the next full run.

## Owner decisions (2026-12-23)

1. One PR for both issues. `/dev` stops before merge; the owner merges and tags `v0.2.0`.
2. No record on usage, preflight or early-interrupt failures (parity with `--report`).
3. Host UTC clock for `started_at`, monotonic elapsed time for `finished_at`.
4. `reasons` holds refusals (`refused`) and entity skips (`skipped`) only.
5. The record is hand-built in py_o3; the validator is vendored into tests only.
6. An empty required key in the environment raises; `.env` is unchanged.
7. A source line in the header, and the `PY_O3_SETTINGS=environment` switch.
8. `USERID`/`PASSWORD` are not required under `AUTH=INTEGRATED` (reverses #83 for Integrated only; the
   Integrated cases of the #83 test change accordingly).
9. An empty optional key in the environment counts as unset.
10. Six counts only.
11. One rt-warehouse issue for the conductor-side follow-up.
12. The record is still written when the `--report` write failed.
