# Findings: #258 PR 1 (coded predicate split, shared O3 probes)

- Spec: `docs/specs/2026-12-19-coded-hardening-258-pr1.md`
- Plan: `docs/plans/coded-hardening-258-pr1/plan.json`

Subagents read this file before exploring. When a task is done, append short findings under `## <task-id>`, and never
rewrite what is already here.

## Summary

- **task-01.** A standard values list that holds only placeholders ("Reference System..." / "Current ICD standard...")
  is no longer coded. The column keeps its `...Id` name and its String type, with no `varchar(32)` and no lookup FK.
  - There is one predicate, three functions in `src/base/o3_standard_value.py`: `is_placeholder_value`,
    `has_standard_values` (the naming predicate) and `is_coded`. Every consumer derives from them.
  - Migration fallout: the real 0001 `DiagStaging.PrimaryICDCodesWhenTreatingSecondaryId` copy toggle becomes a column
    rename.
- **task-02.** A new driver-free `src/sql/o3_probes.py` holds the step functions `check_version`, `check_visible`
  (Patient, then the lookup) and `check_coded_fk` (the FK must reference `NumericCode`). load-aria's preflight composes
  them.
- **task-03.** ingest-dicom uses the same steps through `O3Writer.schema_refusal()`: SHA only, no `phi_allowed`. It
  now prints the `MSG_O3` frame when the O3 connection fails.
- **task-04.** The docs.

## Verified before kickoff (orchestrator)

- **Coded counts** (MSSQL `coded_columns`) are measured at base and simulated after:
  - raw 2026 non-clean: 248 -> 236 (clean 236);
  - 2025 `_Fixed` non-clean: 162 -> 161;
  - packaged 2026 `_Fixed`: 218 in both modes.
- **Every placeholder-only attribute** across `_BUILDABLE` raw has `column_data_type == 'String'`, so its column is
  `varchar(max)` / `text`.
- **The simulated real 0001 script**, with the pair moved to `renames.columns`:
  - its catalog guard lists `('DiagStaging', 'PrimaryICDCodesWhenTreatingSecondaryId', 'varchar', -1, NULL, NULL, 1)`,
    so a #257-built database (`varchar(32)` plus FK) stops at the guard;
  - the rename itself is a bare `sp_rename`.
- **No release pair in `_PAIRS`** produces a same-name toggle under the new predicate.
- **The simulated draft** (2025 `_Fixed` -> 2026 `_Fixed`, `--phi-allowed`) moves only that one entry from `toggles`
  (12 -> 11) to `renames.columns` (6 -> 7). Real 0001 has no `relabels` section, and none is added.
- **`test_ac7` `due`** stays 12: renames are now 7, and no copy is seeded.
- **Base DDL at `273f101`** (scratchpad `base_ddl/`, not committed), default build `--clean --phi-allowed
  --include-patient-hash`:
  - MSSQL sha256 `ec217f34413e552e3d795894d145d5f21b2274cea16932d79b795d4a6ad3f62f`
  - PSQL sha256 `f109d531e8d2f83b97731e04a428f08b8ffa0c71aabc60bf57efddb3c3bb1aa5`

  The non-clean DDL of each `_BUILDABLE` schema was captured too. At head, the non-clean diff must be only the
  placeholder-only columns' type lines and their FK statements.

## Guardrails

- **One venv per worktree.** Use `UV_PROJECT_ENVIRONMENT=<local-disk>/.venvs/py_o3-258-<task-id>`, set in the shell
  only (`uv sync --extra dev` once in the task worktree). Never use the shared `py_o3` venv, and never write the path
  into a tracked file.
- **Before pushing anything that reads generated DDL**, run the suite as
  `uv run --extra dev python -X utf8=0 -m pytest` with `PYTHONUTF8=0`.
- **2025 DDL goldens are never edited.** Decisions fixtures change only through `migration-draft`, and real 0001 only
  by the one-entry move.
- **SYNTHETIC_/FAKE_ data only.** Messages are fixed text.
- **No local Docker.** The `*_mssql.py` and `test_integration.py` tests must at least collect locally.
- **Vault:** [[two-validators-define-valid-differently-derive-dont-duplicate]].

## task-02

- **Files:** `src/sql/o3_probes.py` (new), `src/aria_load/preflight.py`, `src/dicom_ingest/coded_values.py`,
  `tests/test_o3_probes.py` (new), `tests/aria_load/{test_preflight,aria_fakes}.py`, `tests/test_aria_load_mssql.py`,
  `tests/test_dicom_o3_writer.py`, `tests/test_docs_commands.py`, `README.md` (preflight table and the read-access
  paragraph only).
- **o3_probes** is driver-free (a subprocess test pins `pyodbc not in sys.modules`). Public names: `PACKAGED_SCHEMA_FILE`,
  `expected_schema_sha256`, `PHI_FLAG`, `CODED_FK_PARENT_TABLE`, `VERSION_SQL`, `VISIBLE_SQL`, `CODED_FK_SQL`,
  `MSG_O3`, `MSG_VERSION_READ`, `MSG_VERSION`, `MSG_PHI`, `MSG_NOT_VISIBLE`, `MSG_CODED_FK`, and the steps
  `check_version(cursor, expected_sha, require_phi)`, `check_visible(cursor)`, `check_coded_fk(cursor, column)`.
  task-03 composes ingest from these: version (`require_phi=False`), visible, coded FK. The ingest writer still holds
  its own `_CODED_FK_SQL` and `CODED_FK_LOOKUP_TABLE` until task-03 removes them.
- **Coded-FK SQL** now joins `sys.columns rc` on `fkc.referenced_object_id`/`referenced_column_id` and binds
  `foreign_keys.LOOKUP_KEY_COLUMN` (`NumericCode`) last. The four `?` bind in text order: parent, lookup, column,
  referenced column. The join to the lookup's column is also why the lookup must be visible for the FK step to pass.
- **Visibility** runs `OBJECT_ID(?, N'U')` for `Patient`, then `foreign_keys.LOOKUP_TABLE_NAME`; an error, no row or 0
  returns `MSG_NOT_VISIBLE` for that table. The lookup is not queried once `Patient` fails.
- **preflight** keeps `CODED_FK_ATTRIBUTE`, `CODED_FK_PARENT_TABLE` (alias), `SCHEMA_FILE`/`PHI_FLAG`/
  `expected_schema_sha256` (aliases) and re-exports every shared message by assignment. It no longer defines
  `_VERSION_SQL`, `_CODED_FK_SQL` or `CODED_FK_LOOKUP_TABLE`. `_SIDECAR_SQL` and `_CLOCK_SQL` stay there.
- **Fake cursor** (`aria_fakes.FakeCursor`): an answer may now be a callable of the bound params. `o3_answers` has
  `invisible=<table name>`; the `OBJECT_ID(?` needle sits after `sys.foreign_keys` (the coded-FK SQL also contains it)
  and before the generic `OBJECT_ID` (the sidecar statement has a literal name and no parameter). A test that overrides
  the generic `OBJECT_ID` needle (the clock test) now answers the visibility statement too, which is harmless.
- **Container test** `test_a_login_with_no_permission_on_the_lookup_gets_the_not_visible_message` creates a `FAKE_`
  login (`CHECK_POLICY = OFF`), a user in the O3 database, `GRANT SELECT` on `O3SchemaVersion`, `Patient`,
  `AriaSourceKey` only, expects `MSG_NOT_VISIBLE` for `StandardValuesLookup`, grants the lookup, expects a pass, then
  `DROP USER` and `_drop_login` (a copy of the `test_o3_writer_mssql.py` helper; the module collects locally, 39 tests).
  It has not run: no Docker here.
- **Gotchas:**
  - A Python text-mode `open(..., 'w')` on Windows writes CRLF into LF files; write with `newline=''`/`'\n'` or
    convert back (`.gitattributes` is `eol=lf`).
  - `tests/test_repo_hygiene.py::test_no_tracked_file_names_a_windows_user_profile` fails on this branch because
    `findings.md` (Guardrails), `plan.json` and the spec name the venv path a user-profile path literally (fixed in 73473d7).
    It is not caused by task-02 code; those three lines need a placeholder (orchestrator).

## task-01

- **Files changed.** `src/base/o3_standard_value.py` (the three functions), `o3_attribute.py`, `attribute_to_column.py`,
  `foreign_keys.py` (docstring), `api/standard_value_codes.py`, `api/data_model.py`, `migrations/diff.py`,
  `etl/pipeline/loader.py`, `aria_load/rows.py` (docstring); the new `tests/test_coded_predicate.py`; edits to the
  attribute, golden, coded-FK, standard-value-codes, migration (diff, decisions, script, mssql) and 2026 DDL tests;
  the regenerated expected draft and the one-entry move in real 0001.
- **Decisions.**
  - `has_standard_values` and `is_coded` take the attribute and read `standard_values_list` only; `is_coded` reads
    entries with `str(value)`. They are module functions because tests mock attributes with `MagicMock`.
  - `diff._code_index` skips columns that are not coded, so a placeholder-only column's placeholder never counts as a
    relabel. `ColumnDef.values`/`codes` are unchanged for such a column; only `coded` flips.
  - Real 0001: the PrimaryICD entry sits where `migration-draft` puts it (between DVHCurve and PatientInformation).
    Parsed-JSON diff against the old 0001: only that move and `decision: rename`.
- **Gotchas.**
  - `6 + 11 + 7` and `7 + 10 + 7` are both 24, so the `test_real_guard_lists_every_decided_column...` pin passes
    before and after; it was changed only so its terms say what they count.
  - `tests/test_o3_2026_ddl.py` takes `server` as a string ("mssql"/"psql"), not a `SupportedSQLServers` value;
    map it before `get_dialect`.
  - `tools/fix_o3_schema.py` has its own `REFERENCE_PREFIXES = ("Reference System", "Current ICD standard")`. It works on
    raw JSON text, is outside this task's files and was left alone; it is a second placeholder wording to keep in sync.
  - Local run order: container-only modules (`*_mssql.py`, `test_integration.py`) only collect here (119 tests
    collected with `--collect-only`).

## review-group-1 (task-01, task-02; 73473d7..c1bfc21)

Verdict: PASS (no BLOCKING). Full suite on c1bfc21: 5486 passed, 107 skipped. Default DDL (AGENTS.md flags) sha256 equal
to base 273f101 for MSSQL and PSQL; non-clean DDL differs only by placeholder-only columns varchar(32) -> varchar(max)
(nullability kept) and their coded FK lines.
- W1 tests/test_aria_load_mssql.py:530-531 positive control (coded-FK probe under a SELECT-only login) unproven until
  integration.yml.
- W2 tests/test_aria_load_mssql.py:505-509 CREATE LOGIN runs before the try; a failed connect leaks the login.
- W3 tests/test_attribute_to_column.py:500 test_creation_text_is_rendered_from_spec gates on
  len(standard_values_list) == 0, so placeholder-only columns skip the type-map assertion; use `if not is_coded(attr)`.
- N4 no container negative for NumericCode (FAKE_NotACol -> 0); N5 tests/test_standard_value_lists.py:42 `coded` names
  the naming predicate; N6 tools/fix_o3_schema.py keeps its own REFERENCE_PREFIXES (startswith, raw JSON); N8
  o3_probes.py:3-4 docstring overstates its imports; N9 column_name_for parameter shadows has_standard_values; N10
  _drop_login duplicated; N11 AGENTS.md coded bullet (task-04).

## task-03

- **Files:** `src/dicom_ingest/o3_writer.py`, `src/dicom_ingest/cli.py`, `tests/test_dicom_o3_writer.py`,
  `tests/test_dicom_ingest_cli.py`, `tests/test_o3_writer_mssql.py`, `README.md` (the ingest-dicom probe bullet only).
  Same set as the plan's `files`.
- **Writer.** `O3Writer.check_coded_schema` is gone. `schema_refusal() -> str | None` opens one connection, takes a
  cursor, and returns `check_version(require_phi=False) or check_visible or check_coded_fk('SexAtBirthId')`; the
  `finally` rolls back and closes as before. `o3_writer` keeps only `CODED_FK_PARENT_TABLE` (an alias of the
  `o3_probes` one) and `CODED_FK_COLUMN`; `_CODED_FK_SQL` and `CODED_FK_LOOKUP_TABLE` are removed. The expected SHA is
  computed per call from `o3_probes.PACKAGED_SCHEMA_FILE` (a dry run never reads the file).
- **CLI.** `CODED_SCHEMA_REFUSAL` is replaced by `refusal(message)` (`Error: <message>. Nothing was written`). The lazy
  import, `create_connection` and `schema_refusal()` sit in one `try`; the `except` only builds
  `MSG_O3.format(error_class=type(exc).__name__)` and the print and `return EXIT_ABORT` happen after it, so nothing
  is chained (a test records `sys.exc_info()` inside `refusal`). A missing `pyodbc` module therefore prints
  `ModuleNotFoundError`, not `ImportError`.
- **README.** The ingest refusal list holds the five messages in backticks (`<Table>`, `<ClassName>` placeholders);
  `test_the_readme_lists_every_message_ingest_can_print` renders `o3_probes` messages and checks each.
- **Tests.** The CLI fake cursor answers `VERSION_SQL`, `VISIBLE_SQL` (by the bound table) and `CODED_FK_SQL` by
  identity; `FakeMSSQL` has `version_rows`, `invisible`, `fail_on`, `cursor_error`, `create_error`. The writer tests
  use `probe_conn()` in `test_dicom_o3_writer.py`, which answers the two visibility queries one after the other
  (their statement text is identical; the coded-FK statement also contains `OBJECT_ID`, so its key is matched first).
- **Container test** `test_a_login_with_no_permission_on_the_lookup_gets_the_not_visible_message` in
  `test_o3_writer_mssql.py` creates the FAKE_ login inside the `try` (flags track what was created), grants
  `O3SchemaVersion` and `Patient` only, expects `MSG_NOT_VISIBLE` for the lookup, grants it, expects None; `finally`
  drops the user, then `_drop_login`. The two probe tests call `schema_refusal()`. Not run (no Docker here); the module
  collects locally.
- **Gotchas.** `export UV_PROJECT_ENVIRONMENT` does not persist between bash calls here; without it `uv run` creates a
  `.venv` in the worktree. ruff SIM300 rejects `PROBE_SHA == o3_probes.expected_schema_sha256()` ordering.

## review-group-2 (task-03; 863ac6b)

Verdict: PASS (no BLOCKING); 216 targeted tests pass, container module collects, ruff clean.
- W1 README.md:712-713 says the ingest login needs read access to StandardValuesLookup and Patient; it now also reads
  O3SchemaVersion (an ingest-only login without it aborts with MSG_VERSION_READ). Add O3SchemaVersion.
- W2 dicom_ingest/cli.py:224 the one try (as criterion 4 asks) reports any fault inside it, e.g. a missing packaged
  schema file (FileNotFoundError in expected_schema_sha256) or a bug in schema_refusal, as "cannot open the O3
  connection (<Class>)"; before, such faults printed "ingest failed (<Class>)". Accepted against the spec; known limit.
- N1 tests/test_o3_writer_mssql.py:227 a redundant `!= MSG_CODED_FK` assert opens an extra connection. N3
  test_dicom_o3_writer.py probe_conn keys on SQL substrings (exact-statement test backs it). N4 ingest refuses a
  database built from any other schema file (SHA only, as decided).

## task-04

- **Files.** `README.md`, `AGENTS.md`, `src/Resources/migrations/README.md`, the new
  `tests/test_container_test_names.py`. `tests/fixtures/ddl/README.md` is unchanged: it does not describe the coded rule.
- **README.** The "Coded columns" section gains a paragraph: in a non-clean build a placeholder-only `...Id` list is not
  coded (no FK) and is `varchar(max)` / `text` even where a clean build is numeric; mixed lists stay coded; the default
  build is unchanged; an older non-clean database is rebuilt and the real 0001 step stops at the catalog guard on such a
  column. Wave review W1: the ingest-dicom read-access sentence now names `O3SchemaVersion` (with the abort text), and
  the load-aria section says ingest also reads it.
- **AGENTS.md.** The coded bullet names `has_standard_values` (naming), `is_coded` (coding) and `is_placeholder_value`,
  says an `Id` suffix no longer implies coded in non-clean builds, and that the probe separates "not visible" (grant
  SELECT) from "rebuild". The tree lists `sql/o3_probes.py`, `test_coded_predicate.py`, `test_o3_probes.py` and
  `test_container_test_names.py`. The rt_dvh marker lines are untouched. (Review N11.)
- **migrations README.** One sentence at the start of "Coded columns store O3 codes".
- **Test.** `test_container_test_names.py` walks the four container modules with `ast`, binds `import x`,
  `import a.b as c` and `from pkg import module` to the imported src module, resolves each `<alias>.<name>` chain (also
  inside functions) with `hasattr` until it leaves module objects, and checks each `from module import name`. Self-tests
  cover a missing attribute in a function body, a missing from-import name, `as` and dotted aliases, and non-src imports.
  It also asserts that the four modules and `scripts/mssql_integration.sh` (heredocs included) name none of
  `CODED_FK_LOOKUP_TABLE`, `_CODED_FK_SQL`, `CODED_SCHEMA_REFUSAL`, `check_coded_schema`, and README.md/AGENTS.md neither.
  The "is gone" tests in `test_dicom_*`/`aria_load/test_preflight.py` still name them on purpose, so the grep is not
  widened to all of `tests/`.
- **Known limit.** An alias rebound locally to something else is still resolved as the module (no scope analysis).

## review-group-3 (task-04; 6ad692f)

Verdict: PASS (no BLOCKING). W1 README "the default --clean build is unchanged" (--clean is not the CLI default); W2
README load-aria read-access paragraph omitted O3SchemaVersion/AriaSourceKey for load-aria; N1 AGENTS.md probe wording
put O3SchemaVersion under "not visible"; N2 README "the real 2025 to 2026 migration step" vague; N3 README:104/:568 old
coded definition; N4 container-name checker limits (string patch targets, class attributes, tests.* helpers).

## review-integration (PR #261, seams + spec axis, head 6ad692f)

Verdict: PASS, every plan criterion met, seams consistent; CI and integration green on 6ad692f (86 container tests, both
FAKE_ login tests ran: settles group-1 W1). S1 README:104 coded definition contradicts the non-clean paragraph
(= g3-N3); S2 two long AGENTS.md lines; S3 PR body inaccuracies (PSQL differs only by FK lines; "merged tasks 01+02"
wording); S4 o3_attribute.py:70 third copy of the 'Reference System' wording (extraction, not coded).

## review-loop-pass-1 (PR #261)

- /code-review high: 1 finding (cr-1, "important"): tests/test_container_test_names.py imports src modules that import
  pyodbc, so a host without libodbc errors instead of skipping. Classified trivial (one line in a file the PR adds; the
  existing test_preflight imports pyodbc the same way), not BLOCKING.
- Spec axis + integration (Opus): no BLOCKING.
- Trivial fixes in 375446a: cr-1, s-1/g3-N3, g3-W1, g3-W2, g3-N1, g3-N2, S2 (coded bullet re-wrapped), g1-W2, g1-W3,
  g1-N8, g2-N1. S3: PR body edited.
- Deferred: #262 (g2-W2, g1-N4, g1-N5, g1-N6 + S4, g1-N9, g1-N10, g2-N3, g3-N4).
- No BLOCKING fix made, so no verification pass. Round CLEAN.
