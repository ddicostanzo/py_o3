# Findings: PostgreSQL trigger-based history (#44)

Spec: `docs/triage/44-psql-history.md` Option A and the #44 triage comment. Plan: `plan.json` (5 tasks).

## task-01 / task-02
- `PSQLDialect.history_preamble()` emits three plpgsql functions (stamp, name-based capture, no-truncate);
  `table_suffix(T)` emits `;` + `<T>History (LIKE <T>)` + `ValidTo` + three triggers. MSSQL returns `""`; MSSQL DDL is
  byte-identical to master (checked for 2026 _Fixed with every flag).
- The dollar-quote tag is `$o3$`, not `$$`: the capture body contains `$1` and `%1$s`.
- The CLI puts the preamble first; it contains no `CREATE TABLE` / `FOREIGN KEY` text, so the integration script's
  grep-based expected counts stay right.

## task-03
- Golden PSQL files unedited; the test strips the preamble and each history block (asserting it equals the dialect's
  text for that table) and requires exactly 56 blocks.

## task-04
- `pglast` 8.9 (libpg_query) installs as a wheel on Windows / Python 3.13. `parse_plpgsql` does NOT check SQL
  expressions inside the body (`NEW.x := ;` is accepted), so the test also parses each embedded expression and the
  rendered dynamic INSERT with `parse_sql`.
- pglast folds unquoted identifiers to lower case in `relname`; the tests compare lower-case names.
- O3_20240918 is not buildable by the DDL CLI ("Decimial" data type), raw or `--clean`; the buildable list is the six
  2025-2026 schemas.
- Gotcha (#80): the API-only individual standard-value tables (`create_individual_standard_value_tables`, never in
  the CLI DDL) have names up to 69 characters. 8 of the 2026 _Fixed `<T>History` names exceed 63 bytes and 3 collide
  with a base table name after PostgreSQL truncation. The test pins the count; the shortener belongs to #80.

## task-05
- Lifecycle checks run on StandardValuesLookup in the 2026 load (no FKs to it, synthetic `SYNTHETIC_` values). The
  SQL in the new script lines was parsed with pglast after substituting sample values (17 statements); the script
  passes `bash -n`. Not run against PostgreSQL here (no Docker).

## review-loop-pass-1
BLOCKING, fixed: (1) the Python API path (create_tables + write_sql_to_text) had no preamble, so PSQL DDL built that
way failed at the first trigger: new `api.workflow.history_preamble(sql_type)`, used by the CLI and the README
example; (2) an older transaction updating a newer committed version stored a backwards period silently: the capture
trigger raises serialization_failure (SQL Server error 13535 parity); (3) `TG_ARGV[0]::regclass` resolved through
search_path, so a temp table could capture audit rows: resolved in TG_TABLE_SCHEMA; (4) `<T>History` names over 63
bytes truncated onto their own base table (API individual standard-value tables): `PSQLDialect.history_table_name`
shortens them deterministically (47 chars + `_` + 8 hex of SHA-256 + `History`). Also fixed: the 63-byte test now
measures DDL text (the parser had already truncated), per-column jsonb re-evaluation, two integration checks that
could pass on failure (history count from the file; "as of now" swallowing a psql error), and a concurrency check
in the integration script. Deferred and filed: history-table protection, as-of index, Protocol member note.
