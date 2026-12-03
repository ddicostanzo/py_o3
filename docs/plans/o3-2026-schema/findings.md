# Findings: O3 2026-11-06 schema support

Spec: `docs/specs/2026-12-02-o3-2026-schema.md` (REVIEWED). Plan: `docs/plans/o3-2026-schema/plan.json`.
Read both before exploring. Append your notes under `## <task-id>` (append only).

## Summary

Feature A makes py_o3 work on O3 schema 2026-11-06 end to end:
- the raw file plus a script-built `_Fixed` copy (`tools/fix_o3_schema.py`);
- generator support: GUID type, reserved-word quoting, the `No, Default to EqualTo` nullability, a widened lookup
  value column, and the `O3SchemaVersion` table;
- the writer on the 2026 columns: `CumulativeDVH`, `ComparisonTypeId '='`, `RTPlanningStructure`
  Name/LocInstName, and `DicomStructureSetUID`;
- the ETL loader using DDL column names, with 2026 as the default everywhere;
- container verification for 2025 and 2026 on SQL Server and PostgreSQL.

Feature B (migrations) is out of scope.

## Guardrails for every task

- **Commits:**
  - The pre-commit hook refuses more than 5 staged files, so commit in batches.
  - `scripts/` is gitignored; use `git add -f scripts/mssql_integration.sh`.
  - `tools/` is tracked.
- **PHI:**
  - No MRN, UID, ROI name or path in log lines.
  - Synthetic data uses `SYNTHETIC_`/`FAKE_` or lives under `tests/fixtures/`.
  - Never edit `src/Resources/dvh_templates/`.
- **Temp files:**
  - Create temp dirs with `mktemp -d`.
  - Never delete anything under `/tmp/claude-<uid>` that you did not create; the tmp-guard hook enforces this.
- **Tests:** `uv run --extra dev pytest -q --tb=short`. Integration tests skip unless `PY_O3_IT_MSSQL_HOST` is set;
  `scripts/mssql_integration.sh` sets it inside the containers.
- **Facts verified during design** (ephemeral containers, 2026-12-02):
  - SQL Server 2022 loads the 2025 `_Fixed` DDL: 56 tables, 55 FKs.
  - SQL Server 2022 loads the stubbed 2026 `_Fixed` DDL with the lookup: 76 tables, 74 FKs, 1127 lookup rows. This
    holds once `StandardValueItemName` is 1024 wide; no `sqlcmd -I` is needed.
  - Lookup INSERTs are chunked at 100 rows.
  - The CLI emits the PatientIdentifierHash FK and the next FK on one line, so count occurrences, not lines.
- **Vault notes:**
  - [[same-batch-alter-add-column-invisible-to-later-statement]]
  - [[temporal-history-table-test-and-teardown-traps]]
  - [[on-update-cascade-multiple-cascade-paths-msg-1785]]
  - [[mssql-server-image-doubles-as-pyodbc-test-client]]

## Orchestrator carry-over (advisor, plan gate)

- **Squash merges:** tasks 03, 04 and 07 touch more than 5 files, so after `git merge --squash`, unstage and commit
  in batches.
- **After any Step 2.9 fix:** re-run `scripts/mssql_integration.sh` before merging.
- **Step 2.9:** also file the spec's deferred hardening issues:
  - ETL first-key-element table;
  - the conformance regex and GUID columns;
  - the lookup sanitizer blanking operators;
  - the 2025 duplicate NumericCode `O3_0030070_00015`.

## task-01

- Precondition `git diff --quiet b58a6a8 HEAD -- src` passed; no file under `src/` changed.
- Generated the four golden 2025 `_Fixed` DDL files (MSSQL/PSQL, with and without `--clean`, all with
  `--include-lookup`) into `tests/fixtures/ddl/`. Each command was run twice into a `mktemp -d` dir and `cmp`
  showed identical bytes, so output is deterministic.
- `--clean` prints a UserWarning on stderr ("Setting value data type to string for attribute: ...HPV status");
  harmless, but redirect stderr if a later test compares CLI output streams.
- Clean and non-clean files differ (first diff at line 84 of the MSSQL file), so both variants are worth keeping.
- Commands and source commit are recorded in `tests/fixtures/ddl/README.md`.
