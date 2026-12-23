# Plan review: 272-deferred-findings

One fresh-context Opus reviewer (read-only), 2026-12-23. Lenses: scope, engineering, DX (lightly: library name
functions, migration refusal docs). Design skipped: no task changes anything a person sees or operates.

| Lens | Task | Finding | Severity | Edit applied |
|---|---|---|---|---|
| Scope | plan | Orchestrator steps of the spec's Delivery section (AC11/AC19 diffs, AC15 mutation check, AC18 both UTF-8 modes, integration label and gate, early PR, merge-gate text, SP-2 issue, `Closes #272`) not in plan.json | BLOCKING | `metadata.orchestrator_steps` lists each, with commands |
| Eng | task-03 | D3 breaks `tests/test_value_tables.py:116-117` (pins `INT` on both servers), file not in task-03 | BLOCKING | file added; criterion pins INTEGER on PSQL, INT on MSSQL |
| Scope/Eng | task-03 | "parent's identity rule" open: `identity_column()` returns a full definition, no name accessor; a new protocol member would break custom dialects (#93) | BLOCKING | criterion: `identity_column(parent).split()[0].strip('"[]')` as rows.py does; private helper allowed; protocol unchanged |
| Scope | task-03/04 | findings path unnamed; new findings file created by no task | WARNING | findings.md created now; added to task-03/04 with the path in their byte-identity criteria |
| Eng | task-04 | M2 owned-name source, PatientIdentifierHash conditionality, `UQ_AriaSourceKey_*` wildcard open | WARNING | criterion: existing symbols only; PatientIdentifierHash included unconditionally and pinned |
| Eng | task-04 | `drops` only exists in `foreign_keys()` at assembly; M2 placement open | WARNING | criterion: runs at end of `_plan_value_tables` after the unchanged kept/added check; FK set = old FKs minus `self.foreign_keys()[0]`; deterministic order |
| Eng | task-02 | vault traps only in test_approach; History assertion can pass by coincidence | WARNING | criterion: FAKE_ seed HistoryUser, direct History read, ValidFrom == ValidTo, writer user, seeded spelling; separate batches for cleanup |
| Eng/DX | task-03/05 | AGENTS.md "Build-time name checks" and `ddl_commands` Raises docstring stale after SP-3 | WARNING | task-03 updates AGENTS.md sentence; task-05 updates the docstring |
| Eng | task-05 | widening could be read as "register more names" | WARNING | criterion: registered names unchanged; only the value-table condition and early return go |
| DX | task-04 | `src/Resources/migrations/README.md` refusal list lacks M1/M2 | WARNING | file added; one bullet each |
| Eng | plan | branch base f576c16 behind origin/master 8feb01d (#273) | WARNING | fast-forwarded before commit |
| Scope | task-06 | T4 needs the literal (128 = 79 + 49, same with and without clean) | WARNING | `count == 128` in the criterion |
| Scope | task-06 | behavioural no-cache test is `test_no_cached_result_survives_a_flag_change` (~122), before the hasattr test | NOTE | named in the criterion |
| Scope | task-04 | "AC20" in T2 means #270's AC20 | NOTE | criterion says "#270 AC20 catalog-guard tests" |
| Eng | task-05 | matrix cost ~20 s for 96 builds; no marker needed | NOTE | none |
| Eng | task-05 | D4 reserved names should be recorded from the check, not re-derived | NOTE | criterion added (cheap) |
| Eng | task-04 | targets not compared with objects the step adds (added tables, created VTs) | NOTE | outside the spec; follow-up candidate for the hardening issue |

Lens notes: scope traced every #272 item and every spec decision to a task criterion or orchestrator step; engineering
found no file overlap within groups, MSSQL byte identity preserved (`"int".upper() == "INT"`), CR-2 correct under a CI
collation, MemoryO3 enforcing a byte-exact PK so only container tests prove the collation case; profile rules reflected;
no PHI path change.

## Re-review 1 (fresh-context Opus, engineering + touched scope): no BLOCKING

| Lens | Task | Finding | Severity | Edit applied |
|---|---|---|---|---|
| Eng | task-04 | `AK_NumericCode`, `O3SchemaVersion`, `AriaSourceKey` have no reusable symbol (the only AriaSourceKey constant is in aria_load) | WARNING | the three literals allowed, each pinned equal to the DDL name; PatientIdentifierHash source named exactly; no aria_load import |
| Scope | task-06 | new test modules of task-03/05 could import from tests.test_migration_diff, outside task-06's files | WARNING | task-03 and task-05 criteria forbid that import |
| Eng | orchestrator | AC11/AC19 step vague; master side could run branch code via the editable install | WARNING | step spells out `_generated('real')`'s calls and PYTHONPATH=<checkout>/src per side |
| Eng | task-03 | rows.py reference inexact | NOTE | reference dropped |
| Eng | task-03 | docstring and AGENTS.md say `INT` for the value table's parent id | NOTE | criterion added (cheap) |
| Eng | task-04 | an M2 test on a kept parent's value table trips the kept/added check first | NOTE | criterion: M2 tests use unchanged objects |
| Eng | plan | task-03 writes the SP-3 AGENTS.md sentence without depending on task-05 | NOTE | task-05 added to task-03 depends_on (groups unchanged) |

## Advisor pass (last gate)

- SP-3 run against the existing tests: one conflicting test found and decided by the user (task-05 inverts it).
- AC11/AC19: baseline hashes captured on `8feb01d` (`gen_byte_identity.py`, recorded in findings.md); tasks 03/04 and
  final verification compare against them instead of diffing a master checkout.
- task-04: M2 fixture reachability (case variant or cross-kind) added to the criterion.
- Orchestrator step: file the M2 "targets vs added objects" NOTE in the deferred-findings issue at Step 2.9.
- Spec mirrored the plan-only decisions (owned-name sources, PatientIdentifierHash unconditional, identity
  extraction, migrations README bullets, AGENTS.md SP-3 sentence, the 128 count, the MSSQL case decision).
