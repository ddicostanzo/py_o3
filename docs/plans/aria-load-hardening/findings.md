# Findings: load-aria hardening batch

Spec: docs/specs/2026-12-08-aria-load-hardening.md. Plan: docs/plans/aria-load-hardening/plan.json.

Summary: one PR closing #167, #168, #169, #174, #175, #183. Tasks: task-01 rules/rows (#167, #174); task-06 container
fixture runner + PatIDS on SQL Server (#169-7, #175-3); task-03 CLI path collisions, abort labels, internal-error exit
(#168); task-02 docs hygiene (#169 1-6); task-04 DWH column preflight (#183); task-05 PatIDS coverage tests (#175 1, 3).

Shared gotchas (read before starting):
- SYNTHETIC_/FAKE_ values only; no Windows user-profile or venv path in tracked files.
- Edit/Write turn \uXXXX escapes into literal characters; use chr() in tests; check diffs for non-ASCII bytes.
- Run tests with the task's own local-disk venv (UV_PROJECT_ENVIRONMENT), never a venv on the U: share.
- Each subagent appends under its own `## <task-id>` heading below; append only.

## Decisions Log
- No `sonnet-implementer` agent type in this session: implementers run as general-purpose agents on Sonnet.
- Groups serialised (README and base spec shared by tasks 01-04); only task-06 runs beside task-01.

## task-01
- `rules.has_dropped_energy(records)` shares `_energy_records`/`_is_dropped_energy` with `xrt_energy`; rows.py counts
  `xrt_energy <other>` only when the energy ends NULL. Intent/technique counts gated on the final column value;
  `facilities <other>` when a hospital name has no address entry. `FacilityMap.is_known`/`report_label` removed.

## task-06
- `tests/aria_load/sql_script.run_script(connection, sql)` (no pyodbc): NOCOUNT/XACT_ABORT preamble, nextset drain,
  rollback on error. Container PatIDS test sits before the changed-DWH-row section; uses SYNTHETIC_MRN_A.

## review-group-1
- No BLOCKING. WARNING: has_dropped_energy lacks NumPy sections; README/base spec facility-count wording (the count
  fires while RTCourse_Facility keeps the name). NOTE: energy count with an unknown-type record beside a dropped one is
  untested/wording; P 500 keV gives P001 (as specified; raise on #174 follow-up); README rewrap; task-06 title says
  #175 item 2 (criteria say 3). Orchestrator fixes the WARNINGs after task-03 merges. Container part needs the
  integration run.

## task-03
- `_first_collision` / `_same_file` in cli.py (normcase(resolve()) always; samefile only with non-zero inodes);
  runner `in_reader` flag splits ABORT_READ / ABORT_INTERNAL; `LoadReport.internal_errors`; exit 1 set beside the
  aborted code so both reports are still written.

## review-group-3 (task-03)
- No BLOCKING or WARNING. NOTEs: N1 `_resolved` misses ValueError (embedded NUL, programmatic argv only); N2 on an
  inode-0 share a hard link from --report to --mrn-file is not detected (PHI input could be truncated; candidate for
  the 2.9 round); N3 no symlink test; N4 README line 316 wrap; N5 README run-failed row could say the patient was
  committed.
- Group-1 note 8: task-06's plan title says "#175 item 2"; the criteria and test cover #175 item 3 (title not edited:
  plan titles are frozen).

## task-02
- Fixed.md regenerated with `tools/fix_o3_schema.py --raw ... --prior-raw ... --prior-fixed ... --out ...`; Fixed.json
  unchanged. test_line_endings pins working-tree bytes to HEAD, so the .md must be committed before that test passes.

## review-group-task-02
- No BLOCKING/WARNING. NOTEs: spec 5.7 rule 2 could say an all-reversed day counts as a no-billing day; SexAtBirth
  reason could say labels sex.json maps to NULL stay empty; `CodedMap.is_known` "False for a blank value" assumes no
  blank map key; §9 step 5 wording (two databases on one instance).

## task-04
- `preflight._dwh_checks(aura)` after the Aura open, before the dry-run return; `aria_fakes.dwh_answers(...)` is the
  healthy default in test_preflight `Env` and test_cli `World`.

## review-group-task-04
- No BLOCKING/WARNING. NOTEs: the probe leaves a read transaction open on the Aura connection (no rollback; harmless
  under READ COMMITTED; optional suppressed rollback for symmetry with `_o3_checks`); `_dwh_checks` docstring is
  Google-style (private); test pins one Aura statement.

## task-05
- Writer fake db moved to aria_fakes as WriterFakeDb/WriterFakeCursor/WriterFakeConnection with SIDECAR_SELECT,
  ADOPT_MARK, PATIENT_ADOPT; test_o3_writer collect count 106 -> 113. Runner test drives a real O3Writer.

## final-verification
- Full suite on ea63f7f: 3431 passed, 63 skipped; ruff clean.

## review-integration
- No BLOCKING. WARNING: spec §7.5 lacked the `DWH read failed` / `run failed` abort rows (fixed in the review-loop
  commit). The container run passed with the integration label.

## review-loop-pass-1
- /code-review (high): no correctness bug in the new code. Deferred: exit 0 when every patient is a database error
  (pre-existing, #206); GTV_mets / GTV mets miss while GTVmets matches (#157 comment). Fixed: age_at_death docstring,
  singular "1 internal error", run_script rollback masking.
- Spec axis: 33/35 MET; task-05 #1 PARTIAL (emit-line PHI absence check passed on an empty stream). BLOCKING (PHI
  test): fixed by progress_every=1 plus a non-empty assertion in both runner tests that use the pattern (the
  pre-existing FakeWriter test had the same defect).
- Filed: #205 (#168 2a/3), #206 (database-error exit), #207 (collision gaps incl. inode-0 hard link), #208 (polish).

## review-loop-pass-1-verify
- Opus verification of 4e64569: all five fixes PASS; 1215 passed in tests/aria_load + docs.
