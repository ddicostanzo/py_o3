# Plan review: aria-load-hardening

Reviewer: fresh-context Opus, lenses scope, DX and engineering (design skipped: no visual surface). One re-review.

## Round 1

| Lens | Task | Finding | Severity | Edit made |
|------|------|---------|----------|-----------|
| Eng/DX | task-03 | `internal_errors` JSON location and summary format open; the container test compares `patients` exactly | BLOCKING | criterion: top-level key, `patients` unchanged, `, N internal errors` only when N > 0 |
| Scope/Eng | task-06 | how the container test observes the PatIDS refusal | BLOCKING | criterion spells out the run, the MRN file and every report/table/history/sidecar assertion |
| Scope | task-03 | #168-8 message, pair order and check order open | BLOCKING | criterion: message, pair order, blank checks then collision then MRN read |
| Scope | task-01 | a course with no hospital name: counted or not | BLOCKING | criterion: not counted |
| Scope | task-04 | what N in "(and N more)" counts | BLOCKING | criterion: missing columns after the first; a missing table contributes all its columns |
| Eng | task-01 | #174 predicate record scope | WARNING | criterion: same records and filters as `xrt_energy`; E 499 keV dropped; mixed X/E case |
| Eng | task-05 | "MRN only in the private report" not checkable in a runner test | WARNING | criterion: in `RunResult.refused`, absent from report JSON, summary and emit |
| Eng | task-05 | fake-db move scope | WARNING | test_approach: move with its constants, renamed, adopt answer keyed on MRN |
| Eng | plan | README/base-spec overlap makes the groups misleading | WARNING | groups serialised; note in metadata |
| DX | task-03 | new abort labels not pinned by test_docs_commands | WARNING | task-03 owns test_docs_commands.py; pins ABORT_READ and the new label |
| Eng | task-02 | vault trap not in a criterion | WARNING | #169-4 criterion names the note |
| Eng | task-06 | import spelling | NOTE | test_approach names it |
| Eng | task-04 | INFORMATION_SCHEMA permission filtering | NOTE | documented limit added to the criterion |

## Round 2 (re-review)

All five round-1 BLOCKING items verified resolved against the code.

| Task | Finding | Severity | Edit made |
|------|---------|----------|-----------|
| task-03 | all-internal-error exit could skip writing both reports | BLOCKING | criterion: decided where `report.aborted` sets the code; both reports written; message order; report test |
| task-03 | order of the --report folder check | WARNING | criterion: after the collision check |
