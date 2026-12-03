# Plan review: o3-migrations

## Round 1 (fresh Opus reviewer, 2026-12-03)

Lenses: scope, developer experience, engineering. Design was skipped because no task touches a UI.

| Lens | Task | Finding | Severity | Edit applied |
|---|---|---|---|---|
| Eng | task-01 | `tests/test_cli.py` calls `o3_schema_version_table` but is not in scope | BLOCKING | Added to `files` (modify) |
| Scope/DX | task-01 | Canonical flag string separator unspecified | BLOCKING | `,` with no spaces, example given |
| Scope | task-02 | Table rename candidates not classified | BLOCKING | Rename candidates for tables and columns |
| DX/Scope | task-03 | Decisions-file JSON shape left open | BLOCKING | Literal JSON shape criterion |
| Scope | task-06 | Empty migrations dir + `--from` behavior ambiguous | BLOCKING | Must name a file in `--schemas-dir`, else refuse |
| Scope | task-06 | Per-step `.sql` filename unspecified | BLOCKING | `<dir>/<decisions stem>.sql`, dir created |
| Scope | task-06 | `migration-draft --from/--to` path vs basename | BLOCKING | File paths; draft records basename + SHA |
| Scope/Eng | task-04/07 | AC4/AC10 could pass vacuously | BLOCKING | Fixture picks `convert`/`copy`; synthetic varchar→int convert; AC10 on synthetic pair |
| Scope | task-05 | NOT NULL NULL-count pre-check missing | BLOCKING | Added to the AC4 criterion |
| Eng | task-05 | Guard on missing table/column must THROW its own message | WARNING | Criterion added |
| Eng | task-05/07 | Vault traps only in test_approach | WARNING | Criteria naming each note |
| Scope | task-01 | AC4b golden check self-referential | WARNING | Literal `'include_lookup'` / `'clean,include_lookup'` |
| Scope | task-03 | CONVERT text form note and unsupported-kind refusal missing | WARNING | Two criteria added |
| Scope | task-02 | AC1 draft fixture self-generated | WARNING | Task-02 asserts 0 in-family narrowings |
| Eng | task-06 | Partial chain output on later-step failure | WARNING | Validate all steps before writing |
| DX | task-06 | Defaults relative to cwd; `--server` missing in syntax | WARNING | Package-relative defaults; `-s` in syntax |
| Eng | task-05 | Inlined literals vs parameterized-SQL rule | WARNING | Quote doubling criterion |
| Scope | task-05 | Kept table's FKs to removed parents | NOTE | Folded into the FK criterion |
| Eng | task-02 | "type comparison" should be "name comparison" | NOTE | Reworded |

Structural validation (Step 1.4.1) passes on the edited plan.

## Round 2 (fresh Opus re-review, 2026-12-03)

All nine round-1 BLOCKING findings were confirmed resolved.

| Lens | Task | Finding | Severity | Edit applied |
|---|---|---|---|---|
| Eng/DX | task-06/07 | Which files in `--migrations-dir` count as steps | BLOCKING | `^\d{4}_.+\.json$`; others ignored; test with both dirs on the synthetic folder |
| Scope | task-03 | Removal/backfill entries that depend on an undecided rename or toggle | BLOCKING | Draft lists the pair only; validator requires the removal and backfill per decision |
| Scope | task-02 | Toggle pair also offered as a rename candidate | WARNING | Toggle only |
| Scope | task-03 | `not_renames` section vs `not_rename` value | WARNING | Mapping stated in the plan, the spec and the README |

The open finding count fell from 9 to 2, both fixed; no third review round was needed.

## Advisor gate (2026-12-03)

- Rename plus definition change: checked on the real pair (all 7 accepted renames keep their definition; toggles change
  type and are covered by `copy` pre-checks). Criteria added to tasks 02, 03 and 05 for the general case.
- Generated SQL first runs in task-07: task-05 gains a container smoke criterion; task-07 may modify `src/migrations/`
  with unit regression tests.
- AC7 vacuity: task-07 names the minimum seed set.
- Conflicting renames: validator refuses shared source/target; classifier lists every multi-match pair.
- task-04 routed to the orchestrator (judgment work).
