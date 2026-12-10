# Triage: slow load-aria `--since` cohort query

All evidence is aggregate or plan metadata (table, index and operator names, costs). No DWH rows, ids or MRNs.

## Pass 0: feedback loop

- Symptom: `uv run py-o3 load-aria --dry-run --since 2026-06-01 --limit 200 --report dry_recent.json` against the
  real DWH ran far longer than the same command with `--limit 200` alone (the oldest 200 patients), which finished
  quickly. It did complete: 200 read, 200 committed, 0 refused. Elapsed time was not captured.
- The cohort query was isolated by rendering `queries.cohort_query(limit=200, since_cutoff=datetime(2026, 5, 25))`
  with its parameters inlined, and its estimated plan captured in SSMS (Ctrl+L; actual plan needs SHOWPLAN, which
  the user is requesting). A scratch script (`plan_summary.py`, outside the repo) printed the operator tree from the
  `.sqlplan` XML: operator, table.index, estimated rows, estimated rebinds, subtree cost.
- No local red loop for timing: there is no Docker locally, and the synthetic container seed is tiny, so wall time
  there cannot go red. The red-capable loop available locally is structural: a unit test on the SQL `cohort_query`
  returns (see the TDD plan). The real-DWH check is the user re-running the command above and the SSMS query with
  `SET STATISTICS IO, TIME ON`, before and after.

### Estimated plan findings (statement cost 330.7, est rows 200)

- Row goal: the `TOP (200) ... ORDER BY DimPatientID` drives a Clustered Index Scan of `DimPatient.XPKDimPatient`
  estimated at 2,762.72 rows (node 15). Patients with activity after the cutoff have the highest ids, so the real
  scan reads most of the cohort before 200 match; every per-patient cost below is multiplied accordingly.
- The `--since` OR becomes a Concatenation (node 34) under a Left Semi Join nested loop, with about 200 estimated
  rebinds. Each of the three EXISTS branches contains a Clustered Index Scan of `DimPlan.XPKDimPlan` (nodes 48, 59,
  76; table about 223k rows) feeding a Hash Match per rebind, and an Eager Index Spool over `DimCourse`.
- Delivered-record checks seek `IDX_FactTreatmentHistory_DimPlanID`, then key-look-up `XPKFactTreatmentHistory`
  (nodes 30, 51, 64, 81: estimated rebinds up to 258k) because the index does not cover `TreatmentRecordDateTime` /
  `RecordStatus`.
- Missing-index hint (impact 39.5): `DWH.DimPlan (DimCourseID, HstryDateTime) INCLUDE (PlanSetupId, PlanIntent)`.
  Not taken: the DWH is the vendor's schema; the fix belongs in the query.

## vault

- [[aggregate-over-exists-or-subquery-msg-130]]: an aggregate over EXISTS is rejected (Msg 130). A set-based rewrite
  should build the changed-patient set from a UNION of plain SELECTs, not SUM(CASE WHEN EXISTS ...).

## agent 1: symptom trace (HIGH on code shape)

- `cohort_query` (src/aria_load/queries.py:159-230) appends `AND (A OR B OR C OR D)` to the base cohort WHERE:
  A delivered record since the cutoff (`_COURSE_PLAN_FROM` JOIN FTH, `PLAN_INTENT_LOADED`, `NOT_PLACEHOLDER`,
  `DELIVERED`, `th.TreatmentRecordDateTime >= ?`); B `p.HstryDateTime >= ?`; C treated plan (`TREATED_PLAN`) with
  `pl.HstryDateTime >= ?`; D reached prescription (`_RX_FROM` + `_RX_REACHED`) with `rx.HstryDateTime >= ?`. Each is
  correlated on `c.DimPatientID = p.DimPatientID`. DimPlan is read in the base filter and in A, C and D.
- Params: `limit` (TOP), then ids, then mrns, then `[since_cutoff] * 4`.
- Only caller: `DwhReader.select_cohort` (dwh_reader.py:227-250). Without an MRN file it is one statement with TOP and
  the OR block (the slow path). With an MRN file, stage 2 runs id chunks plus the cutoff and applies `limit` in Python;
  each chunk must stay under `MAX_PARAMETERS` 2100 (chunk max 2000 + 4 cutoffs).
- Tests pinning the text (tests/aria_load/test_dwh_reader.py): fake routing `_kind` (:41 routes anything containing
  `FROM DWH.FactTreatmentHistory th\nJOIN` to "records" first; :49 recognises the cohort query by
  `p.DimPatientID\nFROM DWH.DimPatient p`); marker/param counts (:299, :311); since params `(cutoff,)*4` and the four
  `>= ?` strings (:397); one statement with `params[0] == limit` (:409); MRN + since id-chunk layout (:442);
  `LOADED_COURSE` present (:687); prescription branch only with a cutoff, exactly 4 `?` (:725); textual order
  th < p < pl < rx (:734); alias/column declarations over all SQL (`ALIASES`, `DWH_COLUMNS`). Container:
  `test_since_reaches_a_patient_through_a_changed_prescription_alone` (tests/test_aria_load_mssql.py:535).
- Documented semantics to keep: README `--since` bullet and the intersection rule; spec 2026-12-04 §107-119;
  spec 2026-12-09 §7.

## agent 2: history and tests (HIGH)

- The OR `--since` filter dates from the loader's first commit a6e5bf1 (#164: delivered record, DimPatient and
  DimPlan HstryDateTime, 3 params). 62a331c (#236, for #233) added the prescription branch (4 params) and
  `LOADED_COURSE`. Each addition made the OR heavier; `_RX_REACHED` nests `TREATED_PLAN`, which nests its own EXISTS.
- Why not caught: the only container `--since` test (`test_since_reaches_a_patient_through_a_changed_prescription_alone`)
  runs without `--limit` on a 7-patient seed; `--limit` with `--since` is tested only as SQL text. The fixture DDL
  (tools/gen_dwh_fixture_ddl.py) creates tables and PKs only, no secondary indexes, so container timing and plan
  shape cannot reproduce the real DWH. No container test covers the delivered-record, DimPatient or DimPlan branches.
- Models for a set-based form: `prescription_anatomy_query` joins a `SELECT DISTINCT ... {_RX_FROM} ... {_RX_REACHED}`
  derived table; `billing_query` uses a derived table. No CTE or UNION exists in queries.py yet.

## Pass 2

Not needed: both agents converge with HIGH confidence on the query shape, and the plan explains the symptom (the
oldest-200 run is fast because its matches come first under the row goal; the recent-200 run is slow because they
come last). Container tests could not catch it.

## Validation

Re-read src/aria_load/queries.py:100-230: `TREATED_PLAN` nests an FTH EXISTS, `_RX_REACHED` nests a DimPlan EXISTS
holding `TREATED_PLAN`, and the `--since` block ORs four predicates correlated on the outer patient. This matches
the plan (three EXISTS branches under a Concatenation, each with its own DimPlan scan). The only caller is
`DwhReader.select_cohort`; the MRN path (id chunks plus cutoff, limit in Python) uses the same text, so a fix there
applies to both paths.

## Fix direction

1. Build the `--since` filter as one uncorrelated set: `AND p.DimPatientID IN (A UNION B UNION C UNION D)`, each
   branch a plain `SELECT <patient id> ...` with its cutoff, in the current parameter order (th, p, pl, rx). Same
   meaning as today (README `--since` bullet), no OR, no correlation on the outer patient, so the optimizer can
   build the set once (vault: UNION of plain SELECTs, never an aggregate over EXISTS).
2. Whenever `--since` is given (with or without `--limit`, including the MRN id chunks), add
   `OPTION (USE HINT('DISABLE_OPTIMIZER_ROWGOAL'))` (SQL Server 2016 SP1+; the container is 2022, the DWH 17.x). A
   row goal, from TOP or a semi join's own goal of one row, can push the uncorrelated set back into a per-patient
   apply (plan review). Without `--since` the query is unchanged: the oldest-first TOP is fast there. (The issue's
   first draft proposed the hint for `--limit` with `--since` only.)
3. No DWH index: the missing-index hint is noted but the DWH schema belongs to the vendor.

## advisor

No `advisor` tool in this session; step skipped.

## Baseline: actual run of the rendered cohort query (2026-12-10, SSMS, STATISTICS IO/TIME)

`limit=200, since_cutoff=2026-05-25`, 200 rows. Elapsed 724,912 ms (about 12 min), CPU 5,733,533 ms.
Per table (scan count / logical reads): DimPlan 49,298 / 1,203,979,664; FactTreatmentHistory 413,675 / 23,428,308;
Worktable 49,297 / 21,276,187; FactPatient 34,094 / 226,502; FactPatientPrescription 8 / 51,280; DimPrescription
8 / 30,568; DimPatient 9 / 27,497; DimCourse 12 / 6,795. FactPatient's 34,094 scans mean the TOP walked almost the
whole cohort (the plan's row goal assumed about 2.8k); DimPlan's 49k scans are the per-patient OR branches.
