# Findings: load-aria Prescription and Phase stage

Spec: `docs/specs/2026-12-09-aria-prescription.md`. Plan: `plan.json` (8 tasks; groups: [01, 02, 03], [04], [05],
[06], [07, 08]). DWH evidence: `docs/plans/aria-load/findings.md` "R37–R45 outcome".

Summary: Approved prescriptions reached by the course link (FactPatientPrescription) become RTPrescription + RTPhase
in their course, with RTPrescriptionTargetDose + RTPhaseTargetDose per role-2 anatomy (TOTAL DOSE, Gy). Builder-level
skips travel as skip rows; non-Approved prescriptions are counted by status; previously loaded ones that left Approved
are listed in --private-report. RTPrescription has two parents (course, patient); all four tables use natural scope
`none` (sidecar only).

Subagents: append `## <task-id>` sections (files changed, decisions, gotchas). Append only.
