-- Aria DWH -> O3 loader: validation round 10 -- stereotactic charges shared by the plans of one day (spec 5.7).
-- AGGREGATE ONLY: every result row is a count and two yes/no labels. No plan, patient or course name, id or serial
-- is output. Run by the user; review the output before sharing it.
-- Assumes the DWH's default case-insensitive collation.
--
-- Shared definitions:
-- * treated plan: a DimPlan row with a delivered record (TreatmentRecordDateTime not NULL, RecordStatus Treated or
--   Pt. Treated) and a PlanIntent other than VERIFICATION, MACHINE_QA or SERVICE (spec 4). The RO-cohort filter is
--   left out, so counts can be slightly higher than the loader's.
-- * stereotactic charge: ProcedureCode (ProcedureBillingCode when blank) 77371, 77372, 77373, G0173 or G0251, not
--   credited and not deleted.
-- * SRS technique: RTTreatmentTechnique starts with SRS.

-- R46. Non-brachy treated plans with 1-5 planned fractions and a delivered record on a day that has a stereotactic
-- charge of the patient. own_srs: the plan has an SRS technique. other_srs: another treated plan of the patient,
-- delivered on one of those charge days, has one. The row own_srs = no, other_srs = yes holds the plans whose
-- category probably comes from another plan's charge.
WITH plan_day AS (
    SELECT DISTINCT c.DimPatientID, p.DimPlanID, p.NoFractions, p.TreatmentType,
           CASE WHEN LTRIM(p.RTTreatmentTechnique) LIKE 'SRS%' THEN 1 ELSE 0 END AS is_srs,
           CAST(th.TreatmentRecordDateTime AS date) AS d
    FROM DWH.FactTreatmentHistory th
    JOIN DWH.DimPlan p ON p.DimPlanID = th.DimPlanID
    JOIN DWH.DimCourse c ON c.DimCourseID = p.DimCourseID
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')
      AND ISNULL(p.PlanIntent, '') NOT IN ('VERIFICATION', 'MACHINE_QA', 'SERVICE')
), charge_day AS (
    SELECT DISTINCT fab.DimPatientID, CAST(fab.FromDateOfService AS date) AS d
    FROM DWH.FactActivityBilling fab
    JOIN DWH.DimProcedureCode pc ON pc.DimProcedureCodeID = fab.DimProcedureCodeID
    WHERE fab.FromDateOfService IS NOT NULL AND fab.CreditedDateTime IS NULL
      AND ISNULL(fab.ObjectStatus, '') <> 'Deleted'
      AND COALESCE(NULLIF(LTRIM(RTRIM(pc.ProcedureCode)), ''), LTRIM(RTRIM(pc.ProcedureBillingCode)))
          IN ('77371', '77372', '77373', 'G0173', 'G0251')
), charged_day AS (  -- one row per plan and charge day (T-SQL allows no subquery inside an aggregate)
    SELECT pd.DimPatientID, pd.DimPlanID, pd.is_srs,
           CASE WHEN EXISTS (SELECT 1 FROM plan_day o
                             WHERE o.DimPatientID = pd.DimPatientID AND o.d = pd.d
                               AND o.DimPlanID <> pd.DimPlanID AND o.is_srs = 1)
                THEN 1 ELSE 0 END AS other_srs
    FROM plan_day pd
    JOIN charge_day cd ON cd.DimPatientID = pd.DimPatientID AND cd.d = pd.d
    WHERE pd.NoFractions BETWEEN 1 AND 5 AND ISNULL(pd.TreatmentType, '') <> 'Brachy'
), charged AS (
    SELECT DimPatientID, DimPlanID, is_srs, MAX(other_srs) AS other_srs
    FROM charged_day
    GROUP BY DimPatientID, DimPlanID, is_srs
)
SELECT CASE is_srs WHEN 1 THEN 'yes' ELSE 'no' END AS own_srs,
       CASE other_srs WHEN 1 THEN 'yes' ELSE 'no' END AS other_srs,
       COUNT(*) AS n_plans, COUNT(DISTINCT DimPatientID) AS n_patients
FROM charged
GROUP BY is_srs, other_srs
ORDER BY own_srs, other_srs;
