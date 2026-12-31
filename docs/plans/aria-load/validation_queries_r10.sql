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
--
-- Runs in steps through session temp tables (dropped at the end; nothing is written to the DWH). The stereotactic
-- charges come first, so the treatment history is read once and only for the plans of charged patients.
SET NOCOUNT ON;
DROP TABLE IF EXISTS #r46_charge_day, #r46_plan, #r46_plan_day;

CREATE TABLE #r46_charge_day (DimPatientID int NOT NULL, d date NOT NULL, PRIMARY KEY (DimPatientID, d));
INSERT INTO #r46_charge_day (DimPatientID, d)
SELECT DISTINCT fab.DimPatientID, CAST(fab.FromDateOfService AS date)
FROM DWH.FactActivityBilling fab
JOIN DWH.DimProcedureCode pc ON pc.DimProcedureCodeID = fab.DimProcedureCodeID
WHERE fab.DimPatientID IS NOT NULL AND fab.FromDateOfService IS NOT NULL AND fab.CreditedDateTime IS NULL
  AND ISNULL(fab.ObjectStatus, '') <> 'Deleted'
  AND COALESCE(NULLIF(LTRIM(RTRIM(pc.ProcedureCode)), ''), LTRIM(RTRIM(pc.ProcedureBillingCode)))
      IN ('77371', '77372', '77373', 'G0173', 'G0251');

-- counted: the plan is non-brachy with 1-5 planned fractions; the other plans only serve as "another plan".
CREATE TABLE #r46_plan (DimPlanID int NOT NULL PRIMARY KEY, DimPatientID int NOT NULL, is_srs int NOT NULL,
                        counted int NOT NULL);
INSERT INTO #r46_plan (DimPlanID, DimPatientID, is_srs, counted)
SELECT p.DimPlanID, c.DimPatientID,
       CASE WHEN LTRIM(p.RTTreatmentTechnique) LIKE 'SRS%' THEN 1 ELSE 0 END,
       CASE WHEN p.NoFractions BETWEEN 1 AND 5 AND ISNULL(p.TreatmentType, '') <> 'Brachy' THEN 1 ELSE 0 END
FROM DWH.DimPlan p
JOIN DWH.DimCourse c ON c.DimCourseID = p.DimCourseID
WHERE ISNULL(p.PlanIntent, '') NOT IN ('VERIFICATION', 'MACHINE_QA', 'SERVICE')
  AND EXISTS (SELECT 1 FROM #r46_charge_day cd WHERE cd.DimPatientID = c.DimPatientID);

-- One row per plan and charge day on which the plan was delivered.
CREATE TABLE #r46_plan_day (DimPatientID int NOT NULL, d date NOT NULL, DimPlanID int NOT NULL,
                            is_srs int NOT NULL, counted int NOT NULL, PRIMARY KEY (DimPatientID, d, DimPlanID));
INSERT INTO #r46_plan_day (DimPatientID, d, DimPlanID, is_srs, counted)
SELECT DISTINCT p.DimPatientID, cd.d, p.DimPlanID, p.is_srs, p.counted
FROM DWH.FactTreatmentHistory th
JOIN #r46_plan p ON p.DimPlanID = th.DimPlanID
JOIN #r46_charge_day cd ON cd.DimPatientID = p.DimPatientID AND cd.d = CAST(th.TreatmentRecordDateTime AS date)
WHERE th.RecordStatus IN ('Treated', 'Pt. Treated');

WITH charged_day AS (  -- other_srs: SRS plans of the patient on that day, without the plan itself
    SELECT DimPatientID, DimPlanID, is_srs, counted,
           CASE WHEN SUM(is_srs) OVER (PARTITION BY DimPatientID, d) - is_srs > 0 THEN 1 ELSE 0 END AS other_srs
    FROM #r46_plan_day
), charged AS (
    SELECT DimPatientID, DimPlanID, is_srs, MAX(other_srs) AS other_srs
    FROM charged_day
    WHERE counted = 1
    GROUP BY DimPatientID, DimPlanID, is_srs
)
SELECT CASE is_srs WHEN 1 THEN 'yes' ELSE 'no' END AS own_srs,
       CASE other_srs WHEN 1 THEN 'yes' ELSE 'no' END AS other_srs,
       COUNT(*) AS n_plans, COUNT(DISTINCT DimPatientID) AS n_patients
FROM charged
GROUP BY is_srs, other_srs
ORDER BY own_srs, other_srs;

-- R47. The own_srs = no plans of R46 by planned dose per fraction (run together with R46: it reads its temp tables).
-- shared_days: whether another SRS plan was delivered on all, some or none of the plan's charge days (all + some =
-- other_srs yes). under 5 Gy: probably not stereotactic. unknown: dose missing, not positive or above 200 Gy.
WITH charged_day AS (
    SELECT DimPatientID, DimPlanID, is_srs, counted,
           CASE WHEN SUM(is_srs) OVER (PARTITION BY DimPatientID, d) - is_srs > 0 THEN 1 ELSE 0 END AS other_srs
    FROM #r46_plan_day
), charged AS (
    SELECT DimPatientID, DimPlanID, MAX(other_srs) AS any_shared, MIN(other_srs) AS all_shared
    FROM charged_day
    WHERE counted = 1 AND is_srs = 0
    GROUP BY DimPatientID, DimPlanID
), labelled AS (
    SELECT ch.DimPatientID,
           CASE WHEN ch.all_shared = 1 THEN 'all' WHEN ch.any_shared = 1 THEN 'some' ELSE 'none' END AS shared_days,
           CASE WHEN p.PrimaryRefPointPlanned > 0 AND p.PrimaryRefPointPlanned <= 200
                THEN CASE WHEN ROUND(p.PrimaryRefPointPlanned / p.NoFractions, 2) < 5
                          THEN 'under 5 Gy' ELSE '5 Gy or more' END
                ELSE 'unknown' END AS dose_per_fraction
    FROM charged ch
    JOIN DWH.DimPlan p ON p.DimPlanID = ch.DimPlanID
)
SELECT shared_days, dose_per_fraction, COUNT(*) AS n_plans, COUNT(DISTINCT DimPatientID) AS n_patients
FROM labelled
GROUP BY shared_days, dose_per_fraction
ORDER BY shared_days, dose_per_fraction;

DROP TABLE #r46_charge_day, #r46_plan, #r46_plan_day;
