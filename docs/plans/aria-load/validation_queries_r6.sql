-- Aria DWH -> O3 loader: validation round 6 — stereotactic billing matched by patient + date of service
-- (FactActivityBilling.DimCourseID is mostly unlinked, R19/R20). Aggregate only.

-- R21. How are stereotactic charges linked? (course placeholder vs real course; patient present?)
SELECT CASE WHEN co.CourseId IS NULL OR co.CourseId = 'NA' THEN 'no/placeholder course' ELSE 'real course' END AS course_link,
       CASE WHEN fab.DimPatientID IS NULL THEN 'no patient' ELSE 'patient' END AS patient_link,
       pc.ProcedureCode, COUNT(*) AS n_charges
FROM DWH.FactActivityBilling fab
JOIN DWH.DimProcedureCode pc ON pc.DimProcedureCodeID = fab.DimProcedureCodeID
LEFT JOIN DWH.DimCourse co ON co.DimCourseID = fab.DimCourseID
WHERE pc.ProcedureCode IN ('77371', '77372', '77373', 'G0173', 'G0251')
GROUP BY CASE WHEN co.CourseId IS NULL OR co.CourseId = 'NA' THEN 'no/placeholder course' ELSE 'real course' END,
         CASE WHEN fab.DimPatientID IS NULL THEN 'no patient' ELSE 'patient' END, pc.ProcedureCode
ORDER BY n_charges DESC;

-- R22. Plan-level agreement using patient + delivered day (same grouping as R20).
WITH delivered AS (
    SELECT DISTINCT th.DimPlanID, th.DimPatientID, CAST(th.TreatmentRecordDateTime AS date) AS tx_day,
           th.DimActualMachineID
    FROM DWH.FactTreatmentHistory th
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated') AND th.IsBrachy = 0
), stereo_charge AS (
    SELECT DISTINCT fab.DimPatientID, CAST(fab.FromDateOfService AS date) AS svc_day, pc.ProcedureCode AS code
    FROM DWH.FactActivityBilling fab
    JOIN DWH.DimProcedureCode pc ON pc.DimProcedureCodeID = fab.DimProcedureCodeID
    WHERE pc.ProcedureCode IN ('77371', '77372', '77373', 'G0173', 'G0251')
), plan_flag AS (
    SELECT d.DimPlanID,
           MAX(CASE WHEN sc.code IS NOT NULL THEN 1 ELSE 0 END) AS has_stereo_charge,
           MAX(CASE WHEN m.MachineId = 'Gamma Knife' THEN 1 ELSE 0 END) AS on_gk,
           MIN(sc.code) AS min_code, MAX(sc.code) AS max_code
    FROM delivered d
    LEFT JOIN stereo_charge sc ON sc.DimPatientID = d.DimPatientID AND sc.svc_day = d.tx_day
    LEFT JOIN DWH.DimMachine m ON m.DimMachineID = d.DimActualMachineID
    GROUP BY d.DimPlanID
)
SELECT CASE WHEN p.RTTreatmentTechnique LIKE 'SRS%' THEN 'SRS tech'
            WHEN f.on_gk = 1 THEN 'Gamma Knife'
            WHEN p.PrimaryRefPointPlanned / NULLIF(p.NoFractions, 0) >= 5 THEN '>=5 Gy/fx'
            ELSE 'other' END AS plan_group,
       p.NoFractions AS fx, f.has_stereo_charge,
       ISNULL(f.min_code, '-') + '/' + ISNULL(f.max_code, '-') AS codes,
       COUNT(*) AS n_plans
FROM plan_flag f
JOIN DWH.DimPlan p ON p.DimPlanID = f.DimPlanID
WHERE p.NoFractions BETWEEN 1 AND 5
GROUP BY CASE WHEN p.RTTreatmentTechnique LIKE 'SRS%' THEN 'SRS tech'
              WHEN f.on_gk = 1 THEN 'Gamma Knife'
              WHEN p.PrimaryRefPointPlanned / NULLIF(p.NoFractions, 0) >= 5 THEN '>=5 Gy/fx'
              ELSE 'other' END,
         p.NoFractions, f.has_stereo_charge, ISNULL(f.min_code, '-') + '/' + ISNULL(f.max_code, '-')
ORDER BY plan_group, fx, n_plans DESC;

-- R23. Year coverage of stereotactic charges vs SRS-technique plans (is billing only present for some years?).
SELECT 'charges' AS what, YEAR(fab.FromDateOfService) AS yr, COUNT(*) AS n
FROM DWH.FactActivityBilling fab
JOIN DWH.DimProcedureCode pc ON pc.DimProcedureCodeID = fab.DimProcedureCodeID
WHERE pc.ProcedureCode IN ('77371', '77372', '77373', 'G0173', 'G0251')
GROUP BY YEAR(fab.FromDateOfService)
UNION ALL
SELECT 'SRS-tech plans', YEAR(p.FirstDayOfTreatment), COUNT(*)
FROM DWH.DimPlan p
WHERE p.RTTreatmentTechnique LIKE 'SRS%' AND p.NoFractionsTreated > 0
GROUP BY YEAR(p.FirstDayOfTreatment)
ORDER BY what, yr;
