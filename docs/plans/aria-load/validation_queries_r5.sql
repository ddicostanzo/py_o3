-- Aria DWH -> O3 loader: validation round 5 — anatomic site for stereotactic plans (aggregate only, labels + counts).
-- "Stereotactic candidate" = treated EBRT plan with <= 5 fractions and either an SRS technique, Gamma Knife,
-- or >= 5 Gy per fraction.

WITH treated AS (
    SELECT th.DimPlanID, MAX(th.DimActualMachineID) AS machine_id
    FROM DWH.FactTreatmentHistory th
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated') AND th.IsBrachy = 0
    GROUP BY th.DimPlanID
), cand AS (
    SELECT p.DimPlanID, p.DimCourseID, p.NoFractions, p.RTTreatmentTechnique, m.MachineId,
           CASE WHEN p.RTTreatmentTechnique LIKE 'SRS%' THEN 'SRS tech'
                WHEN m.MachineId = 'Gamma Knife' THEN 'SRS machine'
                ELSE '>=5 Gy/fx' END AS why
    FROM treated t
    JOIN DWH.DimPlan p ON p.DimPlanID = t.DimPlanID
    LEFT JOIN DWH.DimMachine m ON m.DimMachineID = t.machine_id
    WHERE p.NoFractions BETWEEN 1 AND 5
      AND (p.RTTreatmentTechnique LIKE 'SRS%' OR m.MachineId = 'Gamma Knife'
           OR p.PrimaryRefPointPlanned / p.NoFractions >= 5)
)
-- R16. Course diagnosis site (DimDxSite) labels for stereotactic candidates.
SELECT TOP 80 'course DxSite' AS source, c.why, ISNULL(s.SiteDescENU, '<null>') AS site, COUNT(*) AS n_plans
FROM cand c
JOIN DWH.DimCourse co ON co.DimCourseID = c.DimCourseID
LEFT JOIN DWH.DimDxSite s ON s.DimDxSiteID = co.DimDxSiteID
GROUP BY c.why, s.SiteDescENU
ORDER BY n_plans DESC;

-- R17. Primary course diagnosis ICD code prefix (3 chars) for stereotactic candidates.
WITH treated AS (
    SELECT th.DimPlanID, MAX(th.DimActualMachineID) AS machine_id
    FROM DWH.FactTreatmentHistory th
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated') AND th.IsBrachy = 0
    GROUP BY th.DimPlanID
), cand AS (
    SELECT p.DimPlanID, p.DimCourseID
    FROM treated t
    JOIN DWH.DimPlan p ON p.DimPlanID = t.DimPlanID
    LEFT JOIN DWH.DimMachine m ON m.DimMachineID = t.machine_id
    WHERE p.NoFractions BETWEEN 1 AND 5
      AND (p.RTTreatmentTechnique LIKE 'SRS%' OR m.MachineId = 'Gamma Knife'
           OR p.PrimaryRefPointPlanned / p.NoFractions >= 5)
)
SELECT TOP 60 LEFT(d.DiagnosisCode, 3) AS icd3, COUNT(DISTINCT c.DimPlanID) AS n_plans
FROM cand c
JOIN DWH.FactCourseDiagnosis cd ON cd.DimCourseID = c.DimCourseID AND cd.IsPrimary = 1
JOIN DWH.DimDiagnosisCode d ON d.DimDiagnosisCodeID = cd.DimDiagnosisCodeID
GROUP BY LEFT(d.DiagnosisCode, 3)
ORDER BY n_plans DESC;

-- R18. Coverage: how many candidates have a course DxSite / a primary course diagnosis at all.
WITH treated AS (
    SELECT th.DimPlanID, MAX(th.DimActualMachineID) AS machine_id
    FROM DWH.FactTreatmentHistory th
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated') AND th.IsBrachy = 0
    GROUP BY th.DimPlanID
), cand AS (
    SELECT p.DimPlanID, p.DimCourseID
    FROM treated t
    JOIN DWH.DimPlan p ON p.DimPlanID = t.DimPlanID
    LEFT JOIN DWH.DimMachine m ON m.DimMachineID = t.machine_id
    WHERE p.NoFractions BETWEEN 1 AND 5
      AND (p.RTTreatmentTechnique LIKE 'SRS%' OR m.MachineId = 'Gamma Knife'
           OR p.PrimaryRefPointPlanned / p.NoFractions >= 5)
), dx AS (SELECT DISTINCT DimCourseID FROM DWH.FactCourseDiagnosis WHERE IsPrimary = 1)
SELECT COUNT(*) AS n_candidates,
       SUM(CASE WHEN co.DimDxSiteID IS NOT NULL AND s.SiteDescENU IS NOT NULL AND s.SiteDescENU <> 'NA' THEN 1 ELSE 0 END) AS n_with_dxsite,
       SUM(CASE WHEN dx.DimCourseID IS NOT NULL THEN 1 ELSE 0 END) AS n_with_primary_dx
FROM cand c
JOIN DWH.DimCourse co ON co.DimCourseID = c.DimCourseID
LEFT JOIN DWH.DimDxSite s ON s.DimDxSiteID = co.DimDxSiteID
LEFT JOIN dx ON dx.DimCourseID = c.DimCourseID;

-- R19. Stereotactic-related procedure codes in DimProcedureCode and how often they are billed (codes + descriptions only).
SELECT pc.ProcedureCode, pc.ProcedureBillingCode, pc.Description, COUNT(fab.FactActivityBillingID) AS n_charges,
       COUNT(DISTINCT fab.DimCourseID) AS n_courses
FROM DWH.DimProcedureCode pc
LEFT JOIN DWH.FactActivityBilling fab ON fab.DimProcedureCodeID = pc.DimProcedureCodeID
WHERE pc.ProcedureCode IN ('77371', '77372', '77373', '77432', '77435', 'G0339', 'G0340', 'G0173', 'G0251')
   OR pc.ProcedureBillingCode IN ('77371', '77372', '77373', '77432', '77435', 'G0339', 'G0340', 'G0173', 'G0251')
GROUP BY pc.ProcedureCode, pc.ProcedureBillingCode, pc.Description
ORDER BY n_charges DESC;

-- R20. Plan-level agreement: treated EBRT plans with <= 5 fx, by technique group and whether the course has a
--      stereotactic delivery charge (77371/77372/77373/G0339/G0340/G0173/G0251) on a day the plan delivered.
WITH delivered AS (
    SELECT DISTINCT th.DimPlanID, th.DimCourseID, CAST(th.TreatmentRecordDateTime AS date) AS tx_day,
           th.DimActualMachineID
    FROM DWH.FactTreatmentHistory th
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated') AND th.IsBrachy = 0
), stereo_charge AS (
    SELECT DISTINCT fab.DimCourseID, CAST(fab.FromDateOfService AS date) AS svc_day,
           COALESCE(NULLIF(pc.ProcedureCode, ''), pc.ProcedureBillingCode) AS code
    FROM DWH.FactActivityBilling fab
    JOIN DWH.DimProcedureCode pc ON pc.DimProcedureCodeID = fab.DimProcedureCodeID
    WHERE pc.ProcedureCode IN ('77371', '77372', '77373', 'G0339', 'G0340', 'G0173', 'G0251')
       OR pc.ProcedureBillingCode IN ('77371', '77372', '77373', 'G0339', 'G0340', 'G0173', 'G0251')
), plan_flag AS (
    SELECT d.DimPlanID,
           MAX(CASE WHEN sc.code IS NOT NULL THEN 1 ELSE 0 END) AS has_stereo_charge,
           MAX(CASE WHEN m.MachineId = 'Gamma Knife' THEN 1 ELSE 0 END) AS on_gk,
           MIN(sc.code) AS min_code, MAX(sc.code) AS max_code
    FROM delivered d
    LEFT JOIN stereo_charge sc ON sc.DimCourseID = d.DimCourseID AND sc.svc_day = d.tx_day
    LEFT JOIN DWH.DimMachine m ON m.DimMachineID = d.DimActualMachineID
    GROUP BY d.DimPlanID
)
SELECT CASE WHEN p.RTTreatmentTechnique LIKE 'SRS%' THEN 'SRS tech'
            WHEN f.on_gk = 1 THEN 'Gamma Knife'
            WHEN p.PrimaryRefPointPlanned / NULLIF(p.NoFractions, 0) >= 5 THEN '>=5 Gy/fx'
            ELSE 'other' END AS plan_group,
       p.NoFractions AS fx,
       f.has_stereo_charge,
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
