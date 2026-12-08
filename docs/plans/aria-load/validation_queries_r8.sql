-- Aria DWH -> O3 loader: validation round 8 -- VolumeId tokens behind the target-name site fallback (#157).
-- AGGREGATE ONLY: each row is a lower-cased token, a count of plans and a count of distinct patients. Neither a whole
-- VolumeId nor a patient key is output, and HAVING COUNT(DISTINCT DimPatientID) >= 10 keeps a token that belongs to a
-- few patients (a name fragment) out of the result. Run by the user; review the output before sharing it.
-- Needs database compatibility level 130 or later (STRING_SPLIT) and TRANSLATE (SQL Server 2017+).
-- Assumes the DWH's default case-insensitive collation (the loader casefolds labels and codes).
-- "Stereotactic candidate" is the R16 definition (validation_queries_r5.sql): a treated EBRT plan with <= 5 fractions
-- and either an SRS technique, Gamma Knife, or >= 5 Gy per fraction.
-- Tokens: VolumeId with _-+.,/()[]#: turned into spaces, split on space, lower-cased, empty values dropped. This
-- approximates the loader's tokenizer (every run of non-alphanumerics and underscores is a separator), so a name with
-- another punctuation mark is not split on it here.

-- R36a. Tokens of candidate plans whose site reaches source 3 (spec 5.7): no usable course Dx site (none, NULL,
-- blank, NA or Other Sites) and no primary diagnosis, as src/aria_load/queries.py reads it (IsPrimary = 1, a code
-- that is not blank or NA, a status other than Deleted).
WITH treated AS (
    SELECT th.DimPlanID, MAX(th.DimActualMachineID) AS machine_id
    FROM DWH.FactTreatmentHistory th
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated') AND th.IsBrachy = 0
    GROUP BY th.DimPlanID
), cand AS (
    SELECT p.DimPlanID, p.DimCourseID, p.NoFractions, p.RTTreatmentTechnique, m.MachineId, p.VolumeId,
           CASE WHEN p.RTTreatmentTechnique LIKE 'SRS%' THEN 'SRS tech'
                WHEN m.MachineId = 'Gamma Knife' THEN 'SRS machine'
                ELSE '>=5 Gy/fx' END AS why
    FROM treated t
    JOIN DWH.DimPlan p ON p.DimPlanID = t.DimPlanID
    LEFT JOIN DWH.DimMachine m ON m.DimMachineID = t.machine_id
    WHERE p.NoFractions BETWEEN 1 AND 5
      AND (p.RTTreatmentTechnique LIKE 'SRS%' OR m.MachineId = 'Gamma Knife'
           OR p.PrimaryRefPointPlanned / NULLIF(p.NoFractions, 0) >= 5)
), src3 AS (
    SELECT c.DimPlanID, co.DimPatientID, c.VolumeId
    FROM cand c
    JOIN DWH.DimCourse co ON co.DimCourseID = c.DimCourseID
    LEFT JOIN DWH.DimDxSite s ON s.DimDxSiteID = co.DimDxSiteID
    WHERE c.VolumeId IS NOT NULL
      AND (co.DimDxSiteID IS NULL OR s.SiteDescENU IS NULL
           OR LTRIM(RTRIM(s.SiteDescENU)) IN ('', 'NA', 'Other Sites'))
      AND NOT EXISTS (SELECT 1
                      FROM DWH.FactCourseDiagnosis cd
                      JOIN DWH.DimDiagnosisCode dd ON dd.DimDiagnosisCodeID = cd.DimDiagnosisCodeID
                      LEFT JOIN DWH.DimLookup ds ON ds.DimLookupID = cd.DimLookupID_DiagnosisObjectStatus
                      WHERE cd.DimCourseID = c.DimCourseID AND cd.IsPrimary = 1
                        AND dd.DiagnosisCode IS NOT NULL AND LTRIM(RTRIM(dd.DiagnosisCode)) NOT IN ('', 'NA')
                        AND ISNULL(LTRIM(RTRIM(ds.LookupDescriptionENU)), '') <> 'Deleted')
)
SELECT LOWER(tk.value) AS token, COUNT(DISTINCT x.DimPlanID) AS n_plans, COUNT(DISTINCT x.DimPatientID) AS n_patients
FROM src3 x
CROSS APPLY STRING_SPLIT(TRANSLATE(x.VolumeId, '_-+.,/()[]#:', '            '), ' ') tk
WHERE LTRIM(RTRIM(tk.value)) <> ''
GROUP BY LOWER(tk.value)
HAVING COUNT(DISTINCT x.DimPatientID) >= 10
ORDER BY n_patients DESC, token;

-- R36b. The same tokens for candidate plans whose site is bone: the course Dx site is Bone, Bone - Spine or
-- Bone - Pelvis (trimmed), or the Dx site is unusable (as above) and the primary diagnosis code (dots and spaces
-- removed, as the loader's _norm_icd does) starts with C412, C795, 1702 or 1985, the codes icd_site.json maps to
-- bone. The primary is picked as the loader does (not Deleted, Active first, then the lowest FactCourseDiagnosisID).
WITH treated AS (
    SELECT th.DimPlanID, MAX(th.DimActualMachineID) AS machine_id
    FROM DWH.FactTreatmentHistory th
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated') AND th.IsBrachy = 0
    GROUP BY th.DimPlanID
), cand AS (
    SELECT p.DimPlanID, p.DimCourseID, p.NoFractions, p.RTTreatmentTechnique, m.MachineId, p.VolumeId,
           CASE WHEN p.RTTreatmentTechnique LIKE 'SRS%' THEN 'SRS tech'
                WHEN m.MachineId = 'Gamma Knife' THEN 'SRS machine'
                ELSE '>=5 Gy/fx' END AS why
    FROM treated t
    JOIN DWH.DimPlan p ON p.DimPlanID = t.DimPlanID
    LEFT JOIN DWH.DimMachine m ON m.DimMachineID = t.machine_id
    WHERE p.NoFractions BETWEEN 1 AND 5
      AND (p.RTTreatmentTechnique LIKE 'SRS%' OR m.MachineId = 'Gamma Knife'
           OR p.PrimaryRefPointPlanned / NULLIF(p.NoFractions, 0) >= 5)
), bone AS (
    SELECT c.DimPlanID, co.DimPatientID, c.VolumeId
    FROM cand c
    JOIN DWH.DimCourse co ON co.DimCourseID = c.DimCourseID
    LEFT JOIN DWH.DimDxSite s ON s.DimDxSiteID = co.DimDxSiteID
    OUTER APPLY (SELECT TOP 1 REPLACE(REPLACE(dd.DiagnosisCode, '.', ''), ' ', '') AS code
                 FROM DWH.FactCourseDiagnosis cd
                 JOIN DWH.DimDiagnosisCode dd ON dd.DimDiagnosisCodeID = cd.DimDiagnosisCodeID
                 LEFT JOIN DWH.DimLookup ds ON ds.DimLookupID = cd.DimLookupID_DiagnosisObjectStatus
                 WHERE cd.DimCourseID = c.DimCourseID AND cd.IsPrimary = 1
                   AND dd.DiagnosisCode IS NOT NULL AND LTRIM(RTRIM(dd.DiagnosisCode)) NOT IN ('', 'NA')
                   AND ISNULL(LTRIM(RTRIM(ds.LookupDescriptionENU)), '') <> 'Deleted'
                 ORDER BY CASE WHEN LTRIM(RTRIM(ds.LookupDescriptionENU)) = 'Active' THEN 0 ELSE 1 END,
                          cd.FactCourseDiagnosisID) dx
    WHERE c.VolumeId IS NOT NULL
      AND (LTRIM(RTRIM(s.SiteDescENU)) IN ('Bone', 'Bone - Spine', 'Bone - Pelvis')
           OR ((co.DimDxSiteID IS NULL OR s.SiteDescENU IS NULL
                OR LTRIM(RTRIM(s.SiteDescENU)) IN ('', 'NA', 'Other Sites'))
               AND (dx.code LIKE 'C412%' OR dx.code LIKE 'C795%' OR dx.code LIKE '1702%' OR dx.code LIKE '1985%')))
)
SELECT LOWER(tk.value) AS token, COUNT(DISTINCT x.DimPlanID) AS n_plans, COUNT(DISTINCT x.DimPatientID) AS n_patients
FROM bone x
CROSS APPLY STRING_SPLIT(TRANSLATE(x.VolumeId, '_-+.,/()[]#:', '            '), ' ') tk
WHERE LTRIM(RTRIM(tk.value)) <> ''
GROUP BY LOWER(tk.value)
HAVING COUNT(DISTINCT x.DimPatientID) >= 10
ORDER BY n_patients DESC, token;
