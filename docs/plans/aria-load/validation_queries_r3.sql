-- Aria DWH -> O3 loader: validation round 3 — palliative-fractionation heuristic calibration (aggregate only).

-- R12. Fractionation schedules of treated EBRT plans by course intent: top schedules per intent.
--      dose_gy is the planned total dose to the primary reference point (units to confirm: Gy expected).
WITH treated AS (
    SELECT DISTINCT th.DimPlanID FROM DWH.FactTreatmentHistory th
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated') AND th.IsBrachy = 0
), sched AS (
    SELECT ISNULL(l.LookupDescriptionENU, '<null>') AS course_intent,
           p.NoFractions AS fx,
           CAST(ROUND(p.PrimaryRefPointPlanned, 2) AS decimal(10, 2)) AS dose_gy,
           CASE WHEN p.RTTreatmentTechnique LIKE 'SRS%' THEN 'SRS' ELSE 'non-SRS' END AS srs
    FROM treated t
    JOIN DWH.DimPlan p ON p.DimPlanID = t.DimPlanID
    JOIN DWH.DimCourse c ON c.DimCourseID = p.DimCourseID
    LEFT JOIN DWH.DimLookup l ON l.DimLookupID = c.DimLookupID_TreatmentIntentType
)
SELECT TOP 300 fx, dose_gy, srs,
       SUM(CASE WHEN course_intent IN ('Palliative', 'zPalliative w/chemo', 'zEmergency') THEN 1 ELSE 0 END) AS n_palliative,
       SUM(CASE WHEN course_intent IN ('Curative', 'Definitive', 'zCurative w/chemo', 'zRadical', 'zPre-op', 'zPost-op',
                                       'zConcurrent', 'zConcomitant') THEN 1 ELSE 0 END) AS n_curative,
       SUM(CASE WHEN course_intent IN ('NA', 'xUnknown', '<null>', 'Other', 'zProtocol', 'zConsult Only', 'zBenign')
                THEN 1 ELSE 0 END) AS n_unknown,
       COUNT(*) AS n_plans
FROM sched
GROUP BY fx, dose_gy, srs
ORDER BY n_plans DESC;

-- R13. Sanity check of PrimaryRefPointPlanned units: dose per fraction distribution buckets.
WITH treated AS (
    SELECT DISTINCT th.DimPlanID FROM DWH.FactTreatmentHistory th
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated') AND th.IsBrachy = 0
)
SELECT CASE WHEN p.PrimaryRefPointPlanned IS NULL OR p.NoFractions IS NULL OR p.NoFractions = 0 THEN 'missing'
            WHEN p.PrimaryRefPointPlanned / p.NoFractions < 0.5 THEN '<0.5'
            WHEN p.PrimaryRefPointPlanned / p.NoFractions < 1.5 THEN '0.5-1.5'
            WHEN p.PrimaryRefPointPlanned / p.NoFractions < 2.5 THEN '1.5-2.5'
            WHEN p.PrimaryRefPointPlanned / p.NoFractions < 5 THEN '2.5-5'
            WHEN p.PrimaryRefPointPlanned / p.NoFractions < 25 THEN '5-25'
            ELSE '>=25' END AS dose_per_fx_bucket,
       COUNT(*) AS n_plans
FROM treated t JOIN DWH.DimPlan p ON p.DimPlanID = t.DimPlanID
GROUP BY CASE WHEN p.PrimaryRefPointPlanned IS NULL OR p.NoFractions IS NULL OR p.NoFractions = 0 THEN 'missing'
            WHEN p.PrimaryRefPointPlanned / p.NoFractions < 0.5 THEN '<0.5'
            WHEN p.PrimaryRefPointPlanned / p.NoFractions < 1.5 THEN '0.5-1.5'
            WHEN p.PrimaryRefPointPlanned / p.NoFractions < 2.5 THEN '1.5-2.5'
            WHEN p.PrimaryRefPointPlanned / p.NoFractions < 5 THEN '2.5-5'
            WHEN p.PrimaryRefPointPlanned / p.NoFractions < 25 THEN '5-25'
            ELSE '>=25' END
ORDER BY dose_per_fx_bucket;
