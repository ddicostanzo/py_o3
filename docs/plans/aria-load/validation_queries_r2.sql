-- Aria DWH -> O3 loader: validation round 2 (read-only, aggregate output only).
-- Fixes Q4/Q5/Q9 (Msg 130) by computing per-plan flags in a CTE, and narrows "treated" to real treatment records.

-- R1. What do treatment-history rows look like? (placeholder vs delivered, EBRT vs brachy)
SELECT th.IsBrachy,
       ISNULL(th.TreatmentDeliveryType, '<null>') AS delivery_type,
       ISNULL(th.RecordStatus, '<null>') AS record_status,
       CASE WHEN th.TreatmentRecordDateTime IS NULL THEN 'no record time' ELSE 'has record time' END AS rec_time,
       CASE WHEN th.FractionNumber IS NULL THEN 'no fx#' ELSE 'fx#' END AS fx,
       COUNT(*) AS n_rows, COUNT(DISTINCT th.DimPlanID) AS n_plans
FROM DWH.FactTreatmentHistory th
GROUP BY th.IsBrachy, th.TreatmentDeliveryType, th.RecordStatus,
         CASE WHEN th.TreatmentRecordDateTime IS NULL THEN 'no record time' ELSE 'has record time' END,
         CASE WHEN th.FractionNumber IS NULL THEN 'no fx#' ELSE 'fx#' END
ORDER BY n_rows DESC;

-- R2. Per-plan flags, then plans by type/intent/status: treated vs not, PlanUID presence.
WITH plan_flags AS (
    SELECT th.DimPlanID,
           MAX(CASE WHEN th.TreatmentRecordDateTime IS NOT NULL
                     AND th.RecordStatus IN ('Treated', 'Pt. Treated') THEN 1 ELSE 0 END) AS treated,
           MAX(th.IsBrachy) AS is_brachy
    FROM DWH.FactTreatmentHistory th
    GROUP BY th.DimPlanID
)
SELECT p.TreatmentType, ISNULL(p.PlanIntent, '<null>') AS plan_intent, l.LookupDescriptionENU AS plan_status,
       COUNT(*) AS n_plans,
       SUM(ISNULL(f.treated, 0)) AS n_treated,
       SUM(CASE WHEN ISNULL(f.treated, 0) = 1 AND p.PlanUID IS NULL THEN 1 ELSE 0 END) AS n_treated_null_uid
FROM DWH.DimPlan p
LEFT JOIN plan_flags f ON f.DimPlanID = p.DimPlanID
LEFT JOIN DWH.DimLookup l ON l.DimLookupID = p.DimLookupID_PlanStatus
GROUP BY p.TreatmentType, p.PlanIntent, l.LookupDescriptionENU
ORDER BY n_plans DESC;

-- R3. Treated-plan PlanUID uniqueness.
WITH treated AS (
    SELECT DISTINCT th.DimPlanID FROM DWH.FactTreatmentHistory th
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')
)
SELECT COUNT(*) AS n_treated_plans, COUNT(DISTINCT p.PlanUID) AS n_distinct_uid,
       COUNT(DISTINCT p.DimCourseID) AS n_courses, COUNT(DISTINCT c.DimPatientID) AS n_patients
FROM treated t JOIN DWH.DimPlan p ON p.DimPlanID = t.DimPlanID
JOIN DWH.DimCourse c ON c.DimCourseID = p.DimCourseID;

-- R4. (was Q5) Untreated, non-QA plans by year and type: candidates for "treated outside Aria".
WITH treated AS (
    SELECT DISTINCT th.DimPlanID FROM DWH.FactTreatmentHistory th
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')
)
SELECT YEAR(p.CreationDate) AS yr_created, p.TreatmentType, l.LookupDescriptionENU AS plan_status, COUNT(*) AS n
FROM DWH.DimPlan p
LEFT JOIN treated t ON t.DimPlanID = p.DimPlanID
LEFT JOIN DWH.DimLookup l ON l.DimLookupID = p.DimLookupID_PlanStatus
WHERE t.DimPlanID IS NULL
  AND ISNULL(p.PlanIntent, '') NOT IN ('VERIFICATION', 'MACHINE_QA', 'SERVICE')
GROUP BY YEAR(p.CreationDate), p.TreatmentType, l.LookupDescriptionENU
ORDER BY yr_created, p.TreatmentType, n DESC;

-- R5. (was Q8) Grain on delivered EBRT rows only: rows per (plan, field, fraction).
SELECT n_rows_per_key, COUNT(*) AS n_keys FROM (
    SELECT th.DimPlanID, th.DimFieldID, th.FractionNumber, COUNT(*) AS n_rows_per_key
    FROM DWH.FactTreatmentHistory th
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')
      AND th.IsBrachy = 0
    GROUP BY th.DimPlanID, th.DimFieldID, th.FractionNumber) x
GROUP BY n_rows_per_key ORDER BY n_rows_per_key;

-- R6. Session grain: does one plan fraction span several calendar days, and do sessions hold several plans?
WITH d AS (
    SELECT th.DimCourseID, th.DimPlanID, th.FractionNumber, CAST(th.TreatmentRecordDateTime AS date) AS tx_day
    FROM DWH.FactTreatmentHistory th
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')
)
SELECT 'days per plan fraction' AS metric, n, COUNT(*) AS n_keys FROM (
    SELECT DimPlanID, FractionNumber, COUNT(DISTINCT tx_day) AS n FROM d GROUP BY DimPlanID, FractionNumber) a
GROUP BY n
UNION ALL
SELECT 'plans per course day', n, COUNT(*) FROM (
    SELECT DimCourseID, tx_day, COUNT(DISTINCT DimPlanID) AS n FROM d GROUP BY DimCourseID, tx_day) b
GROUP BY n
ORDER BY metric, n;

-- R7. (was Q9) Prescriptions reached from treatment history.
WITH rx_used AS (SELECT DISTINCT ctrPrescriptionSer FROM DWH.FactTreatmentHistory WHERE ctrPrescriptionSer IS NOT NULL)
SELECT COUNT(*) AS n_rx, SUM(CASE WHEN u.ctrPrescriptionSer IS NOT NULL THEN 1 ELSE 0 END) AS n_rx_reached,
       MIN(YEAR(rx.CreationDate)) AS first_rx_year
FROM DWH.DimPrescription rx
LEFT JOIN rx_used u ON u.ctrPrescriptionSer = rx.ctrPrescriptionSer;

-- R8. The 283 extra DimPatient rows: is ctrPatientSer shared between RO and MO rows?
SELECT f.MOROIndicator, COUNT(*) AS n_rows
FROM DWH.DimPatient p
JOIN DWH.FactPatient f ON f.DimPatientID = p.DimPatientID
WHERE p.ctrPatientSer IN (SELECT ctrPatientSer FROM DWH.DimPatient GROUP BY ctrPatientSer HAVING COUNT(*) > 1)
GROUP BY f.MOROIndicator;

-- R9. Demographic coverage for the cohort (patients with a treated plan): counts of non-null only.
WITH cohort AS (
    SELECT DISTINCT th.DimPatientID FROM DWH.FactTreatmentHistory th
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')
)
SELECT COUNT(*) AS n_cohort,
       SUM(CASE WHEN p.PatientDateOfBirth IS NOT NULL THEN 1 ELSE 0 END) AS n_dob,
       SUM(CASE WHEN p.PatientDeathDate IS NOT NULL THEN 1 ELSE 0 END) AS n_death_date,
       SUM(CASE WHEN p.PatientDeathStatus = 'Dead' THEN 1 ELSE 0 END) AS n_dead,
       SUM(CASE WHEN p.PatientDeathCause IS NOT NULL AND p.PatientDeathCause <> '' THEN 1 ELSE 0 END) AS n_death_cause_text,
       SUM(CASE WHEN f.DimLookupID_PatientDeathCause IS NOT NULL AND f.DimLookupID_PatientDeathCause > 0 THEN 1 ELSE 0 END) AS n_death_cause_lookup,
       SUM(CASE WHEN loc.PostalCode IS NOT NULL AND loc.PostalCode <> '' THEN 1 ELSE 0 END) AS n_postal_code,
       SUM(CASE WHEN p.PatientLanguage IS NOT NULL THEN 1 ELSE 0 END) AS n_language
FROM cohort c
JOIN DWH.DimPatient p ON p.DimPatientID = c.DimPatientID
JOIN DWH.FactPatient f ON f.DimPatientID = p.DimPatientID
LEFT JOIN DWH.DimLocation loc ON loc.DimLocationID = f.DimLocationID;

-- R10. Diagnosis code schemes 19 / 20 / 60: shortest and longest code per scheme (codes are not identifiers).
SELECT d.DiagnosisCodeClsSchemeId, MIN(d.DiagnosisCode) AS min_code, MAX(d.DiagnosisCode) AS max_code,
       MIN(d.DiagnosisTableENU) AS table_label_a, MAX(d.DiagnosisTableENU) AS table_label_b, COUNT(*) AS n_codes
FROM DWH.DimDiagnosisCode d
WHERE d.DiagnosisCodeClsSchemeId IN (19, 20, 60)
GROUP BY d.DiagnosisCodeClsSchemeId;

-- R11. Field-level: technique/radiation type per plan TreatmentType for delivered rows (for EBRT details maps).
SELECT p.TreatmentType, ISNULL(th.RadiationType, '<null>') AS radiation_type, l.LookupDescriptionENU AS field_technique,
       COUNT(DISTINCT th.DimPlanID) AS n_plans
FROM DWH.FactTreatmentHistory th
JOIN DWH.DimPlan p ON p.DimPlanID = th.DimPlanID
LEFT JOIN DWH.DimLookup l ON l.DimLookupID = th.DimLookupID_FieldTechnique
WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')
GROUP BY p.TreatmentType, th.RadiationType, l.LookupDescriptionENU
ORDER BY p.TreatmentType, n_plans DESC;
