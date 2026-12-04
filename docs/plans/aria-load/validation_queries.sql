-- Aria DWH -> O3 loader: pre-spec validation queries (read-only, aggregate output only).
-- Every query returns counts or category labels, never identifiers, names, dates of birth or free text.
-- Run against the Aria DWH database (schema DWH). Paste each result set back (Q-number + rows).

-- Q1. Grain: are the Dim tables one row per Aria serial, or history (SCD) rows?
SELECT 'DimPatient' AS t, COUNT(*) AS n_rows, COUNT(DISTINCT ctrPatientSer) AS n_ser FROM DWH.DimPatient
UNION ALL SELECT 'FactPatient', COUNT(*), COUNT(DISTINCT DimPatientID) FROM DWH.FactPatient
UNION ALL SELECT 'DimCourse', COUNT(*), COUNT(DISTINCT ctrCourseSer) FROM DWH.DimCourse
UNION ALL SELECT 'DimPlan', COUNT(*), COUNT(DISTINCT ctrPlanSetupSer) FROM DWH.DimPlan
UNION ALL SELECT 'DimField', COUNT(*), COUNT(DISTINCT DimFieldID) FROM DWH.DimField
UNION ALL SELECT 'DimPrescription', COUNT(*), COUNT(DISTINCT ctrPrescriptionSer) FROM DWH.DimPrescription;

-- Q2. MRN (DimPatient.PatientId) uniqueness and emptiness.
SELECT COUNT(*) AS n_patients,
       SUM(CASE WHEN PatientId IS NULL OR LTRIM(RTRIM(PatientId)) = '' THEN 1 ELSE 0 END) AS n_blank_mrn,
       COUNT(DISTINCT PatientId) AS n_distinct_mrn,
       SUM(CASE WHEN IsMOTestPatient = 1 THEN 1 ELSE 0 END) AS n_mo_test
FROM DWH.DimPatient;

-- Q3. Cohort size: patients / courses / plans with at least one FactTreatmentHistory row.
SELECT COUNT(DISTINCT th.DimPatientID) AS n_patients,
       COUNT(DISTINCT th.DimCourseID)  AS n_courses,
       COUNT(DISTINCT th.DimPlanID)    AS n_plans,
       SUM(CASE WHEN th.IsBrachy = 1 THEN 1 ELSE 0 END) AS n_brachy_rows,
       COUNT(*) AS n_rows,
       MIN(YEAR(th.TreatmentRecordDateTime)) AS first_year,
       MAX(YEAR(th.TreatmentRecordDateTime)) AS last_year
FROM DWH.FactTreatmentHistory th;

-- Q4. Plans: treated vs not, PlanUID presence/uniqueness, plan status labels.
SELECT l.LookupDescriptionENU AS plan_status,
       COUNT(*) AS n_plans,
       SUM(CASE WHEN EXISTS (SELECT 1 FROM DWH.FactTreatmentHistory th WHERE th.DimPlanID = p.DimPlanID)
                THEN 1 ELSE 0 END) AS n_with_history,
       SUM(CASE WHEN p.PlanUID IS NULL THEN 1 ELSE 0 END) AS n_null_uid
FROM DWH.DimPlan p
LEFT JOIN DWH.DimLookup l ON l.DimLookupID = p.DimLookupID_PlanStatus
GROUP BY l.LookupDescriptionENU
ORDER BY n_plans DESC;

SELECT COUNT(*) AS n_treated_plans, COUNT(DISTINCT p.PlanUID) AS n_distinct_uid
FROM DWH.DimPlan p
WHERE EXISTS (SELECT 1 FROM DWH.FactTreatmentHistory th WHERE th.DimPlanID = p.DimPlanID);

-- Q5. Plans without treatment history by first-treatment year (for the "treated outside Aria" issue).
SELECT YEAR(COALESCE(p.FirstDayOfTreatment, p.CreationDate)) AS yr, p.TreatmentType, COUNT(*) AS n
FROM DWH.DimPlan p
WHERE NOT EXISTS (SELECT 1 FROM DWH.FactTreatmentHistory th WHERE th.DimPlanID = p.DimPlanID)
GROUP BY YEAR(COALESCE(p.FirstDayOfTreatment, p.CreationDate)), p.TreatmentType
ORDER BY yr, p.TreatmentType;

-- Q6. Prescription linkage: does FactTreatmentHistory.ctrPrescriptionSer reach DimPrescription, and how many
--     prescriptions per plan / plans per prescription?
SELECT COUNT(DISTINCT th.DimPlanID) AS n_treated_plans,
       COUNT(DISTINCT CASE WHEN th.ctrPrescriptionSer IS NOT NULL THEN th.DimPlanID END) AS n_plans_with_rx_ser,
       COUNT(DISTINCT CASE WHEN rx.DimPrescriptionID IS NOT NULL THEN th.DimPlanID END) AS n_plans_rx_found
FROM DWH.FactTreatmentHistory th
LEFT JOIN DWH.DimPrescription rx ON rx.ctrPrescriptionSer = th.ctrPrescriptionSer;

SELECT n_rx_per_plan, COUNT(*) AS n_plans FROM (
    SELECT th.DimPlanID, COUNT(DISTINCT th.ctrPrescriptionSer) AS n_rx_per_plan
    FROM DWH.FactTreatmentHistory th GROUP BY th.DimPlanID) x
GROUP BY n_rx_per_plan ORDER BY n_rx_per_plan;

-- Q7. Coded-value inventories (labels + counts) for the stage-1 maps.
SELECT 'Gender' AS k, l.LookupDescriptionENU AS v, COUNT(*) AS n FROM DWH.FactPatient f
  LEFT JOIN DWH.DimLookup l ON l.DimLookupID = f.DimLookupID_Gender GROUP BY l.LookupDescriptionENU
UNION ALL SELECT 'Race', l.LookupDescriptionENU, COUNT(*) FROM DWH.FactPatient f
  LEFT JOIN DWH.DimLookup l ON l.DimLookupID = f.DimLookupID_Race GROUP BY l.LookupDescriptionENU
UNION ALL SELECT 'Ethnicity', p.Ethnicity, COUNT(*) FROM DWH.DimPatient p GROUP BY p.Ethnicity
UNION ALL SELECT 'PatientStatus', l.LookupDescriptionENU, COUNT(*) FROM DWH.FactPatient f
  LEFT JOIN DWH.DimLookup l ON l.DimLookupID = f.DimLookupID_PatientStatus GROUP BY l.LookupDescriptionENU
UNION ALL SELECT 'DeathStatus', p.PatientDeathStatus, COUNT(*) FROM DWH.DimPatient p GROUP BY p.PatientDeathStatus
UNION ALL SELECT 'MOROIndicator', f.MOROIndicator, COUNT(*) FROM DWH.FactPatient f GROUP BY f.MOROIndicator
UNION ALL SELECT 'SmokingUseStatus', p.SmokingUseStatus, COUNT(*) FROM DWH.DimPatient p GROUP BY p.SmokingUseStatus
UNION ALL SELECT 'AlcoholUseStatus', p.AlcoholUseStatus, COUNT(*) FROM DWH.DimPatient p GROUP BY p.AlcoholUseStatus
UNION ALL SELECT 'ClinicalTrial', p.ClinicalTrial, COUNT(*) FROM DWH.DimPatient p GROUP BY p.ClinicalTrial
UNION ALL SELECT 'PatientLanguage', p.PatientLanguage, COUNT(*) FROM DWH.DimPatient p GROUP BY p.PatientLanguage
UNION ALL SELECT 'CourseIntent', l.LookupDescriptionENU, COUNT(*) FROM DWH.DimCourse c
  LEFT JOIN DWH.DimLookup l ON l.DimLookupID = c.DimLookupID_TreatmentIntentType GROUP BY l.LookupDescriptionENU
UNION ALL SELECT 'CourseClinicalStatus', l.LookupDescriptionENU, COUNT(*) FROM DWH.DimCourse c
  LEFT JOIN DWH.DimLookup l ON l.DimLookupID = c.DimLookupID_ClinicalStatus GROUP BY l.LookupDescriptionENU
UNION ALL SELECT 'PlanIntent', p.PlanIntent, COUNT(*) FROM DWH.DimPlan p GROUP BY p.PlanIntent
UNION ALL SELECT 'PlanTreatmentType', p.TreatmentType, COUNT(*) FROM DWH.DimPlan p GROUP BY p.TreatmentType
UNION ALL SELECT 'PlanTreatmentTechnique', p.TreatmentTechnique, COUNT(*) FROM DWH.DimPlan p GROUP BY p.TreatmentTechnique
UNION ALL SELECT 'PlanRTTreatmentTechnique', p.RTTreatmentTechnique, COUNT(*) FROM DWH.DimPlan p GROUP BY p.RTTreatmentTechnique
UNION ALL SELECT 'PlanIMRTOrRapidArc', p.IMRTOrRapidArc, COUNT(*) FROM DWH.DimPlan p GROUP BY p.IMRTOrRapidArc
UNION ALL SELECT 'PlanTreatmentOrientation', p.TreatmentOrientation, COUNT(*) FROM DWH.DimPlan p GROUP BY p.TreatmentOrientation
UNION ALL SELECT 'PlanRelationshipType', p.RelationshipType, COUNT(*) FROM DWH.DimPlan p GROUP BY p.RelationshipType
UNION ALL SELECT 'ThRadiationType', th.RadiationType, COUNT(*) FROM DWH.FactTreatmentHistory th GROUP BY th.RadiationType
UNION ALL SELECT 'ThNominalEnergy', CAST(th.NominalEnergy AS nvarchar(64)), COUNT(*) FROM DWH.FactTreatmentHistory th GROUP BY th.NominalEnergy
UNION ALL SELECT 'ThDeliveryType', th.TreatmentDeliveryType, COUNT(*) FROM DWH.FactTreatmentHistory th GROUP BY th.TreatmentDeliveryType
UNION ALL SELECT 'ThRecordStatus', th.RecordStatus, COUNT(*) FROM DWH.FactTreatmentHistory th GROUP BY th.RecordStatus
UNION ALL SELECT 'ThTerminationStatus', th.TerminationStatus, COUNT(*) FROM DWH.FactTreatmentHistory th GROUP BY th.TerminationStatus
UNION ALL SELECT 'ThFieldTechnique', l.LookupDescriptionENU, COUNT(*) FROM DWH.FactTreatmentHistory th
  LEFT JOIN DWH.DimLookup l ON l.DimLookupID = th.DimLookupID_FieldTechnique GROUP BY l.LookupDescriptionENU
UNION ALL SELECT 'RxPhaseType', rx.PhaseType, COUNT(*) FROM DWH.DimPrescription rx GROUP BY rx.PhaseType
UNION ALL SELECT 'RxTechnique', rx.Technique, COUNT(*) FROM DWH.DimPrescription rx GROUP BY rx.Technique
UNION ALL SELECT 'RxStatus', rx.Status, COUNT(*) FROM DWH.DimPrescription rx GROUP BY rx.Status
UNION ALL SELECT 'RxAnatomyRole', CAST(a.AnatomyRole AS nvarchar(64)) + ' | ' + ISNULL(a.ItemType, '') + ' | ' + ISNULL(a.ItemValueUnit, ''), COUNT(*)
  FROM DWH.DimPrescriptionAnatomy a GROUP BY a.AnatomyRole, a.ItemType, a.ItemValueUnit
UNION ALL SELECT 'RxPropertyType', CAST(pp.PropertyType AS nvarchar(64)) + ' | ' + ISNULL(CAST(pp.ItemType AS nvarchar(64)), ''), COUNT(*)
  FROM DWH.DimPrescriptionProperty pp GROUP BY pp.PropertyType, pp.ItemType
UNION ALL SELECT 'MachineType', m.MachineType + ' | ' + ISNULL(m.MachineModel, ''), COUNT(*) FROM DWH.DimMachine m GROUP BY m.MachineType, m.MachineModel
ORDER BY k, n DESC;

-- Q8. FactTreatmentHistory grain: rows per (plan, field, fraction); multiple rows mean corrections/partials.
SELECT n_rows_per_key, COUNT(*) AS n_keys FROM (
    SELECT th.DimPlanID, th.DimFieldID, th.FractionNumber, COUNT(*) AS n_rows_per_key
    FROM DWH.FactTreatmentHistory th GROUP BY th.DimPlanID, th.DimFieldID, th.FractionNumber) x
GROUP BY n_rows_per_key ORDER BY n_rows_per_key;

-- Q9. Does DimPrescription link to a course some other way (prescriptions with no treatment history)?
SELECT SUM(CASE WHEN EXISTS (SELECT 1 FROM DWH.FactTreatmentHistory th WHERE th.ctrPrescriptionSer = rx.ctrPrescriptionSer)
                THEN 1 ELSE 0 END) AS n_rx_reached_by_history,
       COUNT(*) AS n_rx
FROM DWH.DimPrescription rx;

-- Q10. Diagnosis linkage (stage 3): course diagnoses that resolve to a patient diagnosis, ICD scheme spread.
SELECT d.DiagnosisCodeClsSchemeId, COUNT(*) AS n,
       SUM(CASE WHEN cd.FactPatientDiagnosisID IS NULL THEN 1 ELSE 0 END) AS n_no_patient_dx
FROM DWH.FactCourseDiagnosis cd
LEFT JOIN DWH.DimDiagnosisCode d ON d.DimDiagnosisCodeID = cd.DimDiagnosisCodeID
GROUP BY d.DiagnosisCodeClsSchemeId;
