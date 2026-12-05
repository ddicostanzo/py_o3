-- Aria DWH -> O3 loader: validation round 7 — value spellings and data-quality checks raised by code review
-- (aggregate output only: labels, codes and counts; no identifiers).

-- R24. EnergyMode spellings on treated EBRT plans (FFF detection, spec 5.6).
WITH treated AS (
    SELECT DISTINCT th.DimPlanID FROM DWH.FactTreatmentHistory th
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated') AND th.IsBrachy = 0
)
SELECT TOP 60 ISNULL(p.EnergyMode, '<null>') AS energy_mode, COUNT(*) AS n_plans
FROM treated t JOIN DWH.DimPlan p ON p.DimPlanID = t.DimPlanID
GROUP BY p.EnergyMode
ORDER BY n_plans DESC;

-- R25. Brachy isotope spellings and pulse counts (brachy modality, spec 5.6).
SELECT ISNULL(b.SourceIsotopeName, '<null>') AS isotope,
       CASE WHEN b.DeliveredNumberOfPulses > 1 THEN 'pulses>1' ELSE 'pulses<=1/null' END AS pulses,
       COUNT(DISTINCT b.DimPlanID) AS n_plans
FROM DWH.FactBrachyTreatment b
GROUP BY b.SourceIsotopeName, CASE WHEN b.DeliveredNumberOfPulses > 1 THEN 'pulses>1' ELSE 'pulses<=1/null' END
ORDER BY n_plans DESC;

-- R26. Delivery types on the Y-90 machine (RADPHARM detection uses TREATMENT/CONTINUATION records only).
SELECT ISNULL(th.TreatmentDeliveryType, '<null>') AS delivery_type, p.TreatmentType, COUNT(DISTINCT th.DimPlanID) AS n_plans
FROM DWH.FactTreatmentHistory th
JOIN DWH.DimMachine m ON m.DimMachineID = th.DimActualMachineID
JOIN DWH.DimPlan p ON p.DimPlanID = th.DimPlanID
WHERE m.MachineId = 'Y-90' AND th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')
GROUP BY th.TreatmentDeliveryType, p.TreatmentType
ORDER BY n_plans DESC;

-- R27. Primary course diagnoses: how many courses have more than one primary, and the status labels involved.
SELECT n_primary, ISNULL(l.LookupDescriptionENU, '<null>') AS dx_status, COUNT(*) AS n_rows
FROM (SELECT cd.DimCourseID, cd.DimLookupID_DiagnosisObjectStatus,
             COUNT(*) OVER (PARTITION BY cd.DimCourseID) AS n_primary
      FROM DWH.FactCourseDiagnosis cd WHERE cd.IsPrimary = 1) x
LEFT JOIN DWH.DimLookup l ON l.DimLookupID = x.DimLookupID_DiagnosisObjectStatus
GROUP BY n_primary, l.LookupDescriptionENU
ORDER BY n_primary, n_rows DESC;

-- R28. Stereotactic charges that were credited or deleted (the loader now ignores them).
SELECT COALESCE(NULLIF(pc.ProcedureCode, ''), pc.ProcedureBillingCode) AS code,
       CASE WHEN fab.CreditedDateTime IS NOT NULL THEN 'credited' ELSE 'not credited' END AS credited,
       ISNULL(fab.ObjectStatus, '<null>') AS object_status,
       COUNT(*) AS n_charges
FROM DWH.FactActivityBilling fab
JOIN DWH.DimProcedureCode pc ON pc.DimProcedureCodeID = fab.DimProcedureCodeID
WHERE COALESCE(NULLIF(pc.ProcedureCode, ''), pc.ProcedureBillingCode) IN ('77371', '77372', '77373', 'G0173', 'G0251')
GROUP BY COALESCE(NULLIF(pc.ProcedureCode, ''), pc.ProcedureBillingCode),
         CASE WHEN fab.CreditedDateTime IS NOT NULL THEN 'credited' ELSE 'not credited' END, fab.ObjectStatus
ORDER BY code, n_charges DESC;

-- R29. Prescription links on delivered records: placeholder vs real, and plans linked to more than one prescription.
WITH links AS (
    SELECT th.DimPlanID, th.ctrPrescriptionSer
    FROM DWH.FactTreatmentHistory th
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')
)
SELECT CASE WHEN l.ctrPrescriptionSer IS NULL THEN 'null'
            WHEN rx.ctrPrescriptionSer IS NULL THEN 'no DimPrescription row'
            WHEN rx.PrescriptionName = 'NA' THEN 'placeholder (NA)'
            ELSE 'real' END AS link_kind,
       COUNT(DISTINCT l.DimPlanID) AS n_plans
FROM links l
LEFT JOIN DWH.DimPrescription rx ON rx.ctrPrescriptionSer = l.ctrPrescriptionSer
GROUP BY CASE WHEN l.ctrPrescriptionSer IS NULL THEN 'null'
              WHEN rx.ctrPrescriptionSer IS NULL THEN 'no DimPrescription row'
              WHEN rx.PrescriptionName = 'NA' THEN 'placeholder (NA)'
              ELSE 'real' END;

-- R30. TreatmentOrientation spellings on treated plans (PatientPosition maps DICOM codes such as HFS, FFP, HFDL).
WITH treated AS (
    SELECT DISTINCT th.DimPlanID FROM DWH.FactTreatmentHistory th
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')
)
SELECT ISNULL(p.TreatmentOrientation, '<null>') AS orientation, COUNT(*) AS n_plans
FROM treated t JOIN DWH.DimPlan p ON p.DimPlanID = t.DimPlanID
GROUP BY p.TreatmentOrientation
ORDER BY n_plans DESC;
