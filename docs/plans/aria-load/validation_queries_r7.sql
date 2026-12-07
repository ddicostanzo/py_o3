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

-- Note: the text of R31-R34 was not saved; only their results were recorded. R35 below was saved with #188 and is
-- the exact SQL that was run on the DWH.

-- R35. Fluence add-on on delivered photon records (FFF detection, #182/#188). Aggregate output only:
-- add-on labels, machine ids, energies and counts; no patient or plan identifiers.
-- Same record filter as the loader: delivered (Treated / Pt. Treated, record time set), TREATMENT/CONTINUATION,
-- photons (RadiationType X), NominalEnergy 1000 keV or more. Only the actual slots DimActualAddOnID1-10 are read.

-- R35a. Every add-on type/id that occurs in the actual slots, by slot. Answers: is FFF spelled 'FFF', and which
-- other PrimaryFluenceMode ids exist (e.g. STANDARD / SRS)?
WITH rec AS (
    SELECT th.FactTreatmentHistoryID, th.DimActualMachineID, th.NominalEnergy,
           th.DimActualAddOnID1, th.DimActualAddOnID2, th.DimActualAddOnID3, th.DimActualAddOnID4, th.DimActualAddOnID5,
           th.DimActualAddOnID6, th.DimActualAddOnID7, th.DimActualAddOnID8, th.DimActualAddOnID9, th.DimActualAddOnID10
    FROM DWH.FactTreatmentHistory th
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')
      AND th.TreatmentDeliveryType IN ('TREATMENT', 'CONTINUATION')
      AND UPPER(LTRIM(RTRIM(th.RadiationType))) = 'X' AND th.NominalEnergy >= 1000
), slots AS (
    SELECT r.FactTreatmentHistoryID, r.DimActualMachineID, r.NominalEnergy, s.slot, s.addon_id
    FROM rec r
    CROSS APPLY (VALUES (1, r.DimActualAddOnID1), (2, r.DimActualAddOnID2), (3, r.DimActualAddOnID3),
                        (4, r.DimActualAddOnID4), (5, r.DimActualAddOnID5), (6, r.DimActualAddOnID6),
                        (7, r.DimActualAddOnID7), (8, r.DimActualAddOnID8), (9, r.DimActualAddOnID9),
                        (10, r.DimActualAddOnID10)) s(slot, addon_id)
    WHERE s.addon_id IS NOT NULL
)
SELECT s.slot, ISNULL(ao.AddOnType, '<no DimAddOn row>') AS addon_type, ISNULL(ao.AddOnId, '<null>') AS addon_id,
       '[' + ao.AddOnId + ']' AS addon_id_bracketed,  -- shows leading/trailing spaces
       COUNT(*) AS n_records
FROM slots s
LEFT JOIN DWH.DimAddOn ao ON ao.DimAddOnID = s.addon_id
GROUP BY s.slot, ao.AddOnType, ao.AddOnId
ORDER BY ao.AddOnType, ao.AddOnId, s.slot;

-- R35b. Fluence state per record by machine and energy: none / FFF / other PrimaryFluenceMode id / several.
-- Answers: which machines deliver FFF, at which energies, and whether a non-FFF fluence id is ever recorded.
WITH rec AS (
    SELECT th.FactTreatmentHistoryID, th.DimActualMachineID, th.NominalEnergy,
           th.DimActualAddOnID1, th.DimActualAddOnID2, th.DimActualAddOnID3, th.DimActualAddOnID4, th.DimActualAddOnID5,
           th.DimActualAddOnID6, th.DimActualAddOnID7, th.DimActualAddOnID8, th.DimActualAddOnID9, th.DimActualAddOnID10
    FROM DWH.FactTreatmentHistory th
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')
      AND th.TreatmentDeliveryType IN ('TREATMENT', 'CONTINUATION')
      AND UPPER(LTRIM(RTRIM(th.RadiationType))) = 'X' AND th.NominalEnergy >= 1000
), fluence AS (
    SELECT r.FactTreatmentHistoryID, r.DimActualMachineID, r.NominalEnergy,
           COUNT(DISTINCT LTRIM(RTRIM(ao.AddOnId))) AS n_ids,
           MAX(LTRIM(RTRIM(ao.AddOnId))) AS one_id
    FROM rec r
    CROSS APPLY (VALUES (r.DimActualAddOnID1), (r.DimActualAddOnID2), (r.DimActualAddOnID3), (r.DimActualAddOnID4),
                        (r.DimActualAddOnID5), (r.DimActualAddOnID6), (r.DimActualAddOnID7), (r.DimActualAddOnID8),
                        (r.DimActualAddOnID9), (r.DimActualAddOnID10)) s(addon_id)
    LEFT JOIN DWH.DimAddOn ao ON ao.DimAddOnID = s.addon_id AND LTRIM(RTRIM(ao.AddOnType)) = 'PrimaryFluenceMode'
    GROUP BY r.FactTreatmentHistoryID, r.DimActualMachineID, r.NominalEnergy
)
SELECT ISNULL(m.MachineId, '<null>') AS machine, f.NominalEnergy AS energy_kev,
       CASE WHEN f.n_ids = 0 THEN 'none'
            WHEN f.n_ids > 1 THEN 'several'
            WHEN f.one_id = 'FFF' THEN 'FFF'
            ELSE 'other:' + f.one_id END AS fluence_state,
       COUNT(*) AS n_records
FROM fluence f
LEFT JOIN DWH.DimMachine m ON m.DimMachineID = f.DimActualMachineID
GROUP BY m.MachineId, f.NominalEnergy,
         CASE WHEN f.n_ids = 0 THEN 'none' WHEN f.n_ids > 1 THEN 'several'
              WHEN f.one_id = 'FFF' THEN 'FFF' ELSE 'other:' + f.one_id END
ORDER BY machine, energy_kev, fluence_state;

-- R35c. Plans whose delivered photon records at one energy mix fluence states (#188 precedence: today FFF wins).
WITH rec AS (
    SELECT th.FactTreatmentHistoryID, th.DimPlanID, th.NominalEnergy,
           th.DimActualAddOnID1, th.DimActualAddOnID2, th.DimActualAddOnID3, th.DimActualAddOnID4, th.DimActualAddOnID5,
           th.DimActualAddOnID6, th.DimActualAddOnID7, th.DimActualAddOnID8, th.DimActualAddOnID9, th.DimActualAddOnID10
    FROM DWH.FactTreatmentHistory th
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')
      AND th.TreatmentDeliveryType IN ('TREATMENT', 'CONTINUATION')
      AND UPPER(LTRIM(RTRIM(th.RadiationType))) = 'X' AND th.NominalEnergy >= 1000
), state AS (
    SELECT r.FactTreatmentHistoryID, r.DimPlanID, r.NominalEnergy,
           CASE WHEN MAX(CASE WHEN LTRIM(RTRIM(ao.AddOnId)) = 'FFF' THEN 1 ELSE 0 END) = 1 THEN 'FFF'
                WHEN COUNT(ao.DimAddOnID) > 0 THEN 'other'
                ELSE 'none' END AS st
    FROM rec r
    CROSS APPLY (VALUES (r.DimActualAddOnID1), (r.DimActualAddOnID2), (r.DimActualAddOnID3), (r.DimActualAddOnID4),
                        (r.DimActualAddOnID5), (r.DimActualAddOnID6), (r.DimActualAddOnID7), (r.DimActualAddOnID8),
                        (r.DimActualAddOnID9), (r.DimActualAddOnID10)) s(addon_id)
    LEFT JOIN DWH.DimAddOn ao ON ao.DimAddOnID = s.addon_id AND LTRIM(RTRIM(ao.AddOnType)) = 'PrimaryFluenceMode'
    GROUP BY r.FactTreatmentHistoryID, r.DimPlanID, r.NominalEnergy
), per_energy AS (
    SELECT DimPlanID, NominalEnergy,
           MAX(CASE WHEN st = 'FFF' THEN 1 ELSE 0 END) AS has_fff,
           MAX(CASE WHEN st = 'other' THEN 1 ELSE 0 END) AS has_other,
           MAX(CASE WHEN st = 'none' THEN 1 ELSE 0 END) AS has_none
    FROM state GROUP BY DimPlanID, NominalEnergy
)
SELECT has_fff, has_other, has_none, COUNT(*) AS n_plan_energies, COUNT(DISTINCT DimPlanID) AS n_plans
FROM per_energy
GROUP BY has_fff, has_other, has_none
ORDER BY has_fff DESC, has_other DESC, has_none DESC;

-- R35d. Distinct photon NominalEnergy values (keV) on delivered records: are nominal energies discrete
-- (#188 unrounded vs rounded matching)? Expect only whole-MV multiples of 1000.
SELECT th.NominalEnergy AS energy_kev, COUNT(*) AS n_records, COUNT(DISTINCT th.DimPlanID) AS n_plans
FROM DWH.FactTreatmentHistory th
WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')
  AND th.TreatmentDeliveryType IN ('TREATMENT', 'CONTINUATION')
  AND UPPER(LTRIM(RTRIM(th.RadiationType))) = 'X' AND th.NominalEnergy >= 1000
GROUP BY th.NominalEnergy
ORDER BY th.NominalEnergy;
