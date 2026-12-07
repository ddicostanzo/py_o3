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
