-- Synthetic Aria DWH rows for the load-aria integration test (tests/test_aria_load_mssql.py). Every name, id and MRN is
-- invented (SYNTHETIC_ / FAKE_); the other strings are the vocabulary the loader's maps and rules key on (machine ids,
-- site and intent labels, status and delivery types, procedure codes). Ids are explicit (SET IDENTITY_INSERT), and
-- id 0 / 'NA' is the DWH's placeholder (unknown) member of each dimension.
--
-- Loaded patients (the cohort), one scenario each:
--   A  DimPatientID 1  EBRT 30 x 2.0 Gy VMAT on TB_SD_2022, plus a MACHINE_QA plan (never loaded, dated before the real
--      treatment so a leak would move the course date), an untreated plan in a second course (no course, no plan),
--      an Active (not delivered) record, a placeholder 'NA' primary diagnosis
--   B  2  proton plan on PB360_TR1, 70-100 MeV, facility from the machine's hospital
--   C  3  brachytherapy (HDR Ir-192, INTRACAVITARY) on H64A067, deceased
--   D  4  BID course (two records a day, so 4 sessions) with a record on the placeholder machine 'NA' that is the
--      earliest of all
--   E  5  stereotactic: 3 fractions with a 77373 charge, site Lung -> SBRT; a credited 77371 charge must be ignored
--   F  6  stereotactic: 3 fractions, charge code only in ProcedureBillingCode (blank ProcedureCode), site from the
--      primary ICD code C71.9 -> brain -> SRS
--   G  7  palliative 10 x 30 Gy, course intent 'NA', PlanIntent NULL -> Palliative by schedule
--   Primary-diagnosis cases (#166, #190), six more courses of patient E (id 5), each with a treated 3-fraction plan on
--   the days of E's 77373 charge, no DxSite, VolumeId without a brain keyword. The winning primary is C71.9 (brain ->
--   SRS) except in N, the loser C34.9 (other -> SBRT); the expected DoseDeliveryCategoryId is in the second column:
--   H  course 11  Deleted C34.9 (lower id) + Active C71.9                  -> SRS
--   I  course 12  NULL-status C34.9 (lower id) + Active C71.9              -> SRS
--   J  course 13  NULL-status C71.9 alone                                  -> SRS
--   K  course 14  C71.9 with a status id that has no DimLookup row (99)    -> SRS
--   L  course 15  only a Deleted C71.9: no primary left, VolumeId has no keyword -> site unknown -> NULL
--   N  course 17  Deleted C71.9 (lower id) + NULL-status C34.9 (higher id)  -> SBRT (the Deleted filter alone: the
--                 lowest id would otherwise pick C71.9 -> SRS)
-- Fluence add-on (#182, #188): patient G's plan has three records, 6000 keV with the PrimaryFluenceMode / FFF add-on in
--   DimActualAddOnID3 (the flag is read from any slot), 10000 keV carrying an add-on of another type, and 15000 keV
--   carrying the decoy PrimaryFluenceMode / SYNTHETIC_FLUENCE add-on (another delivered fluence mode). The plan's
--   EnergyMode '15X FFF' names FFF for 15 MV only, and the decoy record vetoes it -> Energy 'X06FFF, X10, X15'.
-- Brachy isotope spelling (#166): patient C has a second course (16) with a PERMANENT brachy plan M whose one source row
--   is 'Pd-103 Model 200' -> Energy 'Pd-103', ModalityId LDR-PERM, TechniqueId INSTIT, nothing unmapped.
-- Prescription tables (Prescription and Phase stage, spec 2026-12-09-aria-prescription.md). Statuses and links are
--   the point; ctrPrescriptionSer 3001-3009, ctrPrescriptionAnatomySer 4001-4012 (item serials 4101-4112):
--   3001 A  course 1  Approved, course-only (no delivered record names it), IMRT, 60 Gy TOTAL DOSE; the container
--           test later retires it and adds an Approved head 3101 (spec 6)
--   3002 B  course 2  Approved, record-linked (the plan's two delivered records name it), no PrescriptionName (name
--           falls back to the plan id), Technique IMPT, 5400 cGy -> 54 Gy
--   3003 F  course 6  Retired predecessor, named by the plan's delivered records, with the Approved successor
--   3004 F  course 6  Approved successor, course-only, 54 Gy
--   3005 G  course 7  Draft, course-only (counted by status, not loaded)
--   3006 D  course 4  Approved, NumberOfFractions 0 -> the whole prescription is skipped
--   3007 E  course 11 Approved, ApprovedOn NULL -> the whole prescription is skipped
--   3008 C  course 3  Approved, record-linked (brachy), two role-2 anatomies: one total-dose item without a unit (that
--           anatomy's two target-dose rows are skipped), one 7 Gy
--   3009 E  course 5  Approved, record-linked, two role-2 anatomies (18 Gy, 24.5 Gy) and a role-1 anatomy that is
--           ignored; two FactPatientPrescription rows (the real fact table has one per anatomy)
-- Expected in the O3 database: 5 RTPrescription + 5 RTPhase rows, 6 + 6 target doses; skips 2 + 2 prescription rows
--   and 3 + 3 target-dose rows; Draft 1 and Retired 1 not loaded by status.
-- Patient classification (#162): every DimPatient row fills the NOT NULL PatientLastName, PatientType and
--   HstryUserName. The names of patients A to G are SYNTHETIC_ placeholders (they contain an underscore, so the
--   person-style test fails), which the classifier excludes at R10 (qa); the container test lifts that with an
--   owner-only --exclusions file whose include lists their MRNs, so they load as before.
--   Q  10  synthetic QA patient, never loaded: a SYNTHETIC_ surname and a first name holding the phantom-style term
--      (SYNTHETIC_PHANTOM), classified qa / R5 (a QA term in the name) and not in the override file's include list.
--      It is in the SQL cohort (RO, course 18, treated plan 19 with a delivered record), so the load report counts it
--      under exclusions.by_rule R5 and the private report lists it.
-- Never loaded:
--   8  MO patient whose ctrPatientSer collides with A's (FactPatient MOROIndicator 'MO')
--   9  RO patient flagged IsMOTestPatient
--   10 Q, the synthetic QA patient (classified qa / R5, see above)
--   0  the placeholder patient / course / plan, whose placeholder plan has a delivered placeholder record

SET IDENTITY_INSERT DWH.DimHospitalDepartment ON;
INSERT INTO DWH.DimHospitalDepartment (DimHospitalDepartmentID, HospitalName) VALUES
    (0, 'NA'),
    (1, 'OSUCCC - James'),
    (2, 'The James Outpatient Care');
SET IDENTITY_INSERT DWH.DimHospitalDepartment OFF;

SET IDENTITY_INSERT DWH.DimResource ON;
INSERT INTO DWH.DimResource (DimResourceID, ctrResourceSer) VALUES
    (0, 0),
    (1, 501),
    (2, 502),
    (3, 503);
SET IDENTITY_INSERT DWH.DimResource OFF;

INSERT INTO DWH.DimResourceDepartmentHospital (DimResourceID, DimHospitalDepartmentID) VALUES
    (1, 1),
    (2, 2),
    (3, 1);

SET IDENTITY_INSERT DWH.DimMachine ON;
INSERT INTO DWH.DimMachine (DimMachineID, MachineId, ctrResourceSer) VALUES
    (0, 'NA', 0),
    (1, 'TB_SD_2022', 501),
    (2, 'PB360_TR1', 502),
    (3, 'H64A067', 503);
SET IDENTITY_INSERT DWH.DimMachine OFF;

SET IDENTITY_INSERT DWH.DimLookup ON;
INSERT INTO DWH.DimLookup (DimLookupID, LookupDescriptionENU) VALUES
    (0, 'NA'),
    (1, 'Male'),
    (2, 'Female'),
    (3, 'White'),
    (4, 'Asian'),
    (5, 'Curative'),
    (6, 'Palliative'),
    (7, 'Deleted'),
    (8, 'Active');
SET IDENTITY_INSERT DWH.DimLookup OFF;

SET IDENTITY_INSERT DWH.DimLocation ON;
INSERT INTO DWH.DimLocation (DimLocationID, PostalCode) VALUES
    (0, 'NA'),
    (1, 'FAKE_ZIP1'),
    (2, 'FAKE_ZIP2');
SET IDENTITY_INSERT DWH.DimLocation OFF;

SET IDENTITY_INSERT DWH.DimDxSite ON;
INSERT INTO DWH.DimDxSite (DimDxSiteID, SiteDescENU) VALUES
    (0, 'NA'),
    (1, 'Lung');
SET IDENTITY_INSERT DWH.DimDxSite OFF;

SET IDENTITY_INSERT DWH.DimDiagnosisCode ON;
INSERT INTO DWH.DimDiagnosisCode (DimDiagnosisCodeID, DiagnosisCode, DiagnosisCodeClsSchemeId) VALUES
    (0, 'NA', NULL),
    (1, 'C71.9', 20),
    (2, 'C34.9', 20);
SET IDENTITY_INSERT DWH.DimDiagnosisCode OFF;

SET IDENTITY_INSERT DWH.DimProcedureCode ON;
INSERT INTO DWH.DimProcedureCode (DimProcedureCodeID, ProcedureCode, ProcedureBillingCode) VALUES
    (0, 'NA', 'NA'),
    (1, '77373', NULL),
    (2, '', '77373'),
    (3, '77371', NULL),
    (4, '77300', NULL);
SET IDENTITY_INSERT DWH.DimProcedureCode OFF;

SET IDENTITY_INSERT DWH.DimPatient ON;
INSERT INTO DWH.DimPatient (
    DimPatientID, ctrPatientSer, PatientId, PatientLastName, PatientFirstName, PatientType, HstryUserName,
    PatientDateOfBirth, PatientDeathDate, PatientDeathStatus, PatientDeathCause, PatientLanguage, ClinicalTrial,
    HstryDateTime, IsMOTestPatient) VALUES
    (0, 0, 'NA', 'NA', NULL, 'NA', 'NA', NULL, NULL, NULL, NULL, NULL, 'No', '2000-01-01T00:00:00', 0),
    (1, 101, 'SYNTHETIC_MRN_A', 'SYNTHETIC_LAST_A', 'SYNTHETIC_FIRST_A', 'SYNTHETIC_TYPE', 'SYNTHETIC_USER', '1960-01-02T00:00:00', NULL, 'Alive', NULL, 'English', 'No', '2024-03-01T00:00:00', 0),
    (2, 102, 'SYNTHETIC_MRN_B', 'SYNTHETIC_LAST_B', 'SYNTHETIC_FIRST_B', 'SYNTHETIC_TYPE', 'SYNTHETIC_USER', '1971-05-06T00:00:00', NULL, NULL, NULL, 'Spanish', 'No', '2024-04-01T00:00:00', NULL),
    (3, 103, 'SYNTHETIC_MRN_C', 'SYNTHETIC_LAST_C', 'SYNTHETIC_FIRST_C', 'SYNTHETIC_TYPE', 'SYNTHETIC_USER', '1945-07-08T00:00:00', '2024-09-10T00:00:00', 'Dead', 'SYNTHETIC_CAUSE', NULL, 'No', '2024-07-01T00:00:00', 0),
    (4, 104, 'SYNTHETIC_MRN_D', 'SYNTHETIC_LAST_D', 'SYNTHETIC_FIRST_D', 'SYNTHETIC_TYPE', 'SYNTHETIC_USER', '1980-01-03T00:00:00', NULL, 'Alive', NULL, 'CHINESE - MANDAR', 'Yes', '2024-04-01T00:00:00', 0),
    (5, 105, 'SYNTHETIC_MRN_E', 'SYNTHETIC_LAST_E', 'SYNTHETIC_FIRST_E', 'SYNTHETIC_TYPE', 'SYNTHETIC_USER', '1955-02-04T00:00:00', NULL, 'Alive', NULL, 'UNDEFINED', 'No', '2024-05-01T00:00:00', 0),
    (6, 106, 'SYNTHETIC_MRN_F', 'SYNTHETIC_LAST_F', 'SYNTHETIC_FIRST_F', 'SYNTHETIC_TYPE', 'SYNTHETIC_USER', '1966-03-05T00:00:00', NULL, 'Alive', NULL, 'English', 'No', '2024-06-01T00:00:00', 0),
    (7, 107, 'SYNTHETIC_MRN_G', 'SYNTHETIC_LAST_G', 'SYNTHETIC_FIRST_G', 'SYNTHETIC_TYPE', 'SYNTHETIC_USER', '1950-04-06T00:00:00', NULL, 'Alive', NULL, 'English', 'No', '2024-08-01T00:00:00', 0),
    (8, 101, 'SYNTHETIC_MRN_MO', 'SYNTHETIC_LAST_MO', 'SYNTHETIC_FIRST_MO', 'SYNTHETIC_TYPE', 'SYNTHETIC_USER', '1960-01-02T00:00:00', NULL, 'Alive', NULL, 'English', 'No', '2024-03-01T00:00:00', 0),
    (9, 109, 'SYNTHETIC_MRN_TEST', 'SYNTHETIC_LAST_TEST', 'SYNTHETIC_FIRST_TEST', 'SYNTHETIC_TYPE', 'SYNTHETIC_USER', '1970-01-01T00:00:00', NULL, 'Alive', NULL, 'English', 'No', '2024-03-01T00:00:00', 1),
    (10, 110, 'SYNTHETIC_MRN_Q', 'SYNTHETIC_SURNAME', 'SYNTHETIC_PHANTOM', 'SYNTHETIC_TYPE', 'SYNTHETIC_USER', '1975-01-01T00:00:00', NULL, 'Alive', NULL, 'English', 'No', '2024-03-01T00:00:00', 0);
SET IDENTITY_INSERT DWH.DimPatient OFF;

SET IDENTITY_INSERT DWH.FactPatient ON;
INSERT INTO DWH.FactPatient (FactPatientID, DimPatientID, MOROIndicator, DimLookupID_Gender, DimLookupID_Race, DimLocationID) VALUES
    (1, 0, 'RO', 0, 0, 0),
    (2, 1, 'RO', 1, 3, 1),
    (3, 2, 'RO', 2, 4, 2),
    (4, 3, 'RO', 1, 3, 1),
    (5, 4, 'RO', 2, 3, 1),
    (6, 5, 'RO', 1, 4, 2),
    (7, 6, 'RO', 2, 3, 1),
    (8, 7, 'RO', 1, 3, 2),
    (9, 8, 'MO', 1, 3, 1),
    (10, 9, 'RO', 1, 3, 1),
    (11, 10, 'RO', 2, 3, 1);
SET IDENTITY_INSERT DWH.FactPatient OFF;

SET IDENTITY_INSERT DWH.DimCourse ON;
INSERT INTO DWH.DimCourse (
    DimCourseID, DimPatientID, CourseId, ctrCourseSer, DimLookupID_TreatmentIntentType, DimDxSiteID) VALUES
    (0, 0, 'NA', 0, 0, 0),
    (1, 1, 'SYNTHETIC_C1', 1001, 5, 0),
    (2, 2, 'SYNTHETIC_C2', 1002, 5, 0),
    (3, 3, 'SYNTHETIC_C3', 1003, 5, 0),
    (4, 4, 'SYNTHETIC_C4', 1004, 5, 0),
    (5, 5, 'SYNTHETIC_C5', 1005, 5, 1),
    (6, 6, 'SYNTHETIC_C6', 1006, 5, 0),
    (7, 7, 'SYNTHETIC_C7', 1007, 0, 0),
    (8, 8, 'SYNTHETIC_C8', 1008, 5, 0),
    (9, 9, 'SYNTHETIC_C9', 1009, 5, 0),
    (10, 1, 'SYNTHETIC_C10', 1010, 5, 0),
    (11, 5, 'SYNTHETIC_C11', 1011, 5, 0),
    (12, 5, 'SYNTHETIC_C12', 1012, 5, 0),
    (13, 5, 'SYNTHETIC_C13', 1013, 5, 0),
    (14, 5, 'SYNTHETIC_C14', 1014, 5, 0),
    (15, 5, 'SYNTHETIC_C15', 1015, 5, 0),
    (16, 3, 'SYNTHETIC_C16', 1016, 5, 0),
    (17, 5, 'SYNTHETIC_C17', 1017, 5, 0),
    (18, 10, 'SYNTHETIC_C18', 1018, 5, 0);
SET IDENTITY_INSERT DWH.DimCourse OFF;

SET IDENTITY_INSERT DWH.FactCourseDiagnosis ON;
INSERT INTO DWH.FactCourseDiagnosis (
    FactCourseDiagnosisID, DimCourseID, DimDiagnosisCodeID, IsPrimary, DimLookupID_DiagnosisObjectStatus) VALUES
    (1, 6, 1, 1, NULL),
    (2, 6, 2, 0, NULL),
    (3, 5, 2, 1, NULL),
    (4, 1, 0, 1, NULL),
    (5, 11, 2, 1, 7),
    (6, 11, 1, 1, 8),
    (7, 12, 2, 1, NULL),
    (8, 12, 1, 1, 8),
    (9, 13, 1, 1, NULL),
    (10, 14, 1, 1, 99),
    (11, 15, 1, 1, 7),
    (12, 17, 1, 1, 7),
    (13, 17, 2, 1, NULL);
SET IDENTITY_INSERT DWH.FactCourseDiagnosis OFF;

SET IDENTITY_INSERT DWH.DimPlan ON;
INSERT INTO DWH.DimPlan (
    DimPlanID, DimCourseID, ctrPlanSetupSer, PlanSetupId, PlanUID, PlanIntent, TreatmentType, TreatmentTechnique,
    RTTreatmentTechnique, EnergyMode, VolumeId, PrimaryRefPointPlanned, NoFractions, NoFractionsTreated,
    TreatmentOrientation, HstryDateTime) VALUES
    (0, 0, 0, 'NA', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
    (1, 1, 2001, 'SYNTHETIC_PLAN_A', 'SYNTHETIC_UID_A', 'CURATIVE', 'Linac', NULL, 'ARC VMAT', NULL, 'SYNTHETIC_PTV', 60.0, 30, 30, 'HFS', '2024-03-01T00:00:00'),
    (2, 1, 2002, 'SYNTHETIC_PLAN_QA', 'SYNTHETIC_UID_QA', 'MACHINE_QA', 'Linac', NULL, 'STATIC', NULL, NULL, 2.0, 1, 1, 'HFS', '2024-03-01T00:00:00'),
    (3, 2, 2003, 'SYNTHETIC_PLAN_B', 'SYNTHETIC_UID_B', 'CURATIVE', 'Proton', NULL, 'MODULAT_SCANNING', NULL, 'SYNTHETIC_PTV', 54.0, 27, 27, 'HFS', '2024-04-01T00:00:00'),
    (4, 3, 2004, 'SYNTHETIC_PLAN_C', 'SYNTHETIC_UID_C', 'CURATIVE', 'Brachy', 'INTRACAVITARY', NULL, NULL, NULL, 7.0, 1, 1, NULL, '2024-07-01T00:00:00'),
    (5, 4, 2005, 'SYNTHETIC_PLAN_D', 'SYNTHETIC_UID_D', 'CURATIVE', 'Linac', NULL, 'STATIC', NULL, 'SYNTHETIC_PTV', 45.0, 30, NULL, 'HFS', '2024-04-01T00:00:00'),
    (6, 5, 2006, 'SYNTHETIC_PLAN_E', 'SYNTHETIC_UID_E', 'CURATIVE', 'Linac', NULL, 'ARC VMAT', NULL, 'SYNTHETIC_PTV', 54.0, 3, 3, 'HFS', '2024-05-01T00:00:00'),
    (7, 6, 2007, 'SYNTHETIC_PLAN_F', 'SYNTHETIC_UID_F', 'CURATIVE', 'Linac', NULL, 'SRS STATIC', NULL, 'SYNTHETIC_PTV', 54.0, 3, 3, 'HFS', '2024-06-01T00:00:00'),
    (8, 7, 2008, 'SYNTHETIC_PLAN_G', 'SYNTHETIC_UID_G', NULL, 'Linac', NULL, 'STATIC', '15X FFF', 'SYNTHETIC_PTV', 30.0, 10, 10, 'HFS', '2024-08-01T00:00:00'),
    (9, 8, 2009, 'SYNTHETIC_PLAN_MO', 'SYNTHETIC_UID_MO', 'CURATIVE', 'Linac', NULL, 'STATIC', NULL, 'SYNTHETIC_PTV', 20.0, 10, 10, 'HFS', '2024-03-01T00:00:00'),
    (10, 9, 2010, 'SYNTHETIC_PLAN_T', 'SYNTHETIC_UID_T', 'CURATIVE', 'Linac', NULL, 'STATIC', NULL, 'SYNTHETIC_PTV', 20.0, 10, 10, 'HFS', '2024-03-01T00:00:00'),
    (11, 10, 2011, 'SYNTHETIC_PLAN_U', 'SYNTHETIC_UID_U', 'CURATIVE', 'Linac', NULL, 'STATIC', NULL, 'SYNTHETIC_PTV', 20.0, 10, 0, 'HFS', '2024-03-01T00:00:00'),
    (12, 11, 2012, 'SYNTHETIC_PLAN_H', 'SYNTHETIC_UID_H', 'CURATIVE', 'Linac', NULL, 'STATIC', NULL, 'SYNTHETIC_PTV', 54.0, 3, 3, 'HFS', '2024-05-01T00:00:00'),
    (13, 12, 2013, 'SYNTHETIC_PLAN_I', 'SYNTHETIC_UID_I', 'CURATIVE', 'Linac', NULL, 'STATIC', NULL, 'SYNTHETIC_PTV', 54.0, 3, 3, 'HFS', '2024-05-01T00:00:00'),
    (14, 13, 2014, 'SYNTHETIC_PLAN_J', 'SYNTHETIC_UID_J', 'CURATIVE', 'Linac', NULL, 'STATIC', NULL, 'SYNTHETIC_PTV', 54.0, 3, 3, 'HFS', '2024-05-01T00:00:00'),
    (15, 14, 2015, 'SYNTHETIC_PLAN_K', 'SYNTHETIC_UID_K', 'CURATIVE', 'Linac', NULL, 'STATIC', NULL, 'SYNTHETIC_PTV', 54.0, 3, 3, 'HFS', '2024-05-01T00:00:00'),
    (16, 15, 2016, 'SYNTHETIC_PLAN_L', 'SYNTHETIC_UID_L', 'CURATIVE', 'Linac', NULL, 'STATIC', NULL, 'SYNTHETIC_PTV', 54.0, 3, 3, 'HFS', '2024-05-01T00:00:00'),
    (17, 16, 2017, 'SYNTHETIC_PLAN_M', 'SYNTHETIC_UID_M', 'CURATIVE', 'Brachy', 'PERMANENT', NULL, NULL, NULL, 14.5, 1, 1, NULL, '2024-07-01T00:00:00'),
    (18, 17, 2018, 'SYNTHETIC_PLAN_N', 'SYNTHETIC_UID_N', 'CURATIVE', 'Linac', NULL, 'STATIC', NULL, 'SYNTHETIC_PTV', 54.0, 3, 3, 'HFS', '2024-05-01T00:00:00'),
    (19, 18, 2019, 'SYNTHETIC_PLAN_Q', 'SYNTHETIC_UID_Q', 'CURATIVE', 'Linac', NULL, 'STATIC', NULL, 'SYNTHETIC_PTV', 20.0, 10, 10, 'HFS', '2024-03-01T00:00:00');
SET IDENTITY_INSERT DWH.DimPlan OFF;

SET IDENTITY_INSERT DWH.DimAddOn ON;
INSERT INTO DWH.DimAddOn (DimAddOnID, AddOnType, AddOnId) VALUES
    (1, 'PrimaryFluenceMode', 'FFF'),
    (2, 'SYNTHETIC_ADDON_TYPE', 'FFF'),
    (3, 'PrimaryFluenceMode', 'SYNTHETIC_FLUENCE');
SET IDENTITY_INSERT DWH.DimAddOn OFF;

SET IDENTITY_INSERT DWH.FactTreatmentHistory ON;
INSERT INTO DWH.FactTreatmentHistory (
    FactTreatmentHistoryID, DimPlanID, TreatmentRecordDateTime, RecordStatus, TreatmentDeliveryType, RadiationType,
    NominalEnergy, FractionNumber, DimActualMachineID, DimPlanMachineID, ctrPrescriptionSer,
    DimActualAddOnID3) VALUES
    (1, 0, '2020-01-01T00:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 1, 0, 0, NULL, NULL),
    (2, 0, NULL, 'NA', NULL, NULL, NULL, NULL, 0, 0, NULL, NULL),
    (3, 1, '2024-03-04T08:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 1, 1, 1, NULL, NULL),
    (4, 1, '2024-03-05T08:00:00', 'Pt. Treated', 'TREATMENT', 'X', 6000.0, 2, 1, 1, NULL, NULL),
    (5, 1, '2024-03-06T08:00:00', 'Active', 'TREATMENT', 'X', 6000.0, 3, 1, 1, NULL, NULL),
    (6, 2, '2024-03-01T09:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 1, 1, 1, NULL, NULL),
    (7, 3, '2024-04-08T10:00:00', 'Treated', 'TREATMENT', 'P', 70000.0, 1, 2, 2, 3002, NULL),
    (8, 3, '2024-04-09T10:00:00', 'Treated', 'TREATMENT', 'P', 100000.0, 2, 2, 2, 3002, NULL),
    (9, 4, '2024-07-15T11:00:00', 'Treated', 'TREATMENT', NULL, NULL, 1, 3, 3, 3008, NULL),
    (10, 5, '2024-04-01T07:30:00', 'Treated', 'TREATMENT', 'X', 6000.0, 1, 0, 0, NULL, NULL),
    (11, 5, '2024-04-01T08:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 1, 1, 1, NULL, NULL),
    (12, 5, '2024-04-01T16:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 2, 1, 1, NULL, NULL),
    (13, 5, '2024-04-02T08:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 3, 1, 1, NULL, NULL),
    (14, 5, '2024-04-02T16:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 4, 1, 1, NULL, NULL),
    (15, 6, '2024-05-06T09:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 1, 1, 1, 3009, NULL),
    (16, 6, '2024-05-07T09:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 2, 1, 1, 3009, NULL),
    (17, 6, '2024-05-08T09:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 3, 1, 1, 3009, NULL),
    (18, 7, '2024-06-03T10:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 1, 1, 1, 3003, NULL),
    (19, 7, '2024-06-04T10:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 2, 1, 1, 3003, NULL),
    (20, 7, '2024-06-05T10:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 3, 1, 1, 3003, NULL),
    (21, 8, '2024-08-05T13:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 1, 1, 1, NULL, 1),
    (22, 8, '2024-08-06T13:00:00', 'Treated', 'TREATMENT', 'X', 10000.0, 2, 1, 1, NULL, 2),
    (23, 9, '2024-03-04T14:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 1, 1, 1, NULL, NULL),
    (24, 10, '2024-03-04T15:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 1, 1, 1, NULL, NULL),
    (25, 12, '2024-05-06T11:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 1, 1, 1, NULL, NULL),
    (26, 12, '2024-05-07T11:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 2, 1, 1, NULL, NULL),
    (27, 12, '2024-05-08T11:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 3, 1, 1, NULL, NULL),
    (28, 13, '2024-05-06T11:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 1, 1, 1, NULL, NULL),
    (29, 13, '2024-05-07T11:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 2, 1, 1, NULL, NULL),
    (30, 13, '2024-05-08T11:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 3, 1, 1, NULL, NULL),
    (31, 14, '2024-05-06T11:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 1, 1, 1, NULL, NULL),
    (32, 14, '2024-05-07T11:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 2, 1, 1, NULL, NULL),
    (33, 14, '2024-05-08T11:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 3, 1, 1, NULL, NULL),
    (34, 15, '2024-05-06T11:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 1, 1, 1, NULL, NULL),
    (35, 15, '2024-05-07T11:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 2, 1, 1, NULL, NULL),
    (36, 15, '2024-05-08T11:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 3, 1, 1, NULL, NULL),
    (37, 16, '2024-05-06T11:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 1, 1, 1, NULL, NULL),
    (38, 16, '2024-05-07T11:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 2, 1, 1, NULL, NULL),
    (39, 16, '2024-05-08T11:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 3, 1, 1, NULL, NULL),
    (40, 17, '2024-07-16T11:00:00', 'Treated', 'TREATMENT', NULL, NULL, 1, 3, 3, NULL, NULL),
    (41, 8, '2024-08-07T13:00:00', 'Treated', 'TREATMENT', 'X', 15000.0, 3, 1, 1, NULL, 3),
    (42, 18, '2024-05-06T11:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 1, 1, 1, NULL, NULL),
    (43, 18, '2024-05-07T11:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 2, 1, 1, NULL, NULL),
    (44, 18, '2024-05-08T11:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 3, 1, 1, NULL, NULL),
    (45, 19, '2024-03-04T16:00:00', 'Treated', 'TREATMENT', 'X', 6000.0, 1, 1, 1, NULL, NULL);
SET IDENTITY_INSERT DWH.FactTreatmentHistory OFF;

INSERT INTO DWH.FactBrachyTreatment (DimPlanID, SourceIsotopeName, DeliveredNumberOfPulses) VALUES
    (4, 'Ir-192', 1),
    (17, 'Pd-103 Model 200', 1);

INSERT INTO DWH.FactActivityBilling (
    DimPatientID, DimProcedureCodeID, FromDateOfService, CreditedDateTime, ObjectStatus) VALUES
    (5, 1, '2024-05-07T00:00:00', NULL, 'Active'),
    (5, 3, '2024-05-06T00:00:00', '2024-05-20T00:00:00', 'Active'),
    (5, 4, '2024-05-07T12:00:00', NULL, 'Active'),
    (6, 2, '2024-06-03T00:00:00', NULL, 'Active');

SET IDENTITY_INSERT DWH.DimPrescription ON;
INSERT INTO DWH.DimPrescription (
    DimPrescriptionID, PrescriptionName, Status, HstryDateTime, NumberOfFractions, Technique, ApprovedOn,
    ctrPrescriptionSer) VALUES
    (1, 'SYNTHETIC_RX_A', 'Approved', '2024-02-20T00:00:00', 30, 'IMRT', '2024-02-20T00:00:00', 3001),
    (2, NULL, 'Approved', '2024-03-25T00:00:00', 27, 'IMPT', '2024-03-25T00:00:00', 3002),
    (3, 'SYNTHETIC_RX_F_OLD', 'Retired', '2024-05-20T00:00:00', 3, 'Stereotactic', '2024-05-20T00:00:00', 3003),
    (4, 'SYNTHETIC_RX_F', 'Approved', '2024-05-30T00:00:00', 3, 'Stereotactic', '2024-05-30T00:00:00', 3004),
    (5, 'SYNTHETIC_RX_G_DRAFT', 'Draft', '2024-07-25T00:00:00', 10, 'IMRT', NULL, 3005),
    (6, 'SYNTHETIC_RX_D_ZERO', 'Approved', '2024-03-20T00:00:00', 0, 'IMRT', '2024-03-20T00:00:00', 3006),
    (7, 'SYNTHETIC_RX_E_NOAPPR', 'Approved', '2024-05-01T00:00:00', 3, 'IMRT', NULL, 3007),
    (8, 'SYNTHETIC_RX_C', 'Approved', '2024-07-01T00:00:00', 1, 'Intracavitary', '2024-07-01T00:00:00', 3008),
    (9, 'SYNTHETIC_RX_E', 'Approved', '2024-04-29T00:00:00', 3, 'Stereotactic', '2024-04-29T00:00:00', 3009);
SET IDENTITY_INSERT DWH.DimPrescription OFF;

INSERT INTO DWH.DimPrescriptionAnatomy (
    AnatomyRole, AnatomyName, ItemType, ItemValue, ItemValueUnit, ctrPrescriptionAnatomySer,
    ctrPrescriptionAnatomyItemSer, ctrPrescriptionSer) VALUES
    (2, 'SYNTHETIC_PTV_RX_A', 'TOTAL DOSE', '60', 'Gy', 4001, 4101, 3001),
    (2, 'SYNTHETIC_PTV_RX_B', 'TOTAL DOSE', '5400', 'cGy', 4002, 4102, 3002),
    (2, 'SYNTHETIC_PTV_RX_F_OLD', 'TOTAL DOSE', '45', 'Gy', 4003, 4103, 3003),
    (2, 'SYNTHETIC_PTV_RX_F', 'TOTAL DOSE', '54', 'Gy', 4004, 4104, 3004),
    (2, 'SYNTHETIC_PTV_RX_G_DRAFT', 'TOTAL DOSE', '30', 'Gy', 4005, 4105, 3005),
    (2, 'SYNTHETIC_PTV_RX_D_ZERO', 'TOTAL DOSE', '45', 'Gy', 4006, 4106, 3006),
    (2, 'SYNTHETIC_PTV_RX_E_NOAPPR', 'TOTAL DOSE', '54', 'Gy', 4007, 4107, 3007),
    (2, 'SYNTHETIC_PTV_RX_C_NOUNIT', 'TOTAL DOSE', '7', NULL, 4008, 4108, 3008),
    (2, 'SYNTHETIC_CTV_RX_C', 'TOTAL DOSE', '7', 'Gy', 4009, 4109, 3008),
    (2, 'SYNTHETIC_PTV_RX_E1', 'TOTAL DOSE', '18', 'Gy', 4010, 4110, 3009),
    (2, 'SYNTHETIC_PTV_RX_E2', 'TOTAL DOSE', '24.5', 'Gy', 4011, 4111, 3009),
    (1, 'SYNTHETIC_OAR_RX_E', 'TOTAL DOSE', '20', 'Gy', 4012, 4112, 3009);

INSERT INTO DWH.FactPatientPrescription (DimPrescriptionID, DimCourseID) VALUES
    (1, 1),
    (2, 2),
    (3, 6),
    (4, 6),
    (5, 7),
    (6, 4),
    (7, 11),
    (8, 3),
    (9, 5),
    (9, 5);
