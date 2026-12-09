-- Aria DWH -> O3 loader: validation round 9 -- prescriptions, anatomies and properties behind spec 5.8
-- (Prescription and Phase stage). AGGREGATE ONLY: every result row is a count, a year, or a coded label the DWH
-- itself defines (status, phase type, anatomy role, item type, unit). No prescription, anatomy, plan or patient name,
-- id or serial is output. R43 hides any technique label held by fewer than 5 prescriptions. Run by the user; review
-- the output before sharing it.
-- Assumes the DWH's default case-insensitive collation.
--
-- Shared definitions (repeated in each query, since a CTE lives for one statement):
-- * treated plan: a DimPlan row with a delivered record (TreatmentRecordDateTime not NULL, RecordStatus Treated or
--   Pt. Treated) and a PlanIntent other than VERIFICATION, MACHINE_QA or SERVICE (spec 4). The RO-cohort filter is
--   left out, so counts can be slightly higher than the loader's.
-- * loaded course: a course with a treated plan.
-- * placeholder prescription: PrescriptionName = 'NA' (R29). Excluded everywhere below.
-- * record link: a delivered record of a treated plan names the prescription (FactTreatmentHistory.ctrPrescriptionSer).
-- * course link: a FactPatientPrescription row ties the prescription (DimPrescriptionID) to a loaded course.

-- R37. DimPrescription overview (placeholder excluded).
SELECT COUNT(*) AS n_rx,
       SUM(CASE WHEN r.PrescriptionName IS NULL OR LTRIM(RTRIM(r.PrescriptionName)) = '' THEN 1 ELSE 0 END) AS n_blank_name,
       SUM(CASE WHEN r.ApprovedOn IS NULL THEN 1 ELSE 0 END) AS n_no_approved_on,
       SUM(CASE WHEN r.NumberOfFractions IS NULL THEN 1 ELSE 0 END) AS n_null_fractions,
       SUM(CASE WHEN r.NumberOfFractions = 0 THEN 1 ELSE 0 END) AS n_zero_fractions,
       SUM(CASE WHEN r.ctrPredecessorPrescriptionSer IS NOT NULL THEN 1 ELSE 0 END) AS n_with_predecessor,
       SUM(CASE WHEN r.RelPrescriptionSer IS NOT NULL THEN 1 ELSE 0 END) AS n_with_rel_rx,
       SUM(CASE WHEN r.LinkedPlans IS NOT NULL AND LTRIM(RTRIM(r.LinkedPlans)) <> '' THEN 1 ELSE 0 END) AS n_linked_plans_text,
       SUM(CASE WHEN r.LinkedPlans LIKE '%,%' OR r.LinkedPlans LIKE '%;%' THEN 1 ELSE 0 END) AS n_linked_plans_multi,
       MIN(YEAR(r.CreationDate)) AS first_year,
       MAX(YEAR(r.CreationDate)) AS last_year,
       (SELECT COUNT(*) FROM DWH.DimPrescription x WHERE x.PrescriptionName = 'NA') AS n_placeholder
FROM DWH.DimPrescription r
WHERE ISNULL(r.PrescriptionName, '') <> 'NA';

-- R38. How prescriptions are reached: record link, course link, both or neither, by Status; how many courses each
-- path gives; and whether the record-linked plan's course is one of the course-link courses.
WITH treated_plan AS (
    SELECT DISTINCT p.DimPlanID, p.DimCourseID
    FROM DWH.FactTreatmentHistory th
    JOIN DWH.DimPlan p ON p.DimPlanID = th.DimPlanID
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')
      AND ISNULL(p.PlanIntent, '') NOT IN ('VERIFICATION', 'MACHINE_QA', 'SERVICE')
), rec AS (
    SELECT DISTINCT th.ctrPrescriptionSer, tp.DimCourseID
    FROM DWH.FactTreatmentHistory th
    JOIN treated_plan tp ON tp.DimPlanID = th.DimPlanID
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')
      AND th.ctrPrescriptionSer IS NOT NULL
), fpp AS (
    SELECT DISTINCT f.DimPrescriptionID, f.DimCourseID
    FROM DWH.FactPatientPrescription f
    WHERE f.DimCourseID IN (SELECT DimCourseID FROM treated_plan)
), rx AS (
    SELECT ISNULL(r.Status, '<null>') AS status,
           (SELECT COUNT(DISTINCT rec.DimCourseID) FROM rec WHERE rec.ctrPrescriptionSer = r.ctrPrescriptionSer) AS n_rec_courses,
           (SELECT COUNT(DISTINCT fpp.DimCourseID) FROM fpp WHERE fpp.DimPrescriptionID = r.DimPrescriptionID) AS n_fpp_courses,
           CASE WHEN EXISTS (SELECT 1 FROM rec JOIN fpp ON fpp.DimCourseID = rec.DimCourseID
                             WHERE rec.ctrPrescriptionSer = r.ctrPrescriptionSer
                               AND fpp.DimPrescriptionID = r.DimPrescriptionID) THEN 1 ELSE 0 END AS courses_agree
    FROM DWH.DimPrescription r
    WHERE ISNULL(r.PrescriptionName, '') <> 'NA'
)
SELECT status,
       CASE WHEN n_rec_courses = 0 THEN '0' WHEN n_rec_courses = 1 THEN '1' ELSE '2+' END AS record_link_courses,
       CASE WHEN n_fpp_courses = 0 THEN '0' WHEN n_fpp_courses = 1 THEN '1' ELSE '2+' END AS course_link_courses,
       courses_agree,
       COUNT(*) AS n_rx
FROM rx
GROUP BY status,
         CASE WHEN n_rec_courses = 0 THEN '0' WHEN n_rec_courses = 1 THEN '1' ELSE '2+' END,
         CASE WHEN n_fpp_courses = 0 THEN '0' WHEN n_fpp_courses = 1 THEN '1' ELSE '2+' END,
         courses_agree
ORDER BY status, record_link_courses, course_link_courses, courses_agree;

-- R39. When structured prescriptions start: treated plans by year of their first delivered record, with the number
-- that have a record link to a real prescription and the number whose course has a course-linked real prescription.
WITH treated_plan AS (
    SELECT p.DimPlanID, p.DimCourseID, MIN(th.TreatmentRecordDateTime) AS first_dt,
           MAX(CASE WHEN rx.DimPrescriptionID IS NOT NULL AND ISNULL(rx.PrescriptionName, '') <> 'NA'
                    THEN 1 ELSE 0 END) AS has_record_link
    FROM DWH.FactTreatmentHistory th
    JOIN DWH.DimPlan p ON p.DimPlanID = th.DimPlanID
    LEFT JOIN DWH.DimPrescription rx ON rx.ctrPrescriptionSer = th.ctrPrescriptionSer
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')
      AND ISNULL(p.PlanIntent, '') NOT IN ('VERIFICATION', 'MACHINE_QA', 'SERVICE')
    GROUP BY p.DimPlanID, p.DimCourseID
), flagged AS (
    SELECT tp.first_dt, tp.has_record_link,
           CASE WHEN EXISTS (SELECT 1 FROM DWH.FactPatientPrescription f
                             JOIN DWH.DimPrescription r ON r.DimPrescriptionID = f.DimPrescriptionID
                             WHERE f.DimCourseID = tp.DimCourseID AND ISNULL(r.PrescriptionName, '') <> 'NA')
                THEN 1 ELSE 0 END AS course_has_rx
    FROM treated_plan tp
)
SELECT YEAR(first_dt) AS yr, COUNT(*) AS n_plans, SUM(has_record_link) AS n_record_link,
       SUM(course_has_rx) AS n_course_has_rx
FROM flagged
GROUP BY YEAR(first_dt)
ORDER BY yr;

-- R40. Anatomy inventory for reached prescriptions (record or course link): role, item type and units, with how many
-- rows, anatomies and prescriptions carry each, and how many item values are numeric or blank.
WITH treated_plan AS (
    SELECT DISTINCT p.DimPlanID, p.DimCourseID
    FROM DWH.FactTreatmentHistory th
    JOIN DWH.DimPlan p ON p.DimPlanID = th.DimPlanID
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')
      AND ISNULL(p.PlanIntent, '') NOT IN ('VERIFICATION', 'MACHINE_QA', 'SERVICE')
), reached AS (
    SELECT r.ctrPrescriptionSer
    FROM DWH.DimPrescription r
    WHERE ISNULL(r.PrescriptionName, '') <> 'NA'
      AND (EXISTS (SELECT 1 FROM DWH.FactTreatmentHistory th JOIN treated_plan tp ON tp.DimPlanID = th.DimPlanID
                   WHERE th.ctrPrescriptionSer = r.ctrPrescriptionSer AND th.TreatmentRecordDateTime IS NOT NULL
                     AND th.RecordStatus IN ('Treated', 'Pt. Treated'))
           OR EXISTS (SELECT 1 FROM DWH.FactPatientPrescription f
                      WHERE f.DimPrescriptionID = r.DimPrescriptionID
                        AND f.DimCourseID IN (SELECT DimCourseID FROM treated_plan)))
)
SELECT CAST(a.AnatomyRole AS nvarchar(32)) AS anatomy_role,
       ISNULL(a.ItemType, '<null>') AS item_type,
       ISNULL(a.ItemValueUnit, '<null>') AS item_unit,
       ISNULL(a.Param1ValueUnit, '<null>') AS param1_unit,
       COUNT(*) AS n_rows,
       COUNT(DISTINCT a.ctrPrescriptionAnatomySer) AS n_anatomies,
       COUNT(DISTINCT a.ctrPrescriptionSer) AS n_rx,
       SUM(CASE WHEN TRY_CONVERT(decimal(18, 4), a.ItemValue) IS NOT NULL THEN 1 ELSE 0 END) AS n_numeric_value,
       SUM(CASE WHEN a.ItemValue IS NULL OR LTRIM(RTRIM(a.ItemValue)) = '' THEN 1 ELSE 0 END) AS n_blank_value
FROM DWH.DimPrescriptionAnatomy a
JOIN reached x ON x.ctrPrescriptionSer = a.ctrPrescriptionSer
GROUP BY CAST(a.AnatomyRole AS nvarchar(32)), ISNULL(a.ItemType, '<null>'), ISNULL(a.ItemValueUnit, '<null>'),
         ISNULL(a.Param1ValueUnit, '<null>')
ORDER BY anatomy_role, n_rows DESC;

-- R41a. Role-2 anatomy grain: per anatomy and item type, how many rows and how many distinct values (a count of 2+
-- with differing values is the "anatomy with several total doses" skip of spec 7.5).
WITH items AS (
    SELECT a.ctrPrescriptionAnatomySer, ISNULL(a.ItemType, '<null>') AS item_type,
           COUNT(*) AS n_rows, COUNT(DISTINCT a.ItemValue) AS n_values
    FROM DWH.DimPrescriptionAnatomy a
    JOIN DWH.DimPrescription r ON r.ctrPrescriptionSer = a.ctrPrescriptionSer
    WHERE a.AnatomyRole = 2 AND ISNULL(r.PrescriptionName, '') <> 'NA'
    GROUP BY a.ctrPrescriptionAnatomySer, ISNULL(a.ItemType, '<null>')
)
SELECT item_type,
       CASE WHEN n_rows >= 3 THEN '3+' ELSE CAST(n_rows AS varchar(2)) END AS rows_per_anatomy,
       CASE WHEN n_values > 1 THEN 'values differ' ELSE 'one value' END AS value_check,
       COUNT(*) AS n_anatomies
FROM items
GROUP BY item_type, CASE WHEN n_rows >= 3 THEN '3+' ELSE CAST(n_rows AS varchar(2)) END,
         CASE WHEN n_values > 1 THEN 'values differ' ELSE 'one value' END
ORDER BY item_type, rows_per_anatomy, value_check;

-- R41b. Role-2 anatomies per prescription, and anatomy names per anatomy serial (expected 1).
WITH per_rx AS (
    SELECT r.ctrPrescriptionSer, COUNT(DISTINCT a.ctrPrescriptionAnatomySer) AS n_anat
    FROM DWH.DimPrescription r
    LEFT JOIN DWH.DimPrescriptionAnatomy a ON a.ctrPrescriptionSer = r.ctrPrescriptionSer AND a.AnatomyRole = 2
    WHERE ISNULL(r.PrescriptionName, '') <> 'NA'
    GROUP BY r.ctrPrescriptionSer
), names AS (
    SELECT a.ctrPrescriptionAnatomySer, COUNT(DISTINCT a.AnatomyName) AS n_names
    FROM DWH.DimPrescriptionAnatomy a
    WHERE a.AnatomyRole = 2
    GROUP BY a.ctrPrescriptionAnatomySer
)
SELECT 'role-2 anatomies per rx' AS metric, CASE WHEN n_anat >= 4 THEN '4+' ELSE CAST(n_anat AS varchar(2)) END AS n,
       COUNT(*) AS n_items
FROM per_rx GROUP BY CASE WHEN n_anat >= 4 THEN '4+' ELSE CAST(n_anat AS varchar(2)) END
UNION ALL
SELECT 'names per anatomy', CASE WHEN n_names >= 2 THEN '2+' ELSE CAST(n_names AS varchar(2)) END, COUNT(*)
FROM names GROUP BY CASE WHEN n_names >= 2 THEN '2+' ELSE CAST(n_names AS varchar(2)) END
ORDER BY metric, n;

-- R42. Property inventory for real prescriptions: property type and item type, with row and prescription counts and
-- how many values are numeric.
SELECT CAST(pp.PropertyType AS nvarchar(32)) AS property_type,
       ISNULL(CAST(pp.ItemType AS nvarchar(32)), '<null>') AS item_type,
       COUNT(*) AS n_rows,
       COUNT(DISTINCT pp.ctrPrescriptionSer) AS n_rx,
       SUM(CASE WHEN TRY_CONVERT(decimal(18, 4), pp.ItemValue) IS NOT NULL THEN 1 ELSE 0 END) AS n_numeric_item,
       SUM(CASE WHEN TRY_CONVERT(decimal(18, 4), pp.PropertyValue) IS NOT NULL THEN 1 ELSE 0 END) AS n_numeric_property
FROM DWH.DimPrescriptionProperty pp
JOIN DWH.DimPrescription r ON r.ctrPrescriptionSer = pp.ctrPrescriptionSer
WHERE ISNULL(r.PrescriptionName, '') <> 'NA'
GROUP BY CAST(pp.PropertyType AS nvarchar(32)), ISNULL(CAST(pp.ItemType AS nvarchar(32)), '<null>')
ORDER BY property_type, n_rows DESC;

-- R43. Prescription Technique, PhaseType and Status labels on real prescriptions. A Technique label held by fewer
-- than 5 prescriptions is shown as <rare>.
WITH t AS (
    SELECT r.Technique, r.PhaseType, r.Status,
           COUNT(*) OVER (PARTITION BY r.Technique) AS n_technique
    FROM DWH.DimPrescription r
    WHERE ISNULL(r.PrescriptionName, '') <> 'NA'
)
SELECT 'Technique' AS k,
       CASE WHEN Technique IS NULL THEN '<null>' WHEN n_technique < 5 THEN '<rare>' ELSE Technique END AS v,
       COUNT(*) AS n_rx
FROM t GROUP BY CASE WHEN Technique IS NULL THEN '<null>' WHEN n_technique < 5 THEN '<rare>' ELSE Technique END
UNION ALL SELECT 'PhaseType', ISNULL(PhaseType, '<null>'), COUNT(*) FROM t GROUP BY ISNULL(PhaseType, '<null>')
UNION ALL SELECT 'Status', ISNULL(Status, '<null>'), COUNT(*) FROM t GROUP BY ISNULL(Status, '<null>')
ORDER BY k, n_rx DESC;

-- R44. Prescription vs plan, for real prescriptions record-linked to exactly one treated plan: does the prescription's
-- NumberOfFractions equal the plan's NoFractions, and does a role-2 total-dose item (ItemType containing TOTAL and
-- DOSE, unit Gy or cGy, converted to Gy) equal the plan's PrimaryRefPointPlanned within 0.01 Gy?
WITH treated_plan AS (
    SELECT DISTINCT p.DimPlanID
    FROM DWH.FactTreatmentHistory th
    JOIN DWH.DimPlan p ON p.DimPlanID = th.DimPlanID
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')
      AND ISNULL(p.PlanIntent, '') NOT IN ('VERIFICATION', 'MACHINE_QA', 'SERVICE')
), links AS (
    SELECT DISTINCT th.ctrPrescriptionSer, th.DimPlanID
    FROM DWH.FactTreatmentHistory th
    JOIN treated_plan tp ON tp.DimPlanID = th.DimPlanID
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')
      AND th.ctrPrescriptionSer IS NOT NULL
), one_plan AS (
    SELECT ctrPrescriptionSer, MIN(DimPlanID) AS DimPlanID
    FROM links GROUP BY ctrPrescriptionSer HAVING COUNT(*) = 1
), doses AS (
    SELECT a.ctrPrescriptionSer,
           COUNT(*) AS n_dose_items,
           MIN(CASE WHEN LTRIM(RTRIM(a.ItemValueUnit)) = 'cGy' THEN TRY_CONVERT(decimal(18, 4), a.ItemValue) / 100
                    ELSE TRY_CONVERT(decimal(18, 4), a.ItemValue) END) AS dose_gy
    FROM DWH.DimPrescriptionAnatomy a
    WHERE a.AnatomyRole = 2 AND a.ItemType LIKE '%TOTAL%DOSE%' AND LTRIM(RTRIM(a.ItemValueUnit)) IN ('Gy', 'cGy')
    GROUP BY a.ctrPrescriptionSer
), cmp AS (
    SELECT CASE WHEN r.NumberOfFractions IS NULL OR p.NoFractions IS NULL THEN 'missing'
                WHEN r.NumberOfFractions = p.NoFractions THEN 'equal' ELSE 'differ' END AS fractions,
           CASE WHEN d.ctrPrescriptionSer IS NULL THEN 'no rx dose'
                WHEN d.n_dose_items > 1 THEN 'several rx dose items'
                WHEN d.dose_gy IS NULL OR p.PrimaryRefPointPlanned IS NULL THEN 'missing'
                WHEN ABS(d.dose_gy - p.PrimaryRefPointPlanned) <= 0.01 THEN 'equal'
                ELSE 'differ' END AS total_dose
    FROM one_plan o
    JOIN DWH.DimPrescription r ON r.ctrPrescriptionSer = o.ctrPrescriptionSer
    JOIN DWH.DimPlan p ON p.DimPlanID = o.DimPlanID
    LEFT JOIN doses d ON d.ctrPrescriptionSer = o.ctrPrescriptionSer
    WHERE ISNULL(r.PrescriptionName, '') <> 'NA'
)
SELECT fractions, total_dose, COUNT(*) AS n_rx
FROM cmp GROUP BY fractions, total_dose ORDER BY fractions, total_dose;

-- R45. Revisions and phases: among real course-linked prescriptions of loaded courses, how many are the predecessor
-- of another real prescription (by the predecessor's Status), and how many real prescriptions a loaded course has.
WITH treated_plan AS (
    SELECT DISTINCT p.DimPlanID, p.DimCourseID
    FROM DWH.FactTreatmentHistory th
    JOIN DWH.DimPlan p ON p.DimPlanID = th.DimPlanID
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')
      AND ISNULL(p.PlanIntent, '') NOT IN ('VERIFICATION', 'MACHINE_QA', 'SERVICE')
), course_rx AS (
    SELECT DISTINCT f.DimCourseID, r.ctrPrescriptionSer, r.Status
    FROM DWH.FactPatientPrescription f
    JOIN DWH.DimPrescription r ON r.DimPrescriptionID = f.DimPrescriptionID
    WHERE ISNULL(r.PrescriptionName, '') <> 'NA'
      AND f.DimCourseID IN (SELECT DimCourseID FROM treated_plan)
), per_course AS (
    SELECT DimCourseID, COUNT(DISTINCT ctrPrescriptionSer) AS n_rx FROM course_rx GROUP BY DimCourseID
)
SELECT 'predecessor of another rx, by status' AS metric, ISNULL(c.Status, '<null>') AS v, COUNT(DISTINCT c.ctrPrescriptionSer) AS n
FROM course_rx c
WHERE EXISTS (SELECT 1 FROM DWH.DimPrescription s
              WHERE s.ctrPredecessorPrescriptionSer = c.ctrPrescriptionSer AND ISNULL(s.PrescriptionName, '') <> 'NA')
GROUP BY ISNULL(c.Status, '<null>')
UNION ALL
SELECT 'real rx per loaded course', CASE WHEN n_rx >= 5 THEN '5+' ELSE CAST(n_rx AS varchar(2)) END, COUNT(*)
FROM per_course GROUP BY CASE WHEN n_rx >= 5 THEN '5+' ELSE CAST(n_rx AS varchar(2)) END
UNION ALL
SELECT 'loaded courses with no real rx', '', COUNT(DISTINCT tp.DimCourseID)
FROM treated_plan tp WHERE tp.DimCourseID NOT IN (SELECT DimCourseID FROM per_course)
ORDER BY metric, v;
