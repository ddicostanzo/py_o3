-- Aria DWH -> O3 loader: validation round 4 — course facility from the treating machine (institutional data only).

-- R14. Treatment machines used for delivered records, and the hospital(s)/department(s) each is assigned to.
WITH used AS (
    SELECT th.DimActualMachineID, COUNT(DISTINCT th.DimCourseID) AS n_courses
    FROM DWH.FactTreatmentHistory th
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')
    GROUP BY th.DimActualMachineID
)
SELECT m.MachineId, m.MachineModel, u.n_courses,
       hd.HospitalName, hd.DepartmentName, hd.HospitalCompleteAddress, rdh.AssignedToDepartment
FROM used u
JOIN DWH.DimMachine m ON m.DimMachineID = u.DimActualMachineID
LEFT JOIN DWH.DimResource r ON r.ctrResourceSer = m.ctrResourceSer
LEFT JOIN DWH.DimResourceDepartmentHospital rdh ON rdh.DimResourceID = r.DimResourceID
LEFT JOIN DWH.DimHospitalDepartment hd ON hd.DimHospitalDepartmentID = rdh.DimHospitalDepartmentID
ORDER BY u.n_courses DESC, m.MachineId, hd.HospitalName;

-- R15. Courses treated on machines in more than one hospital (multi-site courses).
WITH course_hosp AS (
    SELECT DISTINCT th.DimCourseID, hd.HospitalName
    FROM DWH.FactTreatmentHistory th
    JOIN DWH.DimMachine m ON m.DimMachineID = th.DimActualMachineID
    JOIN DWH.DimResource r ON r.ctrResourceSer = m.ctrResourceSer
    JOIN DWH.DimResourceDepartmentHospital rdh ON rdh.DimResourceID = r.DimResourceID
    JOIN DWH.DimHospitalDepartment hd ON hd.DimHospitalDepartmentID = rdh.DimHospitalDepartmentID
    WHERE th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')
)
SELECT n_hospitals, COUNT(*) AS n_courses FROM (
    SELECT DimCourseID, COUNT(DISTINCT HospitalName) AS n_hospitals FROM course_hosp GROUP BY DimCourseID) x
GROUP BY n_hospitals ORDER BY n_hospitals;
