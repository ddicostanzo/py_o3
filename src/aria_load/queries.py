"""SQL text of the Aria DWH reader (spec 2026-12-04-aria-load.md, 3, 4, 7.3).

Every value that varies (patient ids, MRNs, dates, the ``--limit`` count) is a ``?`` parameter; identifiers and the
spec's own predicate constants (``'RO'``, ``'Brachy'``, the delivered statuses, the plan intents that are never
loaded, the stereotactic codes) are fixed strings written here and never built from input. All joins between
patient-level tables use ``DimPatientID`` (``ctrPatientSer`` collides between RO and MO rows, spec 3). The placeholder
(``NA``) dimension rows are excluded by their natural id (``PatientId``, ``CourseId`` and ``PlanSetupId`` ``NA``,
as in validation rounds R14 and R21), and they have no delivered records, so they never reach the cohort.

``DWH_COLUMNS`` lists every DWH table and column the queries read. ``tests/aria_load/test_dwh_reader.py`` checks the
SQL text against it in both directions (task-09 generates its fixture schema from it) and against
``docs/resources/schema_columns.csv``.

The table aliases are fixed across all queries, so a reader of the SQL (and the test) can resolve them:
``p`` DimPatient, ``fp`` FactPatient, ``loc`` DimLocation, ``gl`` / ``rl`` / ``il`` / ``ds`` DimLookup (gender, race,
course intent, diagnosis object status), ``c`` DimCourse, ``s`` DimDxSite, ``cd`` FactCourseDiagnosis, ``dd`` DimDiagnosisCode,
``pl`` DimPlan, ``th`` FactTreatmentHistory, ``pm`` / ``m`` DimMachine, ``b`` FactBrachyTreatment,
``fab`` FactActivityBilling, ``pc`` DimProcedureCode, ``r`` DimResource, ``rdh`` DimResourceDepartmentHospital,
``hd`` DimHospitalDepartment, ``ao`` DimAddOn (the delivered fluence add-on of a treatment record), ``fpp`` FactPatientPrescription, ``rx``
DimPrescription, ``a`` DimPrescriptionAnatomy. ``link`` and the derived tables ``bd``, ``dx`` and ``rch`` are not DWH
tables.
"""
from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

MAX_PARAMETERS = 2100  # SQL Server's limit on parameters in one statement
# Query hint for the --since cohort query (#238): a row goal (TOP, or a semi join's own goal of one row) lets SQL
# Server evaluate the changed-patient set once per patient. A hint changes the plan, never the result.
ROWGOAL_HINT = "DISABLE_OPTIMIZER_ROWGOAL"

DELIVERED_STATUSES = ("Treated", "Pt. Treated")
EXCLUDED_PLAN_INTENTS = ("VERIFICATION", "MACHINE_QA", "SERVICE")
STEREOTACTIC_CODES = ("77371", "77372", "77373", "G0173", "G0251")
BRACHY_TREATMENT_TYPE = "Brachy"
RO_INDICATOR = "RO"
PLACEHOLDER = "NA"
DELETED_STATUS = "Deleted"  # a reversed or withdrawn row: billing ``ObjectStatus`` and the diagnosis object status
ACTIVE_STATUS = "Active"
FLUENCE_ADDON_TYPE = "PrimaryFluenceMode"  # DimAddOn.AddOnType of the fluence mode add-on
FLUENCE_ADDON_FFF = "FFF"  # DimAddOn.AddOnId of the flattening-filter-free fluence mode
FLUENCE_ADDON_SLOTS = 10  # FactTreatmentHistory.DimActualAddOnID1 .. DimActualAddOnID10

DWH_COLUMNS: dict[str, tuple[str, ...]] = {
    "DimPatient": (
        "DimPatientID", "ctrPatientSer", "PatientId", "PatientDateOfBirth", "PatientDeathDate",
        "PatientDeathStatus", "PatientDeathCause", "PatientLanguage", "ClinicalTrial", "HstryDateTime",
        "IsMOTestPatient", "PatientLastName", "PatientFirstName", "PatientType", "HstryUserName",
    ),
    "FactPatient": ("FactPatientID", "DimPatientID", "MOROIndicator", "DimLookupID_Gender", "DimLookupID_Race", "DimLocationID"),
    "DimLocation": ("DimLocationID", "PostalCode"),
    "DimLookup": ("DimLookupID", "LookupDescriptionENU"),
    "DimCourse": (
        "DimCourseID", "DimPatientID", "CourseId", "ctrCourseSer", "DimLookupID_TreatmentIntentType", "DimDxSiteID",
    ),
    "DimDxSite": ("DimDxSiteID", "SiteDescENU"),
    "FactCourseDiagnosis": (
        "FactCourseDiagnosisID", "DimCourseID", "DimDiagnosisCodeID", "IsPrimary", "DimLookupID_DiagnosisObjectStatus",
    ),
    "DimDiagnosisCode": ("DimDiagnosisCodeID", "DiagnosisCode", "DiagnosisCodeClsSchemeId"),
    "DimPlan": (
        "DimPlanID", "DimCourseID", "ctrPlanSetupSer", "PlanSetupId", "PlanUID", "PlanIntent", "TreatmentType",
        "TreatmentTechnique", "RTTreatmentTechnique", "EnergyMode", "VolumeId", "PrimaryRefPointPlanned",
        "NoFractions", "NoFractionsTreated", "TreatmentOrientation", "HstryDateTime",
    ),
    "FactTreatmentHistory": (
        "FactTreatmentHistoryID", "DimPlanID", "TreatmentRecordDateTime", "RecordStatus", "TreatmentDeliveryType",
        "RadiationType", "NominalEnergy", "FractionNumber", "DimActualMachineID", "DimPlanMachineID",
        "ctrPrescriptionSer",
        *(f"DimActualAddOnID{n}" for n in range(1, FLUENCE_ADDON_SLOTS + 1)),
    ),
    "DimAddOn": ("DimAddOnID", "AddOnType", "AddOnId"),
    "FactBrachyTreatment": ("DimPlanID", "SourceIsotopeName", "DeliveredNumberOfPulses"),
    "FactActivityBilling": (
        "DimPatientID", "DimProcedureCodeID", "FromDateOfService", "CreditedDateTime", "ObjectStatus",
    ),
    "DimProcedureCode": ("DimProcedureCodeID", "ProcedureCode", "ProcedureBillingCode"),
    "DimPrescription": (
        "DimPrescriptionID", "PrescriptionName", "Status", "HstryDateTime", "NumberOfFractions", "Technique",
        "ApprovedOn", "ctrPrescriptionSer",
    ),
    "DimPrescriptionAnatomy": (
        "AnatomyRole", "AnatomyName", "ItemType", "ItemValue", "ItemValueUnit", "ctrPrescriptionAnatomySer",
        "ctrPrescriptionAnatomyItemSer", "ctrPrescriptionSer",
    ),
    "FactPatientPrescription": ("DimPrescriptionID", "DimCourseID"),
    "DimMachine": ("DimMachineID", "MachineId", "ctrResourceSer"),
    "DimResource": ("DimResourceID", "ctrResourceSer"),
    "DimResourceDepartmentHospital": ("DimResourceID", "DimHospitalDepartmentID"),
    "DimHospitalDepartment": ("DimHospitalDepartmentID", "HospitalName"),
}


def marks(count: int) -> str:
    """``count`` comma-separated ``?`` markers for an ``IN (...)`` list."""
    if count < 1:
        raise ValueError("an IN list needs at least one parameter")
    return ", ".join("?" * count)


def _literals(values: Sequence[str]) -> str:
    """Fixed spec constants as SQL string literals (never used for input values)."""
    return ", ".join("'" + v.replace("'", "''") + "'" for v in values)


# ----------------------------------------------------------------------------------------------- predicates
DELIVERED = (
    f"th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ({_literals(DELIVERED_STATUSES)})"
)
PLAN_INTENT_LOADED = f"ISNULL(pl.PlanIntent, '') NOT IN ({_literals(EXCLUDED_PLAN_INTENTS)})"
NOT_PLACEHOLDER = (
    f"c.CourseId IS NOT NULL AND c.CourseId <> '{PLACEHOLDER}' "
    f"AND pl.PlanSetupId IS NOT NULL AND pl.PlanSetupId <> '{PLACEHOLDER}'"
)
TREATED_PLAN = (
    f"{PLAN_INTENT_LOADED} AND {NOT_PLACEHOLDER} AND EXISTS ("
    f"SELECT 1 FROM DWH.FactTreatmentHistory th WHERE th.DimPlanID = pl.DimPlanID AND {DELIVERED})"
)
_REAL_MACHINE = f"pm.MachineId IS NOT NULL AND LTRIM(RTRIM(pm.MachineId)) NOT IN ('', '{PLACEHOLDER}')"
_BILLING_CODE = "COALESCE(NULLIF(LTRIM(RTRIM(pc.ProcedureCode)), ''), LTRIM(RTRIM(pc.ProcedureBillingCode)))"

# One fluence column over the delivered (actual) slots: 2 when a PrimaryFluenceMode add-on is FFF, else 1 when any
# PrimaryFluenceMode add-on is there (a NULL or blank AddOnId included: it is not FFF), else 0 (no such add-on).
# Both codes are compared trimmed and upper-cased, so the result does not depend on the DWH collation (a
# lowercase 'fff' on a case-sensitive DWH is FFF, never 'other'). ISNULL, not COALESCE: SQL Server expands
# COALESCE(subquery, 0) into a CASE that can run the subquery twice.
_FLUENCE_STATE = (
    "ISNULL((SELECT MAX(CASE WHEN UPPER(LTRIM(RTRIM(ao.AddOnId))) = '" + FLUENCE_ADDON_FFF.upper()
    + "' THEN 2 ELSE 1 END) "
    "FROM DWH.DimAddOn ao WHERE ao.DimAddOnID IN ("
    + ", ".join(f"th.DimActualAddOnID{n}" for n in range(1, FLUENCE_ADDON_SLOTS + 1))
    + f") AND UPPER(LTRIM(RTRIM(ao.AddOnType))) = '{FLUENCE_ADDON_TYPE.upper()}'), 0)"
)

# A course that courses_query loads; the prescription reach uses the same predicate, so the two cannot disagree.
LOADED_COURSE = f"c.CourseId IS NOT NULL AND c.CourseId <> '{PLACEHOLDER}'"

_COURSE_PLAN_FROM = "FROM DWH.DimCourse c JOIN DWH.DimPlan pl ON pl.DimCourseID = c.DimCourseID"

# A prescription is reached through FactPatientPrescription (one row per anatomy or property, so every reading of
# it is DISTINCT) from a loaded course: one with a treated plan, as courses_query. The placeholder name is never
# reached; a NULL name is not the placeholder (the builder falls back to the plan id).
_RX_FROM = (
    "FROM DWH.FactPatientPrescription fpp "
    "JOIN DWH.DimPrescription rx ON rx.DimPrescriptionID = fpp.DimPrescriptionID "
    "JOIN DWH.DimCourse c ON c.DimCourseID = fpp.DimCourseID"
)
# The prescription name trimmed of spaces, tabs and line breaks (LTRIM/RTRIM trim spaces only), so 'NA' followed by a
# tab or a line break is the placeholder too.
_RX_NAME_TRIMMED = (
    "LTRIM(RTRIM(REPLACE(REPLACE(REPLACE(ISNULL(rx.PrescriptionName, ''), CHAR(9), ' '), CHAR(10), ' '), "
    "CHAR(13), ' ')))"
)
_RX_REACHED = (
    f"UPPER({_RX_NAME_TRIMMED}) <> '{PLACEHOLDER}' AND {LOADED_COURSE} "
    f"AND EXISTS (SELECT 1 FROM DWH.DimPlan pl WHERE pl.DimCourseID = c.DimCourseID AND {TREATED_PLAN})"
)


# ---------------------------------------------------------------------------------------------- cohort (4)
# The columns of a cohort row, in order: the id, the MRN and the patient-class inputs (#162).
COHORT_COLUMNS: tuple[str, ...] = (
    "DimPatientID", "ctrPatientSer", "PatientId", "PatientLastName", "PatientFirstName", "PatientType", "HstryUserName",
)


def cohort_query(
    *,
    limit: int | None = None,
    ids: Sequence[int] = (),
    mrns: Sequence[str] = (),
    since_cutoff: datetime | None = None,
) -> tuple[str, tuple]:
    """The cohort query and its parameters (spec 4).

    The cohort is the RO patients (on their own ``DimPatientID``), not MO test patients, not the placeholder row, with
    at least one treated plan. ``ids`` and ``mrns`` restrict it; ``since_cutoff`` (the ``--since`` date minus 7 days)
    keeps the patients with a delivered record of a treated plan on or after it, or a ``HstryDateTime`` on or after
    it on their ``DimPatient`` row or a treated ``DimPlan`` row (``DimCourse`` has no ``HstryDateTime`` column), or a
    ``DimPrescription.HstryDateTime`` on or after it on a prescription reached from one of their loaded courses
    (Prescription and Phase spec 7). The four are one uncorrelated ``UNION`` of patient ids, so SQL Server builds the
    set once; an ``OR`` of ``EXISTS`` correlated on each patient ran per patient and took minutes on the DWH (#238).
    With a cutoff the query ends with ``OPTION (USE HINT('DISABLE_OPTIMIZER_ROWGOAL'))`` (``ROWGOAL_HINT``): a row goal
    assumes matches come early in ``DimPatientID`` order, but changed patients have the highest ids. The hint changes
    the plan, never the result.
    ``limit`` gives the first N by ``DimPatientID``.

    Parameters
    ----------
    limit : int or None
        ``TOP (?)`` count, ordered by ``DimPatientID``.
    ids : Sequence[int]
        Restrict to these ``DimPatientID`` values.
    mrns : Sequence[str]
        Restrict to these MRNs (``DimPatient.PatientId``).
    since_cutoff : datetime or None
        The lower bound of the ``--since`` window, overlap already applied.

    Returns
    -------
    tuple[str, tuple]
        The SQL text and the parameters, in marker order. Each row is ``DimPatientID``, ``ctrPatientSer``,
        ``PatientId``, ``PatientLastName``, ``PatientFirstName``, ``PatientType`` and ``HstryUserName``, in that
        order (the inputs of the patient classifier, #162).
    """
    params: list = []
    top = ""
    if limit is not None:
        top = "TOP (?) "
        params.append(limit)
    parts = [
        f"SELECT {top}" + ", ".join(f"p.{column}" for column in COHORT_COLUMNS),
        "FROM DWH.DimPatient p",
        "WHERE ISNULL(p.IsMOTestPatient, 0) <> 1",
        f"  AND p.PatientId IS NOT NULL AND LTRIM(RTRIM(p.PatientId)) NOT IN ('', '{PLACEHOLDER}')",
        "  AND EXISTS (SELECT 1 FROM DWH.FactPatient fp WHERE fp.DimPatientID = p.DimPatientID"
        f" AND fp.MOROIndicator = '{RO_INDICATOR}')",
        f"  AND EXISTS (SELECT 1 {_COURSE_PLAN_FROM} WHERE c.DimPatientID = p.DimPatientID AND {TREATED_PLAN})",
    ]
    if ids:
        parts.append(f"  AND p.DimPatientID IN ({marks(len(ids))})")
        params.extend(ids)
    if mrns:
        parts.append(f"  AND p.PatientId IN ({marks(len(mrns))})")
        params.extend(mrns)
    if since_cutoff is not None:
        # One uncorrelated set of changed patients, built once (#238). Each branch has its own FROM; the patient
        # branch re-declares p, so it never binds to the outer row.
        parts.append(
            "  AND p.DimPatientID IN (SELECT c.DimPatientID " + _COURSE_PLAN_FROM
            + " JOIN DWH.FactTreatmentHistory th ON th.DimPlanID = pl.DimPlanID"
            + f" WHERE {PLAN_INTENT_LOADED} AND {NOT_PLACEHOLDER} AND {DELIVERED} AND th.TreatmentRecordDateTime >= ?"
        )
        parts.append("    UNION SELECT p.DimPatientID FROM DWH.DimPatient p WHERE p.HstryDateTime >= ?")
        parts.append(
            "    UNION SELECT c.DimPatientID " + _COURSE_PLAN_FROM + f" WHERE {TREATED_PLAN} AND pl.HstryDateTime >= ?"
        )
        parts.append(
            "    UNION SELECT c.DimPatientID " + _RX_FROM + f" WHERE {_RX_REACHED} AND rx.HstryDateTime >= ?)"
        )
        params.extend([since_cutoff] * 4)
    parts.append("ORDER BY p.DimPatientID")
    if since_cutoff is not None:
        parts.append(f"OPTION (USE HINT('{ROWGOAL_HINT}'))")
    return "\n".join(parts), tuple(params)


# ----------------------------------------------------------------------------------------- chunk reads (7.3)
def patients_query(count: int) -> str:
    """RO ``DimPatient`` rows with gender, race and postal code (one row per ``DimPatientID`` in the chunk)."""
    return f"""SELECT p.DimPatientID, p.ctrPatientSer, p.PatientId, p.PatientDateOfBirth, p.PatientDeathDate,
       p.PatientDeathStatus, p.PatientDeathCause, p.PatientLanguage, p.ClinicalTrial, p.HstryDateTime,
       gl.LookupDescriptionENU, rl.LookupDescriptionENU, loc.PostalCode
FROM DWH.DimPatient p
JOIN DWH.FactPatient fp ON fp.DimPatientID = p.DimPatientID AND fp.MOROIndicator = '{RO_INDICATOR}'
LEFT JOIN DWH.DimLookup gl ON gl.DimLookupID = fp.DimLookupID_Gender
LEFT JOIN DWH.DimLookup rl ON rl.DimLookupID = fp.DimLookupID_Race
LEFT JOIN DWH.DimLocation loc ON loc.DimLocationID = fp.DimLocationID
WHERE p.DimPatientID IN ({marks(count)})
ORDER BY p.DimPatientID, fp.FactPatientID"""


def courses_query(count: int) -> str:
    """Courses with a treated plan, with intent label, diagnosis site and the primary ICD code and scheme.

    The primary diagnosis is a ``FactCourseDiagnosis`` row with ``IsPrimary = 1`` and a real code (not blank, not the
    ``NA`` placeholder). A row whose ``DimLookupID_DiagnosisObjectStatus`` resolves, through ``DimLookup``
    (``LookupDescriptionENU``, trimmed), to the deleted status is ignored; a NULL status, or an id with no
    ``DimLookup`` row (the column has no foreign key), is kept. Among the remaining rows an Active status comes
    first, then the lowest ``FactCourseDiagnosisID``. A course with no remaining primary gets no code (NULL), so
    site resolution moves on to its next source (spec 5.7).
    """
    return f"""SELECT c.DimPatientID, c.ctrCourseSer, c.CourseId, il.LookupDescriptionENU, s.SiteDescENU,
       dx.DiagnosisCode, dx.DiagnosisCodeClsSchemeId
FROM DWH.DimCourse c
LEFT JOIN DWH.DimLookup il ON il.DimLookupID = c.DimLookupID_TreatmentIntentType
LEFT JOIN DWH.DimDxSite s ON s.DimDxSiteID = c.DimDxSiteID
OUTER APPLY (SELECT TOP 1 dd.DiagnosisCode, dd.DiagnosisCodeClsSchemeId
             FROM DWH.FactCourseDiagnosis cd
             JOIN DWH.DimDiagnosisCode dd ON dd.DimDiagnosisCodeID = cd.DimDiagnosisCodeID
             LEFT JOIN DWH.DimLookup ds ON ds.DimLookupID = cd.DimLookupID_DiagnosisObjectStatus
             WHERE cd.DimCourseID = c.DimCourseID AND cd.IsPrimary = 1
               AND dd.DiagnosisCode IS NOT NULL AND LTRIM(RTRIM(dd.DiagnosisCode)) NOT IN ('', '{PLACEHOLDER}')
               AND ISNULL(LTRIM(RTRIM(ds.LookupDescriptionENU)), '') <> '{DELETED_STATUS}'
             ORDER BY CASE WHEN LTRIM(RTRIM(ds.LookupDescriptionENU)) = '{ACTIVE_STATUS}' THEN 0 ELSE 1 END,
                      cd.FactCourseDiagnosisID) dx
WHERE c.DimPatientID IN ({marks(count)})
  AND {LOADED_COURSE}
  AND EXISTS (SELECT 1 FROM DWH.DimPlan pl WHERE pl.DimCourseID = c.DimCourseID AND {TREATED_PLAN})
ORDER BY c.DimPatientID, c.ctrCourseSer"""


def plans_query(count: int) -> str:
    """Treated plans with the planned machine and the prescription link of their delivered records."""
    return f"""SELECT c.DimPatientID, pl.ctrPlanSetupSer, c.ctrCourseSer, pl.PlanSetupId, pl.PlanUID, pl.PlanIntent,
       pl.TreatmentType, pl.TreatmentTechnique, pl.RTTreatmentTechnique, pl.EnergyMode, pl.VolumeId,
       pl.PrimaryRefPointPlanned, pl.NoFractions, pl.NoFractionsTreated, pl.TreatmentOrientation,
       pl.HstryDateTime, link.DimPlanMachineID, link.ctrPrescriptionSer
FROM DWH.DimPlan pl
JOIN DWH.DimCourse c ON c.DimCourseID = pl.DimCourseID
OUTER APPLY (SELECT MIN(CASE WHEN {_REAL_MACHINE} THEN th.DimPlanMachineID END) AS DimPlanMachineID,
                    MIN(th.ctrPrescriptionSer) AS ctrPrescriptionSer
             FROM DWH.FactTreatmentHistory th
             LEFT JOIN DWH.DimMachine pm ON pm.DimMachineID = th.DimPlanMachineID
             WHERE th.DimPlanID = pl.DimPlanID AND {DELIVERED}) link
WHERE c.DimPatientID IN ({marks(count)}) AND {TREATED_PLAN}
ORDER BY c.DimPatientID, pl.ctrPlanSetupSer"""


def treatment_records_query(count: int) -> str:
    """Delivered ``FactTreatmentHistory`` rows of the treated plans (port-film and setup rows included).

    The last column is the fluence state of the record, read from its ``DimActualAddOnID1``-``10`` only: 2 when one
    is a ``DimAddOn`` row with (trimmed, case-insensitive) ``AddOnType`` ``PrimaryFluenceMode`` and ``AddOnId``
    ``FFF`` (FFF), else 1
    when one has ``AddOnType`` ``PrimaryFluenceMode`` with any other ``AddOnId``, a NULL or blank one included
    (another fluence mode), else 0 (no fluence add-on). Never ``DimPlannedAddOnID*``: what was delivered wins over
    what was planned. ``dwh_reader`` maps 2 to ``TreatmentRecord.is_fff`` and ``has_fluence_mode`` True, 1 to
    ``has_fluence_mode`` only, 0 or NULL to neither; ``rules.xrt_energy`` turns the state into the ``FFF`` suffix
    of a photon energy. The next column is the record's own ``ctrPrescriptionSer`` (linked plans are per record).
    """
    return f"""SELECT c.DimPatientID, pl.ctrPlanSetupSer, th.TreatmentRecordDateTime, th.RecordStatus,
       th.TreatmentDeliveryType, th.RadiationType, th.NominalEnergy, th.FractionNumber, th.DimActualMachineID,
       {_FLUENCE_STATE}, th.ctrPrescriptionSer
FROM DWH.FactTreatmentHistory th
JOIN DWH.DimPlan pl ON pl.DimPlanID = th.DimPlanID
JOIN DWH.DimCourse c ON c.DimCourseID = pl.DimCourseID
WHERE c.DimPatientID IN ({marks(count)}) AND {PLAN_INTENT_LOADED} AND {NOT_PLACEHOLDER} AND {DELIVERED}
ORDER BY c.DimPatientID, pl.ctrPlanSetupSer, th.TreatmentRecordDateTime, th.FactTreatmentHistoryID"""


def brachy_records_query(count: int) -> str:
    """``FactBrachyTreatment`` rows of the treated brachy plans (``TreatmentType`` ``Brachy``)."""
    return f"""SELECT c.DimPatientID, pl.ctrPlanSetupSer, b.SourceIsotopeName, b.DeliveredNumberOfPulses
FROM DWH.FactBrachyTreatment b
JOIN DWH.DimPlan pl ON pl.DimPlanID = b.DimPlanID
JOIN DWH.DimCourse c ON c.DimCourseID = pl.DimCourseID
WHERE c.DimPatientID IN ({marks(count)}) AND pl.TreatmentType = '{BRACHY_TREATMENT_TYPE}' AND {TREATED_PLAN}
ORDER BY c.DimPatientID, pl.ctrPlanSetupSer, b.SourceIsotopeName"""


def prescriptions_query(count: int) -> str:
    """The reached prescriptions of the patients' loaded courses, one row per prescription and course link.

    Reached (Prescription and Phase spec 3.1): ``DimPrescription`` joined through ``FactPatientPrescription`` to a
    ``DimCourse`` of the patient that is a loaded course (has a treated plan), the placeholder name (``NA``, trimmed
    of spaces, tabs and line breaks, case-insensitive) excluded. All statuses are read. The fact table has one row
    per anatomy or property, so the rows are DISTINCT; ``DimPrescriptionID`` is selected, so two ``DimPrescription``
    rows of one ``ctrPrescriptionSer`` stay two rows for the builder to refuse.
    """
    return f"""SELECT DISTINCT c.DimPatientID, c.ctrCourseSer, rx.DimPrescriptionID, rx.ctrPrescriptionSer,
       rx.PrescriptionName, rx.Status, rx.NumberOfFractions, rx.Technique, rx.ApprovedOn
{_RX_FROM}
WHERE c.DimPatientID IN ({marks(count)}) AND {_RX_REACHED}
ORDER BY c.DimPatientID, rx.ctrPrescriptionSer, rx.DimPrescriptionID, c.ctrCourseSer"""


def prescription_anatomy_query(count: int) -> str:
    """Every ``DimPrescriptionAnatomy`` row of the reached prescriptions (all roles), per patient.

    The prescriptions are those of ``prescriptions_query``; the rows are matched on ``ctrPrescriptionSer`` and are
    DISTINCT. One ``ctrPrescriptionAnatomySer`` under two ``ctrPrescriptionSer`` values stays two rows for the
    builder to refuse (spec 3.1).
    """
    return f"""SELECT DISTINCT rch.DimPatientID, a.ctrPrescriptionSer, a.ctrPrescriptionAnatomySer,
       a.ctrPrescriptionAnatomyItemSer, a.AnatomyRole, a.AnatomyName, a.ItemType, a.ItemValue, a.ItemValueUnit
FROM DWH.DimPrescriptionAnatomy a
JOIN (SELECT DISTINCT c.DimPatientID, rx.ctrPrescriptionSer
      {_RX_FROM}
      WHERE c.DimPatientID IN ({marks(count)}) AND {_RX_REACHED}) rch ON rch.ctrPrescriptionSer = a.ctrPrescriptionSer
ORDER BY rch.DimPatientID, a.ctrPrescriptionSer, a.ctrPrescriptionAnatomySer, a.ctrPrescriptionAnatomyItemSer"""


def billing_query(count: int) -> str:
    """Billing by patient and calendar day: one row per stereotactic code of the day, plus one row (code NULL) for
    days with other charges. ``ProcedureCode`` is used, ``ProcedureBillingCode`` only when it is blank. Credited
    (``CreditedDateTime`` set) and deleted (``ObjectStatus`` Deleted) charges are ignored: a reversed charge is no
    evidence of a stereotactic delivery."""
    return f"""SELECT bd.DimPatientID, bd.ServiceDate, bd.StereotacticCode
FROM (SELECT fab.DimPatientID, CAST(fab.FromDateOfService AS date) AS ServiceDate,
             CASE WHEN {_BILLING_CODE} IN ({_literals(STEREOTACTIC_CODES)}) THEN {_BILLING_CODE} END AS StereotacticCode
      FROM DWH.FactActivityBilling fab
      LEFT JOIN DWH.DimProcedureCode pc ON pc.DimProcedureCodeID = fab.DimProcedureCodeID
      WHERE fab.DimPatientID IN ({marks(count)}) AND fab.FromDateOfService IS NOT NULL
        AND fab.CreditedDateTime IS NULL AND ISNULL(fab.ObjectStatus, '') <> '{DELETED_STATUS}') bd
GROUP BY bd.DimPatientID, bd.ServiceDate, bd.StereotacticCode
ORDER BY bd.DimPatientID, bd.ServiceDate, bd.StereotacticCode"""


def machines_query(count: int) -> str:
    """Machine id and hospital: ``DimMachine.ctrResourceSer`` -> ``DimResource`` -> ``DimResourceDepartmentHospital``
    -> ``DimHospitalDepartment`` (the first hospital name alphabetically when a machine has several)."""
    return f"""SELECT m.DimMachineID, m.MachineId, MIN(hd.HospitalName)
FROM DWH.DimMachine m
LEFT JOIN DWH.DimResource r ON r.ctrResourceSer = m.ctrResourceSer
LEFT JOIN DWH.DimResourceDepartmentHospital rdh ON rdh.DimResourceID = r.DimResourceID
LEFT JOIN DWH.DimHospitalDepartment hd ON hd.DimHospitalDepartmentID = rdh.DimHospitalDepartmentID
WHERE m.DimMachineID IN ({marks(count)})
GROUP BY m.DimMachineID, m.MachineId
ORDER BY m.DimMachineID"""


if __name__ == "__main__":
    pass
