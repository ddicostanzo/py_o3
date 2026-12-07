"""Synthetic RTPLAN / RTSTRUCT / RTDOSE builders for the dicom_ingest tests.

Import as ``from tests.dicom_ingest_fixtures import ...``. The RTSTRUCT / RTDOSE phantom builders live in
``rt_dvh.testing.phantoms`` and are re-exported here; this module adds RTPLAN, plan sets and
folder layouts. Every file is written with ``save_as`` (preamble + file meta) so tests read back exactly what real
input would contain. Only SYNTHETIC_ identifiers and generated UIDs are used; no dates are written.

Units: contour points and geometry in mm, dose arrays in Gy (stored as integer pixels x
DoseGridScaling). Dose arrays are indexed [frame, row, column] in FILE order.
"""
from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

from pydicom.dataset import Dataset
from pydicom.uid import generate_uid
from pydicom.valuerep import format_number_as_ds
from rt_dvh.testing.phantoms import (  # noqa: F401 - re-exported for the dicom_ingest tests
    PATIENT_ID,
    PATIENT_NAME,
    RTDOSE_CLASS,
    RTPLAN_CLASS,
    RTSTRUCT_CLASS,
    BuiltFile,
    ContourSpec,
    RoiSpec,
    box_contours,
    build_rtdose,
    build_rtstruct,
    field_dose,
    new_dataset,
    plane_centers,
    polygon_contour,
    rect_xy,
    ring_contours,
    save_dataset,
    sphere_contours,
)


@dataclass
class PlanSet:
    """Result of build_plan_set. ``struct`` / ``dose`` are None when not written."""

    directory: Path
    plan: BuiltFile
    struct: BuiltFile | None
    dose: BuiltFile | None
    frame_of_reference_uid: str
    study_instance_uid: str


# ---------------------------------------------------------------------------------------------
# RTPLAN
# ---------------------------------------------------------------------------------------------

@dataclass
class DoseRef:
    """DoseReferenceSequence entry. ``roi_number=None`` writes a COORDINATES reference with no
    ReferencedROINumber; otherwise a VOLUME reference to that ROI."""

    roi_number: int | None = None
    target_dose_gy: float = 60.0
    reference_type: str = "TARGET"


def build_rtplan(
    path,
    *,
    patient_id: str = PATIENT_ID,
    label: str = "SYNTHETIC_PLAN",
    dose_references: Sequence[DoseRef] | None = (),
    patient_position: str | Sequence[str] | None = "HFS",
    machine_name: str | Sequence[str] | None = "SYNTHETIC_LINAC",
    referenced_structure_set_uid: str | None = None,
    sop_instance_uid: str | None = None,
    study_instance_uid: str | None = None,
    series_instance_uid: str | None = None,
    frame_of_reference_uid: str | None = None,
) -> BuiltFile:
    """Write an RTPLAN. ``dose_references=None`` or empty omits DoseReferenceSequence;
    ``patient_position=None`` omits PatientSetupSequence (a list gives several setups);
    ``machine_name`` becomes TreatmentMachineName on one BeamSequence item per name (None: no
    beams); ``referenced_structure_set_uid=None`` omits ReferencedStructureSetSequence."""
    path = Path(path)
    sop = sop_instance_uid or generate_uid()
    study = study_instance_uid or generate_uid()
    series = series_instance_uid or generate_uid()
    for_uid = frame_of_reference_uid or generate_uid()
    ds = new_dataset(path, sop_class=RTPLAN_CLASS, sop_uid=sop, modality="RTPLAN", patient_id=patient_id,
                     study_uid=study, series_uid=series)
    ds.FrameOfReferenceUID = for_uid
    ds.RTPlanLabel = label
    ds.RTPlanGeometry = "PATIENT"

    if referenced_structure_set_uid is not None:
        ref = Dataset()
        ref.ReferencedSOPClassUID = RTSTRUCT_CLASS
        ref.ReferencedSOPInstanceUID = referenced_structure_set_uid
        ds.ReferencedStructureSetSequence = [ref]

    if dose_references:
        items = []
        for i, dr in enumerate(dose_references):
            it = Dataset()
            it.DoseReferenceNumber = i + 1
            it.DoseReferenceStructureType = "COORDINATES" if dr.roi_number is None else "VOLUME"
            if dr.roi_number is not None:
                it.ReferencedROINumber = dr.roi_number
            it.DoseReferenceType = dr.reference_type
            it.TargetPrescriptionDose = format_number_as_ds(dr.target_dose_gy)
            items.append(it)
        ds.DoseReferenceSequence = items

    if patient_position is not None:
        positions = [patient_position] if isinstance(patient_position, str) else list(patient_position)
        setups = []
        for i, pos in enumerate(positions):
            s = Dataset()
            s.PatientSetupNumber = i + 1
            s.PatientPosition = pos
            setups.append(s)
        ds.PatientSetupSequence = setups

    if machine_name is not None:
        names = [machine_name] if isinstance(machine_name, str) else list(machine_name)
        beams = []
        for i, name in enumerate(names):
            b = Dataset()
            b.BeamNumber = i + 1
            b.BeamName = f"SYNTHETIC_BEAM_{i + 1}"
            b.TreatmentMachineName = name
            b.TreatmentDeliveryType = "TREATMENT"
            beams.append(b)
        ds.BeamSequence = beams

    save_dataset(ds, path)
    return BuiltFile(path, sop, study, series, for_uid, patient_id, referenced_structure_set_uid)


# ---------------------------------------------------------------------------------------------
# Folder layouts
# ---------------------------------------------------------------------------------------------

def plan_dir(root, layout: str = "transport", patient_folder: str = "SYNTHETIC_PATIENT_A",
             plan_number: int = 1) -> Path:
    """Directory for one plan's files. "transport": ``root/<patient_folder>/`` (flat, shared by
    all plans of the patient). "dataprep": ``root/<patient_folder>/plan_<n>/``."""
    base = Path(root) / patient_folder
    if layout == "transport":
        return base
    if layout == "dataprep":
        return base / f"plan_{plan_number}"
    raise ValueError(layout)


def build_plan_set(
    root,
    *,
    layout: str = "transport",
    patient_folder: str = "SYNTHETIC_PATIENT_A",
    plan_number: int = 1,
    rois: Sequence[RoiSpec] | None = (),
    dose: dict | None = None,
    plan_kwargs: dict | None = None,
    struct_kwargs: dict | None = None,
    dose_kwargs: dict | None = None,
) -> PlanSet:
    """Write a consistent RTPLAN + RTSTRUCT + RTDOSE trio into the chosen layout.

    All three share PatientID, StudyInstanceUID and FrameOfReferenceUID; the plan references the
    structure set and the dose references the plan. ``rois=None`` writes no RTSTRUCT (the plan
    still references one); ``dose=None`` writes no RTDOSE; ``dose`` is a kwargs dict for
    build_rtdose (e.g. from field_dose). ``plan_kwargs`` / ``struct_kwargs`` / ``dose_kwargs``
    override any builder argument, which is how the negative cases are made, e.g.
    ``dose_kwargs={"patient_id": "SYNTHETIC_OTHER"}`` or
    ``plan_kwargs={"referenced_structure_set_uid": generate_uid()}``.

    File names: ``RP.<uid>.dcm`` etc. in the transport layout; ``RP.dcm``, ``RS.dcm``, ``RD.dcm``
    in dataprep. Extra files (a second dose, a duplicate copy) are written by calling a builder
    with a path inside ``plan_dir(...)``."""
    d = plan_dir(root, layout, patient_folder, plan_number)
    ids = dict(study_instance_uid=generate_uid(), frame_of_reference_uid=generate_uid())
    patient_id = (plan_kwargs or {}).get("patient_id", PATIENT_ID)
    struct_uid, plan_uid, dose_uid = generate_uid(), generate_uid(), generate_uid()

    def name(prefix: str, uid: str) -> Path:
        return d / (f"{prefix}.{uid}.dcm" if layout == "transport" else f"{prefix}.dcm")

    struct = None
    if rois is not None:
        kw = dict(ids, patient_id=patient_id, sop_instance_uid=struct_uid) | (struct_kwargs or {})
        struct = build_rtstruct(name("RS", struct_uid), rois, **kw)
    kw = dict(ids, patient_id=patient_id, sop_instance_uid=plan_uid,
              referenced_structure_set_uid=struct_uid) | (plan_kwargs or {})
    plan = build_rtplan(name("RP", plan_uid), **kw)
    dose_file = None
    if dose is not None:
        kw = dict(ids, patient_id=patient_id, sop_instance_uid=dose_uid,
                  referenced_plan_uid=plan_uid) | dose | (dose_kwargs or {})
        dose_file = build_rtdose(name("RD", dose_uid), **kw)
    return PlanSet(d, plan, struct, dose_file, ids["frame_of_reference_uid"], ids["study_instance_uid"])
