"""Synthetic RTPLAN / RTSTRUCT / RTDOSE builders for the dicom_ingest tests.

Import as ``from tests.dicom_ingest_fixtures import ...``. Every file is written with
``save_as`` (preamble + file meta) so tests read back exactly what real input would contain.
Only SYNTHETIC_ identifiers and generated UIDs are used; no dates are written.

Units: contour points and geometry in mm, dose arrays in Gy (stored as integer pixels x
DoseGridScaling). Dose arrays are indexed [frame, row, column] in FILE order.
"""
from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
from pydicom.dataelem import DataElement
from pydicom.dataset import Dataset, FileDataset, FileMetaDataset
from pydicom.uid import ExplicitVRLittleEndian, generate_uid
from pydicom.valuerep import format_number_as_ds

RTPLAN_CLASS = "1.2.840.10008.5.1.4.1.1.481.5"
RTSTRUCT_CLASS = "1.2.840.10008.5.1.4.1.1.481.3"
RTDOSE_CLASS = "1.2.840.10008.5.1.4.1.1.481.2"

PATIENT_ID = "SYNTHETIC_PATIENT_A"
PATIENT_NAME = "SYNTHETIC^PATIENT^A"


@dataclass
class BuiltFile:
    """What a builder wrote. ``referenced_uid`` is the cross-reference UID it embedded (plan ->
    structure set, dose -> plan), or None when it embedded none."""

    path: Path
    sop_instance_uid: str
    study_instance_uid: str
    series_instance_uid: str
    frame_of_reference_uid: str
    patient_id: str
    referenced_uid: str | None = None


@dataclass
class PlanSet:
    """Result of build_plan_set. ``struct`` / ``dose`` are None when not written."""

    directory: Path
    plan: BuiltFile
    struct: BuiltFile | None
    dose: BuiltFile | None
    frame_of_reference_uid: str
    study_instance_uid: str


def _ds(values) -> list[str]:
    return [format_number_as_ds(float(v)) for v in values]


def _new_dataset(path: Path, sop_class: str, sop_uid: str, modality: str, patient_id: str,
                 study_uid: str, series_uid: str) -> FileDataset:
    meta = FileMetaDataset()
    meta.MediaStorageSOPClassUID = sop_class
    meta.MediaStorageSOPInstanceUID = sop_uid
    meta.TransferSyntaxUID = ExplicitVRLittleEndian
    meta.ImplementationClassUID = generate_uid()
    ds = FileDataset(str(path), {}, file_meta=meta, preamble=b"\0" * 128)
    ds.SOPClassUID = sop_class
    ds.SOPInstanceUID = sop_uid
    ds.Modality = modality
    ds.PatientID = patient_id
    ds.PatientName = PATIENT_NAME
    ds.StudyInstanceUID = study_uid
    ds.SeriesInstanceUID = series_uid
    return ds


def _save(ds: FileDataset, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    ds.save_as(path)


# ---------------------------------------------------------------------------------------------
# Contours
# ---------------------------------------------------------------------------------------------

@dataclass
class ContourSpec:
    """One planar contour. ``points`` is (N, 3) mm. ``number_of_points`` overrides
    NumberOfContourPoints (mismatch case). ``empty_data`` writes an empty ContourData, which
    reads back as None (NumberOfContourPoints is then 0 unless overridden)."""

    points: np.ndarray
    geometric_type: str = "CLOSED_PLANAR"
    number_of_points: int | None = None
    empty_data: bool = False


@dataclass
class RoiSpec:
    """One ROI. ``contours`` may be empty (ROI with no contours). ``observation=False`` leaves it
    out of RTROIObservationsSequence."""

    number: int
    name: str
    contours: list[ContourSpec] = field(default_factory=list)
    interpreted_type: str = "ORGAN"
    observation: bool = True


def plane_centers(z_min: float, z_max: float, spacing: float) -> list[float]:
    """Slab-center plane positions covering [z_min, z_max]: z_min + spacing/2, ... (30 mm, 3 mm
    gives 1.5, 4.5, ..., 28.5)."""
    n = int(round((z_max - z_min) / spacing))
    return [z_min + spacing * (i + 0.5) for i in range(n)]


def polygon_contour(xy: Sequence[Sequence[float]], z: float, **kw) -> ContourSpec:
    """Arbitrary polygon at plane z. Extra kwargs go to ContourSpec."""
    xy = np.asarray(xy, dtype=float)
    return ContourSpec(np.column_stack([xy, np.full(len(xy), float(z))]), **kw)


def rect_xy(center_xy, size_xy, ccw: bool = True) -> np.ndarray:
    cx, cy = center_xy
    hx, hy = size_xy[0] / 2, size_xy[1] / 2
    pts = np.array([[cx - hx, cy - hy], [cx + hx, cy - hy], [cx + hx, cy + hy], [cx - hx, cy + hy]])
    return pts if ccw else pts[::-1]


def _planes(center_z, size_z, plane_spacing, z_planes):
    if z_planes is not None:
        return list(z_planes)
    return plane_centers(center_z - size_z / 2, center_z + size_z / 2, plane_spacing)


def box_contours(center, size, plane_spacing: float = 3.0, z_planes=None) -> list[ContourSpec]:
    """Box (cube when size is equal on all axes): one rectangle per plane."""
    zs = _planes(center[2], size[2], plane_spacing, z_planes)
    return [polygon_contour(rect_xy(center[:2], size[:2]), z) for z in zs]


def ring_contours(center, outer_size, inner_size, plane_spacing: float = 3.0, z_planes=None) -> list[ContourSpec]:
    """Box with a rectangular hole: outer CCW and inner CW contour per plane (even-odd fills the
    ring). ``outer_size`` and ``inner_size`` are (sx, sy, sz); planes follow the outer z extent."""
    zs = _planes(center[2], outer_size[2], plane_spacing, z_planes)
    out = []
    for z in zs:
        out.append(polygon_contour(rect_xy(center[:2], outer_size[:2]), z))
        out.append(polygon_contour(rect_xy(center[:2], inner_size[:2], ccw=False), z))
    return out


def sphere_contours(center, radius: float, plane_spacing: float = 2.0, z_planes=None,
                    n_points: int = 180) -> list[ContourSpec]:
    """Sphere sampled by circles on slab-center planes (or explicit z_planes)."""
    zs = _planes(center[2], 2 * radius, plane_spacing, z_planes)
    t = np.linspace(0, 2 * np.pi, n_points, endpoint=False)
    out = []
    for z in zs:
        r2 = radius ** 2 - (z - center[2]) ** 2
        if r2 <= 0:
            continue
        r = np.sqrt(r2)
        out.append(polygon_contour(np.column_stack([center[0] + r * np.cos(t), center[1] + r * np.sin(t)]), z))
    return out


# ---------------------------------------------------------------------------------------------
# RTSTRUCT
# ---------------------------------------------------------------------------------------------

def build_rtstruct(
    path,
    rois: Sequence[RoiSpec],
    *,
    patient_id: str = PATIENT_ID,
    label: str = "SYNTHETIC_SS",
    sop_instance_uid: str | None = None,
    study_instance_uid: str | None = None,
    series_instance_uid: str | None = None,
    frame_of_reference_uid: str | None = None,
    include_roi_sequence: bool = True,
    include_observations: bool = True,
) -> BuiltFile:
    """Write an RTSTRUCT. FrameOfReferenceUID goes to ReferencedFrameOfReferenceSequence and to
    each StructureSetROISequence item. ``include_roi_sequence=False`` omits StructureSetROISequence
    (ROIContourSequence is kept); ``include_observations=False`` omits RTROIObservationsSequence."""
    path = Path(path)
    sop = sop_instance_uid or generate_uid()
    study = study_instance_uid or generate_uid()
    series = series_instance_uid or generate_uid()
    for_uid = frame_of_reference_uid or generate_uid()
    ds = _new_dataset(path, RTSTRUCT_CLASS, sop, "RTSTRUCT", patient_id, study, series)
    ds.StructureSetLabel = label

    ref_for = Dataset()
    ref_for.FrameOfReferenceUID = for_uid
    ds.ReferencedFrameOfReferenceSequence = [ref_for]

    if include_roi_sequence:
        items = []
        for roi in rois:
            it = Dataset()
            it.ROINumber = roi.number
            it.ReferencedFrameOfReferenceUID = for_uid
            it.ROIName = roi.name
            it.ROIGenerationAlgorithm = "AUTOMATIC"
            items.append(it)
        ds.StructureSetROISequence = items

    roi_contours = []
    for roi in rois:
        rc = Dataset()
        rc.ReferencedROINumber = roi.number
        rc.ROIDisplayColor = [255, 0, 0]
        cs = []
        for c in roi.contours:
            ci = Dataset()
            ci.ContourGeometricType = c.geometric_type
            ci.NumberOfContourPoints = c.number_of_points if c.number_of_points is not None else (
                0 if c.empty_data else len(c.points))
            ci.ContourData = [] if c.empty_data else _ds(np.asarray(c.points, dtype=float).ravel())
            cs.append(ci)
        if cs:
            rc.ContourSequence = cs
        roi_contours.append(rc)
    ds.ROIContourSequence = roi_contours

    if include_observations:
        obs = []
        for i, roi in enumerate(r for r in rois if r.observation):
            o = Dataset()
            o.ObservationNumber = i + 1
            o.ReferencedROINumber = roi.number
            o.RTROIInterpretedType = roi.interpreted_type
            o.ROIInterpreter = ""
            obs.append(o)
        ds.RTROIObservationsSequence = obs

    _save(ds, path)
    return BuiltFile(path, sop, study, series, for_uid, patient_id)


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
    ds = _new_dataset(path, RTPLAN_CLASS, sop, "RTPLAN", patient_id, study, series)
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

    _save(ds, path)
    return BuiltFile(path, sop, study, series, for_uid, patient_id, referenced_structure_set_uid)


# ---------------------------------------------------------------------------------------------
# RTDOSE
# ---------------------------------------------------------------------------------------------

def build_rtdose(
    path,
    dose_gy,
    *,
    pixel_spacing: Sequence[float] = (2.0, 2.0),
    image_position: Sequence[float] = (0.0, 0.0, 0.0),
    orientation: Sequence[float] = (1, 0, 0, 0, 1, 0),
    frame_offsets: Sequence[float] | None = None,
    frame_spacing: float = 2.5,
    patient_id: str = PATIENT_ID,
    dose_units: str = "GY",
    dose_type: str = "PHYSICAL",
    summation_type: str = "PLAN",
    bits_allocated: int = 32,
    dose_grid_scaling: float | None = None,
    pixel_byte_delta: int = 0,
    referenced_plan_uid: str | None = None,
    sop_instance_uid: str | None = None,
    study_instance_uid: str | None = None,
    series_instance_uid: str | None = None,
    frame_of_reference_uid: str | None = None,
) -> BuiltFile:
    """Write an RTDOSE from ``dose_gy`` shaped [frames, rows, columns] in file order.

    ``pixel_spacing`` is (row spacing, column spacing) as in DICOM. ``frame_offsets`` is written
    verbatim as GridFrameOffsetVector (relative form starts at 0; absolute form is z positions);
    default is ``frame_spacing * arange(frames)``. ``pixel_byte_delta`` adds (positive) or
    removes (negative) bytes at the end of PixelData; use EVEN values, because the writer pads an
    odd-length OB/OW value back to even. Pixels are round(dose / scaling); default scaling is
    max(dose) / (2**bits - 1). ``referenced_plan_uid=None`` omits ReferencedRTPlanSequence."""
    path = Path(path)
    arr = np.asarray(dose_gy, dtype=float)
    assert arr.ndim == 3, "dose_gy must be [frames, rows, columns]"
    frames, rows, cols = arr.shape
    assert bits_allocated in (16, 32)
    sop = sop_instance_uid or generate_uid()
    study = study_instance_uid or generate_uid()
    series = series_instance_uid or generate_uid()
    for_uid = frame_of_reference_uid or generate_uid()
    ds = _new_dataset(path, RTDOSE_CLASS, sop, "RTDOSE", patient_id, study, series)
    ds.FrameOfReferenceUID = for_uid
    ds.DoseUnits = dose_units
    ds.DoseType = dose_type
    ds.DoseSummationType = summation_type

    if referenced_plan_uid is not None:
        ref = Dataset()
        ref.ReferencedSOPClassUID = RTPLAN_CLASS
        ref.ReferencedSOPInstanceUID = referenced_plan_uid
        ds.ReferencedRTPlanSequence = [ref]

    ds.SamplesPerPixel = 1
    ds.PhotometricInterpretation = "MONOCHROME2"
    ds.NumberOfFrames = frames
    ds.Rows = rows
    ds.Columns = cols
    ds.BitsAllocated = bits_allocated
    ds.BitsStored = bits_allocated
    ds.HighBit = bits_allocated - 1
    ds.PixelRepresentation = 0
    ds.PixelSpacing = _ds(pixel_spacing)
    ds.ImagePositionPatient = _ds(image_position)
    ds.ImageOrientationPatient = _ds(orientation)
    offsets = list(frame_offsets) if frame_offsets is not None else [frame_spacing * i for i in range(frames)]
    ds.FrameIncrementPointer = 0x3004000C
    ds.GridFrameOffsetVector = _ds(offsets)

    top = float(arr.max())
    scaling = dose_grid_scaling or (top / (2 ** bits_allocated - 1) if top > 0 else 1.0)
    ds.DoseGridScaling = format_number_as_ds(scaling)
    dtype = "<u2" if bits_allocated == 16 else "<u4"
    raw = np.rint(arr / float(ds.DoseGridScaling)).astype(dtype).tobytes()
    raw = raw[:len(raw) + pixel_byte_delta] if pixel_byte_delta < 0 else raw + b"\0" * pixel_byte_delta
    ds.add(DataElement(0x7FE00010, "OW", raw))

    _save(ds, path)
    return BuiltFile(path, sop, study, series, for_uid, patient_id, referenced_plan_uid)


def field_dose(
    field_fn: Callable[[np.ndarray, np.ndarray, np.ndarray], np.ndarray],
    x_axis: Sequence[float],
    y_axis: Sequence[float],
    z_axis: Sequence[float],
    *,
    flip_x: bool = False,
    flip_y: bool = False,
    descending: bool = False,
    offsets: str = "relative",
) -> dict:
    """Sample ``field_fn(X, Y, Z) -> Gy`` (patient-space mm, vectorized) on the ascending uniform
    axes and lay it out as a DICOM grid; returns kwargs for build_rtdose
    (dose_gy, pixel_spacing, image_position, orientation, frame_offsets).

    flip_x / flip_y reverse the column / row index direction (orientation cosine -1, image
    position at the high end). ``descending`` stores frames from high z to low. ``offsets``:
    "relative" writes distances along the row x column normal from the first frame (negative
    when exactly one axis is flipped); "absolute" writes patient z positions. The array is
    indexed [frame, row, column] and is therefore (z, y, x) in file order."""
    xs = np.asarray(x_axis, dtype=float)[::-1 if flip_x else 1]
    ys = np.asarray(y_axis, dtype=float)[::-1 if flip_y else 1]
    zs = np.asarray(z_axis, dtype=float)[::-1 if descending else 1]
    z, y, x = np.meshgrid(zs, ys, xs, indexing="ij")
    cx = -1 if flip_x else 1
    cy = -1 if flip_y else 1
    normal_z = cx * cy
    if offsets == "relative":
        frame_offsets = [(v - zs[0]) * normal_z for v in zs]
    elif offsets == "absolute":
        if flip_x or flip_y:
            raise ValueError("absolute GridFrameOffsetVector is only defined for orientation [1,0,0,0,1,0] (PS3.3 C.8.8.3.2)")
        frame_offsets = list(zs)
    else:
        raise ValueError(offsets)
    return dict(
        dose_gy=field_fn(x, y, z),
        pixel_spacing=(abs(ys[1] - ys[0]) if len(ys) > 1 else 1.0, abs(xs[1] - xs[0]) if len(xs) > 1 else 1.0),
        image_position=(xs[0], ys[0], zs[0]),
        orientation=(cx, 0, 0, 0, cy, 0),
        frame_offsets=frame_offsets,
    )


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
