"""Discover RTPLAN / RTSTRUCT / RTDOSE files, pair them by UID and gate them for consistency.

Headers only (``stop_before_pixels``). Every file is reduced to plain values at read time and the pydicom dataset
is dropped. Nothing here logs a path, PatientID, UID, ROI name or exception message: log lines carry the plan
ordinal, counts and the fixed reason strings below.

A plan whose files disagree on PatientID or FrameOfReferenceUID is *refused*: it is returned in
``DiscoveryResult.refused`` (ordinal + reasons, no ``PlanFacts``) so it cannot be handed to the writer.
"""
from __future__ import annotations

import logging
import os
import stat
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path

from pydicom import dcmread
from pydicom.multival import MultiValue

from dicom_ingest.models import PlanFacts, PlanStatus, RoiFacts, StructureSetFacts
from dicom_ingest.run_log import log_plan

logger = logging.getLogger(__name__)

REASON_PATIENT_MISMATCH = "PatientID missing or differs across RTPLAN, RTSTRUCT and RTDOSE"
REASON_FOR_MISMATCH = "FrameOfReferenceUID missing or differs between RTSTRUCT and RTDOSE"
REASON_NO_STRUCT_REFERENCE = "RTPLAN references no RTSTRUCT"
REASON_STRUCT_AMBIGUOUS = "RTPLAN references more than one RTSTRUCT"
REASON_STRUCT_NOT_FOUND = "referenced RTSTRUCT not found"
REASON_STRUCT_NO_ROI_SEQUENCES = "RTSTRUCT lacks StructureSetROISequence or RTROIObservationsSequence"
REASON_STRUCT_MALFORMED_ROI = "RTSTRUCT has a StructureSetROISequence item without ROINumber"
REASON_DOSE_BAD_PIXEL_SPACING = "RTDOSE PixelSpacing is not a pair of values"
REASON_NO_DOSE = "no RTDOSE found for the plan"
REASON_NO_ELIGIBLE_DOSE = "no eligible RTDOSE (needs summation PLAN and type PHYSICAL or EFFECTIVE)"
REASON_MULTIPLE_DOSES = "more than one eligible RTDOSE for the plan"

_RT_MODALITIES = ("RTPLAN", "RTSTRUCT", "RTDOSE")
_ELIGIBLE_DOSE_TYPES = ("PHYSICAL", "EFFECTIVE")

# Top-level tags only: keeps the read cheap for CT series and skips everything else in the file.
_TAGS = [
    "Modality", "SOPInstanceUID", "PatientID", "FrameOfReferenceUID",
    "ReferencedStructureSetSequence", "ReferencedRTPlanSequence", "DoseSummationType", "DoseType", "PixelSpacing",
    "DoseReferenceSequence", "PatientSetupSequence", "BeamSequence",
    "StructureSetLabel", "StructureSetROISequence", "RTROIObservationsSequence", "ROIContourSequence",
    "ReferencedFrameOfReferenceSequence",
]


@dataclass
class DiscoveredPlan:
    """A plan that passed the consistency gate.

    Parameters
    ----------
    facts : PlanFacts
        What discovery learned (writable by the task-08 writer).
    dose_reference_rois : list[int | None]
        ``ReferencedROINumber`` of every DoseReferenceSequence item in file order (None when the item has none).
    nonempty_roi_numbers : frozenset[int]
        ROI numbers whose ROIContourSequence item has at least one contour item.
    """

    facts: PlanFacts
    dose_reference_rois: list[int | None] = field(default_factory=list)
    nonempty_roi_numbers: frozenset[int] = frozenset()


@dataclass
class RefusedPlan:
    """A plan refused by the consistency gate. Discovery already logged ``plan #n: refused (...)``."""

    plan_ordinal: int
    reasons: list[str]
    rtplan_path: Path | None = None  # PHI-bearing; only --report may show its directory


@dataclass
class DiscoveryResult:
    """Everything one folder walk produced. Ordinals are shared by ``plans`` and ``refused``."""

    plans: list[DiscoveredPlan] = field(default_factory=list)
    refused: list[RefusedPlan] = field(default_factory=list)
    files_seen: int = 0
    unreadable_files: int = 0
    other_files: int = 0
    duplicate_files: int = 0


@dataclass
class _Header:
    modality: str
    path: Path
    uid: str
    patient_id: str
    for_uid: str = ""
    for_uids: frozenset[str] = frozenset()
    referenced_uids: tuple[str, ...] = ()
    eligible: bool = False
    pixel_spacing: tuple[float, float] | None = None
    dose_reference_rois: list[int | None] = field(default_factory=list)
    positions: frozenset[str] = frozenset()
    machines: frozenset[str] = frozenset()
    label: str = ""
    structure_set: StructureSetFacts | None = None
    nonempty_roi_numbers: frozenset[int] = frozenset()
    malformed: str = ""  # fixed reason when a part of the file is malformed but the file itself was read


def _text(ds, keyword: str) -> str:
    value = ds.get(keyword)
    return "" if value is None else str(value).strip()


def _referenced_uids(ds, keyword: str) -> tuple[str, ...]:
    seen: dict[str, None] = {}
    for item in ds.get(keyword) or []:
        uid = _text(item, "ReferencedSOPInstanceUID")
        if uid:
            seen[uid] = None
    return tuple(seen)


def _has_value(item, keyword: str) -> bool:
    return item.get(keyword) not in (None, "")


def _structure_set(ds, uid: str) -> StructureSetFacts | None:
    roi_items, observations = ds.get("StructureSetROISequence"), ds.get("RTROIObservationsSequence")
    if not roi_items or not observations:
        return None
    types = {}
    for obs in observations:
        number = obs.get("ReferencedROINumber")
        if number is not None:
            types[int(number)] = _text(obs, "RTROIInterpretedType") or None
    rois = [RoiFacts(int(item.ROINumber), str(item.get("ROIName", "")), types.get(int(item.ROINumber)))
            for item in roi_items]
    return StructureSetFacts(label=str(ds.get("StructureSetLabel", "")), uid=uid, rois=rois)


def _header(path: Path, ds) -> _Header:
    modality, uid = _text(ds, "Modality"), _text(ds, "SOPInstanceUID")
    head = _Header(modality, path, uid, str(ds.get("PatientID", "")).strip())
    if modality == "RTPLAN":
        head.referenced_uids = _referenced_uids(ds, "ReferencedStructureSetSequence")
        head.dose_reference_rois = [
            None if item.get("ReferencedROINumber") is None else int(item.ReferencedROINumber)
            for item in ds.get("DoseReferenceSequence") or []
        ]
        head.positions = frozenset(
            p for p in (_text(i, "PatientPosition") for i in ds.get("PatientSetupSequence") or []) if p)
        head.machines = frozenset(
            m for m in (_text(i, "TreatmentMachineName") for i in ds.get("BeamSequence") or []) if m)
    elif modality == "RTSTRUCT":
        head.for_uids = frozenset(
            u for u in (_text(i, "FrameOfReferenceUID") for i in ds.get("ReferencedFrameOfReferenceSequence") or [])
            if u) | frozenset(
            u for u in (_text(i, "ReferencedFrameOfReferenceUID") for i in ds.get("StructureSetROISequence") or [])
            if u)
        if all(_has_value(item, "ROINumber") for item in ds.get("StructureSetROISequence") or []):
            head.structure_set = _structure_set(ds, uid)
        else:  # a malformed item, not an unreadable file: the plan reports why its structures are skipped
            head.malformed = REASON_STRUCT_MALFORMED_ROI
        head.nonempty_roi_numbers = frozenset(
            int(item.ReferencedROINumber) for item in ds.get("ROIContourSequence") or []
            if item.get("ReferencedROINumber") is not None and len(item.get("ContourSequence") or []) > 0)
    else:
        head.for_uid = _text(ds, "FrameOfReferenceUID")
        head.referenced_uids = _referenced_uids(ds, "ReferencedRTPlanSequence")
        head.eligible = (_text(ds, "DoseSummationType").upper() == "PLAN"
                         and _text(ds, "DoseType").upper() in _ELIGIBLE_DOSE_TYPES)
        spacing = ds.get("PixelSpacing")
        if spacing is not None:
            values = list(spacing) if isinstance(spacing, MultiValue) else [spacing]  # one value reads as a float
            if len(values) == 2:
                head.pixel_spacing = (float(values[0]), float(values[1]))
            else:
                head.malformed = REASON_DOSE_BAD_PIXEL_SPACING
    return head


def _gate(plan: _Header, struct: _Header | None, doses: list[_Header]) -> list[str]:
    """Fail-closed consistency checks over every part that is present."""
    reasons = []
    patient_ids = [plan.patient_id] + [h.patient_id for h in ([struct] if struct else []) + doses]
    if not all(patient_ids) or len(set(patient_ids)) > 1:
        reasons.append(REASON_PATIENT_MISMATCH)
    if struct is not None and any(not d.for_uid or struct.for_uids != {d.for_uid} for d in doses):
        reasons.append(REASON_FOR_MISMATCH)
    return reasons


def _only(values: frozenset[str]) -> str | None:
    return next(iter(values)) if len(values) == 1 else None


class DiscoveryError(Exception):
    """A folder below the input folder could not be listed. The message is fixed and never holds the path."""

    def __init__(self) -> None:
        super().__init__("a folder in the input folder cannot be listed")


def _files(root: Path, result: DiscoveryResult) -> Iterator[Path]:
    """Every regular file below ``root`` in sorted path order, counting each in ``result``.

    ``Path.rglob`` skips a folder it cannot list, which would silently leave plans out; here that raises
    ``DiscoveryError``. A file whose type cannot be read counts as unreadable.
    """
    def refuse(_: OSError) -> None:
        raise DiscoveryError() from None

    for path in sorted(Path(folder, name) for folder, _, names in os.walk(root, onerror=refuse) for name in names):
        try:
            regular = stat.S_ISREG(path.stat().st_mode)
        except OSError:
            result.files_seen += 1
            result.unreadable_files += 1
            continue
        if regular:
            result.files_seen += 1
            yield path


def discover(folder: str | Path) -> DiscoveryResult:
    """Walk ``folder`` (sorted path order), pair RTPLAN/RTSTRUCT/RTDOSE by UID and gate each plan.

    Parameters
    ----------
    folder : str | Path
        A DICOM_Transport or rt-dataprep folder.

    Returns
    -------
    DiscoveryResult
        Passing plans and refused plans, numbered 1..n in sorted RTPLAN path order, plus file counts.

    Raises
    ------
    NotADirectoryError
        When ``folder`` is not a directory (the message holds no path).
    DiscoveryError
        When a folder below it cannot be listed (the message holds no path).
    """
    root = Path(folder)
    if not root.is_dir():
        raise NotADirectoryError("input folder is not a directory")
    result = DiscoveryResult()
    by_uid: dict[str, _Header] = {}
    for path in _files(root, result):
        try:
            ds = dcmread(path, stop_before_pixels=True, specific_tags=_TAGS)
            if _text(ds, "Modality") not in _RT_MODALITIES:
                result.other_files += 1
                continue
            head = _header(path, ds)
        except Exception:  # noqa: BLE001 - any read failure only counts the file; the message may quote PHI
            result.unreadable_files += 1
            continue
        if not head.uid:
            result.unreadable_files += 1
        elif head.uid in by_uid:
            result.duplicate_files += 1
        else:
            by_uid[head.uid] = head

    heads = list(by_uid.values())  # insertion order is sorted path order
    structs = {h.uid: h for h in heads if h.modality == "RTSTRUCT"}
    doses_by_plan: dict[str, list[_Header]] = {}
    for dose in (h for h in heads if h.modality == "RTDOSE" and len(h.referenced_uids) == 1):
        doses_by_plan.setdefault(dose.referenced_uids[0], []).append(dose)

    ordinal = 0
    for plan in (h for h in heads if h.modality == "RTPLAN"):
        ordinal += 1
        struct = structs.get(plan.referenced_uids[0]) if len(plan.referenced_uids) == 1 else None
        paired = doses_by_plan.get(plan.uid, [])
        eligible = [d for d in paired if d.eligible]
        reasons = _gate(plan, struct, eligible)
        if reasons:
            result.refused.append(RefusedPlan(ordinal, reasons, plan.path))
            log_plan(logger, ordinal, PlanStatus.REFUSED, "; ".join(reasons), logging.ERROR)
            continue
        result.plans.append(_plan(ordinal, plan, struct, paired, eligible))

    logger.info("discovery: %d file(s) seen, %d unreadable, %d other, %d duplicate, %d plan(s), %d refused",
                result.files_seen, result.unreadable_files, result.other_files, result.duplicate_files,
                len(result.plans), len(result.refused))
    return result


def _plan(ordinal: int, plan: _Header, struct: _Header | None, paired: list[_Header],
          eligible: list[_Header]) -> DiscoveredPlan:
    skips: list[str] = []
    structure_set = None
    if len(plan.referenced_uids) == 0:
        skips.append(REASON_NO_STRUCT_REFERENCE)
    elif len(plan.referenced_uids) > 1:
        skips.append(REASON_STRUCT_AMBIGUOUS)
    elif struct is None:
        skips.append(REASON_STRUCT_NOT_FOUND)
    elif struct.malformed:
        skips.append(struct.malformed)
    elif struct.structure_set is None:
        skips.append(REASON_STRUCT_NO_ROI_SEQUENCES)
    else:
        structure_set = struct.structure_set

    dose = eligible[0] if len(eligible) == 1 else None
    if not paired:
        skips.append(REASON_NO_DOSE)
    elif not eligible:
        skips.append(REASON_NO_ELIGIBLE_DOSE)
    elif dose is None:
        skips.append(REASON_MULTIPLE_DOSES)
    elif dose.malformed:  # still paired: the dose-grid reader decides whether its DVH can be computed
        skips.append(dose.malformed)

    facts = PlanFacts(
        plan_ordinal=ordinal,
        patient_id=plan.patient_id,
        rtplan_uid=plan.uid,
        rtplan_path=plan.path,
        rtstruct_path=struct.path if structure_set is not None else None,
        rtdose_path=dose.path if dose else None,
        rtdose_uid=dose.uid if dose else None,
        dose_pixel_spacing=dose.pixel_spacing if dose else None,
        patient_position=_only(plan.positions),
        machine_name=_only(plan.machines),
        structure_set=structure_set,
        dvh_status="pending" if structure_set is not None and dose is not None else "skipped",
        skip_reasons=skips,
    )
    return DiscoveredPlan(facts, plan.dose_reference_rois,
                          struct.nonempty_roi_numbers if structure_set is not None and struct else frozenset())


if __name__ == "__main__":
    pass
