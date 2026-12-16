"""Plain dataclasses exchanged between the DICOM ingest modules.

Only plain Python types are used (no pydicom objects) so every stage can be tested without DICOM files.
Later tasks may add fields (task-09 only) but must not rename or remove any.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path


class PlanStatus(str, Enum):  # noqa: UP042 - StrEnum would change str() and format() of members
    """Per-plan result of an ingest run."""

    WRITTEN = "written"
    PARTIAL = "partial"
    REFUSED = "refused"


@dataclass
class RoiFacts:
    """One ROI of an RTSTRUCT.

    Parameters
    ----------
    number : int
        ROINumber.
    name : str
        ROIName (free text; never log it).
    interpreted_type : str | None
        RTROIInterpretedType, e.g. ``"PTV"`` or ``"ORGAN"``.
    """

    number: int
    name: str
    interpreted_type: str | None = None


@dataclass
class StructureSetFacts:
    """The RTSTRUCT facts the writer stores.

    Parameters
    ----------
    label : str
        StructureSetLabel.
    uid : str
        RTSTRUCT SOP Instance UID.
    rois : list[RoiFacts]
        All ROIs of the structure set.
    """

    label: str
    uid: str
    rois: list[RoiFacts] = field(default_factory=list)


@dataclass
class PlanFacts:
    """Everything discovery learned about one RTPLAN and its paired files.

    Parameters
    ----------
    plan_ordinal : int
        Sequential per-run ordinal (the only plan identifier allowed in logs).
    patient_id : str
        DICOM PatientID (PHI; matched to ``Patient.MRN``).
    rtplan_uid : str
        RTPLAN SOP Instance UID (matched to ``RTTreatedPlan.DicomPlanUID``).
    rtplan_path : Path | None
        RTPLAN file path (PHI-bearing; only ``--report`` may show its directory).
    rtstruct_path : Path | None
        Paired RTSTRUCT file path, else None.
    rtdose_path : Path | None
        The single eligible RTDOSE file path, else None.
    rtdose_uid : str | None
        SOP Instance UID of the single eligible RTDOSE. Discovery sets it only when exactly one eligible
        RTDOSE is paired; the CLI resets it (and ``dose_pixel_spacing``) to None when the dose-grid
        reader rejects that grid. The writer updates ``DicomDoseUID``/``DoseCalculationVoxelSize`` only
        when both are non-None.
    dose_pixel_spacing : tuple[float, float] | None
        RTDOSE in-plane PixelSpacing (row, column) in mm, under the same rule as ``rtdose_uid``.
    patient_position : str | None
        Patient position code from PatientSetupSequence, e.g. ``"HFS"``.
    machine_name : str | None
        TreatmentMachineName.
    structure_set : StructureSetFacts | None
        The RTSTRUCT facts, or None when no RTSTRUCT was read.
    dvh_status : str
        ``"pending"`` (not yet attempted), ``"ok"`` or ``"skipped"``.
    skip_reasons : list[str]
        Reasons for every skipped part (fixed strings, no PHI).
    """

    plan_ordinal: int
    patient_id: str
    rtplan_uid: str
    rtplan_path: Path | None = None
    rtstruct_path: Path | None = None
    rtdose_path: Path | None = None
    rtdose_uid: str | None = None
    dose_pixel_spacing: tuple[float, float] | None = None
    patient_position: str | None = None
    machine_name: str | None = None
    structure_set: StructureSetFacts | None = None
    dvh_status: str = "pending"
    skip_reasons: list[str] = field(default_factory=list)


@dataclass
class SlotResult:
    """One DVH slot (a template group member, an Rx target or a ``--target`` target) and its computed values.

    Doses are in cGy, volumes in cc. When ``skip_reason`` is set the numeric fields stay None
    and nothing is written for the slot.

    Parameters
    ----------
    slot_name : str
        Slot name (``<group>``, ``<group> #2``, or a target's ROI name, so never log it). A target named like
        an existing slot gets ``(Rx)`` (Rx target) or ``(target)`` (``--target`` target) appended.
    roi_name : str
        ROIName of the structure filling the slot (free text; never log it).
    roi_number : int
        ROINumber of that structure.
    group_name : str
        Template group name, or the ROI type (``"PTV"``/``"CTV"``/``"GTV"``) for an Rx or ``--target`` target.
    objectives : list[str]
        Objective strings to evaluate, e.g. ``"D95%[cGy]"``.
    min_dose, max_dose, mean_dose, stdev_dose, median_dose : float | None
        Exact weighted statistics (median is D50%).
    in_grid_fraction : float | None
        Fraction of the contour volume inside the dose grid.
    total_volume_cc : float | None
        Contour (total) volume, including any part outside the grid.
    volume_cc : float | None
        In-grid volume, the value stored as ``DVHCurve.Volume``.
    curve : str | None
        ``CumulativeDVH`` string, ``dose,volume%`` pairs separated by ``;``.
    metrics : dict[str, float | None]
        Objective string -> value; None when it has no value (e.g. Dxcc larger than the volume).
    skip_reason : str | None
        Why the slot was skipped, else None.
    target_source : str | None
        Where a target slot came from: ``"rx"`` (the RTPLAN dose reference named the ROI), ``"cli"`` (a
        ``--target`` ROI name, dry run only; the writer refuses such plans) or None for a template group slot.
    """

    slot_name: str
    roi_name: str
    roi_number: int
    group_name: str
    objectives: list[str] = field(default_factory=list)
    min_dose: float | None = None
    max_dose: float | None = None
    mean_dose: float | None = None
    stdev_dose: float | None = None
    median_dose: float | None = None
    in_grid_fraction: float | None = None
    total_volume_cc: float | None = None
    volume_cc: float | None = None
    curve: str | None = None
    metrics: dict[str, float | None] = field(default_factory=dict)
    skip_reason: str | None = None
    target_source: str | None = None


@dataclass
class PlanOutcome:
    """Result of ingesting one plan.

    Parameters
    ----------
    status : PlanStatus
        written, partial or refused.
    reasons : list[str]
        Fixed-string reasons (no PHI, no exception messages).
    """

    status: PlanStatus
    reasons: list[str] = field(default_factory=list)


if __name__ == "__main__":
    pass
