"""DVH adapter for the CLI: wraps the pure ``dvh_compute`` API with O3 skip strings, log lines and slot fields.

Entry points for the CLI:

- ``read_roi_contours(rtstruct, roi_number, ref="")`` -> usable CLOSED_PLANAR contours as ``(N, 3)`` float arrays.
- ``compute_slot(contours, grid, objectives, ref)`` -> ``dict`` of ``SlotResult`` field values
  (``dataclasses.replace(slot, **result)``), or ``{"skip_reason": <fixed string>}``.

The computation itself (0.5 mm in-plane lattice, trilinear dose, slab volumes, streaming histogram) is in
``dvh_core`` (``compute_dvh``, ``read_contours``), which never logs. This module is the only DVH module that logs: it formats the returned
warnings with the caller's ``ref`` label on logger ``dicom_ingest.dvh``.
"""
from __future__ import annotations

import logging
from collections.abc import Iterable

import numpy as np

from dicom_ingest.o3_curve import cumulative_dvh_string
from dvh_core.compute import DVHSkip, DVHWarning, SkipReason, compute_dvh
from dvh_core.constants import DEFAULT_SAMPLE_MM
from dvh_core.contours import read_contours
from dvh_core.dose_grid import DoseGrid
from dvh_core.metrics import MetricParseError

log = logging.getLogger(__name__)

NO_CONTOURS = "structure has no usable closed planar contours"
OUT_OF_GRID = "structure has no samples inside the dose grid"
NO_SAMPLES = "structure encloses no 0.5 mm sample"
NO_SLAB_THICKNESS = "slab thickness is undefined (single contour plane and a single-frame dose grid)"

_SKIP_TEXT = {
    SkipReason.NO_CONTOURS: NO_CONTOURS,
    SkipReason.OUT_OF_GRID: OUT_OF_GRID,
    SkipReason.NO_SAMPLES: NO_SAMPLES,
    SkipReason.NO_SLAB_THICKNESS: NO_SLAB_THICKNESS,
}


def _log_warnings(warnings: Iterable[DVHWarning], label: str) -> None:
    for w in warnings:
        log.warning("%s: %s", label, w.message)


def read_roi_contours(rtstruct, roi_number: int, ref: str = "") -> list[np.ndarray]:
    """Usable contours of one ROI as ``(N, 3)`` float arrays in mm (see ``dvh_core.read_contours``).

    A dropped CLOSED_PLANAR contour silently shrinks the volume, so the count is logged as a warning labelled
    ``ref`` (or ``ROI <number>``), never with the ROI name.
    """
    contour_set = read_contours(rtstruct, roi_number)
    _log_warnings(contour_set.warnings, ref or f"ROI {roi_number}")
    return list(contour_set.contours)


def compute_slot(contours: list[np.ndarray], grid: DoseGrid, objectives: list[str], ref: str = "", *,
                 sample_mm: float = DEFAULT_SAMPLE_MM) -> dict:
    """Compute one structure's DVH values against ``grid``.

    Args:
        contours: ``(N, 3)`` arrays in mm, normally from ``read_roi_contours``.
        grid: accepted dose grid (task-05).
        objectives: metric strings of the slot (every one must parse; ``MetricParseError`` otherwise).
        ref: label for log lines (``run_log.slot_ref``); never pass an ROI name.
        sample_mm: in-plane sample spacing in mm (keyword only, default 0.5; finite and at least 0.05).

    Returns:
        ``{"skip_reason": str}`` or the ``SlotResult`` fields ``min_dose, max_dose, mean_dose,
        stdev_dose, median_dose, in_grid_fraction, total_volume_cc, volume_cc, curve, metrics`` (plain
        Python floats/str; ``metrics`` maps objective -> float | None).
    """
    try:
        res = compute_dvh(contours, grid, objectives, sample_mm=sample_mm)
    except MetricParseError as exc:  # report what was found before the objectives were evaluated, then fail
        _log_warnings(getattr(exc, "warnings", ()), ref or "structure")
        raise
    _log_warnings(res.warnings, ref or "structure")
    if isinstance(res, DVHSkip):
        return {"skip_reason": _SKIP_TEXT[res.reason]}
    return {
        "min_dose": res.min_dose_cgy, "max_dose": res.max_dose_cgy, "mean_dose": res.mean_dose_cgy,
        "stdev_dose": res.stdev_dose_cgy, "median_dose": res.median_dose_cgy,
        "in_grid_fraction": res.in_grid_fraction, "total_volume_cc": res.total_volume_cc,
        "volume_cc": res.in_grid_volume_cc, "curve": cumulative_dvh_string(res.accumulator), "metrics": dict(res.metrics),
    }


if __name__ == "__main__":
    pass
