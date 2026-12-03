"""DVH computation: scanline rasterization of RTSTRUCT contours, dose sampling and slab volumes.

Entry points for the CLI:

- ``read_roi_contours(rtstruct, roi_number, ref="")`` -> usable CLOSED_PLANAR contours as ``(N, 3)`` float arrays.
- ``compute_slot(contours, grid, objectives, ref)`` -> ``dict`` of ``SlotResult`` field values
  (``dataclasses.replace(slot, **result)``), or ``{"skip_reason": <fixed string>}``.

Each plane is filled on a 0.5 mm (``sample_mm``) in-plane lattice (sample points at cell centers, anchored at the
structure bounding-box minimum). A sample stands for ``0.25 mm^2 x slab thickness``. Dose comes from
``DoseGrid.sample`` (trilinear: bilinear in plane, linear in z between frames). Planes stream one at a
time into a ``DoseAccumulator``, so memory is bounded by one plane's samples.
"""
from __future__ import annotations

import logging
import math
from collections import defaultdict

import numpy as np

from dicom_ingest.dose_grid import DoseGrid
from dicom_ingest.dvh_constants import DEFAULT_SAMPLE_MM, PLANAR_TOL_MM, PLANE_DECIMALS
from dicom_ingest.metrics import DoseAccumulator, evaluate_metrics
from dicom_ingest.o3_curve import cumulative_dvh_string

log = logging.getLogger(__name__)

NO_CONTOURS = "structure has no usable closed planar contours"
OUT_OF_GRID = "structure has no samples inside the dose grid"
NO_SAMPLES = "structure encloses no 0.5 mm sample"
NO_SLAB_THICKNESS = "slab thickness is undefined (single contour plane and a single-frame dose grid)"

_PLANE_DECIMALS = PLANE_DECIMALS  # planes are grouped by z rounded to 0.01 mm
_PLANAR_TOL_MM = PLANAR_TOL_MM  # a CLOSED_PLANAR contour must lie within one plane group


def read_roi_contours(rtstruct, roi_number: int, ref: str = "") -> list[np.ndarray]:
    """Usable contours of one ROI as ``(N, 3)`` float arrays in mm.

    Skipped: any geometric type other than CLOSED_PLANAR, fewer than 3 points, ContourData that is
    missing/empty/non-numeric or whose length is not 3 x NumberOfContourPoints, non-finite values, and
    contours spread over more than 0.01 mm in z.
    """
    out: list[np.ndarray] = []
    dropped = 0
    for roi in getattr(rtstruct, "ROIContourSequence", None) or []:
        if getattr(roi, "ReferencedROINumber", None) != roi_number:
            continue
        for item in getattr(roi, "ContourSequence", None) or []:
            pts = _contour_points(item)
            if pts is not None:
                out.append(pts)
            elif str(getattr(item, "ContourGeometricType", "")).strip().upper() == "CLOSED_PLANAR":
                dropped += 1
    if dropped:
        # a dropped slab silently shrinks the volume, so make it visible (ROI number and count only)
        log.warning("%s: %d closed planar contour(s) unusable and not rasterized", ref or f"ROI {roi_number}", dropped)
    return out


def _contour_points(item) -> np.ndarray | None:
    if str(getattr(item, "ContourGeometricType", "")).strip().upper() != "CLOSED_PLANAR":
        return None
    data = getattr(item, "ContourData", None)
    n = getattr(item, "NumberOfContourPoints", None)
    if data is None or n is None:
        return None
    try:
        flat = np.asarray(data, dtype=float).ravel()
        n = int(n)
    except (TypeError, ValueError):
        return None
    if n < 3 or flat.size != 3 * n or not np.all(np.isfinite(flat)):
        return None
    pts = flat.reshape(n, 3)
    if np.ptp(pts[:, 2]) > _PLANAR_TOL_MM:
        return None
    return pts


def _fill_mask(polys: list[np.ndarray], x0: float, y0: float, nx: int, ny: int, d: float = DEFAULT_SAMPLE_MM) -> np.ndarray:
    """Even-odd fill of every polygon (``(N, 2)`` arrays) onto an ``ny x nx`` lattice of cell centers.

    Row ``r`` is at ``y0 + (r + 0.5) d``. An edge crosses a row when ``ymin <= y < ymax`` (half-open, so a
    vertex on a row is counted once); crossings are sorted per row and filled in pairs. Fully vectorized.
    """
    p = np.concatenate([np.asarray(q, dtype=float) for q in polys])
    q = np.concatenate([np.roll(np.asarray(v, dtype=float), -1, axis=0) for v in polys])
    flip = p[:, 1] > q[:, 1]
    lo, hi = np.where(flip[:, None], q, p), np.where(flip[:, None], p, q)  # lo has the smaller y
    keep = hi[:, 1] > lo[:, 1]  # drops horizontal edges (and the repeated closing vertex)
    lo, hi = lo[keep], hi[keep]
    r0 = np.maximum(np.ceil((lo[:, 1] - y0) / d - 0.5), 0).astype(np.int64)
    r1 = np.minimum(np.ceil((hi[:, 1] - y0) / d - 0.5) - 1, ny - 1).astype(np.int64)  # inclusive
    n_rows = np.maximum(r1 - r0 + 1, 0)
    mask = np.zeros((ny, nx), dtype=bool)
    if n_rows.sum() == 0:
        return mask
    edge = np.repeat(np.arange(len(lo)), n_rows)
    row = r0[edge] + np.arange(n_rows.sum()) - np.repeat(np.cumsum(n_rows) - n_rows, n_rows)
    yr = y0 + (row + 0.5) * d
    x = lo[edge, 0] + (yr - lo[edge, 1]) * (hi[edge, 0] - lo[edge, 0]) / (hi[edge, 1] - lo[edge, 1])
    order = np.lexsort((x, row))
    x, row = x[order], row[order]
    # every row holds an even number of crossings (set by the integer row ranges, not by x), so
    # starts/ends alternate globally
    c = np.clip(np.ceil((x - x0) / d - 0.5), 0, nx).astype(np.int64)
    base = row[0::2] * (nx + 1)
    size = ny * (nx + 1)
    toggle = np.bincount(base + c[0::2], minlength=size) - np.bincount(base + c[1::2], minlength=size)
    return np.cumsum(toggle.reshape(ny, nx + 1), axis=1)[:, :nx] > 0


def _slab_thickness(zs: np.ndarray, frame_spacing: float | None) -> np.ndarray | None:
    """Slab thickness (mm) for ascending plane positions ``zs``.

    Half the gap above plus half the gap below; each half-gap is capped at half the median plane
    spacing; an end plane takes its single neighbor's half-gap on both sides (the full gap, capped).
    A single plane uses ``frame_spacing`` (None when that is unknown).
    """
    if len(zs) == 1:
        return None if frame_spacing is None else np.array([float(frame_spacing)])
    gaps = np.diff(zs)
    half = np.minimum(gaps, np.median(gaps)) / 2
    t = np.zeros(len(zs))
    t[:-1] += half
    t[1:] += half
    t[0] += half[0]
    t[-1] += half[-1]
    return t


def compute_slot(contours: list[np.ndarray], grid: DoseGrid, objectives: list[str], ref: str = "", *,
                 sample_mm: float = DEFAULT_SAMPLE_MM) -> dict:
    """Compute one structure's DVH values against ``grid``.

    Args:
        contours: ``(N, 3)`` arrays in mm, normally from ``read_roi_contours``.
        grid: accepted dose grid (task-05).
        objectives: metric strings of the slot (every one must parse; ``MetricParseError`` otherwise).
        ref: label for log lines (``run_log.slot_ref``); never pass an ROI name.
        sample_mm: in-plane sample spacing in mm (keyword only, default 0.5; positive and finite).

    Returns:
        ``{"skip_reason": str}`` or the ``SlotResult`` fields ``min_dose, max_dose, mean_dose,
        stdev_dose, median_dose, in_grid_fraction, total_volume_cc, volume_cc, curve, metrics`` (plain
        Python floats/str; ``metrics`` maps objective -> float | None).
    """
    if not (math.isfinite(sample_mm) and sample_mm > 0):
        raise ValueError("sample_mm must be positive and finite")
    contours = [np.asarray(c, dtype=float) for c in contours if len(c) >= 3]
    if not contours:
        return {"skip_reason": NO_CONTOURS}

    planes: dict[int, list[np.ndarray]] = defaultdict(list)
    for c in contours:
        planes[round(float(c[:, 2].mean()) * 10 ** _PLANE_DECIMALS)].append(c)
    keys = sorted(planes)
    zs = np.array([np.mean([c[:, 2].mean() for c in planes[k]]) for k in keys])
    frame_spacing = float(np.median(np.diff(grid.z))) if len(grid.z) > 1 else None
    thickness = _slab_thickness(zs, frame_spacing)
    if thickness is None:
        return {"skip_reason": NO_SLAB_THICKNESS}

    allxy = np.concatenate([c[:, :2] for c in contours])
    x0, y0 = allxy.min(axis=0)
    nx = max(1, math.ceil((allxy[:, 0].max() - x0) / sample_mm - 1e-9))
    ny = max(1, math.ceil((allxy[:, 1].max() - y0) / sample_mm - 1e-9))

    acc = DoseAccumulator()
    total_cc = in_cc = 0.0
    excluded = 0
    for key, z, t in zip(keys, zs, thickness, strict=True):
        rows, cols = np.nonzero(_fill_mask([c[:, :2] for c in planes[key]], x0, y0, nx, ny, sample_mm))
        if rows.size == 0:
            continue
        w = sample_mm * sample_mm * float(t) / 1000.0  # cc per sample
        pts = np.column_stack([x0 + (cols + 0.5) * sample_mm, y0 + (rows + 0.5) * sample_mm, np.full(rows.size, z)])
        inside = grid.contains(pts)
        n_in = int(inside.sum())
        excluded += rows.size - n_in
        total_cc += rows.size * w
        in_cc += n_in * w
        if n_in:
            acc.add(grid.sample(pts[inside]), np.full(n_in, w))
    if total_cc == 0:  # contours enclose no lattice sample (slivers, tiny structures)
        return {"skip_reason": NO_SAMPLES}
    if acc.empty:
        return {"skip_reason": OUT_OF_GRID}

    fraction = 1.0 if excluded == 0 else in_cc / total_cc  # integer count decides "below 100%", not float noise
    if excluded:
        log.warning("%s: dose grid covers %.1f%% of the structure volume; DVH is for the in-grid part",
                    ref or "structure", 100.0 * fraction)
    metrics = {k: (None if v is None else float(v)) for k, v in evaluate_metrics(objectives, acc).items()}
    if (missing := sum(v is None for v in metrics.values())):
        log.warning("%s: %d DVH metric(s) have no value (volume too small for a Dxcc)", ref or "structure", missing)
    return {
        "min_dose": float(acc.minimum), "max_dose": float(acc.maximum), "mean_dose": float(acc.mean),
        "stdev_dose": float(acc.stdev), "median_dose": float(acc.median),
        "in_grid_fraction": float(fraction), "total_volume_cc": float(total_cc),
        "volume_cc": float(acc.total_volume_cc), "curve": cumulative_dvh_string(acc), "metrics": metrics,
    }


if __name__ == "__main__":
    pass
