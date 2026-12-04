"""RTDOSE grid reader: validates one RTDOSE and exposes dose on ascending patient-space axes.

``read_dose_grid(source, *, policy=DEFAULT_DOSE_POLICY)`` never raises. It returns ``DoseGridResult(grid, reason)``; exactly one is
set. Reasons are fixed strings (no DICOM values, no paths), safe to log and to store as skip reasons.
Geometry follows DICOM PS3.3 C.8.8.3.2 (see the vault note on GridFrameOffsetVector).
"""
from __future__ import annotations

import math
from dataclasses import dataclass
from pathlib import Path
from typing import NamedTuple

import numpy as np
import pydicom

from dvh_core.constants import GRID_EPS_MM, MAX_DOSE_CGY

# Fixed rejection reasons (never interpolate values into these).
UNREADABLE = "RTDOSE could not be read"
SUMMATION = "RTDOSE DoseSummationType is not PLAN"
DOSE_TYPE = "RTDOSE DoseType is not PHYSICAL or EFFECTIVE"
UNITS = "RTDOSE DoseUnits is not GY (relative or unknown units)"
SCALING = "RTDOSE DoseGridScaling is missing or invalid"
ORIENTATION = "RTDOSE ImageOrientationPatient is not axis-aligned [+-1,0,0,0,+-1,0]"
GEOMETRY = "RTDOSE grid geometry is missing or invalid"
OFFSETS = "RTDOSE GridFrameOffsetVector is missing, invalid, or does not match the frame count"
ABSOLUTE_OFFSETS = "RTDOSE absolute GridFrameOffsetVector requires orientation [1,0,0,0,1,0] and first element equal to ImagePositionPatient z"
PIXEL_FORMAT = "RTDOSE pixel format is unsupported"
PIXEL_LENGTH = "RTDOSE pixel buffer length does not match the grid size"
DOSE_RANGE = "RTDOSE contains negative dose or dose above the supported maximum"

_DTYPES = {(8, 0): "u1", (16, 0): "u2", (32, 0): "u4", (8, 1): "i1", (16, 1): "i2", (32, 1): "i4"}
_TOL = 1e-3  # direction-cosine tolerance
_EPS = GRID_EPS_MM  # mm tolerance for grid edges and offset comparison


def _upper_tuple(values) -> tuple[str, ...]:
    if isinstance(values, str):
        raise TypeError("DosePolicy values must be a tuple of strings, not a single string")
    return tuple(str(v).strip().upper() for v in values)


@dataclass(frozen=True)
class DosePolicy:
    """Which RTDOSE grids ``read_dose_grid`` accepts.

    Parameters
    ----------
    summation_types : tuple of str
        Accepted DoseSummationType values (compared case-insensitively). Default ``("PLAN",)``.
    dose_types : tuple of str
        Accepted DoseType values. Default ``("PHYSICAL", "EFFECTIVE")``.
    units : tuple of str
        Accepted DoseUnits values. Default and only allowed value ``("GY",)``: the reader always converts Gy to
        cGy, so any other unit would scale the dose wrongly.
    max_dose_cgy : float
        Grids with any voxel above this dose are rejected with ``DOSE_RANGE``. Finite, above 0 and at most
        ``MAX_DOSE_CGY`` (the accumulator bound). Default ``MAX_DOSE_CGY``.

    Raises
    ------
    TypeError
        When a value list is a bare string.
    ValueError
        When ``units`` holds anything but GY, or ``max_dose_cgy`` is out of range.

    Notes
    -----
    The rejection reasons stay the fixed strings of this module whatever the policy holds.
    """

    summation_types: tuple[str, ...] = ("PLAN",)
    dose_types: tuple[str, ...] = ("PHYSICAL", "EFFECTIVE")
    units: tuple[str, ...] = ("GY",)
    max_dose_cgy: float = MAX_DOSE_CGY

    def __post_init__(self) -> None:
        for name in ("summation_types", "dose_types", "units"):
            object.__setattr__(self, name, _upper_tuple(getattr(self, name)))
        if not self.units or set(self.units) != {"GY"}:
            raise ValueError("DosePolicy units must be ('GY',): the reader converts Gy to cGy")
        cap = float(self.max_dose_cgy)
        if not (math.isfinite(cap) and 0 < cap <= MAX_DOSE_CGY):
            raise ValueError("DosePolicy max_dose_cgy must be finite, above 0 and at most MAX_DOSE_CGY")
        object.__setattr__(self, "max_dose_cgy", cap)


DEFAULT_DOSE_POLICY = DosePolicy()


class _Reject(Exception):
    """Internal: carries one fixed reason string."""


def _z_tol(z_tol_mm: float) -> float:
    """Validate a z-end tolerance (mm): finite and non-negative; never tighter than ``GRID_EPS_MM``."""
    if not (math.isfinite(z_tol_mm) and z_tol_mm >= 0):
        raise ValueError("z_tol_mm must be finite and non-negative")
    return max(float(z_tol_mm), _EPS)


@dataclass
class DoseGrid:
    """Dose in cGy on ascending patient-space axes (mm).

    ``dose_cgy`` is [nz, ny, nx] (float64) matching ``z``, ``y``, ``x``; the axes are strictly
    ascending. ``pixel_spacing`` is (row spacing, column spacing) as plain Python floats.
    """

    dose_cgy: np.ndarray
    x: np.ndarray
    y: np.ndarray
    z: np.ndarray
    pixel_spacing: tuple[float, float]

    def _locate(self, axis: np.ndarray, p: np.ndarray, tol: float = _EPS):
        """Return (lower index, fraction, in-range mask) of coordinates ``p`` on ``axis``.

        ``tol`` is how far beyond the first/last element a coordinate still counts as inside; such a coordinate is
        clamped to that end element (the fraction is clipped to [0, 1]), never extrapolated.
        """
        ok = (p >= axis[0] - tol) & (p <= axis[-1] + tol)
        if len(axis) == 1:
            return np.zeros(p.shape, dtype=int), np.zeros(p.shape), ok
        i = np.clip(np.searchsorted(axis, p, side="right") - 1, 0, len(axis) - 2)
        t = np.clip((p - axis[i]) / (axis[i + 1] - axis[i]), 0.0, 1.0)
        return i, t, ok

    def contains(self, points, *, z_tol_mm: float = _EPS) -> np.ndarray:
        """Boolean mask: points (N, 3) of patient (x, y, z) mm within the span of voxel centers, inclusive.

        ``z_tol_mm`` (keyword only) is how far a point's z may lie beyond the first or last frame (the only frame of a
        single-frame grid) and still count as inside, taking that frame's dose. Default and minimum ``GRID_EPS_MM``.
        """
        pts = np.asarray(points, dtype=float).reshape(-1, 3)
        return (self._locate(self.x, pts[:, 0])[2] & self._locate(self.y, pts[:, 1])[2]
                & self._locate(self.z, pts[:, 2], _z_tol(z_tol_mm))[2])

    def sample(self, points, *, z_tol_mm: float = _EPS) -> np.ndarray:
        """Trilinear dose (cGy) at points (N, 3) of patient (x, y, z) mm; NaN outside the grid (no extrapolation).

        ``z_tol_mm`` is as in ``contains``: a point within it beyond an end frame takes that frame's dose.
        """
        pts = np.asarray(points, dtype=float).reshape(-1, 3)
        ix, tx, okx = self._locate(self.x, pts[:, 0])
        iy, ty, oky = self._locate(self.y, pts[:, 1])
        iz, tz, okz = self._locate(self.z, pts[:, 2], _z_tol(z_tol_mm))
        d = self.dose_cgy
        jx, jy, jz = np.minimum(ix + 1, len(self.x) - 1), np.minimum(iy + 1, len(self.y) - 1), np.minimum(iz + 1, len(self.z) - 1)
        out = np.zeros(len(pts))
        for kz, wz in ((iz, 1 - tz), (jz, tz)):
            for ky, wy in ((iy, 1 - ty), (jy, ty)):
                for kx, wx in ((ix, 1 - tx), (jx, tx)):
                    out += wz * wy * wx * d[kz, ky, kx]
        out[~(okx & oky & okz)] = np.nan
        return out


class DoseGridResult(NamedTuple):
    """``grid`` is set when usable, otherwise ``reason`` is a fixed string."""

    grid: DoseGrid | None
    reason: str | None


def _floats(ds, name: str) -> np.ndarray | None:
    """Numeric tag as a 1-D float array (list, pydicom multi-value or scalar alike); None if absent."""
    value = ds.get(name)
    if value is None:
        return None
    return np.atleast_1d(np.asarray(value, dtype=float)).ravel()


def _axis_cosine(v: np.ndarray, axis: int) -> int:
    """+1 / -1 when ``v`` is a unit vector along ``axis``, else raises _Reject."""
    other = np.delete(v, axis)
    if np.any(np.abs(other) > _TOL) or abs(abs(v[axis]) - 1) > _TOL:
        raise _Reject(ORIENTATION)
    return 1 if v[axis] > 0 else -1


def _parse(ds, policy: DosePolicy) -> DoseGrid:
    if str(ds.get("DoseSummationType", "")).strip().upper() not in policy.summation_types:
        raise _Reject(SUMMATION)
    if str(ds.get("DoseType", "")).strip().upper() not in policy.dose_types:
        raise _Reject(DOSE_TYPE)
    if str(ds.get("DoseUnits", "")).strip().upper() not in policy.units:
        raise _Reject(UNITS)
    scaling = _floats(ds, "DoseGridScaling")
    if scaling is None or scaling.size != 1 or not np.isfinite(scaling[0]) or scaling[0] <= 0:
        raise _Reject(SCALING)

    iop, ipp, ps = _floats(ds, "ImageOrientationPatient"), _floats(ds, "ImagePositionPatient"), _floats(ds, "PixelSpacing")
    if iop is None or iop.size != 6 or not np.all(np.isfinite(iop)):
        raise _Reject(ORIENTATION)
    cx, cy = _axis_cosine(iop[:3], 0), _axis_cosine(iop[3:], 1)
    if (ipp is None or ipp.size != 3 or ps is None or ps.size != 2
            or not (np.all(np.isfinite(ipp)) and np.all(np.isfinite(ps)) and np.all(ps > 0))):
        raise _Reject(GEOMETRY)
    rows, cols, frames = (int(ds.get("Rows", 0) or 0), int(ds.get("Columns", 0) or 0), int(ds.get("NumberOfFrames", 1) or 1))
    if rows < 1 or cols < 1 or frames < 1:
        raise _Reject(GEOMETRY)

    offsets = _floats(ds, "GridFrameOffsetVector")
    if offsets is None and frames == 1:
        offsets = np.zeros(1)
    if offsets is None or offsets.size != frames or not np.all(np.isfinite(offsets)):
        raise _Reject(OFFSETS)
    if abs(offsets[0]) <= _EPS:  # relative: distance along row x column normal (0,0,cx*cy) from the first frame
        z = ipp[2] + offsets * (cx * cy)
    elif (cx, cy) == (1, 1) and abs(offsets[0] - ipp[2]) <= _EPS:  # absolute: patient z
        z = offsets
    else:
        raise _Reject(ABSOLUTE_OFFSETS)

    # pixels
    spp = int(ds.get("SamplesPerPixel", 1) or 1)
    ts = getattr(getattr(ds, "file_meta", None), "TransferSyntaxUID", None)
    dtype = _DTYPES.get((int(ds.get("BitsAllocated", 0) or 0), int(ds.get("PixelRepresentation", 0) or 0)))
    if spp != 1 or dtype is None or (ts is not None and ts.is_compressed):
        raise _Reject(PIXEL_FORMAT)
    raw = ds.get("PixelData")
    if not isinstance(raw, (bytes, bytearray)):
        raise _Reject(PIXEL_LENGTH)
    n = rows * cols * frames
    expected = n * np.dtype(dtype).itemsize
    # one pad byte is legal for odd expected lengths; anything shorter or longer is a bad file
    if not expected <= len(raw) <= expected + 1:
        raise _Reject(PIXEL_LENGTH)
    little = ts.is_little_endian if ts is not None else True
    pix = np.frombuffer(bytes(raw[:expected]), dtype=("<" if little else ">") + dtype).reshape(frames, rows, cols)
    dose = pix.astype(np.float64) * (float(scaling[0]) * 100.0)  # Gy -> cGy
    if not np.isfinite(dose).all() or dose.min() < 0 or dose.max() > policy.max_dose_cgy:
        raise _Reject(DOSE_RANGE)  # skip only the DVH here, rather than failing later in the accumulator

    x = ipp[0] + cx * ps[1] * np.arange(cols)
    y = ipp[1] + cy * ps[0] * np.arange(rows)
    if cx < 0:
        x, dose = x[::-1], dose[:, :, ::-1]
    if cy < 0:
        y, dose = y[::-1], dose[:, ::-1, :]
    order = np.argsort(z, kind="stable")
    z, dose = z[order], dose[order]
    if np.any(np.diff(z) <= _EPS):
        raise _Reject(OFFSETS)
    return DoseGrid(np.ascontiguousarray(dose), x, y, z, (float(ps[0]), float(ps[1])))


def read_dose_grid(source, *, policy: DosePolicy = DEFAULT_DOSE_POLICY) -> DoseGridResult:
    """Read and validate an RTDOSE from a path or an already-read pydicom Dataset. Never raises.

    Parameters
    ----------
    source : str, os.PathLike or pydicom.Dataset
        RTDOSE file or dataset.
    policy : DosePolicy, optional
        Accepted summation types, dose types, units and maximum dose (keyword only).

    Returns
    -------
    DoseGridResult
        ``grid`` when the RTDOSE is usable, otherwise ``reason`` (a fixed string of this module).
    """
    try:
        ds = source if isinstance(source, pydicom.Dataset) else pydicom.dcmread(Path(source))
        return DoseGridResult(_parse(ds, policy), None)
    except _Reject as r:
        return DoseGridResult(None, str(r))
    except Exception:  # any parse failure is a skip reason; the message may quote values
        return DoseGridResult(None, UNREADABLE)


if __name__ == "__main__":
    pass
