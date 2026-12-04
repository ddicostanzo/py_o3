"""Eclipse cumulative DVH text export: parser and accumulator.

``parse_eclipse_export(text)`` -> one ``EclipseStructure`` per ``Structure:`` block (dose in cGy against percent
of the whole structure volume, plus the ``Volume [cm3]`` line). Table columns are located by their header names.
``accumulator_from_curve(structure)`` feeds a ``DoseAccumulator`` from that piecewise-linear curve, so DVH metrics
can be evaluated with exactly the same definitions as a computed DVH.

Everything before the first ``Structure:`` line (the export's patient header) is ignored. Error messages are fixed
text: the structure name of a failing block is on ``ExportError.structure``, never in ``str(error)``.
"""
from __future__ import annotations

import math
import re
from dataclasses import dataclass

import numpy as np

from dvh_core.accumulator import DoseAccumulator

_SUB_SAMPLE_CGY = 0.1  # the accumulator's bin width: each curve interval is spread in samples no wider than this
_RISE_TOL_PCT = 0.001  # Eclipse prints a few decimals; a cumulative curve may rise by rounding noise this much
_RATIO = "Ratio of Total Structure Volume [%]"
_COLUMN = re.compile(r"Relative dose \[%\]|Dose \[(cGy|Gy)\]|" + re.escape(_RATIO))
_TABLE_START = ("Dose [", "Relative dose [", "Ratio of Total Structure Volume [")
_VOLUME = re.compile(r"Volume \[cm[^\]]*\]\s*:\s*(\S+)")


class ExportError(ValueError):
    """The Eclipse export is not the supported cumulative DVH layout.

    Parameters
    ----------
    message : str
        Fixed text (never quotes the input).
    structure : str or None
        Name of the structure block that failed, or None when the error is not about one block. Kept out of
        ``str(error)`` because structure names can identify a patient.
    """

    def __init__(self, message: str, structure: str | None = None):
        super().__init__(message)
        self.message = message
        self.structure = structure


@dataclass
class EclipseStructure:
    """One ``Structure:`` block of an Eclipse cumulative DVH export.

    Parameters
    ----------
    name : str
        Structure name.
    volume_cc : float
        Whole structure volume, from the ``Volume [cm3]`` line.
    dose_cgy : numpy.ndarray
        Strictly increasing doses (cGy).
    volume_pct : numpy.ndarray
        Percent of the whole structure with dose >= ``dose_cgy`` (made non-increasing).
    """

    name: str
    volume_cc: float
    dose_cgy: np.ndarray
    volume_pct: np.ndarray


def _columns(header: str) -> tuple[int, int, int, float] | None:
    """Locate the table columns by name: ``(column count, dose column, ratio column, cGy per dose unit)``.

    The header must consist of whitespace-separated known column names, each at most once: a ``Dose [cGy|Gy]`` and
    a ``Ratio of Total Structure Volume [%]`` column, optionally a ``Relative dose [%]`` column, in any order.
    Returns None for any other header.
    """
    names: list[str] = []
    scale = 1.0
    pos = 0
    for m in _COLUMN.finditer(header):
        gap = header[pos:m.start()]
        if gap.strip() or (names and not gap):
            return None
        names.append("dose" if m.group(1) else m.group(0))
        if m.group(1) == "Gy":
            scale = 100.0
        pos = m.end()
    if header[pos:].strip() or len(set(names)) != len(names) or "dose" not in names or _RATIO not in names:
        return None
    return len(names), names.index("dose"), names.index(_RATIO), scale


def _parse_block(lines: list[str]) -> EclipseStructure:
    name = lines[0].split(":", 1)[1].strip()
    if not name:
        raise ExportError("a 'Structure:' line has no name")
    head = next((i for i, ln in enumerate(lines) if ln.strip().startswith(_TABLE_START)), None)
    if head is None:
        raise ExportError("no DVH table (cumulative export with a 'Dose [cGy]' header expected)", name)
    columns = _columns(lines[head].strip())
    if columns is None:
        raise ExportError(
            "unsupported column header; a 'Dose [cGy|Gy]' and a 'Ratio of Total Structure Volume [%]' column "
            "(optionally 'Relative dose [%]', in any order) are supported, absolute volumes are not", name)
    volume = None
    for ln in lines[1:head]:
        v = _VOLUME.match(ln.strip())
        if v:
            try:
                volume = float(v.group(1))
            except ValueError:
                volume = None
            break
    if volume is None or not math.isfinite(volume) or volume <= 0:
        raise ExportError("missing or invalid 'Volume [cm3]' line", name)
    ncols, dose_col, ratio_col, cgy_per_unit = columns
    rows = []
    for ln in lines[head + 1:]:
        if not ln.strip():
            if rows:
                break
            continue
        parts = ln.split()
        try:
            values = [float(p) for p in parts]
        except ValueError:
            raise ExportError("a table row is not numeric", name) from None
        if len(values) != ncols:
            raise ExportError("a table row has the wrong number of columns", name)
        rows.append(values)
    if len(rows) < 2:
        raise ExportError("the DVH table needs at least two rows", name)
    table = np.array(rows, dtype=float)
    dose = table[:, dose_col] * cgy_per_unit
    vol = table[:, ratio_col]
    if not (np.isfinite(dose).all() and np.isfinite(vol).all()):
        raise ExportError("non-finite value in the DVH table", name)
    if dose[0] < 0 or np.any(np.diff(dose) <= 0):
        raise ExportError("dose must be non-negative and strictly increasing", name)
    if vol.min() < 0 or vol.max() > 100 + _RISE_TOL_PCT or vol[0] <= 0:
        raise ExportError("volume ratio must lie within 0..100 and start above 0", name)
    if np.any(np.diff(vol) > _RISE_TOL_PCT):
        raise ExportError("not a cumulative DVH (volume rises with dose)", name)
    return EclipseStructure(name, volume, dose, np.minimum.accumulate(vol))


def parse_eclipse_export(text: str) -> list[EclipseStructure]:
    """Parse an Eclipse cumulative DVH export.

    Parameters
    ----------
    text : str
        Whole export file content; everything before the first ``Structure:`` line is ignored.

    Returns
    -------
    list of EclipseStructure
        One per ``Structure:`` block, in file order.

    Raises
    ------
    ExportError
        When there is no ``Structure:`` block or a block is not a supported cumulative DVH table.
    """
    lines = text.splitlines()
    starts = [i for i, ln in enumerate(lines) if ln.strip().startswith("Structure:")]
    if not starts:
        raise ExportError("no 'Structure:' block found; not an Eclipse cumulative DVH export")
    ends = [*starts[1:], len(lines)]
    return [_parse_block(lines[s:e]) for s, e in zip(starts, ends, strict=True)]


def accumulator_from_curve(structure: EclipseStructure) -> DoseAccumulator:
    """Feed a ``DoseAccumulator`` from the piecewise-linear cumulative curve.

    The volume that leaves the curve between two rows is spread evenly over that dose interval in samples <= 0.1
    cGy wide, so D/V/mean/median are evaluated with exactly the accumulator's definitions (a nonzero last row is a
    tail at its dose). The accumulated total is the covered volume, ``Volume x first ratio``.

    Parameters
    ----------
    structure : EclipseStructure
        A parsed block.

    Returns
    -------
    DoseAccumulator

    Raises
    ------
    ExportError
        When a dose or volume is outside the accumulator's range.
    """
    s = structure
    d0, d1 = s.dose_cgy[:-1], s.dose_cgy[1:]
    drop = (s.volume_pct[:-1] - s.volume_pct[1:]) / 100.0 * s.volume_cc
    keep = drop > 0
    d0, d1, drop = d0[keep], d1[keep], drop[keep]
    n = np.maximum(np.ceil((d1 - d0) / _SUB_SAMPLE_CGY - 1e-9), 1).astype(np.int64)
    idx = np.repeat(np.arange(len(n)), n)
    k = np.arange(n.sum()) - np.repeat(np.cumsum(n) - n, n)
    dose = d0[idx] + (k + 0.5) * ((d1 - d0) / n)[idx]
    weight = (drop / n)[idx]
    tail = s.volume_pct[-1] / 100.0 * s.volume_cc
    acc = DoseAccumulator()
    try:
        acc.add(np.append(dose, s.dose_cgy[-1]), np.append(weight, tail))
    except ValueError:
        raise ExportError("dose or volume outside the supported range", s.name) from None
    return acc


if __name__ == "__main__":
    pass
