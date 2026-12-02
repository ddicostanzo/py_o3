"""Streaming dose histogram and DVH metric parser/evaluator.

Task-06 feeds weighted dose samples (dose in cGy, weight = sample volume in cc) chunk by chunk into a
``DoseAccumulator``. Samples are never stored: each chunk goes into a 0.1 cGy histogram plus running min, max,
sum(w), sum(w*d) and sum(w*d^2), so memory depends on the dose range, not on the sample count. The accumulator
then answers every DVH metric and renders the O3 curve string.

Typical use::

    acc = DoseAccumulator()
    for dose_cgy, weight_cc in chunks:
        acc.add(dose_cgy, weight_cc)
    acc.minimum, acc.maximum, acc.mean, acc.stdev, acc.median, acc.total_volume_cc
    acc.curve_string()
    evaluate_metrics(template_group.objectives, acc)     # {"D95%[cGy]": 4930.2, "D5cc[cGy]": None, ...}

Every number returned is a plain Python ``float`` (pyodbc rejects numpy scalars). Nothing here logs.
"""
from __future__ import annotations

import math
import re
from collections.abc import Iterable
from dataclasses import dataclass

import numpy as np

BIN_WIDTH_CGY = 0.1
_BINS_PER_CGY = 10  # 1 / BIN_WIDTH_CGY, kept integral so bin edges are exact
_BIN_EPS = 1e-6  # in bin units: keeps doses that sit on a bin edge (3.0, 0.3, ...) out of the bin below
MAX_DOSE_CGY = 100_000.0  # 1000 Gy; bounds the histogram so one corrupt voxel cannot allocate gigabytes
_VOLUME_RTOL = 1e-9  # Dxcc with x within this of the total volume is the whole structure


class MetricParseError(ValueError):
    """An objective string is outside the supported grammar (the message is template content, not PHI)."""


class DoseAccumulator:
    """Weighted dose samples folded into a 0.1 cGy histogram and running sums.

    Min, max, mean and SD are exact for the fed samples. Mean and SD use sums shifted by the first sample
    (``c``): ``mean = c + sum(w(d-c))/sum(w)`` equals the textbook formula but avoids the cancellation in
    ``sum(w d^2)/sum(w) - mean^2`` and gives a uniform dose a variance of exactly 0. The raw ``sum_w``,
    ``sum_wd`` and ``sum_wd2`` are kept too. D<x> and V<d> come from the histogram (error <= 0.1 cGy).
    """

    def __init__(self) -> None:
        self._hist = np.zeros(1024)  # volume (cc) per 0.1 cGy bin; capacity only grows with the max dose
        self._top = -1  # highest bin that has been fed
        self._suffix: np.ndarray | None = None  # cached volume at or above each bin
        self._min = math.inf
        self._max = -math.inf
        self._shift = 0.0
        self.sum_w = 0.0
        self.sum_wd = 0.0
        self.sum_wd2 = 0.0
        self._s1 = 0.0  # sum w (d - shift)
        self._s2 = 0.0  # sum w (d - shift)^2

    # ---- feeding -----------------------------------------------------------------------------------------

    def add(self, dose_cgy, weight_cc) -> None:
        """Fold one chunk of samples in. Zero-weight samples are ignored.

        Args:
            dose_cgy: dose of each sample in cGy (finite, 0 to MAX_DOSE_CGY).
            weight_cc: volume of each sample in cc (finite, >= 0), same length.

        Raises:
            ValueError: on a shape mismatch or an invalid value; the accumulator is left unchanged.
        """
        d = np.asarray(dose_cgy, dtype=np.float64).ravel()
        w = np.asarray(weight_cc, dtype=np.float64).ravel()
        if d.shape != w.shape:
            raise ValueError("dose and weight chunks differ in length")
        if d.size == 0:
            return
        if not (np.isfinite(d).all() and np.isfinite(w).all()):
            raise ValueError("dose and weight must be finite")
        if d.min() < 0 or d.max() > MAX_DOSE_CGY:
            raise ValueError("dose outside 0..MAX_DOSE_CGY")
        if w.min() < 0:
            raise ValueError("weight must be >= 0")
        keep = w > 0
        if not keep.any():
            return
        d, w = d[keep], w[keep]

        idx = np.floor(d * _BINS_PER_CGY + _BIN_EPS).astype(np.int64)
        counts = np.bincount(idx, weights=w)
        if len(counts) > len(self._hist):
            grown = np.zeros(max(len(counts), 2 * len(self._hist)))
            grown[: len(self._hist)] = self._hist
            self._hist = grown
        self._hist[: len(counts)] += counts
        self._top = max(self._top, len(counts) - 1)
        self._suffix = None

        if self.sum_w == 0.0:
            self._shift = float(d[0])
        x = d - self._shift
        self._min = min(self._min, float(d.min()))
        self._max = max(self._max, float(d.max()))
        self.sum_w += float(w.sum())
        self.sum_wd += float(np.dot(w, d))
        self.sum_wd2 += float(np.dot(w, d * d))
        self._s1 += float(np.dot(w, x))
        self._s2 += float(np.dot(w, x * x))

    # ---- exact statistics --------------------------------------------------------------------------------

    @property
    def empty(self) -> bool:
        return self.sum_w == 0.0

    def _require(self) -> None:
        if self.empty:
            raise ValueError("no samples accumulated")

    @property
    def histogram_bytes(self) -> int:
        """Size of the histogram buffer; independent of the number of samples."""
        return int(self._hist.nbytes)

    @property
    def total_volume_cc(self) -> float:
        self._require()
        return float(self.sum_w)

    @property
    def minimum(self) -> float:
        self._require()
        return float(self._min)

    @property
    def maximum(self) -> float:
        self._require()
        return float(self._max)

    @property
    def mean(self) -> float:
        self._require()
        return float(self._shift + self._s1 / self.sum_w)

    @property
    def stdev(self) -> float:
        """Population SD; the variance is clamped to >= 0 so rounding never gives NaN."""
        self._require()
        m = self._s1 / self.sum_w
        return float(math.sqrt(max(self._s2 / self.sum_w - m * m, 0.0)))

    @property
    def median(self) -> float:
        return self.dose_at_volume_pct(50.0)

    # ---- histogram metrics -------------------------------------------------------------------------------

    def _volume_at_or_above_bin(self) -> np.ndarray:
        if self._suffix is None:
            hist = self._hist[: self._top + 1]
            self._suffix = np.cumsum(hist[::-1])[::-1]
        return self._suffix

    def volume_at_dose_cc(self, dose_cgy: float) -> float:
        """Volume (cc) receiving a dose >= ``dose_cgy``; linear inside the 0.1 cGy bin that holds it."""
        self._require()
        if dose_cgy <= self._min:
            return float(self.sum_w)
        if dose_cgy > self._max:
            return 0.0
        suffix = self._volume_at_or_above_bin()
        x = dose_cgy * _BINS_PER_CGY
        i = int(math.floor(x + _BIN_EPS))
        frac = min(max(x - i, 0.0), 1.0)
        above = float(suffix[i + 1]) if i + 1 < len(suffix) else 0.0
        in_bin = float(suffix[i]) - above
        return float(min(above + in_bin * (1.0 - frac), self.sum_w))

    def volume_at_dose_pct(self, dose_cgy: float) -> float:
        """Percent of the accumulated volume receiving a dose >= ``dose_cgy``."""
        return float(self.volume_at_dose_cc(dose_cgy) / self.sum_w * 100.0)

    def dose_at_volume_cc(self, volume_cc: float) -> float | None:
        """Dose (cGy) at which the cumulative volume from the top reaches ``volume_cc``.

        Linear inside the 0.1 cGy bin, clamped to [min, max]. The whole volume gives the exact minimum, 0 cc the
        maximum, and a volume above the accumulated total gives None.
        """
        self._require()
        if volume_cc < 0:
            raise ValueError("volume must be >= 0")
        total = self.sum_w
        if volume_cc > total * (1 + _VOLUME_RTOL):
            return None
        if volume_cc >= total * (1 - _VOLUME_RTOL):
            return float(self._min)
        if volume_cc == 0:
            return float(self._max)
        suffix = self._volume_at_or_above_bin()
        # suffix is non-increasing; the dose bin is the highest one whose cumulative volume reaches the target
        i = len(suffix) - 1 - int(np.searchsorted(suffix[::-1], volume_cc, side="left"))
        above = float(suffix[i + 1]) if i + 1 < len(suffix) else 0.0
        in_bin = float(suffix[i]) - above
        dose = (i + 1.0 - (volume_cc - above) / in_bin) / _BINS_PER_CGY
        return float(min(max(dose, self._min), self._max))

    def dose_at_volume_pct(self, percent: float) -> float:
        """Dose (cGy) at which the cumulative volume reaches ``percent`` of the accumulated volume (0..100)."""
        if not 0 <= percent <= 100:
            raise ValueError("percent must be within 0..100")
        self._require()
        dose = self.dose_at_volume_cc(percent / 100.0 * self.sum_w)
        assert dose is not None  # percent <= 100 never exceeds the total
        return dose

    # ---- curve -------------------------------------------------------------------------------------------

    def curve_string(self) -> str:
        """O3 cumulative DVH: ``dose,volume%`` pairs joined by ``;`` at 1 cGy steps from 0.

        Volume is the percent of the accumulated volume with dose >= that dose, to 4 decimals. The list starts at
        100 and ends at the first pair that prints as 0.0000.
        """
        self._require()
        pairs = []
        dose = 0
        while True:
            volume = f"{self.volume_at_dose_pct(float(dose)):.4f}"
            pairs.append(f"{dose},{volume}")
            if float(volume) == 0.0:
                return ";".join(pairs)
            dose += 1


# ---- metric grammar ------------------------------------------------------------------------------------

_NUMBER = r"([0-9]+(?:\.[0-9]+)?)"
_D_PCT = re.compile(rf"D{_NUMBER}%\[cGy\]")
_D_CC = re.compile(rf"D{_NUMBER}cc\[cGy\]")
_V = re.compile(rf"V{_NUMBER}cGy\[(%|cc)\]")


@dataclass(frozen=True)
class Metric:
    """A parsed objective. ``kind``: dose_at_pct, dose_at_cc, mean, median, volume_pct or volume_cc."""

    text: str
    kind: str
    value: float | None = None

    def evaluate(self, acc: DoseAccumulator) -> float | None:
        """The metric value in the bracket's unit, or None when it has no value (Dxcc above the volume)."""
        if self.kind == "mean":
            return acc.mean
        if self.kind == "median":
            return acc.median
        assert self.value is not None
        if self.kind == "dose_at_pct":
            return acc.dose_at_volume_pct(self.value)
        if self.kind == "dose_at_cc":
            return acc.dose_at_volume_cc(self.value)
        if self.kind == "volume_pct":
            return acc.volume_at_dose_pct(self.value)
        return acc.volume_at_dose_cc(self.value)


def parse_metric(text: str) -> Metric:
    """Parse one objective string; anything outside the grammar raises ``MetricParseError``.

    Grammar (exact, case-sensitive, no whitespace): ``D<x>%[cGy]`` (x within 0..100), ``D<x>cc[cGy]``,
    ``DMean[cGy]``, ``DMedian[cGy]``, ``V<d>cGy[%]``, ``V<d>cGy[cc]``.
    """
    if not isinstance(text, str):
        raise MetricParseError("objective is not a string")
    if text == "DMean[cGy]":
        return Metric(text, "mean")
    if text == "DMedian[cGy]":
        return Metric(text, "median")
    if m := _D_PCT.fullmatch(text):
        value = float(m.group(1))
        if value > 100:
            raise MetricParseError(f"volume percent above 100 in objective {text!r}")
        return Metric(text, "dose_at_pct", value)
    if m := _D_CC.fullmatch(text):
        return Metric(text, "dose_at_cc", float(m.group(1)))
    if m := _V.fullmatch(text):
        return Metric(text, "volume_pct" if m.group(2) == "%" else "volume_cc", float(m.group(1)))
    raise MetricParseError(f"unsupported objective {text!r}")


def evaluate_metrics(objectives: Iterable[str], acc: DoseAccumulator) -> dict[str, float | None]:
    """Objective string -> value (None = no value) for every objective; unparseable ones raise."""
    return {text: parse_metric(text).evaluate(acc) for text in objectives}


if __name__ == "__main__":
    pass
