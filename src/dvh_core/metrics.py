"""DVH metric grammar: parse objective strings such as ``D95%[cGy]`` and evaluate them on a ``DoseAccumulator``.

Typical use::

    evaluate_metrics(["D95%[cGy]", "D5cc[cGy]", "V2000cGy[%]"], acc)   # {"D95%[cGy]": 4930.2, "D5cc[cGy]": None, ...}

Every number returned is a plain Python ``float``. Nothing here logs.
"""
from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass

from dvh_core.accumulator import DoseAccumulator


class MetricParseError(ValueError):
    """An objective string is outside the supported grammar (the message is template content, not PHI)."""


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
