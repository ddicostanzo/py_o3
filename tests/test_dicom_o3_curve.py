"""Tests for the O3 CumulativeDVH curve string (src/dicom_ingest/o3_curve.py), moved from test_dicom_metrics.py (#55)."""
import re

import numpy as np
import pytest

from dicom_ingest.metrics import DoseAccumulator
from dicom_ingest.o3_curve import cumulative_dvh_string


def _acc(doses, weights, chunks=1):
    acc = DoseAccumulator()
    for d, w in zip(np.array_split(np.asarray(doses, float), chunks), np.array_split(np.asarray(weights, float), chunks), strict=False):
        acc.add(d, w)
    return acc


def _uniform_ramp(n=100_000, top=5000.0, cc_total=100.0):
    """Midpoint samples of a dose uniform on (0, top) with total volume cc_total."""
    doses = (np.arange(n) + 0.5) / n * top
    return doses, np.full(n, cc_total / n)


class TestCurve:
    def test_three_cgy_uniform_example_from_the_spec(self):
        acc = _acc([3.0, 3.0, 3.0], [1.0, 0.5, 0.25], 3)
        assert cumulative_dvh_string(acc) == "0,100.0000;1,100.0000;2,100.0000;3,100.0000;4,0.0000"

    def test_step_values(self):
        acc = _acc([0.5, 1.5, 2.5], [1.0, 1.0, 2.0])
        assert cumulative_dvh_string(acc) == "0,100.0000;1,75.0000;2,50.0000;3,0.0000"

    def test_four_decimals(self):
        acc = _acc([0.5, 1.5], [1.0, 2.0])
        assert cumulative_dvh_string(acc) == "0,100.0000;1,66.6667;2,0.0000"

    def test_zero_dose_everywhere(self):
        assert cumulative_dvh_string(_acc([0.0, 0.0], [1.0, 1.0])) == "0,100.0000;1,0.0000"

    def test_properties_on_a_ramp(self):
        doses, weights = _uniform_ramp(20_000, 800.0, 10.0)
        acc = _acc(doses, weights, 5)
        pairs = [p.split(",") for p in cumulative_dvh_string(acc).split(";")]
        assert [int(d) for d, _ in pairs] == list(range(len(pairs)))  # 1 cGy steps from 0
        vols = [float(v) for _, v in pairs]
        assert all(re.fullmatch(r"\d+\.\d{4}", v) for _, v in pairs)
        assert vols[0] == 100.0 and vols[-1] == 0.0
        assert all(a >= b for a, b in zip(vols, vols[1:], strict=False))
        assert all(v > 0 for v in vols[:-1])  # ends at the first 0
        for dose, vol in zip(range(len(vols)), vols, strict=False):
            assert vol == pytest.approx(100.0 * (1 - dose / 800.0), abs=100 * 0.1 / 800 + 1e-4)
        assert len(pairs) == 801  # max dose 799.975 -> V(800) = 0 is the first zero

    def test_curve_starts_at_100_when_minimum_is_above_zero(self):
        acc = _acc([250.5, 251.5], [1.0, 1.0])
        parts = cumulative_dvh_string(acc).split(";")
        assert parts[0] == "0,100.0000"
        assert parts[250] == "250,100.0000"
        assert parts[-1] == "252,0.0000"
