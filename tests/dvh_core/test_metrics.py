"""DVH metric parser and histogram metrics (moved from tests/test_dicom_metrics.py, #55).

Histogram metrics are checked against analytic uniform-dose distributions.
"""
from fractions import Fraction

import numpy as np
import pytest

from dvh_core.accumulator import DoseAccumulator
from dvh_core.metrics import Metric, MetricParseError, evaluate_metrics, parse_metric


def _acc(doses, weights, chunks=1):
    acc = DoseAccumulator()
    for d, w in zip(np.array_split(np.asarray(doses, float), chunks), np.array_split(np.asarray(weights, float), chunks), strict=False):
        acc.add(d, w)
    return acc


def _exact_stats(doses, weights):
    """Exact weighted min, max, mean, population SD with rational arithmetic."""
    d = [Fraction(float(x)) for x in doses]
    w = [Fraction(float(x)) for x in weights]
    total = sum(w)
    mean = sum(wi * di for wi, di in zip(w, d, strict=False)) / total
    var = sum(wi * (di - mean) ** 2 for wi, di in zip(w, d, strict=False)) / total
    return float(min(d)), float(max(d)), float(mean), float(var) ** 0.5


def _uniform_ramp(n=100_000, top=5000.0, cc_total=100.0):
    """Midpoint samples of a dose uniform on (0, top) with total volume cc_total."""
    doses = (np.arange(n) + 0.5) / n * top
    return doses, np.full(n, cc_total / n)


class TestParser:
    @pytest.mark.parametrize("text,kind,value", [
        ("D95%[cGy]", "dose_at_pct", 95.0),
        ("D100%[cGy]", "dose_at_pct", 100.0),
        ("D0.5%[cGy]", "dose_at_pct", 0.5),
        ("D0.03cc[cGy]", "dose_at_cc", 0.03),
        ("D1cc[cGy]", "dose_at_cc", 1.0),
        ("D250cc[cGy]", "dose_at_cc", 250.0),
        ("DMean[cGy]", "mean", None),
        ("DMedian[cGy]", "median", None),
        ("V20cGy[%]", "volume_pct", 20.0),
        ("V4500.5cGy[%]", "volume_pct", 4500.5),
        ("V20cGy[cc]", "volume_cc", 20.0),
    ])
    def test_accepts_grammar(self, text, kind, value):
        metric = parse_metric(text)
        assert isinstance(metric, Metric)
        assert (metric.text, metric.kind, metric.value) == (text, kind, value)

    @pytest.mark.parametrize("text", [
        "", " ", "D95%", "D95", "D95cGy", "D95%[Gy]", "D95%[cgy]", "d95%[cGy]", "D95%[cGy] ", " D95%[cGy]",
        "D95%[cGy]\n", "D95 %[cGy]", "D%[cGy]", "Dcc[cGy]", "D-5%[cGy]", "D+5%[cGy]", "D.5%[cGy]", "D5.%[cGy]",
        "D1e2%[cGy]", "D101%[cGy]", "D95%[cGy]x", "D95%%[cGy]", "D95cc%[cGy]", "D95%cc[cGy]", "DMean", "DMean[Gy]",
        "dmean[cGy]", "DMax[cGy]", "DMin[cGy]", "DMedian", "DMean[cGy][cGy]", "V20", "V20cGy", "V20Gy[%]",
        "V20cGy[Gy]", "V20cGy[CC]", "V[%]", "V20cGy[]", "V-20cGy[%]", "V20cGy[%]\n", "V٢٠cGy[%]", "D٩٥%[cGy]",
        "VMean[cGy]", "V20cGy[%][cc]", "D95%[cGy]; D50%[cGy]",
    ])
    def test_rejects_everything_else_at_parse_time(self, text):
        with pytest.raises(MetricParseError):
            parse_metric(text)

    def test_parse_error_is_a_value_error(self):
        assert issubclass(MetricParseError, ValueError)

    def test_non_string_is_rejected(self):
        with pytest.raises(MetricParseError):
            parse_metric(None)  # type: ignore[arg-type]


class TestHistogramMetricsUniformRamp:
    """Dose uniform on (0, 5000) cGy, 100 cc: D<x>% = 5000 (1 - x/100), V<d> = 100 (1 - d/5000) cc."""

    @pytest.fixture(scope="class")
    def acc(self):
        doses, weights = _uniform_ramp()
        return _acc(doses, weights, 10)

    @pytest.mark.parametrize("x", [1, 2, 5, 10, 25, 50, 75, 90, 95, 98, 99.5])
    def test_dose_at_percent_within_0_1_cgy(self, acc, x):
        assert acc.dose_at_volume_pct(x) == pytest.approx(5000.0 * (1 - x / 100), abs=0.1)
        assert evaluate_metrics([f"D{x}%[cGy]"], acc)[f"D{x}%[cGy]"] == pytest.approx(5000.0 * (1 - x / 100), abs=0.1)

    @pytest.mark.parametrize("x", [0.03, 0.1, 0.5, 1, 2, 10, 50, 90, 99])
    def test_dose_at_cc_within_0_1_cgy(self, acc, x):
        assert acc.dose_at_volume_cc(x) == pytest.approx(5000.0 * (1 - x / 100.0), abs=0.1)

    @pytest.mark.parametrize("d", [0.1, 100, 1234.56, 2500, 3333.3, 4999])
    def test_volume_at_dose(self, acc, d):
        expect_cc = 100.0 * (1 - d / 5000.0)
        assert acc.volume_at_dose_cc(d) == pytest.approx(expect_cc, abs=100 * 0.1 / 5000 + 1e-6)
        assert acc.volume_at_dose_pct(d) == pytest.approx(expect_cc, abs=100 * 0.1 / 5000 + 1e-6)

    def test_d100_is_the_exact_minimum_and_d0_the_maximum(self, acc):
        doses, _ = _uniform_ramp()
        assert acc.dose_at_volume_pct(100) == acc.minimum == doses.min()
        assert acc.dose_at_volume_cc(acc.total_volume_cc) == acc.minimum
        assert acc.dose_at_volume_pct(0) == acc.maximum == doses.max()
        assert acc.minimum == pytest.approx(0.025, abs=1e-12)
        assert evaluate_metrics(["D100%[cGy]"], acc)["D100%[cGy]"] == acc.minimum

    def test_median_equals_d50(self, acc):
        assert acc.median == acc.dose_at_volume_pct(50)
        assert evaluate_metrics(["DMedian[cGy]"], acc)["DMedian[cGy]"] == acc.median
        assert acc.median == pytest.approx(2500.0, abs=0.1)

    def test_mean_and_sd(self, acc):
        assert acc.mean == pytest.approx(2500.0, rel=1e-9)
        assert acc.stdev == pytest.approx(5000.0 / 12 ** 0.5, rel=1e-6)

    def test_v_percent_and_cc_are_consistent(self, acc):
        assert acc.volume_at_dose_pct(1000.0) == pytest.approx(acc.volume_at_dose_cc(1000.0) / 100 * 100, rel=1e-12)

    def test_volume_at_dose_extremes(self, acc):
        assert acc.volume_at_dose_pct(0.0) == 100.0
        assert acc.volume_at_dose_pct(acc.minimum) == 100.0
        assert acc.volume_at_dose_pct(acc.maximum + 0.001) == 0.0
        assert acc.volume_at_dose_cc(1e6) == 0.0


class TestHistogramMetricsPointMasses:
    """1000, 2000, 3000, 4000 cGy with 1 cc each (bin edges are exact)."""

    @pytest.fixture
    def acc(self):
        return _acc([1000.0, 2000.0, 3000.0, 4000.0], [1.0] * 4, 2)

    @pytest.mark.parametrize("x,expected", [(25, 4000.0), (50, 3000.0), (75, 2000.0), (100, 1000.0), (0, 4000.0)])
    def test_dose_at_percent(self, acc, x, expected):
        assert acc.dose_at_volume_pct(x) == expected

    def test_dose_at_cc(self, acc):
        assert acc.dose_at_volume_cc(1.0) == 4000.0
        assert acc.dose_at_volume_cc(2.0) == 3000.0
        assert acc.dose_at_volume_cc(4.0) == 1000.0
        assert acc.dose_at_volume_cc(0.5) == 4000.0  # clamped to the maximum

    @pytest.mark.parametrize("d,cc", [(0.0, 4.0), (1000.0, 4.0), (1500.0, 3.0), (2000.0, 3.0), (3000.0, 2.0),
                                      (3500.0, 1.0), (4000.0, 1.0), (4000.1, 0.0)])
    def test_volume_at_dose_is_dose_greater_or_equal(self, acc, d, cc):
        assert acc.volume_at_dose_cc(d) == cc
        assert acc.volume_at_dose_pct(d) == cc / 4 * 100

    def test_volume_between_bin_neighbors_is_bounded(self, acc):
        mid = acc.volume_at_dose_cc(2000.05)
        assert acc.volume_at_dose_cc(2000.1) <= mid <= acc.volume_at_dose_cc(2000.0)


class TestDxccBeyondVolume:
    def test_returns_none_when_x_exceeds_volume(self):
        acc = _acc([100.0, 200.0], [1.0, 1.5])  # 2.5 cc
        assert acc.dose_at_volume_cc(2.5000001) is None
        assert evaluate_metrics(["D3cc[cGy]", "D2.5cc[cGy]", "D2cc[cGy]"], acc) == {
            "D3cc[cGy]": None, "D2.5cc[cGy]": 100.0, "D2cc[cGy]": pytest.approx(100.0, abs=0.1)}

    def test_percent_above_100_is_an_error_not_a_value(self):
        with pytest.raises(ValueError):
            _acc([1.0], [1.0]).dose_at_volume_pct(100.5)


class TestUniformDose:
    def test_all_d_metrics_equal_the_dose_and_v_is_a_step(self):
        acc = _acc(np.full(100, 5000.04), np.full(100, 0.27), 4)
        got = evaluate_metrics(["D98%[cGy]", "D0.03cc[cGy]", "D50%[cGy]", "D100%[cGy]", "DMean[cGy]", "DMedian[cGy]",
                                "V5000cGy[%]", "V5000.04cGy[%]", "V5000.05cGy[cc]"], acc)
        assert [got[k] for k in list(got)[:6]] == [5000.04] * 6
        assert got["V5000cGy[%]"] == 100.0
        assert got["V5000.04cGy[%]"] == 100.0
        assert got["V5000.05cGy[cc]"] == 0.0


class TestMetricApi:
    def test_evaluate_metrics_maps_objective_strings(self):
        acc = _acc([100.0, 300.0], [1.0, 1.0])
        got = evaluate_metrics(["DMean[cGy]", "V200cGy[%]"], acc)
        assert got == {"DMean[cGy]": 200.0, "V200cGy[%]": 50.0}

    def test_evaluate_metrics_raises_on_unparseable(self):
        with pytest.raises(MetricParseError):
            evaluate_metrics(["Dbogus"], _acc([1.0], [1.0]))

    def test_metric_evaluate_matches_function(self):
        acc = _acc([100.0, 300.0], [1.0, 1.0])
        assert parse_metric("DMean[cGy]").evaluate(acc) == 200.0
