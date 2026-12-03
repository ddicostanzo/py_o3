"""Tests for the streaming dose histogram and DVH metric parser (src/dicom_ingest/metrics.py).

Every tolerance is checked against closed-form values: exact rational arithmetic (``fractions.Fraction``) for
the statistics, analytic uniform-dose distributions for the histogram metrics.
"""
import re
from fractions import Fraction

import numpy as np
import pytest

from dicom_ingest import templates
from dicom_ingest.metrics import (
    MAX_DOSE_CGY,
    DoseAccumulator,
    Metric,
    MetricParseError,
    evaluate_metrics,
    parse_metric,
)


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


class TestStatistics:
    DOSES = [100.0, 200.0, 300.5, 450.25, 5000.125]
    WEIGHTS = [1.0, 2.0, 0.5, 3.0, 0.25]

    def test_min_max_mean_sd_equal_exact_weighted_values(self):
        acc = _acc(self.DOSES, self.WEIGHTS)
        lo, hi, mean, sd = _exact_stats(self.DOSES, self.WEIGHTS)
        assert acc.minimum == lo
        assert acc.maximum == hi
        assert acc.mean == pytest.approx(mean, rel=1e-9)
        assert acc.stdev == pytest.approx(sd, rel=1e-9)
        assert acc.total_volume_cc == pytest.approx(sum(self.WEIGHTS), rel=1e-12)

    def test_raw_running_sums_are_exposed(self):
        acc = _acc(self.DOSES, self.WEIGHTS)
        d, w = np.array(self.DOSES), np.array(self.WEIGHTS)
        assert acc.sum_w == pytest.approx(w.sum(), rel=1e-12)
        assert acc.sum_wd == pytest.approx((w * d).sum(), rel=1e-12)
        assert acc.sum_wd2 == pytest.approx((w * d * d).sum(), rel=1e-12)

    def test_one_chunk_equals_ten_chunks_exactly_for_dyadic_values(self):
        rng = np.random.default_rng(1)
        doses = rng.integers(0, 40_000, 5000) / 8.0  # multiples of 1/8: every sum is exact
        weights = rng.integers(1, 64, 5000) / 16.0
        one, ten = _acc(doses, weights, 1), _acc(doses, weights, 10)
        for name in ("minimum", "maximum", "mean", "stdev", "total_volume_cc", "median"):
            assert getattr(one, name) == getattr(ten, name), name
        assert one.curve_string() == ten.curve_string()

    def test_one_chunk_equals_ten_chunks_for_arbitrary_values(self):
        rng = np.random.default_rng(2)
        doses = rng.uniform(0, 7000, 20_000)
        weights = rng.uniform(0.001, 0.2, 20_000)
        one, ten = _acc(doses, weights, 1), _acc(doses, weights, 10)
        assert one.minimum == ten.minimum
        assert one.maximum == ten.maximum
        assert ten.mean == pytest.approx(one.mean, rel=1e-12)
        assert ten.stdev == pytest.approx(one.stdev, rel=1e-12)
        for text in ("D95%[cGy]", "D2%[cGy]", "D1cc[cGy]", "DMedian[cGy]", "V3000cGy[%]", "V5000cGy[cc]"):
            assert evaluate_metrics([text], ten)[text] == pytest.approx(evaluate_metrics([text], one)[text], rel=1e-9)

    def test_random_weighted_samples_match_exact_values(self):
        rng = np.random.default_rng(3)
        doses = rng.uniform(0, 6000, 2000)
        weights = rng.uniform(0.01, 0.5, 2000)
        acc = _acc(doses, weights, 7)
        lo, hi, mean, sd = _exact_stats(doses, weights)
        assert (acc.minimum, acc.maximum) == (lo, hi)
        assert acc.mean == pytest.approx(mean, rel=1e-9)
        assert acc.stdev == pytest.approx(sd, rel=1e-9)

    def test_large_dose_small_spread_keeps_sd_precision(self):
        # naive sum(w d^2)/sum(w) - mean^2 loses ~1e-9 relative precision here
        doses = [5000.0, 5001.0, 5000.5, 5000.25]
        weights = [1.0, 1.0, 2.0, 1.0]
        acc = _acc(doses, weights, 2)
        assert acc.stdev == pytest.approx(_exact_stats(doses, weights)[3], rel=1e-9)

    def test_zero_weight_samples_are_ignored(self):
        acc = _acc([10.0, 9999.0, 20.0], [1.0, 0.0, 1.0])
        assert (acc.minimum, acc.maximum) == (10.0, 20.0)
        assert acc.mean == 15.0

    def test_values_are_plain_python_floats(self):
        acc = _acc(self.DOSES, self.WEIGHTS)
        for value in (acc.minimum, acc.maximum, acc.mean, acc.stdev, acc.median, acc.total_volume_cc,
                      acc.sum_w, acc.sum_wd, acc.sum_wd2, acc.volume_at_dose_cc(150.0),
                      acc.volume_at_dose_pct(150.0), acc.dose_at_volume_pct(50), acc.dose_at_volume_cc(1.0)):
            assert type(value) is float
        for value in evaluate_metrics(["D95%[cGy]", "DMean[cGy]", "V100cGy[%]", "V100cGy[cc]", "D1cc[cGy]"], acc).values():
            assert type(value) is float


class TestVarianceClamp:
    def test_uniform_dose_has_exactly_zero_sd(self):
        for dose in (3.0, 5000.0, 5000.123456789, 1234.5678):
            weights = np.array([0.0123, 0.5, 0.3333333, 1.7, 0.001])
            acc = _acc(np.full(5, dose), weights, 2)
            assert acc.stdev == 0.0
            assert acc.mean == dose

    def test_near_uniform_dose_never_nan(self):
        rng = np.random.default_rng(4)
        for _ in range(200):
            base = rng.uniform(100, 9000)
            doses = base + rng.integers(0, 3, 50) * 1e-9
            acc = _acc(doses, rng.uniform(0.01, 1, 50), 3)
            assert acc.stdev >= 0.0
            assert not np.isnan(acc.stdev)

    def test_negative_variance_is_clamped(self, monkeypatch):
        acc = _acc([100.0, 200.0], [1.0, 1.0])
        # force a rounding-style negative variance: sums claim Σwd² < mean²
        monkeypatch.setattr(acc, "_s2", -1e-6)
        assert acc.stdev == 0.0


class TestMemory:
    def test_state_does_not_grow_with_sample_count(self):
        rng = np.random.default_rng(5)
        small, big = DoseAccumulator(), DoseAccumulator()
        for acc, n in ((small, 1_000), (big, 400_000)):
            acc.add(np.array([0.0, 4999.99]), np.array([1.0, 1.0]))
            acc.add(rng.uniform(0, 4999, n), np.full(n, 0.01))
        assert small.histogram_bytes == big.histogram_bytes

    def test_dose_above_cap_is_rejected(self):
        with pytest.raises(ValueError):
            DoseAccumulator().add([MAX_DOSE_CGY + 1.0], [1.0])


class TestInputValidation:
    @pytest.mark.parametrize("doses,weights", [
        ([-1.0], [1.0]),
        ([float("nan")], [1.0]),
        ([float("inf")], [1.0]),
        ([1.0], [-0.5]),
        ([1.0], [float("nan")]),
        ([1.0, 2.0], [1.0]),
    ])
    def test_bad_chunk_raises(self, doses, weights):
        with pytest.raises(ValueError):
            DoseAccumulator().add(doses, weights)

    def test_failed_add_leaves_state_untouched(self):
        acc = _acc([100.0], [1.0])
        with pytest.raises(ValueError):
            acc.add([200.0, -1.0], [1.0, 1.0])
        assert acc.maximum == 100.0
        assert acc.total_volume_cc == 1.0

    def test_empty_chunk_is_a_noop_and_empty_accumulator_refuses_stats(self):
        acc = DoseAccumulator()
        acc.add([], [])
        acc.add([5.0], [0.0])
        assert acc.empty
        for name in ("minimum", "maximum", "mean", "stdev", "median"):
            with pytest.raises(ValueError):
                getattr(acc, name)
        with pytest.raises(ValueError):
            acc.curve_string()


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

    def test_every_vendored_objective_parses(self):
        seen = set()
        for name in templates.shipped_template_names():
            template = templates.load_shipped_template(name)
            objectives = [o for group in template.groups for o in group.objectives]
            objectives += [o for kind in templates.TARGET_TYPES for o in template.target_objectives(kind)]
            for objective in objectives:
                assert parse_metric(objective).text == objective
                seen.add(objective)
        assert len(seen) > 50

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


class TestCurve:
    def test_three_cgy_uniform_example_from_the_spec(self):
        acc = _acc([3.0, 3.0, 3.0], [1.0, 0.5, 0.25], 3)
        assert acc.curve_string() == "0,100.0000;1,100.0000;2,100.0000;3,100.0000;4,0.0000"

    def test_step_values(self):
        acc = _acc([0.5, 1.5, 2.5], [1.0, 1.0, 2.0])
        assert acc.curve_string() == "0,100.0000;1,75.0000;2,50.0000;3,0.0000"

    def test_four_decimals(self):
        acc = _acc([0.5, 1.5], [1.0, 2.0])
        assert acc.curve_string() == "0,100.0000;1,66.6667;2,0.0000"

    def test_zero_dose_everywhere(self):
        assert _acc([0.0, 0.0], [1.0, 1.0]).curve_string() == "0,100.0000;1,0.0000"

    def test_properties_on_a_ramp(self):
        doses, weights = _uniform_ramp(20_000, 800.0, 10.0)
        acc = _acc(doses, weights, 5)
        pairs = [p.split(",") for p in acc.curve_string().split(";")]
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
        parts = acc.curve_string().split(";")
        assert parts[0] == "0,100.0000"
        assert parts[250] == "250,100.0000"
        assert parts[-1] == "252,0.0000"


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


class TestBinWidthParameter:
    """#55 task-03: the histogram bin width and dose cap are constructor parameters."""

    def test_default_is_0p1_cgy_and_the_shared_cap(self):
        acc = DoseAccumulator()
        assert acc.bin_width_cgy == 0.1
        assert acc.max_dose_cgy == MAX_DOSE_CGY

    def test_one_cgy_bins_resolve_a_ramp_within_one_cgy(self):
        doses, weights = _uniform_ramp(20_000, 1000.0, 10.0)
        acc = DoseAccumulator(bin_width_cgy=1.0)
        acc.add(doses, weights)
        assert acc.dose_at_volume_pct(50) == pytest.approx(500.0, abs=1.0)
        assert acc.volume_at_dose_pct(250.0) == pytest.approx(75.0, abs=0.1)
        assert acc.histogram_bytes == DoseAccumulator().histogram_bytes  # 1000 bins fit the initial buffer

    def test_coarse_bins_differ_from_default_bins(self):
        acc1, acc01 = DoseAccumulator(bin_width_cgy=1.0), DoseAccumulator()
        for acc in (acc1, acc01):
            acc.add([10.1, 10.9], [1.0, 1.0])
        assert acc01.volume_at_dose_cc(10.3) == 1.0
        assert acc1.volume_at_dose_cc(10.3) == pytest.approx(1.4)  # linear inside one 1 cGy bin

    @pytest.mark.parametrize("width", [0.3, 0.07, 0.15, 3.0, 0.0, -0.1, float("nan"), float("inf")])
    def test_bin_width_must_be_a_reciprocal_integer(self, width):
        with pytest.raises(ValueError):
            DoseAccumulator(bin_width_cgy=width)

    @pytest.mark.parametrize("width", [1.0, 0.5, 0.25, 0.2, 0.1, 0.05, 0.01])
    def test_reciprocal_integer_widths_are_accepted(self, width):
        assert DoseAccumulator(bin_width_cgy=width).bin_width_cgy == width

    def test_lower_cap_rejects_dose_above_it(self):
        acc = DoseAccumulator(max_dose_cgy=10.0)
        acc.add([10.0], [1.0])
        with pytest.raises(ValueError):
            acc.add([11.0], [1.0])
        assert acc.maximum == 10.0

    @pytest.mark.parametrize("cap", [0.0, -1.0, float("nan"), float("inf")])
    def test_cap_must_be_positive_and_finite(self, cap):
        with pytest.raises(ValueError):
            DoseAccumulator(max_dose_cgy=cap)
