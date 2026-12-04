"""DoseAccumulator: streaming statistics, memory, input validation and bin width (moved from tests/test_dicom_metrics.py, #55).

Statistics are checked against exact rational arithmetic (``fractions.Fraction``).
"""
from fractions import Fraction

import numpy as np
import pytest

from dvh_core.accumulator import MAX_DOSE_CGY, DoseAccumulator
from dvh_core.metrics import evaluate_metrics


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
        doses_1cgy = [float(d) for d in range(5002)]  # the O3 curve's sample points (test_dicom_o3_curve.py)
        assert [one.volume_at_dose_pct(d) for d in doses_1cgy] == [ten.volume_at_dose_pct(d) for d in doses_1cgy]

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
            acc.volume_at_dose_pct(0.0)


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

    @pytest.mark.parametrize("width", [1e-6, 1e-4])
    def test_bin_count_is_bounded(self, width):
        # #77: 100,000 cGy x n bins per cGy may not exceed 1e7 bins
        with pytest.raises(ValueError, match="bins"):
            DoseAccumulator(bin_width_cgy=width)

    def test_fine_bins_are_accepted_under_a_lower_cap(self):
        assert DoseAccumulator(bin_width_cgy=1e-4, max_dose_cgy=1000.0).bin_width_cgy == 1e-4

    def test_stored_width_is_the_exact_reciprocal(self):
        assert DoseAccumulator(bin_width_cgy=0.1 + 1e-12).bin_width_cgy == 1.0 / 10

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
