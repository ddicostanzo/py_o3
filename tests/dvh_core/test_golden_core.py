"""The ``dvh_core`` API reproduces the committed golden corpus exactly (#55 task-07).

``tests/test_dvh_golden.py`` checks the adapter and CLI output (log lines, skip strings, O3 curve strings). This
module checks the core-level part of the same JSON through ``dvh_core`` alone: the dose grid reader, the
accumulator queries, the Eclipse parser and ``compute_dvh`` / ``read_contours`` (result fields and returned
warnings). It never writes the golden files.

Floats may differ by at most ``GOLDEN_ULPS`` units in the last place (numpy release and CPU-dependent SIMD paths);
everything else is exact. ``DVH_GOLDEN_EXACT=1`` makes every comparison byte-exact (see ``golden_equal``, #104).
"""
from __future__ import annotations

import importlib
import json

import numpy as np
import pytest

from dvh_core import DVHSkip, MetricParseError, SkipReason, compute_dvh, read_contours
from tests.dvh_core.golden_core import (
    EXACT_ENV,
    GOLDEN_EXACT,
    GOLDEN_ULPS,
    acc_core_case,
    accumulator_cases,
    accumulator_from_samples,
    build_dose_grid,
    compute_cases,
    dumps,
    eclipse_parsed,
    enc,
    golden_equal,
    golden_report,
    load_golden,
    load_golden_text,
    max_ulps,
)

# The adapter's fixed skip strings as stored in the golden JSON (dicom_ingest.dvh maps SkipReason to these).
GOLDEN_SKIP = {
    "structure has no usable closed planar contours": SkipReason.NO_CONTOURS,
    "structure has no samples inside the dose grid": SkipReason.OUT_OF_GRID,
    "structure encloses no 0.5 mm sample": SkipReason.NO_SAMPLES,
    "slab thickness is undefined (single contour plane and a single-frame dose grid)": SkipReason.NO_SLAB_THICKNESS,
}
# golden slot field -> DVHResult attribute (the O3 curve string is adapter output and not checked here)
FIELDS = {"min_dose": "min_dose_cgy", "max_dose": "max_dose_cgy", "mean_dose": "mean_dose_cgy",
          "stdev_dose": "stdev_dose_cgy", "median_dose": "median_dose_cgy", "in_grid_fraction": "in_grid_fraction",
          "total_volume_cc": "total_volume_cc", "volume_cc": "in_grid_volume_cc", "metrics": "metrics"}


def _messages(log: list[str], ref: str, default: str) -> list[str]:
    """Strip the adapter's ``"WARNING <label>: "`` prefix from golden log lines."""
    prefix = f"WARNING {ref or default}: "
    assert all(line.startswith(prefix) for line in log), log
    return [line[len(prefix):] for line in log]


def _check_compute(res, want: dict, label: str) -> None:
    result = want["result"]
    if "skip_reason" in result:
        assert isinstance(res, DVHSkip), label
        assert res.reason is GOLDEN_SKIP[result["skip_reason"]], label
    else:
        assert not isinstance(res, DVHSkip), label
        assert list(result) == [*list(FIELDS)[:-1], "curve", "metrics"], label
        for key, attr in FIELDS.items():
            got = dict(getattr(res, attr)) if key == "metrics" else getattr(res, attr)
            assert golden_equal(enc(got), result[key]), f"{label}: {key}: {golden_report(enc(got), result[key])}"
    assert [w.message for w in res.warnings] == _messages(want["log"], want["ref"], "structure"), label


def test_dose_grid_golden_is_reproduced_exactly(tmp_path):
    got = build_dose_grid(tmp_path)
    if GOLDEN_EXACT:
        assert dumps(got) == load_golden_text("dose_grid")
    assert golden_equal(got, load_golden("dose_grid")), golden_report(got, load_golden("dose_grid"))


def test_accumulator_golden_minus_the_curve(tmp_path):
    want = load_golden("accumulator")
    got = {}
    for label, doses, weights, chunks in accumulator_cases():
        got[label] = acc_core_case(accumulator_from_samples(doses, weights, chunks), chunks)
    assert list(got) == list(want)
    for label, case in got.items():
        expected = {k: v for k, v in want[label].items() if k != "curve"}
        assert golden_equal(case, expected), f"{label}: {golden_report(case, expected)}"


def test_eclipse_parser_golden_parsed_part():
    got, want = eclipse_parsed(), load_golden("eclipse_parser")["parsed"]
    assert golden_equal(got, want), golden_report(got, want)


def test_compute_golden_through_compute_dvh_and_read_contours(tmp_path):
    want = load_golden("compute_slot")
    template_objectives = want["template_objectives_x_gradient"]["objectives"]
    seen = []
    for kind, label, *args in compute_cases(tmp_path, template_objectives):
        seen.append(label)
        case = want[label]
        if kind == "slot":
            contours, grid, objectives, ref = args
            assert case["objectives"] == list(objectives) and case["ref"] == ref, label
            _check_compute(compute_dvh(contours, grid, objectives), case, label)
        elif kind == "parse_error":
            contours, grid, objectives, _ref = args
            with pytest.raises(MetricParseError) as info:
                compute_dvh(contours, grid, objectives)
            assert {"error": type(info.value).__name__, "message": str(info.value)} == case, label
        else:
            ds, number, ref, grid, objectives = args
            contour_set = read_contours(ds, number)
            got = enc(list(contour_set.contours))
            assert golden_equal(got, case["contours"]), f"{label}: {golden_report(got, case['contours'])}"
            assert [w.message for w in contour_set.warnings] == _messages(case["log"], ref, f"ROI {number}"), label
            _check_compute(compute_dvh(contour_set, grid, objectives), case["compute"], label)
    assert seen == list(want)


# ---------------------------------------------------------------------------------------------
# The comparison rule itself (#104)
# ---------------------------------------------------------------------------------------------

def _nudge(value: float, ulps: int) -> float:
    for _ in range(ulps):
        value = float(np.nextafter(value, np.inf))
    return value


def _doc(x: float) -> dict:
    """A golden-shaped document: a plain float, a tagged numpy float, an int and a verbatim string."""
    return {"plain": [x.hex()], "tagged": f"np.float64:{x.hex()}", "n": 3, "skip": "structure has no samples"}


@pytest.mark.parametrize("x", [1234.5678, 0.1, 7.5e-3])
def test_golden_equal_exact_mode_rejects_one_ulp(x):
    assert golden_equal(_doc(x), _doc(x), exact=True)
    assert not golden_equal(_doc(_nudge(x, 1)), _doc(x), exact=True)


@pytest.mark.parametrize("x", [1234.5678, 0.1, 7.5e-3])
def test_golden_equal_tolerant_mode_allows_64_ulps_and_no_more(x):
    assert golden_equal(_doc(_nudge(x, GOLDEN_ULPS)), _doc(x), exact=False)
    assert not golden_equal(_doc(_nudge(x, GOLDEN_ULPS + 1)), _doc(x), exact=False)
    assert not golden_equal(_doc(x * (1 + 1e-9)), _doc(x), exact=False)


def test_golden_equal_tolerant_mode_keeps_everything_else_exact():
    want = _doc(1.5)
    for key, bad in [("n", 4), ("n", 3.0), ("n", True), ("skip", "structure has no sample"), ("extra", 1),
                     ("tagged", f"np.float64:{(-1.5).hex()}")]:
        got = {**want, key: bad}
        assert not golden_equal(got, want, exact=False), (key, bad)
    assert not golden_equal({**want, "tagged": f"np.float32:{1.5.hex()}"}, want, exact=False)
    assert not golden_equal(dict(reversed(list(want.items()))), want, exact=False)
    assert not golden_equal({**want, "plain": [1.5.hex(), 1.5.hex()]}, want, exact=False)
    # float.fromhex also reads these, but they are not float.hex() output, so they stay verbatim strings
    for a, b in [("ROI: Face", "ROI: face"), ("x: a", "x: 0xA"), ("1", "0x1.0000000000000p+0")]:
        assert not golden_equal({"s": a}, {"s": b}, exact=False), (a, b)
    assert not golden_equal([0.0.hex()], [(-0.0).hex()], exact=False)
    assert not golden_equal(["nan"], [1.5.hex()], exact=False)
    assert max_ulps(["nan"], [1.5.hex()]) == float("inf")


def test_golden_corpus_rejects_a_perturbed_value_in_both_modes():
    """A value from the committed golden, nudged beyond 64 ULP, fails whichever numpy runs the suite."""
    want = load_golden("eclipse_parser")["parsed"]
    text = dumps(want)
    first = next(tok for tok in text.split('"') if tok.startswith("0x1."))
    got = json.loads(text.replace(f'"{first}"', f'"{_nudge(float.fromhex(first), GOLDEN_ULPS + 1).hex()}"', 1))
    assert got != want
    assert not golden_equal(got, want, exact=True)
    assert not golden_equal(got, want, exact=False)
    assert not golden_equal(got, want)
    assert max_ulps(got, want) == GOLDEN_ULPS + 1


@pytest.mark.parametrize(("value", "exact"), [(None, False), ("0", False), ("1", True)])
def test_dvh_golden_exact_env_selects_the_mode(monkeypatch, value, exact):
    """Without DVH_GOLDEN_EXACT=1 (CI) the comparison is the ULP one; =1 makes it byte-exact."""
    import tests.dvh_core.golden_core as golden_core

    if value is None:
        monkeypatch.delenv(EXACT_ENV, raising=False)
    else:
        monkeypatch.setenv(EXACT_ENV, value)
    try:
        assert importlib.reload(golden_core).GOLDEN_EXACT is exact
    finally:
        monkeypatch.undo()
        importlib.reload(golden_core)
