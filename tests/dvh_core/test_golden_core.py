"""The ``dvh_core`` API reproduces the committed golden corpus exactly (#55 task-07).

``tests/test_dvh_golden.py`` checks the adapter and CLI output (log lines, skip strings, O3 curve strings). This
module checks the core-level part of the same JSON through ``dvh_core`` alone: the dose grid reader, the
accumulator queries, the Eclipse parser and ``compute_dvh`` / ``read_contours`` (result fields and returned
warnings). It never writes the golden files.
"""
from __future__ import annotations

import pytest

from dvh_core import DVHSkip, MetricParseError, SkipReason, compute_dvh, read_contours
from tests.dvh_core.golden_core import (
    acc_core_case,
    accumulator_cases,
    accumulator_from_samples,
    build_dose_grid,
    compute_cases,
    dumps,
    eclipse_parsed,
    enc,
    load_golden,
    load_golden_text,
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
            assert enc(got) == result[key], f"{label}: {key}"
    assert [w.message for w in res.warnings] == _messages(want["log"], want["ref"], "structure"), label


def test_dose_grid_golden_is_reproduced_exactly(tmp_path):
    assert dumps(build_dose_grid(tmp_path)) == load_golden_text("dose_grid")


def test_accumulator_golden_minus_the_curve(tmp_path):
    want = load_golden("accumulator")
    got = {}
    for label, doses, weights, chunks in accumulator_cases():
        got[label] = acc_core_case(accumulator_from_samples(doses, weights, chunks), chunks)
    assert list(got) == list(want)
    for label, case in got.items():
        assert dumps(case) == dumps({k: v for k, v in want[label].items() if k != "curve"}), label


def test_eclipse_parser_golden_parsed_part():
    assert dumps(eclipse_parsed()) == dumps(load_golden("eclipse_parser")["parsed"])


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
            assert enc(list(contour_set.contours)) == case["contours"], label
            assert [w.message for w in contour_set.warnings] == _messages(case["log"], ref, f"ROI {number}"), label
            _check_compute(compute_dvh(contour_set, grid, objectives), case["compute"], label)
    assert seen == list(want)
