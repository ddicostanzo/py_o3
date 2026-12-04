"""Golden DVH corpus (#55 task-01): byte-identity guard for the DVH core extraction.

Every builder runs a fixed, seeded list of synthetic cases through the DVH code and returns a JSON-able dict.
Floats are stored as ``float.hex()`` (numpy scalars get an ``np.<type>:`` prefix, so a refactor that leaks numpy
types shows up too); skip reasons, curve strings, error text and WARNING log lines are stored verbatim.

The JSON under ``tests/fixtures/dvh_golden/`` was generated on the unmodified baseline (98b0c0d) with
``DVH_GOLDEN_REGEN=1``. ``tests/test_dvh_golden.py`` compares floats within ``GOLDEN_ULPS`` units in the last place
and everything else exactly (#104), and never rewrites without that variable. After regenerating, run the golden
tests with ``DVH_GOLDEN_EXACT=1`` on the same machine to confirm the byte-exact round trip.
All data is synthetic (SYNTHETIC_ identifiers); no paths or UIDs are stored.
"""
from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import logging
import warnings
from collections.abc import Callable
from pathlib import Path
from unittest import mock

import numpy as np

from dicom_ingest import dvh, templates
from dicom_ingest.o3_curve import cumulative_dvh_string
from dvh_core.metrics import MetricParseError
from tests.dicom_ingest_fixtures import (
    ContourSpec,
    DoseRef,
    RoiSpec,
    box_contours,
    build_plan_set,
    field_dose,
    plane_centers,
    polygon_contour,
    rect_xy,
)
from tests.dvh_core.golden_core import (  # noqa: F401 - GOLDEN_DIR, REGEN_ENV, dumps, golden_path, load_golden* re-exported
    _BLOCK,
    _HEAD,
    _PCT,
    ECLIPSE_FIXTURE,
    GOLDEN_DIR,
    REGEN_ENV,
    ROOT,
    _Files,
    acc_core_case,
    accumulator_cases,
    accumulator_from_samples,
    build_dose_grid,
    compute_cases,
    dumps,
    eclipse_parsed,
    enc,
    golden_path,
    load_golden,
    load_golden_text,
)

SCRIPT = ROOT / "scripts" / "compare_eclipse_dvh.py"
DVH_LOGGER = "dicom_ingest.dvh"


# ---------------------------------------------------------------------------------------------
# Log capture (the adapter logs; the core returns warnings)
# ---------------------------------------------------------------------------------------------

@contextlib.contextmanager
def capture_log(name: str = DVH_LOGGER):
    """Collect ``"LEVEL message"`` for every record on logger ``name`` (WARNING and above)."""
    logger = logging.getLogger(name)
    records: list[str] = []

    class _Handler(logging.Handler):
        def emit(self, record):
            records.append(f"{record.levelname} {record.getMessage()}")

    handler = _Handler(level=logging.WARNING)
    old_level, old_disabled = logger.level, logger.disabled
    logger.addHandler(handler)
    logger.setLevel(logging.DEBUG)
    logger.disabled = False
    try:
        yield records
    finally:
        logger.removeHandler(handler)
        logger.setLevel(old_level)
        logger.disabled = old_disabled


# ---------------------------------------------------------------------------------------------
# compute_slot / read_roi_contours
# ---------------------------------------------------------------------------------------------

def all_template_objectives() -> list[str]:
    """Every group and target objective of every shipped template, sorted and de-duplicated."""
    seen: set[str] = set()
    for name in templates.shipped_template_names():
        t = templates.load_shipped_template(name)
        seen.update(o for g in t.groups for o in g.objectives)
        seen.update(o for kind in templates.TARGET_TYPES for o in t.target_objectives(kind))
    return sorted(seen)


def _slot_case(contours, grid, objectives, ref):
    with capture_log() as log:
        result = dvh.compute_slot(contours, grid, list(objectives), ref)
    return {"ref": ref, "objectives": list(objectives), "result": enc(result), "log": list(log)}


def build_compute_slot(tmp: Path) -> dict:
    """compute_slot (and read_roi_contours) on the synthetic phantoms of ``golden_core.compute_cases``."""
    out: dict[str, dict] = {}
    for kind, label, *args in compute_cases(tmp, all_template_objectives()):
        if kind == "slot":
            out[label] = _slot_case(*args)
        elif kind == "parse_error":
            contours, grid, objectives, ref = args
            try:
                dvh.compute_slot(contours, grid, list(objectives), ref)
            except MetricParseError as exc:
                out[label] = {"error": type(exc).__name__, "message": str(exc)}
        else:
            ds, number, ref, grid, objectives = args
            with capture_log() as log:
                contours = dvh.read_roi_contours(ds, number, ref)
            case = {"ref": ref, "roi_number": number, "contours": enc(contours), "log": list(log)}
            case["compute"] = _slot_case(contours, grid, objectives, ref)
            out[label] = case
    return out


# ---------------------------------------------------------------------------------------------
# DoseAccumulator
# ---------------------------------------------------------------------------------------------

def build_accumulator(tmp: Path | None = None) -> dict:  # noqa: ARG001 - same signature as the other builders
    """Seeded random and edge-case sample sets, chunked, through every DoseAccumulator query and the O3 curve."""
    out: dict[str, dict] = {}
    for label, doses, weights, chunks in accumulator_cases():
        acc = accumulator_from_samples(doses, weights, chunks)
        out[label] = {**acc_core_case(acc, chunks), "curve": cumulative_dvh_string(acc)}
    return out


# ---------------------------------------------------------------------------------------------
# Eclipse export parser (scripts/compare_eclipse_dvh.py)
# ---------------------------------------------------------------------------------------------

ECLIPSE_BAD_EXPORTS = {
    "header_absolute_volume": _BLOCK + "Dose [cGy]    Volume [cm³]\n0 10\n100 0\n",
    "header_ratio_cm3": _BLOCK + "Dose [cGy]    Ratio of Total Structure Volume [cm³]\n0 100\n10 0\n",
    "header_sv": _BLOCK + "Dose [Sv]    Ratio of Total Structure Volume [%]\n0 100\n10 0\n",
    "header_relative_only": _BLOCK + "Relative dose [%]    Ratio of Total Structure Volume [%]\n0 100\n10 0\n",
    "header_extra_column": _BLOCK + "Dose [cGy]    Ratio of Total Structure Volume [%]    Extra\n0 100\n10 0\n",
    "no_structure": "Dose [cGy]    Ratio of Total Structure Volume [%]\n",
    "no_table": _BLOCK,
    "no_name": "Structure:   \nVolume [cm³]: 10.0\n\n" + _PCT + "0 100\n10 0\n",
    "missing_volume": "Structure: SYNTHETIC_A\n\n" + _PCT + "0 100\n10 0\n",
    "volume_not_a_number": "Structure: SYNTHETIC_A\nVolume [cm³]: abc\n\n" + _PCT + "0 100\n10 0\n",
    "rows_rising": _BLOCK + _PCT + "0 0\n10 50\n20 100\n",
    "rows_dose_not_increasing": _BLOCK + _PCT + "0 100\n10 50\n10 0\n",
    "rows_not_numeric": _BLOCK + _PCT + "0 100\n5 abc\n",
    "rows_wrong_columns": _BLOCK + _PCT + "0 100 7\n10 0 7\n",
    "rows_single": _BLOCK + _PCT + "0 100\n",
    "rows_above_100": _BLOCK + _PCT + "0 150\n10 0\n",
    "rows_non_finite": _BLOCK + _PCT + "0 100\ninf 0\n",
    "dose_above_accumulator_max": _BLOCK + _PCT + "0 100\n200000 0\n",
    "duplicate_structure": (_BLOCK + _PCT + "0 100\n100 0\n\n") * 2,
    "row_echoes_header_value": _BLOCK + _PCT + "0 SYNTHETIC_ID\n",
}
ECLIPSE_BAD_JSON = {"not_json": "not json", "list": "[]", "schema_2": '{"schema_version": 2, "plans": []}',
                    "no_plans": '{"schema_version": 1}'}


def load_compare_script():
    """Import scripts/compare_eclipse_dvh.py as a module (it is not a package)."""
    spec = importlib.util.spec_from_file_location("compare_eclipse_dvh_golden", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _script_run(cmp, export: Path, json_path: Path, plan: int = 1) -> dict:
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        code = cmp.main([str(export), str(json_path), "--plan", str(plan), "--tolerance-pct", "0.5",
                         "--tolerance-cgy", "1"])
    return {"exit": code, "stdout": out.getvalue(), "stderr": err.getvalue()}


def _eclipse_slot(roi, metrics, slot_name=None, total=None, skip_reason=None, **stats):
    return {"slot_name": slot_name or roi, "roi_name": roi, "roi_number": 1, "group_name": "G",
            "objectives": list(metrics), "metrics": dict(metrics), "total_volume_cc": total, "skip_reason": skip_reason,
            **stats}


def build_eclipse_parser(tmp: Path) -> dict:
    """parse_export and curve_accumulator on the synthetic export, plus the script's output on bad and good input."""
    cmp = load_compare_script()
    f = _Files(tmp)

    parsed = eclipse_parsed()
    ptv = {"D95%[cGy]": 4910.0, "D50%[cGy]": 5000.0, "DMean[cGy]": 5000.0, "V5000cGy[cc]": 50.0}
    oar = {"D95%[cGy]": 1062.5, "D50cc[cGy]": None, "V2000cGy[%]": 130 / 3, "DMean[cGy]": 1990.0}
    plans = [
        {"plan_ordinal": 1, "outcome": "dry-run written", "reasons": [], "dvh_status": "ok",
         "slots": [_eclipse_slot("SYNTHETIC_PTV", ptv, "SYNTHETIC_PTV (Rx)", 100.2, mean_dose=5000.0,
                                 median_dose=5000.0, max_dose=5100.4),
                   _eclipse_slot("SYNTHETIC_OAR", oar, "SYNTHETIC_GROUP", 41.0, mean_dose=1990.0),
                   _eclipse_slot("SYNTHETIC_OAR", {"D5%[cGy]": 3500.0}, "SYNTHETIC_GROUP #2"),
                   _eclipse_slot("SYNTHETIC_MISSING", {"DMean[cGy]": 1.0}),
                   _eclipse_slot("SYNTHETIC_EXTRA", {"DMean[cGy]": 1.0}, skip_reason="structure has no usable closed planar contours")]},
        {"plan_ordinal": 2, "outcome": "dry-run written", "reasons": [], "dvh_status": "ok",
         "slots": [_eclipse_slot("SYNTHETIC_MISSING", {"DMean[cGy]": 1.0})]},
        {"plan_ordinal": 3, "outcome": "refused", "reasons": [], "dvh_status": "skipped", "slots": []},
        {"plan_ordinal": 4, "outcome": "dry-run written", "reasons": [], "dvh_status": "ok",
         "slots": [_eclipse_slot("SYNTHETIC_PTV", {"D95%": 1.0})]},
        {"plan_ordinal": 5, "outcome": "dry-run written", "reasons": [], "dvh_status": "ok",
         "slots": [_eclipse_slot("SYNTHETIC_A", {"DMean[cGy]": 50.0, "D50%[cGy]": 50.0}, total=10.0)]},
    ]
    good_json = f("out.json")
    good_json.write_text(json.dumps({"schema_version": 1, "template": "T", "dry_run": True, "plans": plans}),
                         encoding="utf-8")
    runs = {f"plan_{p}": _script_run(cmp, ECLIPSE_FIXTURE, good_json, p) for p in (1, 2, 3, 4, 9)}
    for label, body in ECLIPSE_BAD_EXPORTS.items():
        export = f("export.txt")
        export.write_text(_HEAD + body, encoding="utf-8")
        runs[f"bad_{label}"] = _script_run(cmp, export, good_json, 5)
    for label, text in ECLIPSE_BAD_JSON.items():
        bad_json = f("bad.json")
        bad_json.write_text(text, encoding="utf-8")
        runs[f"bad_json_{label}"] = _script_run(cmp, ECLIPSE_FIXTURE, bad_json)
    text = ECLIPSE_FIXTURE.read_text(encoding="utf-8")
    for label, data in {"utf16_bom": text.encode("utf-16"), "utf16_le_no_bom": text.encode("utf-16-le")}.items():
        export = f("export.txt")
        export.write_bytes(data)
        runs[f"export_{label}"] = _script_run(cmp, export, good_json, 1)
    export = f("export.txt")
    export.write_text(_HEAD + _BLOCK + "Ratio of Total Structure Volume [%]    Relative dose [%]    Dose [cGy]\n"
                      "100 0 0\n0 2 100\n", encoding="utf-8")
    runs["export_columns_reordered"] = _script_run(cmp, export, good_json, 5)
    runs["missing_export_file"] = _script_run(cmp, f("missing_export.txt"), good_json)
    runs["missing_json_file"] = _script_run(cmp, ECLIPSE_FIXTURE, f("missing.json"))
    return {"parsed": parsed, "script": runs}


# ---------------------------------------------------------------------------------------------
# ingest-dicom --dry-run --json-out
# ---------------------------------------------------------------------------------------------

def _strip_paths(value):
    if isinstance(value, dict):
        return {k: _strip_paths(v) for k, v in value.items() if "path" not in k and "director" not in k}
    if isinstance(value, list):
        return [_strip_paths(v) for v in value]
    return value


def _json_floats(value):
    """float.hex for every float of a parsed JSON document (ints and strings unchanged)."""
    if isinstance(value, float):
        return value.hex()
    if isinstance(value, dict):
        return {k: _json_floats(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_json_floats(v) for v in value]
    return value


def build_cli_dry_run(tmp: Path) -> dict:
    """``ingest-dicom --dry-run --json-out`` on a synthetic Pelvis - Prostate plan set (paths removed)."""
    import pydicom.config as pc

    from dicom_ingest import cli as ingest_cli

    root = Path(tmp) / "in"
    z = plane_centers(5, 25, 4)
    sq10 = rect_xy((0, 0), (10, 10))
    rois = [
        RoiSpec(1, "SYNTHETIC_PTV_ROI", box_contours((0, 0, 15), (20, 20, 20), z_planes=z), interpreted_type="PTV"),
        RoiSpec(2, "Bladder", box_contours((18, 0, 15), (16, 10, 12), z_planes=z[1:4])),  # partly outside the grid
        RoiSpec(3, "Rectum", box_contours((-5, -5, 15), (6, 6, 8), z_planes=z[1:3])
                + [polygon_contour(sq10, 21.0, number_of_points=7)]),  # small (Dxcc None) plus one dropped contour
        RoiSpec(4, "PenileBulb", [ContourSpec(np.column_stack([rect_xy((0, 0), (10, 0.0)), np.full(4, z0)]))
                                  for z0 in z[:2]]),  # sliver: no samples
    ]
    dose = field_dose(lambda X, Y, Z: (300 + 5 * X + 3 * Y + 2 * Z) / 100, np.arange(-20.0, 20.1, 2.5),
                      np.arange(-20.0, 20.1, 2.5), np.arange(-5.0, 35.1, 2.5))
    build_plan_set(root, layout="dataprep", plan_number=1, rois=rois, dose=dose,
                   plan_kwargs={"dose_references": [DoseRef(roi_number=1)]})
    json_out = Path(tmp) / "out.json"
    saved = (pc.settings.reading_validation_mode, logging.getLogger("pydicom").level)
    out, err = io.StringIO(), io.StringIO()
    try:
        # main() calls logging.basicConfig and run_log adds a warnings filter: keep both out of the process state
        with (capture_log() as log, contextlib.redirect_stdout(out), contextlib.redirect_stderr(err),
              mock.patch("logging.basicConfig"), warnings.catch_warnings()):
            code = ingest_cli.main([str(root), "--template", "Pelvis - Prostate", "--dry-run", "--json-out",
                                    str(json_out)])
    finally:
        pc.settings.reading_validation_mode = saved[0]
        logging.getLogger("pydicom").setLevel(saved[1])
    doc = json.loads(json_out.read_text(encoding="utf-8"))
    return {"exit": code, "stdout": out.getvalue(), "stderr": err.getvalue(), "dvh_log": list(log),
            "json_out": _json_floats(_strip_paths(doc))}


# ---------------------------------------------------------------------------------------------
# Registry and file IO
# ---------------------------------------------------------------------------------------------

BUILDERS: dict[str, Callable[[Path], dict]] = {
    "compute_slot": build_compute_slot,
    "dose_grid": build_dose_grid,
    "accumulator": build_accumulator,
    "eclipse_parser": build_eclipse_parser,
    "cli_dry_run": build_cli_dry_run,
}


def write_golden(name: str, data: dict) -> None:
    GOLDEN_DIR.mkdir(parents=True, exist_ok=True)
    with open(golden_path(name), "w", encoding="utf-8", newline="\n") as fh:
        fh.write(dumps(data))
