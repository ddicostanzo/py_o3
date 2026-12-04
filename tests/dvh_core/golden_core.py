"""Core half of the golden DVH corpus (#55): inputs and encoders that need only ``dvh_core`` and the core fixtures.

``tests/dvh_golden.py`` (adapter and CLI) builds the committed golden JSON from these same inputs, and
``tests/dvh_core/test_golden_core.py`` checks the ``dvh_core`` API against that JSON. Keeping one source for the
inputs means the two cannot drift apart. Floats are encoded with ``float.hex()``; numpy scalars carry an
``np.<type>:`` prefix. All data is synthetic (SYNTHETIC_ identifiers); no paths or UIDs are stored.
"""
from __future__ import annotations

import json
import math
import os
from collections.abc import Callable, Iterator
from pathlib import Path

import numpy as np
from pydicom import dcmread
from pydicom.uid import ExplicitVRBigEndian, JPEG2000Lossless

from dvh_core.accumulator import DoseAccumulator
from dvh_core.dose_grid import read_dose_grid
from dvh_core.eclipse import accumulator_from_curve, parse_eclipse_export
from dvh_core.metrics import evaluate_metrics
from tests.dvh_core_fixtures import (
    ContourSpec,
    RoiSpec,
    box_contours,
    build_rtdose,
    build_rtstruct,
    field_dose,
    plane_centers,
    polygon_contour,
    rect_xy,
    ring_contours,
    sphere_contours,
)

ROOT = Path(__file__).resolve().parents[2]
GOLDEN_DIR = ROOT / "tests" / "fixtures" / "dvh_golden"
ECLIPSE_FIXTURE = ROOT / "tests" / "fixtures" / "SYNTHETIC_eclipse_dvh_export.txt"
REGEN_ENV = "DVH_GOLDEN_REGEN"

# Floats in the golden JSON may differ in the last bits between numpy releases (2.2.x on Python 3.10 vs 2.5.x on
# 3.13) and even between machines on the same numpy (numpy picks CPU-dependent SIMD paths; seen on GitHub runners in
# rt_dvh). So by default every float must match within GOLDEN_ULPS units in the last place and everything else
# exactly (#104). DVH_GOLDEN_EXACT=1 makes the comparison byte-exact text, for checking a regeneration on the machine
# that wrote the files.
EXACT_ENV = "DVH_GOLDEN_EXACT"
GOLDEN_EXACT = os.environ.get(EXACT_ENV) == "1"
GOLDEN_ULPS = 64

D_METRICS = ["D100%[cGy]", "D95%[cGy]", "D50%[cGy]", "D5%[cGy]", "D1cc[cGy]", "D0.03cc[cGy]", "DMean[cGy]",
             "DMedian[cGy]"]
V_METRICS = ["V300cGy[%]", "V300cGy[cc]", "V500cGy[%]", "V500cGy[cc]", "V750cGy[%]", "V750cGy[cc]"]


# ---------------------------------------------------------------------------------------------
# Encoding and golden file IO
# ---------------------------------------------------------------------------------------------

def enc(value):
    """JSON-able, exact form of ``value``: float.hex for floats, verbatim strings, type-tagged numpy scalars."""
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, np.bool_):
        return f"np.bool:{bool(value)}"
    if isinstance(value, np.integer):
        return f"np.{type(value).__name__}:{int(value)}"
    if isinstance(value, np.floating):
        return f"np.{type(value).__name__}:{float(value).hex()}"
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return value.hex()
    if isinstance(value, np.ndarray):
        return {"dtype": str(value.dtype), "shape": list(value.shape),
                "values": [enc(v) for v in value.ravel().tolist()]}
    if isinstance(value, dict):
        return {str(k): enc(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [enc(v) for v in value]
    raise TypeError(f"cannot encode {type(value).__name__}")


def golden_path(name: str) -> Path:
    return GOLDEN_DIR / f"{name}.json"


def dumps(data) -> str:
    """Canonical golden text. Key order is kept (not sorted) and bools print as true/false, so a reordered dict or
    a bool that became an int changes the text."""
    return json.dumps(data, indent=1, ensure_ascii=True) + "\n"


def _hex(value: str) -> tuple[str, float] | None:
    """Split an encoded float (``"0x1.8p+1"`` or ``"np.float64:0x1.8p+1"``) into (prefix, value).

    Only the canonical ``float.hex()`` text counts as a float, so verbatim strings such as ``"ROI: Face"`` (which
    ``float.fromhex`` would also accept) stay exact.
    """
    prefix, _, body = value.rpartition(":")
    try:
        number = float.fromhex(body)
    except ValueError:
        return None
    return (prefix, number) if number.hex() == body else None


def _close(got, want) -> bool:
    if type(got) is not type(want):
        return False
    if isinstance(got, dict):
        return list(got) == list(want) and all(_close(got[k], want[k]) for k in got)
    if isinstance(got, list):
        return len(got) == len(want) and all(_close(a, b) for a, b in zip(got, want, strict=True))
    if isinstance(got, str) and got != want:
        a, b = _hex(got), _hex(want)
        if a is None or b is None or a[0] != b[0]:
            return False
        if not (math.isfinite(a[1]) and math.isfinite(b[1])) or math.copysign(1.0, a[1]) != math.copysign(1.0, b[1]):
            return False
        return abs(a[1] - b[1]) <= GOLDEN_ULPS * float(np.spacing(max(abs(a[1]), abs(b[1]))))
    return got == want


def max_ulps(got, want) -> float:
    """Largest float difference between ``got`` and ``want`` in units in the last place (0.0 when none differ).

    Walks the parts of the two documents that line up; used only in failure messages, so a mismatch elsewhere is the
    job of ``golden_equal``.
    """
    got, want = json.loads(dumps(got)), json.loads(dumps(want))
    worst = 0.0

    def walk(a, b):
        nonlocal worst
        if isinstance(a, dict) and isinstance(b, dict):
            for k in a.keys() & b.keys():
                walk(a[k], b[k])
        elif isinstance(a, list) and isinstance(b, list):
            for x, y in zip(a, b, strict=False):
                walk(x, y)
        elif isinstance(a, str) and isinstance(b, str) and a != b:
            x, y = _hex(a), _hex(b)
            if x is not None and y is not None and x[0] == y[0]:
                if not (math.isfinite(x[1]) and math.isfinite(y[1])):
                    worst = math.inf
                else:
                    worst = max(worst, abs(x[1] - y[1]) / float(np.spacing(max(abs(x[1]), abs(y[1])))))

    walk(got, want)
    return worst


def golden_report(got, want) -> str:
    """Failure-message detail: the largest float difference found, against the ULP limit."""
    return f"max float difference {max_ulps(got, want):g} ULP (limit {GOLDEN_ULPS}; {EXACT_ENV}={int(GOLDEN_EXACT)})"


def golden_equal(got, want, *, exact: bool | None = None) -> bool:
    """``got`` (encoded) matches the golden ``want``: floats within ``GOLDEN_ULPS`` ULP and everything else exact.

    With ``DVH_GOLDEN_EXACT=1`` (or ``exact=True``) the comparison is byte-exact text instead. ``exact`` overrides
    the environment; the tolerance tests use it to check both modes.
    """
    if GOLDEN_EXACT if exact is None else exact:
        return dumps(got) == dumps(want)
    return _close(json.loads(dumps(got)), json.loads(dumps(want)))


def load_golden_text(name: str) -> str:
    with open(golden_path(name), encoding="utf-8") as fh:
        return fh.read()


def load_golden(name: str) -> dict:
    return json.loads(load_golden_text(name))


class _Files:
    """Unique file names inside one scratch directory."""

    def __init__(self, root: Path):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.n = 0

    def __call__(self, stem: str) -> Path:
        self.n += 1
        return self.root / f"{self.n:03d}_{stem}"


def _axis(lo, hi, step):
    return np.arange(lo, hi + step / 2, step)


# ---------------------------------------------------------------------------------------------
# DVH computation inputs (compute_slot golden)
# ---------------------------------------------------------------------------------------------

def _grid(files: _Files, field: Callable, xs, ys, zs, **layout):
    path = files("rtdose")
    build_rtdose(path, **field_dose(field, xs, ys, zs, **layout))
    res = read_dose_grid(path)
    assert res.grid is not None, res.reason
    return res.grid


def _uniform(files, xs, ys, zs, cgy=750.0, **layout):
    return _grid(files, lambda X, Y, Z: np.full_like(X, cgy / 100.0), xs, ys, zs, **layout)


def _pts(specs):
    return [c.points for c in specs]


def _flip_field(X, Y, Z):
    return (300 + 4 * X + 2.5 * Y + 6 * Z) / 100


def _tri_field(X, Y, Z):
    return (10 + X + 2 * (Y + 44) + 3 * Z) / 100


def compute_cases(tmp: Path, template_objectives: list[str]) -> Iterator[tuple]:
    """The compute_slot golden inputs, in golden key order.

    Yields ``("slot", label, contours, grid, objectives, ref)``, ``("parse_error", label, contours, grid, objectives,
    ref)`` or ``("roi", label, rtstruct, roi_number, ref, grid, objectives)``. ``template_objectives`` is every
    objective of every shipped template (the adapter reads the templates; the core test takes it from the JSON).
    """
    f = _Files(tmp)
    std = (_axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
    cube = _pts(box_contours((0, 0, 15), (30, 30, 30), 3.0))

    g = _uniform(f, *std)
    yield "slot", "box_uniform", cube, g, D_METRICS + V_METRICS, "slot #1"
    yield ("slot", "ring_uniform", _pts(ring_contours((0, 0, 15), (30, 30, 30), (10, 10, 30), 3.0)), g,
           ["DMean[cGy]", "D95%[cGy]"], "slot #2")
    planes = plane_centers(0, 30, 3)
    nested = _pts(ring_contours((0, 0, 15), (30, 30, 30), (20, 20, 30), 3.0, planes)
                  + box_contours((0, 0, 15), (8, 8, 30), z_planes=planes))
    yield "slot", "island_in_hole", nested, g, ["DMean[cGy]"], "slot #3"
    yield "slot", "fully_outside_grid", _pts(box_contours((200, 0, 15), (30, 30, 30))), g, ["DMean[cGy]"], "slot #4"
    yield "slot", "no_contours", [], g, ["DMean[cGy]"], "slot #5"
    sliver = np.column_stack([rect_xy((0, 0), (10, 0.0)), np.full(4, 5.0)])
    yield "slot", "sliver_no_samples", [sliver, sliver + [0, 0, 3]], g, ["DMean[cGy]"], "slot #6"
    yield "slot", "dxcc_above_volume", cube, g, ["D100cc[cGy]", "D30cc[cGy]", "D95%[cGy]"], "slot #7"
    yield ("slot", "single_plane_multi_frame", [box_contours((0, 0, 15), (20, 20, 3), z_planes=[15.0])[0].points], g,
           D_METRICS, "slot #8")
    big = polygon_contour(rect_xy((0, 0), (20, 20)), 10.001).points
    small = polygon_contour(rect_xy((14, 0), (5, 20)), 10.004).points
    top = polygon_contour(rect_xy((0, 0), (20, 20)), 13.0).points
    bottom = polygon_contour(rect_xy((0, 0), (20, 20)), 7.0).points
    yield "slot", "planes_within_0p01_mm", [bottom, big, small, top], g, ["DMean[cGy]"], "slot #9"
    two = _pts(box_contours((-8, 0, 15), (10, 10, 30), z_planes=planes)
               + box_contours((8, 0, 15), (10, 10, 30), z_planes=planes))
    yield "slot", "two_islands_one_plane", two, g, ["DMean[cGy]"], "slot #10"

    g = _grid(f, lambda X, Y, Z: (100 + 250 * (X + 15)) / 100, *std)
    yield "slot", "template_objectives_x_gradient", cube, g, list(template_objectives), "slot #11"
    yield ("slot", "sphere_x_gradient", _pts(sphere_contours((0, 0, 15), 12.0, plane_spacing=2.0)), g, D_METRICS,
           "slot #12")

    g = _uniform(f, _axis(-25, 0, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
    yield "slot", "half_outside_grid", cube, g, ["V500cGy[%]", "V500cGy[cc]", "D95%[cGy]", "D20cc[cGy]"], "slot #13"
    g = _uniform(f, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 15, 3))
    yield "slot", "planes_above_grid", cube, g, ["DMean[cGy]"], "slot #14"

    g = _uniform(f, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), [4.5])
    yield "slot", "multi_plane_single_frame", cube, g, ["DMean[cGy]"], "slot #15"
    yield ("slot", "single_plane_single_frame", [box_contours((0, 0, 4.5), (10, 10, 3), z_planes=[4.5])[0].points], g,
           ["DMean[cGy]"], "slot #16")

    g = _grid(f, lambda X, Y, Z: (200 + 10 * Z) / 100, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 13, 1))
    sq = rect_xy((0, 0), (20, 20))
    yield ("slot", "uneven_plane_spacing", [np.column_stack([sq, np.full(4, z)]) for z in (0.0, 2.0, 8.0)], g,
           D_METRICS, "slot #17")

    flip_box = _pts(box_contours((6, -4, 14), (20, 16, 20), plane_spacing=4.0))
    flip_obj = ["DMean[cGy]", "DMedian[cGy]", "D95%[cGy]", "D5%[cGy]", "D100%[cGy]", "V390cGy[%]", "V390cGy[cc]"]
    for label, layout in [("unflipped", {}), ("flip_x", {"flip_x": True}), ("flip_y", {"flip_y": True}),
                          ("flip_xy", {"flip_x": True, "flip_y": True}), ("descending", {"descending": True}),
                          ("flip_xy_descending", {"flip_x": True, "flip_y": True, "descending": True}),
                          ("absolute_offsets_descending", {"descending": True, "offsets": "absolute"})]:
        g = _grid(f, _flip_field, _axis(-8, 20, 2), _axis(-16, 8, 2), _axis(0, 28, 2), **layout)
        yield "slot", f"grid_{label}", flip_box, g, flip_obj, "slot #18"

    g = _grid(f, _tri_field, _axis(1, 29, 1), _axis(-44, -6, 1), _axis(11, 61, 1))
    tri = []
    for z in plane_centers(15, 55, 4.0):
        s = 1 - (z - 15) / 80
        tri.append(np.column_stack([np.array([[5, -40], [5 + 20 * s, -40], [5, -40 + 30 * s]]), np.full(3, z)]))
    yield "slot", "tapered_triangle_xyz_gradient", tri, g, D_METRICS, "slot #19"

    g = _uniform(f, _axis(-25, 0, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
    yield "slot", "half_outside_grid_no_ref", cube, g, ["D20cc[cGy]", "DMean[cGy]"], ""
    g = _uniform(f, *std)
    two_point = np.array([[0.0, 0.0, 6.0], [5.0, 5.0, 6.0]])
    yield "slot", "short_contour_mixed_with_good", [two_point, *cube, two_point[:1]], g, ["DMean[cGy]"], "slot #23"
    yield "slot", "short_contours_only", [two_point], g, ["DMean[cGy]"], "slot #24"
    for label, objective in [("percent_above_100", "D101%[cGy]"), ("unsupported", "DMax[cGy]")]:
        yield "parse_error", f"metric_parse_error_{label}", cube, g, ["DMean[cGy]", objective], "slot #25"

    # read_roi_contours: unusable CLOSED_PLANAR contours are dropped (and reported); other types are ignored
    good = box_contours((0, 0, 15), (20, 20, 12), plane_spacing=3.0)
    sq10 = rect_xy((0, 0), (10, 10))
    pts = np.column_stack([sq10, np.full(4, 30.0)])
    bad = [polygon_contour(sq10, 24.0, number_of_points=7), polygon_contour(sq10, 27.0, empty_data=True),
           ContourSpec(np.column_stack([sq10, [5.0, 5.0, 5.0, 8.0]])), ContourSpec(pts, geometric_type="OPEN_PLANAR"),
           ContourSpec(pts[:1], geometric_type="POINT"), ContourSpec(pts[:2])]
    rs = f("rtstruct")
    build_rtstruct(rs, [RoiSpec(4, "SYNTHETIC_ROI_A", good + bad), RoiSpec(5, "SYNTHETIC_ROI_B", bad[:2])])
    ds = dcmread(rs)
    g = _uniform(f, *std)
    for label, number, ref in [("mixed", 4, "slot #20"), ("mixed_no_ref", 4, ""), ("all_bad", 5, "slot #21"),
                               ("missing_roi", 99, "slot #22")]:
        yield "roi", f"read_roi_contours_{label}", ds, number, ref, g, ["DMean[cGy]", "D95%[cGy]"]

    # #10 edge cases (added after the baseline; every case above is unchanged)
    g = _uniform(f, *std)
    straddle = [bottom, polygon_contour(rect_xy((0, 0), (20, 20)), 10.004).points,
                polygon_contour(rect_xy((14, 0), (5, 20)), 10.006).points, top]
    yield "slot", "planes_straddling_0p01_mm_bin", straddle, g, ["DMean[cGy]"], "slot #26"
    g = _uniform(f, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), [0.0])
    sq20 = rect_xy((0, 0), (20, 20))
    near = [np.column_stack([sq20, np.full(4, z)]) for z in (0.004, 3.0)]
    yield "slot", "single_frame_plane_within_tolerance", near, g, ["DMean[cGy]"], "slot #27"


# ---------------------------------------------------------------------------------------------
# read_dose_grid
# ---------------------------------------------------------------------------------------------

def _cube(frames=3, rows=4, cols=5):
    return np.arange(frames * rows * cols, dtype=float).reshape(frames, rows, cols) * 0.01


_PROBES = np.array([[0.0, 0.0, 0.0], [1.3, 2.7, 1.1], [3.9, 5.1, 4.4], [-1.0, 0.0, 0.0], [2.0, 3.0, 2.5],
                    [6.5, 4.5, 3.75], [10.0, 20.0, 30.0], [4.0, 22.0, 27.5]])


def _grid_case(res) -> dict:
    if res.grid is None:
        return {"reason": res.reason}
    g = res.grid
    return {"reason": res.reason, "x": enc(g.x), "y": enc(g.y), "z": enc(g.z), "pixel_spacing": enc(g.pixel_spacing),
            "dose_cgy": enc(g.dose_cgy), "contains": [bool(v) for v in g.contains(_PROBES)],
            "sample": enc(g.sample(_PROBES))}


def build_dose_grid(tmp: Path) -> dict:
    """Every read_dose_grid rejection reason plus the accepted pixel and offset variants."""
    f = _Files(tmp)

    def build(**kw):
        kw.setdefault("dose_grid_scaling", 0.01)
        dose = kw.pop("dose_gy", None)
        path = f("rtdose")
        build_rtdose(path, _cube() if dose is None else dose, **kw)
        return path

    out: dict[str, dict] = {}
    junk = f("junk_file")
    junk.write_bytes(b"not dicom at all")
    out["unreadable_garbage"] = _grid_case(read_dose_grid(junk))
    out["unreadable_missing"] = _grid_case(read_dose_grid(f("missing_file")))
    for label, kw in [("summation_beam", {"summation_type": "BEAM"}), ("dose_type_error", {"dose_type": "ERROR"}),
                      ("units_relative", {"dose_units": "RELATIVE"}), ("units_foo", {"dose_units": "FOO"}),
                      ("orientation_oblique", {"orientation": (0.8660254, 0.5, 0, -0.5, 0.8660254, 0)}),
                      ("orientation_sagittal", {"orientation": (0, 1, 0, 0, 0, -1)}),
                      ("orientation_swapped", {"orientation": (0, 1, 0, 1, 0, 0)}),
                      ("offsets_length_mismatch", {"frame_offsets": [0, 2.5]}),
                      ("offsets_duplicate", {"frame_offsets": [0, 2.5, 2.5]}),
                      ("absolute_offsets_flipped_x", {"image_position": (0, 0, 30), "orientation": (-1, 0, 0, 0, 1, 0),
                                                      "frame_offsets": [30, 32.5, 35]}),
                      ("absolute_offsets_first_mismatch", {"image_position": (0, 0, 30), "frame_offsets": [7, 9.5, 12]}),
                      ("pixel_length_padded", {"pixel_byte_delta": 2}),
                      ("pixel_length_truncated", {"pixel_byte_delta": -4})]:
        out[label] = _grid_case(read_dose_grid(build(**kw)))
    high = _cube() * 0.0
    high[0, 0, 0] = 1500.0
    out["dose_range_above_max"] = _grid_case(read_dose_grid(build(dose_gy=high, dose_grid_scaling=0.05)))

    def edited(edit, **kw):
        ds = dcmread(build(**kw))
        edit(ds)
        return _grid_case(read_dose_grid(ds))

    def negative(ds):
        ds.PixelRepresentation = 1
        raw = bytearray(ds.PixelData)
        raw[0:2] = b"\xff\xff"
        ds.PixelData = bytes(raw)

    out["dose_range_negative"] = edited(negative, dose_gy=_cube() * 0.0, bits_allocated=16)
    out["scaling_missing"] = edited(lambda ds: delattr(ds, "DoseGridScaling"))
    out["scaling_zero"] = edited(lambda ds: setattr(ds, "DoseGridScaling", "0"))
    out["orientation_missing"] = edited(lambda ds: delattr(ds, "ImageOrientationPatient"))
    out["geometry_missing_ipp"] = edited(lambda ds: delattr(ds, "ImagePositionPatient"))
    out["geometry_zero_rows"] = edited(lambda ds: setattr(ds, "Rows", 0))
    out["offsets_missing_multiframe"] = edited(lambda ds: delattr(ds, "GridFrameOffsetVector"))
    out["pixel_missing"] = edited(lambda ds: delattr(ds, "PixelData"))
    out["pixel_format_spp2"] = edited(lambda ds: setattr(ds, "SamplesPerPixel", 2))
    out["pixel_format_compressed"] = edited(lambda ds: setattr(ds.file_meta, "TransferSyntaxUID", JPEG2000Lossless))
    out["pixel_format_bits12"] = edited(lambda ds: setattr(ds, "BitsAllocated", 12))

    # accepted variants
    out["u32_relative"] = _grid_case(read_dose_grid(build()))
    out["u16_scaling_0p002"] = _grid_case(read_dose_grid(build(bits_allocated=16, dose_grid_scaling=0.002,
                                                                pixel_spacing=(2.0, 3.0))))
    out["effective_dose_type"] = _grid_case(read_dose_grid(build(dose_type="EFFECTIVE")))
    out["flipped_x_relative"] = _grid_case(read_dose_grid(build(image_position=(10, 20, 30), pixel_spacing=(2, 3),
                                                                 orientation=(-1, 0, 0, 0, 1, 0),
                                                                 frame_offsets=[0, 2.5, 5])))
    out["flipped_xy_relative"] = _grid_case(read_dose_grid(build(image_position=(10, 20, 30),
                                                                  orientation=(-1, 0, 0, 0, -1, 0),
                                                                  frame_offsets=[0, 2.5, 5])))
    out["absolute_offsets"] = _grid_case(read_dose_grid(build(image_position=(0, 0, 30), frame_offsets=[30, 32.5, 35])))
    out["descending_frames"] = _grid_case(read_dose_grid(build(
        dose_gy=np.stack([np.full((2, 2), k * 10.0) for k in range(3)]), image_position=(0, 0, 20),
        frame_offsets=[20, 10, 0])))
    out["single_frame"] = _grid_case(read_dose_grid(build(dose_gy=_cube(1, 3, 3), frame_offsets=[0])))

    def single_frame_no_offsets(ds):
        del ds.GridFrameOffsetVector

    out["single_frame_no_offsets"] = edited(single_frame_no_offsets, dose_gy=_cube(1, 3, 3), frame_offsets=[0])

    def signed32(ds):
        ds.PixelRepresentation = 1

    out["i32"] = edited(signed32)

    def big_endian(ds):
        values = np.frombuffer(ds.PixelData, dtype="<u4")
        ds.file_meta.TransferSyntaxUID = ExplicitVRBigEndian
        ds.PixelData = values.astype(">u4").tobytes()

    out["u32_big_endian"] = edited(big_endian)

    def big_endian_16(ds):
        values = np.frombuffer(ds.PixelData, dtype="<u2")
        ds.file_meta.TransferSyntaxUID = ExplicitVRBigEndian
        ds.PixelData = values.astype(">u2").tobytes()

    out["u16_big_endian"] = edited(big_endian_16, bits_allocated=16)
    out["i16"] = edited(signed32, bits_allocated=16)

    def signed8(ds):
        ds.BitsAllocated, ds.BitsStored, ds.HighBit, ds.PixelRepresentation = 8, 8, 7, 1
        ds.PixelData = bytes(range(0, 54, 2)) + b"\0"

    out["i8_pad_byte"] = edited(signed8, dose_gy=_cube(3, 3, 3), bits_allocated=16)

    def eight_bit(extra: bytes):
        def edit(ds):
            ds.BitsAllocated, ds.BitsStored, ds.HighBit = 8, 8, 7
            ds.PixelData = bytes(range(27)) + extra
        return edit

    out["u8_odd_length_exact"] = edited(eight_bit(b""), dose_gy=_cube(3, 3, 3), bits_allocated=16)
    out["u8_odd_length_pad_byte"] = edited(eight_bit(b"\0"), dose_gy=_cube(3, 3, 3), bits_allocated=16)
    out["u8_odd_length_two_extra"] = edited(eight_bit(b"\0\0"), dose_gy=_cube(3, 3, 3), bits_allocated=16)

    def list_tags(ds):
        ds.PixelSpacing = [2.0, 4.0]
        ds.ImagePositionPatient = [1.0, 2.0, 3.0]
        ds.ImageOrientationPatient = [1, 0, 0, 0, 1, 0]
        ds.GridFrameOffsetVector = [0.0, 2.5, 5.0]

    out["list_valued_tags"] = edited(list_tags)

    def field(x, y, z):
        return 10 + 0.3 * x + 0.7 * y + 1.1 * z + 5.0 * np.exp(-(((x - 3) / 2) ** 2 + ((y - 10) / 3) ** 2 + ((z - 2) / 2) ** 2))

    axes = (np.arange(0, 10, 2.0), np.arange(0, 15, 3.0), np.arange(0, 8, 2.0))
    for label, layout in [("field_plain", {}), ("field_flip_x_descending", {"flip_x": True, "descending": True}),
                          ("field_flip_xy", {"flip_x": True, "flip_y": True}),
                          ("field_absolute_descending", {"descending": True, "offsets": "absolute"})]:
        path = f("rtdose")
        build_rtdose(path, **field_dose(field, *axes, **layout))
        out[label] = _grid_case(read_dose_grid(path))
    return out


# ---------------------------------------------------------------------------------------------
# DoseAccumulator
# ---------------------------------------------------------------------------------------------

ACC_OBJECTIVES = ["D100%[cGy]", "D99.5%[cGy]", "D98%[cGy]", "D95%[cGy]", "D50%[cGy]", "D2%[cGy]", "D0%[cGy]",
                  "D0.03cc[cGy]", "D1cc[cGy]", "D5cc[cGy]", "D1000cc[cGy]", "DMean[cGy]", "DMedian[cGy]",
                  "V0cGy[%]", "V100cGy[%]", "V250.5cGy[%]", "V700cGy[cc]", "V1000cGy[%]", "V1000cGy[cc]",
                  "V1499.9cGy[cc]", "V5000cGy[%]"]
ACC_DOSES = [0.0, 0.05, 0.1, 3.0, 99.95, 100.0, 250.05, 777.77, 1000.0, 1499.99]
ACC_VOLUMES_CC = [0.0, 0.001, 0.03, 0.5, 1.0, 2.5, 10.0]
ACC_PERCENTS = [0.0, 0.5, 1.0, 33.3, 50.0, 66.7, 99.0, 100.0]


def accumulator_from_samples(doses, weights, chunks) -> DoseAccumulator:
    acc = DoseAccumulator()
    for d, w in zip(np.array_split(np.asarray(doses, float), chunks),
                    np.array_split(np.asarray(weights, float), chunks), strict=True):
        acc.add(d, w)
    return acc


def acc_core_case(acc: DoseAccumulator, chunks: int) -> dict:
    """Every accumulator query of one golden case except the O3 curve string."""
    total = acc.total_volume_cc
    return {
        "chunks": chunks,
        "stats": enc({"minimum": acc.minimum, "maximum": acc.maximum, "mean": acc.mean, "stdev": acc.stdev,
                      "median": acc.median, "total_volume_cc": total, "sum_w": acc.sum_w, "sum_wd": acc.sum_wd,
                      "sum_wd2": acc.sum_wd2, "histogram_bytes": acc.histogram_bytes, "empty": acc.empty}),
        "metrics": enc(evaluate_metrics(ACC_OBJECTIVES, acc)),
        "volume_at_dose_cc": enc([acc.volume_at_dose_cc(d) for d in ACC_DOSES]),
        "volume_at_dose_pct": enc([acc.volume_at_dose_pct(d) for d in ACC_DOSES]),
        "dose_at_volume_cc": enc([acc.dose_at_volume_cc(v * total / 10.0) for v in ACC_VOLUMES_CC]
                                 + [acc.dose_at_volume_cc(total * 1.5)]),
        "dose_at_volume_pct": enc([acc.dose_at_volume_pct(p) for p in ACC_PERCENTS]),
    }


def accumulator_cases() -> Iterator[tuple[str, list | np.ndarray, list | np.ndarray, int]]:
    """Seeded random and edge-case sample sets ``(label, doses, weights, chunks)``, in golden key order."""
    for seed, chunks in zip(range(11, 16), (1, 3, 7, 10, 2), strict=True):
        rng = np.random.default_rng(seed)
        n = 2000 + 1000 * (seed - 11)
        doses = rng.uniform(0, 1500, n)
        if seed % 2:
            doses[: n // 4] = np.round(doses[: n // 4], 1)  # values on 0.1 cGy bin edges
        weights = rng.uniform(0.0005, 0.02, n)
        weights[::17] = 0.0  # zero-weight samples are ignored
        yield f"random_seed_{seed}", doses, weights, chunks
    yield "dyadic", *(np.random.default_rng(1).integers(0, 8000, 3000) / 8.0,
                              np.random.default_rng(2).integers(1, 64, 3000) / 16.0, 4)
    yield "point_masses", *([100.0, 200.0, 300.0, 400.0], [1.0] * 4, 2)
    yield "uniform_dose", *(np.full(5, 500.04), [0.0123, 0.5, 0.3333333, 1.7, 0.001], 2)
    yield "near_uniform_large_dose", *([1000.0, 1001.0, 1000.5, 1000.25], [1.0, 1.0, 2.0, 1.0], 2)
    yield "zero_dose", *([0.0, 0.0], [1.0, 1.0], 1)
    yield "ramp", *((np.arange(20_000) + 0.5) / 20_000 * 800.0, np.full(20_000, 10.0 / 20_000), 5)


# ---------------------------------------------------------------------------------------------
# Eclipse export parser
# ---------------------------------------------------------------------------------------------

ECLIPSE_OBJECTIVES = ["D95%[cGy]", "D50%[cGy]", "D5%[cGy]", "D100%[cGy]", "D10cc[cGy]", "D50cc[cGy]", "DMean[cGy]",
                      "DMedian[cGy]", "V2000cGy[%]", "V3500cGy[%]", "V2000cGy[cc]", "V4950cGy[%]", "V5050cGy[%]",
                      "V5000cGy[cc]"]
_HEAD = "Patient Name: SYNTHETIC_PATIENT\nID: SYNTHETIC_ID\n\n"
_BLOCK = "Structure: SYNTHETIC_A\nVolume [cm³]: 10.0\n\n"
_PCT = "Dose [cGy]    Ratio of Total Structure Volume [%]\n"


def eclipse_parsed() -> dict:
    """parse_eclipse_export and accumulator_from_curve on the synthetic export (eclipse_parser golden "parsed")."""
    structures = parse_eclipse_export(ECLIPSE_FIXTURE.read_text(encoding="utf-8"))
    parsed = {}
    for s in structures:
        acc = accumulator_from_curve(s)
        parsed[s.name] = {
            "volume_cc": enc(s.volume_cc), "dose_cgy": enc(s.dose_cgy), "volume_pct": enc(s.volume_pct),
            "stats": enc({"minimum": acc.minimum, "maximum": acc.maximum, "mean": acc.mean, "stdev": acc.stdev,
                          "median": acc.median, "total_volume_cc": acc.total_volume_cc, "sum_w": acc.sum_w,
                          "sum_wd": acc.sum_wd, "sum_wd2": acc.sum_wd2}),
            "metrics": enc(evaluate_metrics(ECLIPSE_OBJECTIVES, acc)),
        }
    covered = parse_eclipse_export(_BLOCK.replace("10.0", "100.0") + _PCT + "0 80\n1000 80\n2000 0\n")[0]
    acc = accumulator_from_curve(covered)
    parsed["covered_80_pct"] = {"total_volume_cc": enc(acc.total_volume_cc),
                                "metrics": enc(evaluate_metrics(ECLIPSE_OBJECTIVES, acc))}

    return parsed
