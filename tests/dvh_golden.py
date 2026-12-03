"""Golden DVH corpus (#55 task-01): byte-identity guard for the DVH core extraction.

Every builder runs a fixed, seeded list of synthetic cases through the DVH code and returns a JSON-able dict.
Floats are stored as ``float.hex()`` (numpy scalars get an ``np.<type>:`` prefix, so a refactor that leaks numpy
types shows up too); skip reasons, curve strings, error text and WARNING log lines are stored verbatim.

The JSON under ``tests/fixtures/dvh_golden/`` was generated on the unmodified baseline (98b0c0d) with
``DVH_GOLDEN_REGEN=1``. ``tests/test_dvh_golden.py`` compares exactly and never rewrites without that variable.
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
from pydicom import dcmread
from pydicom.uid import ExplicitVRBigEndian, JPEG2000Lossless

from dicom_ingest import dvh, templates
from dicom_ingest.o3_curve import cumulative_dvh_string
from dvh_core.accumulator import DoseAccumulator
from dvh_core.dose_grid import read_dose_grid
from dvh_core.eclipse import accumulator_from_curve, parse_eclipse_export
from dvh_core.metrics import MetricParseError, evaluate_metrics
from tests.dicom_ingest_fixtures import (
    ContourSpec,
    DoseRef,
    RoiSpec,
    box_contours,
    build_plan_set,
    build_rtdose,
    build_rtstruct,
    field_dose,
    plane_centers,
    polygon_contour,
    rect_xy,
    ring_contours,
    sphere_contours,
)

ROOT = Path(__file__).resolve().parents[1]
GOLDEN_DIR = ROOT / "tests" / "fixtures" / "dvh_golden"
ECLIPSE_FIXTURE = ROOT / "tests" / "fixtures" / "SYNTHETIC_eclipse_dvh_export.txt"
SCRIPT = ROOT / "scripts" / "compare_eclipse_dvh.py"
DVH_LOGGER = "dicom_ingest.dvh"
REGEN_ENV = "DVH_GOLDEN_REGEN"

D_METRICS = ["D100%[cGy]", "D95%[cGy]", "D50%[cGy]", "D5%[cGy]", "D1cc[cGy]", "D0.03cc[cGy]", "DMean[cGy]",
             "DMedian[cGy]"]
V_METRICS = ["V300cGy[%]", "V300cGy[cc]", "V500cGy[%]", "V500cGy[cc]", "V750cGy[%]", "V750cGy[cc]"]


# ---------------------------------------------------------------------------------------------
# Encoding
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


def _slot_case(contours, grid, objectives, ref):
    with capture_log() as log:
        result = dvh.compute_slot(contours, grid, list(objectives), ref)
    return {"ref": ref, "objectives": list(objectives), "result": enc(result), "log": list(log)}


def _flip_field(X, Y, Z):
    return (300 + 4 * X + 2.5 * Y + 6 * Z) / 100


def _tri_field(X, Y, Z):
    return (10 + X + 2 * (Y + 44) + 3 * Z) / 100


def build_compute_slot(tmp: Path) -> dict:
    """compute_slot (and read_roi_contours) on synthetic phantoms; dose kept low so curves stay short."""
    f = _Files(tmp)
    std = (_axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
    cube = _pts(box_contours((0, 0, 15), (30, 30, 30), 3.0))
    out: dict[str, dict] = {}

    g = _uniform(f, *std)
    out["box_uniform"] = _slot_case(cube, g, D_METRICS + V_METRICS, "slot #1")
    out["ring_uniform"] = _slot_case(_pts(ring_contours((0, 0, 15), (30, 30, 30), (10, 10, 30), 3.0)), g,
                                     ["DMean[cGy]", "D95%[cGy]"], "slot #2")
    planes = plane_centers(0, 30, 3)
    nested = _pts(ring_contours((0, 0, 15), (30, 30, 30), (20, 20, 30), 3.0, planes)
                  + box_contours((0, 0, 15), (8, 8, 30), z_planes=planes))
    out["island_in_hole"] = _slot_case(nested, g, ["DMean[cGy]"], "slot #3")
    out["fully_outside_grid"] = _slot_case(_pts(box_contours((200, 0, 15), (30, 30, 30))), g, ["DMean[cGy]"], "slot #4")
    out["no_contours"] = _slot_case([], g, ["DMean[cGy]"], "slot #5")
    sliver = np.column_stack([rect_xy((0, 0), (10, 0.0)), np.full(4, 5.0)])
    out["sliver_no_samples"] = _slot_case([sliver, sliver + [0, 0, 3]], g, ["DMean[cGy]"], "slot #6")
    out["dxcc_above_volume"] = _slot_case(cube, g, ["D100cc[cGy]", "D30cc[cGy]", "D95%[cGy]"], "slot #7")
    out["single_plane_multi_frame"] = _slot_case(
        [box_contours((0, 0, 15), (20, 20, 3), z_planes=[15.0])[0].points], g, D_METRICS, "slot #8")
    big = polygon_contour(rect_xy((0, 0), (20, 20)), 10.001).points
    small = polygon_contour(rect_xy((14, 0), (5, 20)), 10.004).points
    top = polygon_contour(rect_xy((0, 0), (20, 20)), 13.0).points
    bottom = polygon_contour(rect_xy((0, 0), (20, 20)), 7.0).points
    out["planes_within_0p01_mm"] = _slot_case([bottom, big, small, top], g, ["DMean[cGy]"], "slot #9")
    two = _pts(box_contours((-8, 0, 15), (10, 10, 30), z_planes=planes) + box_contours((8, 0, 15), (10, 10, 30), z_planes=planes))
    out["two_islands_one_plane"] = _slot_case(two, g, ["DMean[cGy]"], "slot #10")

    g = _grid(f, lambda X, Y, Z: (100 + 250 * (X + 15)) / 100, *std)
    out["template_objectives_x_gradient"] = _slot_case(cube, g, all_template_objectives(), "slot #11")
    out["sphere_x_gradient"] = _slot_case(_pts(sphere_contours((0, 0, 15), 12.0, plane_spacing=2.0)), g,
                                          D_METRICS, "slot #12")

    g = _uniform(f, _axis(-25, 0, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
    out["half_outside_grid"] = _slot_case(cube, g, ["V500cGy[%]", "V500cGy[cc]", "D95%[cGy]", "D20cc[cGy]"], "slot #13")
    g = _uniform(f, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 15, 3))
    out["planes_above_grid"] = _slot_case(cube, g, ["DMean[cGy]"], "slot #14")

    g = _uniform(f, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), [4.5])
    out["multi_plane_single_frame"] = _slot_case(cube, g, ["DMean[cGy]"], "slot #15")
    out["single_plane_single_frame"] = _slot_case(
        [box_contours((0, 0, 4.5), (10, 10, 3), z_planes=[4.5])[0].points], g, ["DMean[cGy]"], "slot #16")

    g = _grid(f, lambda X, Y, Z: (200 + 10 * Z) / 100, _axis(-20, 20, 2.5), _axis(-20, 20, 2.5), _axis(-3, 13, 1))
    sq = rect_xy((0, 0), (20, 20))
    out["uneven_plane_spacing"] = _slot_case([np.column_stack([sq, np.full(4, z)]) for z in (0.0, 2.0, 8.0)], g,
                                             D_METRICS, "slot #17")

    flip_box = _pts(box_contours((6, -4, 14), (20, 16, 20), plane_spacing=4.0))
    flip_obj = ["DMean[cGy]", "DMedian[cGy]", "D95%[cGy]", "D5%[cGy]", "D100%[cGy]", "V390cGy[%]", "V390cGy[cc]"]
    for label, layout in [("unflipped", {}), ("flip_x", {"flip_x": True}), ("flip_y", {"flip_y": True}),
                          ("flip_xy", {"flip_x": True, "flip_y": True}), ("descending", {"descending": True}),
                          ("flip_xy_descending", {"flip_x": True, "flip_y": True, "descending": True}),
                          ("absolute_offsets_descending", {"descending": True, "offsets": "absolute"})]:
        g = _grid(f, _flip_field, _axis(-8, 20, 2), _axis(-16, 8, 2), _axis(0, 28, 2), **layout)
        out[f"grid_{label}"] = _slot_case(flip_box, g, flip_obj, "slot #18")

    g = _grid(f, _tri_field, _axis(1, 29, 1), _axis(-44, -6, 1), _axis(11, 61, 1))
    tri = []
    for z in plane_centers(15, 55, 4.0):
        s = 1 - (z - 15) / 80
        tri.append(np.column_stack([np.array([[5, -40], [5 + 20 * s, -40], [5, -40 + 30 * s]]), np.full(3, z)]))
    out["tapered_triangle_xyz_gradient"] = _slot_case(tri, g, D_METRICS, "slot #19")

    g = _uniform(f, _axis(-25, 0, 2.5), _axis(-20, 20, 2.5), _axis(-3, 33, 3))
    out["half_outside_grid_no_ref"] = _slot_case(cube, g, ["D20cc[cGy]", "DMean[cGy]"], "")
    g = _uniform(f, *std)
    two_point = np.array([[0.0, 0.0, 6.0], [5.0, 5.0, 6.0]])
    out["short_contour_mixed_with_good"] = _slot_case([two_point, *cube, two_point[:1]], g, ["DMean[cGy]"], "slot #23")
    out["short_contours_only"] = _slot_case([two_point], g, ["DMean[cGy]"], "slot #24")
    for label, objective in [("percent_above_100", "D101%[cGy]"), ("unsupported", "DMax[cGy]")]:
        try:
            dvh.compute_slot(cube, g, ["DMean[cGy]", objective], "slot #25")
        except MetricParseError as exc:
            out[f"metric_parse_error_{label}"] = {"error": type(exc).__name__, "message": str(exc)}

    # read_roi_contours: unusable CLOSED_PLANAR contours are dropped (and logged); other types are ignored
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
        with capture_log() as log:
            contours = dvh.read_roi_contours(ds, number, ref)
        case = {"ref": ref, "roi_number": number, "contours": enc(contours), "log": list(log)}
        case["compute"] = _slot_case(contours, g, ["DMean[cGy]", "D95%[cGy]"], ref)
        out[f"read_roi_contours_{label}"] = case
    return out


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


def _acc_case(doses, weights, chunks) -> dict:
    acc = DoseAccumulator()
    for d, w in zip(np.array_split(np.asarray(doses, float), chunks),
                    np.array_split(np.asarray(weights, float), chunks), strict=True):
        acc.add(d, w)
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
        "curve": cumulative_dvh_string(acc),
    }


def build_accumulator(tmp: Path | None = None) -> dict:  # noqa: ARG001 - same signature as the other builders
    """Seeded random and edge-case sample sets, chunked, through every DoseAccumulator query."""
    out: dict[str, dict] = {}
    for seed, chunks in zip(range(11, 16), (1, 3, 7, 10, 2), strict=True):
        rng = np.random.default_rng(seed)
        n = 2000 + 1000 * (seed - 11)
        doses = rng.uniform(0, 1500, n)
        if seed % 2:
            doses[: n // 4] = np.round(doses[: n // 4], 1)  # values on 0.1 cGy bin edges
        weights = rng.uniform(0.0005, 0.02, n)
        weights[::17] = 0.0  # zero-weight samples are ignored
        out[f"random_seed_{seed}"] = _acc_case(doses, weights, chunks)
    out["dyadic"] = _acc_case(np.random.default_rng(1).integers(0, 8000, 3000) / 8.0,
                              np.random.default_rng(2).integers(1, 64, 3000) / 16.0, 4)
    out["point_masses"] = _acc_case([100.0, 200.0, 300.0, 400.0], [1.0] * 4, 2)
    out["uniform_dose"] = _acc_case(np.full(5, 500.04), [0.0123, 0.5, 0.3333333, 1.7, 0.001], 2)
    out["near_uniform_large_dose"] = _acc_case([1000.0, 1001.0, 1000.5, 1000.25], [1.0, 1.0, 2.0, 1.0], 2)
    out["zero_dose"] = _acc_case([0.0, 0.0], [1.0, 1.0], 1)
    out["ramp"] = _acc_case((np.arange(20_000) + 0.5) / 20_000 * 800.0, np.full(20_000, 10.0 / 20_000), 5)
    return out


# ---------------------------------------------------------------------------------------------
# Eclipse export parser (scripts/compare_eclipse_dvh.py)
# ---------------------------------------------------------------------------------------------

ECLIPSE_OBJECTIVES = ["D95%[cGy]", "D50%[cGy]", "D5%[cGy]", "D100%[cGy]", "D10cc[cGy]", "D50cc[cGy]", "DMean[cGy]",
                      "DMedian[cGy]", "V2000cGy[%]", "V3500cGy[%]", "V2000cGy[cc]", "V4950cGy[%]", "V5050cGy[%]",
                      "V5000cGy[cc]"]
_HEAD = "Patient Name: SYNTHETIC_PATIENT\nID: SYNTHETIC_ID\n\n"
_BLOCK = "Structure: SYNTHETIC_A\nVolume [cm³]: 10.0\n\n"
_PCT = "Dose [cGy]    Ratio of Total Structure Volume [%]\n"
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


def _eclipse_slot(roi, metrics, slot_name=None, total=None, skip_reason=None):
    return {"slot_name": slot_name or roi, "roi_name": roi, "roi_number": 1, "group_name": "G",
            "objectives": list(metrics), "metrics": dict(metrics), "total_volume_cc": total, "skip_reason": skip_reason}


def build_eclipse_parser(tmp: Path) -> dict:
    """parse_export and curve_accumulator on the synthetic export, plus the script's output on bad and good input."""
    cmp = load_compare_script()
    f = _Files(tmp)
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

    ptv = {"D95%[cGy]": 4910.0, "D50%[cGy]": 5000.0, "DMean[cGy]": 5000.0, "V5000cGy[cc]": 50.0}
    oar = {"D95%[cGy]": 1062.5, "D50cc[cGy]": None, "V2000cGy[%]": 130 / 3, "DMean[cGy]": 1990.0}
    plans = [
        {"plan_ordinal": 1, "outcome": "dry-run written", "reasons": [], "dvh_status": "ok",
         "slots": [_eclipse_slot("SYNTHETIC_PTV", ptv, "SYNTHETIC_PTV (Rx)", 100.2),
                   _eclipse_slot("SYNTHETIC_OAR", oar, "SYNTHETIC_GROUP", 41.0),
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


def golden_path(name: str) -> Path:
    return GOLDEN_DIR / f"{name}.json"


def dumps(data) -> str:
    """Canonical golden text. Key order is kept (not sorted) and bools print as true/false, so a reordered dict or
    a bool that became an int changes the text."""
    return json.dumps(data, indent=1, ensure_ascii=True) + "\n"


def load_golden_text(name: str) -> str:
    with open(golden_path(name), encoding="utf-8") as fh:
        return fh.read()


def load_golden(name: str) -> dict:
    return json.loads(load_golden_text(name))


def write_golden(name: str, data: dict) -> None:
    GOLDEN_DIR.mkdir(parents=True, exist_ok=True)
    with open(golden_path(name), "w", encoding="utf-8", newline="\n") as fh:
        fh.write(dumps(data))
