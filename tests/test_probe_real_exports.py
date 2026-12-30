"""Tests for scripts/probe_real_exports.py on synthetic inputs: the facts it reports and what it never prints."""

import codecs
import importlib.util
import subprocess
import sys
import warnings
from pathlib import Path

import numpy as np
import pydicom
import pytest
from pydicom import config as pydicom_config
from rt_dvh.testing import phantoms

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "probe_real_exports.py"
FIXTURE = ROOT / "tests" / "fixtures" / "SYNTHETIC_eclipse_dvh_export.txt"

_spec = importlib.util.spec_from_file_location("probe_real_exports", SCRIPT)
probe = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(probe)


def _run(*args):
    return subprocess.run([sys.executable, str(SCRIPT), *map(str, args)], capture_output=True, text=True)


def _assert_no_identifiers(text: str, *extra: str):
    assert "SYNTHETIC" not in text
    for value in extra:
        assert value not in text, value


# --- export ------------------------------------------------------------------------------------------------------

def test_export_reports_format_facts_and_no_values():
    out = "\n".join(probe.probe_export(FIXTURE.read_bytes()))
    assert "encoding: UTF-8 (no BOM)" in out
    assert "structure blocks: 3" in out
    for label in ("Structure: 3", "Volume [cm³]: 3", "Mean Dose [cGy]: 1", "Mean Dose [Gy]: 1", "Max Dose [cGy]: 1"):
        assert f"  {label}\n" in out + "\n", label
    assert "[1] spaces (runs of 4-4): Relative dose [%] | Dose [cGy] | Ratio of Total Structure Volume [%]" in out
    assert "[1] spaces (runs of 4-4): Dose [Gy] | Ratio of Total Structure Volume [%]" in out
    assert "[1] spaces (runs of 4-4): Dose [cGy] | Ratio of Total Structure Volume [%]" in out
    assert "rt_dvh parse: ok, 3 structures" in out
    assert "table rows per block: min 2, median 4, max 5" in out
    _assert_no_identifiers(out, "5000.0", "19.75", "100.0")


@pytest.mark.parametrize("bom, codec, label", [
    (codecs.BOM_UTF16_LE, "utf-16-le", "UTF-16-LE with BOM"),
    (codecs.BOM_UTF16_BE, "utf-16-be", "UTF-16-BE with BOM"),
    (codecs.BOM_UTF8, "utf-8", "UTF-8 with BOM"),
])
def test_export_detects_a_byte_order_mark(bom, codec, label):
    text = FIXTURE.read_text(encoding="utf-8").replace("\n", "\r\n")
    out = "\n".join(probe.probe_export(bom + text.encode(codec)))
    assert f"encoding: {label}" in out
    assert "line endings: CRLF" in out and "LF only 0" in out
    assert "rt_dvh parse: ok, 3 structures" in out


def test_export_flags_utf16_without_a_bom():
    out = probe.probe_export(FIXTURE.read_text(encoding="utf-8").encode("utf-16-le"))
    assert out[1].startswith("encoding: UTF-16 without BOM")
    _assert_no_identifiers("\n".join(out))


def test_export_withholds_labels_and_columns_with_digits_and_reports_a_parse_failure_by_block():
    text = FIXTURE.read_text(encoding="utf-8").replace(
        "Course: SYNTHETIC_COURSE\nVolume [cm³]: 40.0", "Course: SYNTHETIC_COURSE\nField 12345: 40.0\nVolume [cm³]: 40.0"
    ).replace("Dose [Gy]    Ratio", "Dose [Gy]    Volume [cm³]    Col 7    Ratio")
    out = "\n".join(probe.probe_export(text.encode("utf-8")))
    assert "Dose [Gy] | Volume [cm³] | <withheld> | Ratio of Total Structure Volume [%]" in out
    assert "withheld labels or columns: 2 (where: why [blocks]; text never shown)" in out
    assert "  block label: digit [1]" in out
    assert "  table column 3: digit [1]" in out
    assert "rt_dvh parse: FAILED at block 2: unsupported column header" in out
    _assert_no_identifiers(out, "12345", "Field", "Col 7")


def test_export_names_unexpected_characters_by_code_point_only():
    nbsp = chr(0xA0)
    text = FIXTURE.read_text(encoding="utf-8").replace("Ratio of Total", "Ratio" + nbsp + "of Total")
    out = "\n".join(probe.probe_export(text.encode("utf-8")))
    assert "table column 3: U+00A0 NO-BREAK SPACE [1]" in out
    assert "table column 2: U+00A0 NO-BREAK SPACE [2]" in out
    assert "Ratio" + nbsp not in out
    assert "rt_dvh parse: FAILED at block 1: unsupported column header" in out  # rt_dvh needs plain spaces


def test_export_splits_single_space_separated_known_columns():
    text = FIXTURE.read_text(encoding="utf-8").replace("]    ", "] ")
    out = "\n".join(probe.probe_export(text.encode("utf-8")))
    assert "[1] spaces (runs of 1-1): Relative dose [%] | Dose [cGy] | Ratio of Total Structure Volume [%]" in out
    assert "[1] spaces (runs of 1-1): Dose [Gy] | Ratio of Total Structure Volume [%]" in out
    assert "withheld labels or columns: 0" in out
    assert "rt_dvh parse: ok, 3 structures" in out


@pytest.mark.parametrize("line, sep, cols", [
    ("Dose [cGy] Ratio of Total Structure Volume [%]", "spaces (runs of 1-1)",
     ["Dose [cGy]", "Ratio of Total Structure Volume [%]"]),
    ("Dose [cGy]  Volume [cm³]   Ratio of Total Structure Volume [%]",
     "spaces (runs of 2-3), other text split on 2+ spaces only (ambiguous)",
     ["Dose [cGy]", "Volume [cm³]", "Ratio of Total Structure Volume [%]"]),
    ("Dose [cGy] Col A  Col B", "spaces (runs of 1-2), other text split on 2+ spaces only (ambiguous)",
     ["Dose [cGy]", "Col A", "Col B"]),
    ("Dose [cGy]Ratio of Total Structure Volume [%]", "spaces (runs of 0-0)",
     ["Dose [cGy]", "Ratio of Total Structure Volume [%]"]),
    ("Dose [cGy]", "none (one column)", ["Dose [cGy]"]),
    ("Dose [cGy]\tRatio of Total Structure Volume [%]", "tab", ["Dose [cGy]", "Ratio of Total Structure Volume [%]"]),
])
def test_split_header_uses_rt_dvh_column_names(line, sep, cols):
    assert probe._split_header(line) == (sep, cols)


# --- rtstruct ----------------------------------------------------------------------------------------------------

def _rtstruct(tmp_path):
    flat = phantoms.box_contours((0, 0, 6), (20, 20, 12), plane_spacing=3.0)
    jitter = [phantoms.polygon_contour(phantoms.rect_xy((x, 0), (4, 4)), z)
              for x, z in ((-10, 0.0), (0, 0.04), (10, 0.08))]
    jitter += [phantoms.polygon_contour(phantoms.rect_xy((0, 0), (4, 4)), z) for z in (3.0, 6.0)]
    tilted = phantoms.polygon_contour(phantoms.rect_xy((0, 0), (4, 4)), 0.0)
    tilted.points[0, 2] = 0.5
    rois = [phantoms.RoiSpec(7, "SYNTHETIC_FLAT", flat), phantoms.RoiSpec(11, "SYNTHETIC_JITTER", jitter),
            phantoms.RoiSpec(13, "SYNTHETIC_TILT", [tilted, *phantoms.box_contours((0, 0, 3), (4, 4, 6))])]
    built = phantoms.build_rtstruct(tmp_path / "probe_input_file", rois)
    return built, pydicom.dcmread(built.path)


def test_rtstruct_tolerances_come_from_rt_dvh():
    assert (probe.PLANE_TOL_MM, probe.PLANAR_TOL_MM) == (0.05, 0.01)


def test_rtstruct_reports_split_slices_dropped_contours_and_spacing(tmp_path):
    built, ds = _rtstruct(tmp_path)
    out = probe.probe_rtstruct(ds, slice_gap_mm=0.2)
    rows = {int(ln.split()[0]): ln.split() for ln in out[3:-1]}
    # roi contours closed_planar dropped spread slices planes split span spacing wide
    assert rows[1][1:4] == ["4", "4", "0"] and rows[1][5:8] == ["4", "4", "0"]
    assert rows[1][9] == "3.000/3.000/3.000"
    assert rows[2][5:8] == ["3", "4", "1"] and float(rows[2][8]) == pytest.approx(0.08)
    assert rows[3][3] == "1" and float(rows[3][4]) == pytest.approx(0.5)
    assert out[-1] == ("summary: largest in-slice span 0.0800 mm (roi 2); slices split by rt_dvh grouping: 1 in 1 "
                       "ROIs; contours dropped as unusable: 1")
    _assert_no_identifiers("\n".join(out), built.sop_instance_uid, built.frame_of_reference_uid, str(tmp_path))


def test_rtstruct_counts_xor_contours_as_closed_planar(tmp_path):
    _, ds = _rtstruct(tmp_path)
    expected = probe.probe_rtstruct(ds, slice_gap_mm=0.2)
    for roi in ds.ROIContourSequence:
        for item in roi.ContourSequence:
            item.ContourGeometricType = "CLOSEDPLANAR_XOR"
    assert probe.probe_rtstruct(ds, slice_gap_mm=0.2) == expected


def test_rtstruct_cli_prints_no_identifiers(tmp_path):
    built, _ = _rtstruct(tmp_path)
    r = _run("rtstruct", built.path)
    assert r.returncode == 0, r.stderr
    _assert_no_identifiers(r.stdout + r.stderr, built.sop_instance_uid, built.patient_id, str(tmp_path), "probe_input_file")


def test_rtstruct_cli_keeps_pydicom_diagnostics_off_stderr(tmp_path):
    """pydicom warns on lazy access, quoting the value (here an unknown SpecificCharacterSet); none of it leaks."""
    built, ds = _rtstruct(tmp_path)
    ds.SpecificCharacterSet = "SYNTHETIC_BOGUS"
    previous = pydicom_config.settings.writing_validation_mode
    pydicom_config.settings.writing_validation_mode = pydicom_config.IGNORE
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")  # building the bad file is not under test
            ds.save_as(built.path, enforce_file_format=True)
    finally:
        pydicom_config.settings.writing_validation_mode = previous
    code = ("import sys, pydicom; d = pydicom.dcmread(sys.argv[1]); "
            "c = d.ROIContourSequence[0].ContourSequence[0]; c.ContourGeometricType; c.ContourData")
    control = subprocess.run([sys.executable, "-c", code, str(built.path)], capture_output=True, text=True)
    assert "SYNTHETIC_BOGUS" in control.stderr  # the file really is noisy: the warning quotes the value
    r = _run("rtstruct", built.path)
    assert r.returncode == 0 and r.stderr == ""
    _assert_no_identifiers(r.stdout)


def test_export_cli_runs_on_the_fixture():
    r = _run("export", FIXTURE)
    assert r.returncode == 0, r.stderr
    _assert_no_identifiers(r.stdout + r.stderr)


@pytest.mark.parametrize("make, message", [
    (lambda p: p / "missing", "cannot read the file as DICOM"),
    (lambda p: (p / "not_dicom").write_bytes(b"plain") or p / "not_dicom", "cannot read the file as DICOM"),
])
def test_rtstruct_bad_input_is_fixed_text(tmp_path, make, message):
    r = _run("rtstruct", make(tmp_path))
    assert r.returncode == 2 and r.stderr.strip() == f"Error: {message}" and not r.stdout


def test_rtstruct_refuses_other_modalities(tmp_path):
    built = phantoms.build_rtdose(tmp_path / "rd", np.zeros((2, 2, 2)))
    r = _run("rtstruct", built.path)
    assert r.returncode == 2 and r.stderr.strip() == "Error: not an RTSTRUCT (Modality is not RTSTRUCT)"


def test_export_missing_file_is_fixed_text(tmp_path):
    r = _run("export", tmp_path / "missing.txt")
    assert r.returncode == 2 and r.stderr.strip() == "Error: cannot read the export file"


@pytest.mark.parametrize("kind, target", [("rtstruct", "probe_rtstruct"), ("export", "probe_export")])
def test_any_error_after_reading_is_reduced_to_its_class_name(tmp_path, monkeypatch, capsys, kind, target):
    """Lazy DICOM conversion or a malformed file can raise with raw values in the message; none of it is printed."""
    def boom(*_args):
        raise ValueError("SYNTHETIC_RAW_VALUE")

    path = _rtstruct(tmp_path)[0].path if kind == "rtstruct" else FIXTURE
    monkeypatch.setattr(probe, target, boom)
    assert probe.main([kind, str(path)]) == 2
    captured = capsys.readouterr()
    assert captured.out == "" and captured.err == "Error: probe failed (ValueError)\n"
