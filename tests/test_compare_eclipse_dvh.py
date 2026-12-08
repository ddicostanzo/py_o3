"""Tests for scripts/compare_eclipse_dvh.py (AC16) on the synthetic Eclipse export fixture.

Expected values are hand-derived from the piecewise-linear curves in the fixture, not from the script.
"""

import codecs
import importlib.util
import json
import logging
import subprocess
import sys
import types
from pathlib import Path

import numpy as np
import pytest

from tests.eclipse_expected import OAR, PTV  # expected values of the fixture

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "compare_eclipse_dvh.py"
FIXTURE = ROOT / "tests" / "fixtures" / "SYNTHETIC_eclipse_dvh_export.txt"

_spec = importlib.util.spec_from_file_location("compare_eclipse_dvh", SCRIPT)
cmp = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(cmp)


def _slot(roi, objectives, metrics, slot_name=None, skip_reason=None):
    return {
        "slot_name": slot_name or roi,
        "roi_name": roi,
        "roi_number": 1,
        "group_name": "G",
        "objectives": list(objectives),
        "metrics": dict(metrics),
        "skip_reason": skip_reason,
    }


def _plan(ordinal, slots, dvh_status="ok"):
    return {"plan_ordinal": ordinal, "outcome": "dry-run written", "reasons": [], "dvh_status": dvh_status,
            "slots": slots}


def _good_slots():
    return [
        _slot("SYNTHETIC_PTV", PTV, PTV, slot_name="SYNTHETIC_PTV (Rx)"),
        _slot("SYNTHETIC_OAR", OAR, OAR, slot_name="SYNTHETIC_GROUP"),
    ]


def _write_json(tmp_path, plans, name="out.json", schema_version=1):
    path = tmp_path / name
    path.write_text(json.dumps({"schema_version": schema_version, "template": "T", "dry_run": True, "plans": plans}))
    return path


def _run(capsys, export, json_path, plan=1, pct="0.5", cgy="1", extra=()):
    code = cmp.main([str(export), str(json_path), "--plan", str(plan), "--tolerance-pct", pct,
                     "--tolerance-cgy", cgy, *extra])
    out = capsys.readouterr()
    return code, out.out, out.err


def _assert_no_header(*texts):
    for t in texts:
        assert "SYNTHETIC_PATIENT" not in t
        assert "SYNTHETIC_ID" not in t
        assert "SYNTHETIC_PLAN" not in t


def _export(tmp_path, body, name="export.txt"):
    path = tmp_path / name
    path.write_text("Patient Name: SYNTHETIC_PATIENT\nID: SYNTHETIC_ID\n\n" + body)
    return path


# ---------------------------------------------------------------- comparison and exit codes


class TestCompare:
    def test_all_pass(self, tmp_path, capsys):
        j = _write_json(tmp_path, [_plan(1, _good_slots())])
        code, out, err = _run(capsys, FIXTURE, j)
        assert code == 0, out
        assert "FAIL" not in out
        assert out.count("PASS") == len(PTV) + len(OAR)
        assert "D95%[cGy]" in out and "diff" in out
        _assert_no_header(out, err)

    def test_dose_difference_beyond_tolerance_fails(self, tmp_path, capsys):
        slots = _good_slots()
        slots[0]["metrics"]["D95%[cGy]"] = 4910.0 + 25.0  # json is 25 cGy above the Eclipse curve
        j = _write_json(tmp_path, [_plan(1, slots)])
        code, out, _ = _run(capsys, FIXTURE, j, cgy="10")
        assert code == 1
        fail_lines = [ln for ln in out.splitlines() if "FAIL" in ln]
        assert len(fail_lines) == 1 and "D95%[cGy]" in fail_lines[0] and "SYNTHETIC_PTV" in fail_lines[0]
        assert "25.0" in fail_lines[0]  # the difference is printed (json minus Eclipse)
        # the same difference passes with a looser tolerance
        code, out, _ = _run(capsys, FIXTURE, j, cgy="30")
        assert code == 0 and "FAIL" not in out

    def test_volume_percent_uses_tolerance_pct(self, tmp_path, capsys):
        slots = _good_slots()
        slots[1]["metrics"]["V3500cGy[%]"] = 5.0 + 1.5
        j = _write_json(tmp_path, [_plan(1, slots)])
        assert _run(capsys, FIXTURE, j, pct="1.0", cgy="1000")[0] == 1
        assert _run(capsys, FIXTURE, j, pct="2.0", cgy="1")[0] == 0  # the cGy tolerance is not used for V[%]

    def test_structure_volume_compared_once_per_roi(self, tmp_path, capsys):
        slots = _good_slots()
        slots[1]["total_volume_cc"] = 40.0 * 1.03  # 3 % above Eclipse's 40 cm3 (e.g. an end-cap difference)
        j = _write_json(tmp_path, [_plan(1, slots)])
        code, out, _ = _run(capsys, FIXTURE, j, pct="2.0", cgy="1")
        vol = [ln for ln in out.splitlines() if "structure volume" in ln]
        assert code == 1 and len(vol) == 1 and vol[0].startswith("FAIL") and "SYNTHETIC_OAR" in vol[0]
        code, out, _ = _run(capsys, FIXTURE, j, pct="4.0", cgy="1")
        assert code == 0 and "PASS  SYNTHETIC_OAR  structure volume" in out

    def test_summary_counts_unmatched_and_skipped(self, tmp_path, capsys):
        slots = _good_slots() + [_slot("SYNTHETIC_MISSING", [], {})]
        j = _write_json(tmp_path, [_plan(1, slots)])
        _, out, _ = _run(capsys, FIXTURE, j)
        assert "1 json slot(s) unmatched" in out.splitlines()[-1]

    def test_volume_cc_tolerance_is_percent_of_structure_volume(self, tmp_path, capsys):
        slots = _good_slots()
        slots[1]["metrics"]["V2000cGy[cc]"] = 52 / 3 + 0.8  # 2 % of the 40 cm3 structure
        j = _write_json(tmp_path, [_plan(1, slots)])
        assert _run(capsys, FIXTURE, j, pct="1.5", cgy="1")[0] == 1
        assert _run(capsys, FIXTURE, j, pct="2.5", cgy="1")[0] == 0

    def test_tolerance_cc_floors_the_structure_volume_tolerance(self, tmp_path, capsys):
        slots = _good_slots()
        slots[1]["total_volume_cc"] = 40.0 + 0.6  # 1.5 % above Eclipse's 40 cm3
        j = _write_json(tmp_path, [_plan(1, slots)])
        assert _run(capsys, FIXTURE, j, pct="1.0", cgy="1")[0] == 1  # 0.4 cc tolerance
        code, out, _ = _run(capsys, FIXTURE, j, pct="1.0", cgy="1", extra=("--tolerance-cc", "0.7"))
        assert code == 0 and "PASS  SYNTHETIC_OAR  structure volume" in out and "(tol 0.70 cc)" in out
        # a floor below the percent tolerance (2 % = 0.8 cc) does not tighten it
        code, out, _ = _run(capsys, FIXTURE, j, pct="2.0", cgy="1", extra=("--tolerance-cc", "0.1"))
        assert code == 0 and "(tol 0.80 cc)" in out

    def test_tolerance_cc_floors_the_volume_cc_metric_tolerance(self, tmp_path, capsys):
        slots = _good_slots()
        slots[1]["metrics"]["V2000cGy[cc]"] = 52 / 3 + 0.8  # 2 % of the 40 cm3 structure
        j = _write_json(tmp_path, [_plan(1, slots)])
        assert _run(capsys, FIXTURE, j, pct="1.5", cgy="1", extra=("--tolerance-cc", "0.7"))[0] == 1
        assert _run(capsys, FIXTURE, j, pct="1.5", cgy="1", extra=("--tolerance-cc", "0.9"))[0] == 0

    def test_tolerance_cc_does_not_touch_dose_or_percent_metrics(self, tmp_path, capsys):
        slots = _good_slots()
        slots[0]["metrics"]["D95%[cGy]"] = 4910.0 + 25.0
        slots[1]["metrics"]["V3500cGy[%]"] = 5.0 + 1.5
        j = _write_json(tmp_path, [_plan(1, slots)])
        code, out, _ = _run(capsys, FIXTURE, j, pct="1.0", cgy="10", extra=("--tolerance-cc", "100"))
        fails = [ln for ln in out.splitlines() if ln.startswith("FAIL")]
        assert code == 1 and len(fails) == 2
        assert any("D95%[cGy]" in ln for ln in fails) and any("V3500cGy[%]" in ln for ln in fails)

    def test_tolerance_cc_in_header_only_when_set(self, tmp_path, capsys):
        j = _write_json(tmp_path, [_plan(1, _good_slots())])
        _, out, _ = _run(capsys, FIXTURE, j)
        assert out.splitlines()[0] == "plan 1: tolerance 0.5 (percent / percentage points), 1.0 cGy"
        _, out, _ = _run(capsys, FIXTURE, j, extra=("--tolerance-cc", "0.15"))
        assert out.splitlines()[0] == ("plan 1: tolerance 0.5 (percent / percentage points), 1.0 cGy, "
                                       "at least 0.15 cc for volumes in cc")

    @pytest.mark.parametrize("value", ["-0.1", "nan", "inf", "x"])
    def test_bad_tolerance_cc_is_bad_input(self, tmp_path, capsys, value):
        j = _write_json(tmp_path, [_plan(1, _good_slots())])
        with pytest.raises(SystemExit) as exc:
            _run(capsys, FIXTURE, j, extra=("--tolerance-cc", value))
        assert exc.value.code == 2

    def test_dxcc_above_volume_none_matches_none_only(self, tmp_path, capsys):
        slots = _good_slots()
        j = _write_json(tmp_path, [_plan(1, slots)])
        code, out, _ = _run(capsys, FIXTURE, j)
        assert code == 0 and "n/a" in out
        slots[1]["metrics"]["D50cc[cGy]"] = 2000.0  # json has a value where Eclipse has none
        j = _write_json(tmp_path, [_plan(1, slots)], name="two.json")
        assert _run(capsys, FIXTURE, j)[0] == 1

    def test_unmatched_structures_listed_not_guessed(self, tmp_path, capsys):
        slots = _good_slots() + [_slot("SYNTHETIC_MISSING", ["DMean[cGy]"], {"DMean[cGy]": 100.0})]
        slots.append(_slot("synthetic_ptv", ["DMean[cGy]"], {"DMean[cGy]": 1.0}))  # near-miss spelling: no guess
        j = _write_json(tmp_path, [_plan(1, slots)])
        code, out, _ = _run(capsys, FIXTURE, j)
        assert code == 0  # the unmatched ones are not compared, so they cannot fail
        assert "SYNTHETIC_MISSING" in out and "synthetic_ptv" in out  # json slots with no export structure
        assert "SYNTHETIC_EXTRA" in out  # export structure no slot refers to
        assert out.count("DMean[cGy]") == 2  # only the two matched slots are compared

    def test_two_slots_for_one_roi_are_both_compared(self, tmp_path, capsys):
        slots = [_slot("SYNTHETIC_PTV", ["DMean[cGy]"], {"DMean[cGy]": 5000.0}, slot_name="SYNTHETIC_G"),
                 _slot("SYNTHETIC_PTV", ["DMean[cGy]"], {"DMean[cGy]": 5000.0}, slot_name="SYNTHETIC_PTV (Rx)")]
        j = _write_json(tmp_path, [_plan(1, slots)])
        code, out, _ = _run(capsys, FIXTURE, j)
        assert code == 0 and out.count("PASS") == 2

    def test_plan_selected_by_ordinal_not_position(self, tmp_path, capsys):
        bad = _good_slots()
        bad[0]["metrics"]["DMean[cGy]"] = 9000.0
        j = _write_json(tmp_path, [_plan(3, _good_slots()), _plan(1, bad)])
        assert _run(capsys, FIXTURE, j, plan=3)[0] == 0
        code, out, _ = _run(capsys, FIXTURE, j, plan=1)
        assert code == 1 and "FAIL" in out

    def test_unknown_plan_is_bad_input(self, tmp_path, capsys):
        j = _write_json(tmp_path, [_plan(1, _good_slots())])
        code, out, err = _run(capsys, FIXTURE, j, plan=2)
        assert code == 2 and "plan" in err
        _assert_no_header(out, err)

    def test_skipped_slots_are_listed_not_compared(self, tmp_path, capsys):
        slots = _good_slots() + [_slot("SYNTHETIC_EXTRA", ["DMean[cGy]"], {}, skip_reason="fixed reason")]
        j = _write_json(tmp_path, [_plan(1, slots)])
        code, out, _ = _run(capsys, FIXTURE, j)
        assert code == 0 and "not compared" in out and "SYNTHETIC_EXTRA" in out

    def test_nothing_compared_is_not_a_pass(self, tmp_path, capsys):
        slots = [_slot("SYNTHETIC_EXTRA", ["DMean[cGy]"], {}, skip_reason="fixed reason")]
        j = _write_json(tmp_path, [_plan(1, slots)])
        code, out, _ = _run(capsys, FIXTURE, j)
        assert code == 1 and "no metrics compared" in out

    def test_plan_without_dvh_is_bad_input(self, tmp_path, capsys):
        j = _write_json(tmp_path, [_plan(1, [], dvh_status="skipped")])
        code, _, err = _run(capsys, FIXTURE, j)
        assert code == 2 and "dvh_status" in err


class TestExportSummaryLines:
    """#12: the export's own Mean/Median/Max Dose lines are an independent check of the ingest's statistics."""

    def _slots(self, **ptv_stats):
        slots = _good_slots()
        slots[0].update(ptv_stats)
        slots[1].update(mean_dose=1975.0)  # the OAR block prints "Mean Dose [Gy]: 19.75"
        return slots

    def test_matching_mean_and_max_pass(self, tmp_path, capsys):
        j = _write_json(tmp_path, [_plan(1, self._slots(mean_dose=5000.0, max_dose=5100.0, median_dose=5000.0))])
        code, out, _ = _run(capsys, FIXTURE, j)
        assert code == 0, out
        stats = [ln for ln in out.splitlines() if " Dose " in ln and "export" in ln]
        assert stats == [
            "PASS  SYNTHETIC_PTV  export Mean Dose  json=5000.00  eclipse=5000.00  diff=+0.00 cGy  (tol 1.00 cGy)",
            "not compared  SYNTHETIC_PTV: the export's Median Dose line is missing (or not in cGy or Gy)",
            "PASS  SYNTHETIC_PTV  export Max Dose  json=5100.00  eclipse=5100.00  diff=+0.00 cGy  (tol 1.00 cGy)",
            "PASS  SYNTHETIC_OAR  export Mean Dose  json=1975.00  eclipse=1975.00  diff=+0.00 cGy  (tol 1.00 cGy)",
        ]  # the fixture has no Median line: said so, not silently skipped

    def test_export_mean_differing_from_the_json_fails(self, tmp_path, capsys):
        # the objectives still pass: a mean definition error in the ingest shows only against Eclipse's own line
        j = _write_json(tmp_path, [_plan(1, self._slots(mean_dose=4000.0))])
        code, out, _ = _run(capsys, FIXTURE, j)
        fails = [ln for ln in out.splitlines() if ln.startswith("FAIL")]
        assert code == 1
        assert fails == ["FAIL  SYNTHETIC_PTV  export Mean Dose  json=4000.00  eclipse=5000.00  diff=-1000.00 cGy  "
                         "(tol 1.00 cGy)"]

    def test_compared_once_per_structure(self, tmp_path, capsys):
        slots = self._slots(mean_dose=5000.0)
        slots.append(_slot("SYNTHETIC_PTV", ["DMean[cGy]"], {"DMean[cGy]": 5000.0}, slot_name="SYNTHETIC_G"))
        slots[-1]["mean_dose"] = 5000.0
        j = _write_json(tmp_path, [_plan(1, slots)])
        _, out, _ = _run(capsys, FIXTURE, j)
        assert out.count("SYNTHETIC_PTV  export Mean Dose") == 1

    def test_compared_from_the_first_slot_that_has_the_value(self, tmp_path, capsys):
        slots = _good_slots()  # the first SYNTHETIC_PTV slot has no mean_dose
        slots.append(_slot("SYNTHETIC_PTV", ["DMean[cGy]"], {"DMean[cGy]": 5000.0}, slot_name="SYNTHETIC_G"))
        slots[-1]["mean_dose"] = 4000.0
        j = _write_json(tmp_path, [_plan(1, slots)])
        code, out, _ = _run(capsys, FIXTURE, j)
        assert code == 1 and "FAIL  SYNTHETIC_PTV  export Mean Dose  json=4000.00" in out

    def test_relative_dose_statistics_are_reported_not_compared(self, tmp_path, capsys):
        export = _export(tmp_path, "Structure: SYNTHETIC_A\nVolume [cm³]: 10.0\nMean Dose [%]: 98.2\n\n"
                                   "Dose [cGy]    Ratio of Total Structure Volume [%]\n0 100\n100 0\n")
        slot = _slot("SYNTHETIC_A", ["DMean[cGy]"], {"DMean[cGy]": 50.0})
        slot["mean_dose"] = 50.0
        j = _write_json(tmp_path, [_plan(1, [slot])])
        code, out, _ = _run(capsys, export, j)
        assert code == 0
        assert "not compared  SYNTHETIC_A: the export's Mean Dose line is missing (or not in cGy or Gy)" in out

    def test_median_line_and_gy_units(self, tmp_path, capsys):
        export = _export(tmp_path, "Structure: SYNTHETIC_A\nVolume [cm³]: 10.0\nMedian Dose [Gy]: 0.5\n"
                                   "Max Dose [Gy]: abc\n\nDose [cGy]    Ratio of Total Structure Volume [%]\n"
                                   "0 100\n100 0\n")
        slot = _slot("SYNTHETIC_A", ["DMedian[cGy]"], {"DMedian[cGy]": 50.0})
        slot.update(median_dose=50.0, max_dose=100.0)
        j = _write_json(tmp_path, [_plan(1, [slot])])
        code, out, err = _run(capsys, export, j)
        assert code == 0, out
        assert "PASS  SYNTHETIC_A  export Median Dose  json=50.00  eclipse=50.00" in out
        assert "not compared  SYNTHETIC_A: the export's Max Dose line is not a number" in out
        _assert_no_header(out, err)


class TestEncoding:
    def _json(self, tmp_path):
        return _write_json(tmp_path, [_plan(1, _good_slots())])

    @pytest.mark.parametrize("encoding", ["utf-16", "utf-16-be-bom", "utf-8-sig"])
    def test_export_with_a_byte_order_mark_is_read(self, tmp_path, capsys, encoding):
        text = FIXTURE.read_text(encoding="utf-8")
        export = tmp_path / "e.txt"
        if encoding == "utf-16-be-bom":
            export.write_bytes(codecs.BOM_UTF16_BE + text.encode("utf-16-be"))
        else:
            export.write_text(text, encoding=encoding)  # utf-16 and utf-8-sig write a byte-order mark
        code, out, err = _run(capsys, export, self._json(tmp_path))
        assert code == 0, err
        assert out.count("PASS") == len(PTV) + len(OAR)

    @pytest.mark.parametrize("encoding", ["utf-16-le", "utf-16-be"])
    def test_utf16_without_a_byte_order_mark_is_refused_clearly(self, tmp_path, capsys, encoding):
        export = tmp_path / "e.txt"
        export.write_bytes(FIXTURE.read_text(encoding="utf-8").encode(encoding))
        code, out, err = _run(capsys, export, self._json(tmp_path))
        assert code == 2
        assert "UTF-16 without a byte-order mark" in err and "Structure" not in err
        _assert_no_header(out, err)

    @pytest.mark.parametrize("encoding", ["utf-32", "utf-32-be-bom"])
    def test_utf32_is_refused_clearly(self, tmp_path, capsys, encoding):
        text = FIXTURE.read_text(encoding="utf-8")
        export = tmp_path / "e.txt"
        export.write_bytes(text.encode("utf-32") if encoding == "utf-32"
                           else codecs.BOM_UTF32_BE + text.encode("utf-32-be"))
        code, out, err = _run(capsys, export, self._json(tmp_path))
        assert code == 2 and "UTF-32" in err
        _assert_no_header(out, err)

    def test_a_stray_nul_byte_in_utf8_is_still_read(self, tmp_path, capsys):
        export = tmp_path / "e.txt"
        export.write_bytes(FIXTURE.read_bytes().replace(b"\n", b"\n\x00", 1))  # a NUL in the ignored file header
        code, _, err = _run(capsys, export, self._json(tmp_path))
        assert code == 0, err


class TestRoundTrip:
    """#12: a real ``ingest-dicom --dry-run --json-out`` file against an export synthesized from the same dose."""

    def test_dry_run_json_out_matches_an_analytic_export(self, tmp_path, capsys, monkeypatch):
        import pydicom.config as pc

        from dicom_ingest import cli as ingest_cli
        from tests.dicom_ingest_fixtures import (
            DoseRef,
            RoiSpec,
            box_contours,
            build_plan_set,
            field_dose,
            plane_centers,
        )

        # 20 mm cube, dose 50 Gy + 0.5 Gy/mm in x: 4500 to 5500 cGy, uniform over the volume. Its cumulative DVH is
        # 100 % up to 4500 cGy falling linearly to 0 % at 5500 cGy; mean and median 5000, max 5500 cGy.
        monkeypatch.setitem(sys.modules, "sql.connection.mssql", types.SimpleNamespace(MSSQLConnection=None))
        monkeypatch.setattr(logging, "basicConfig", lambda *a, **k: None)
        saved = (pc.settings.reading_validation_mode, logging.getLogger("pydicom").level)
        root, j = tmp_path / "in", tmp_path / "out.json"
        rois = [RoiSpec(1, "SYNTHETIC_PTV_ROI", box_contours((0, 0, 15), (20, 20, 20), z_planes=plane_centers(5, 25, 4)),
                        interpreted_type="PTV")]
        axis = np.arange(-20.0, 20.1, 2.5)
        dose = field_dose(lambda X, Y, Z: 50.0 + 0.5 * X, axis, axis, np.arange(-5.0, 35.1, 2.5))
        build_plan_set(root, layout="dataprep", rois=rois, dose=dose,
                       plan_kwargs={"dose_references": [DoseRef(roi_number=1)]})
        try:
            assert ingest_cli.main([str(root), "--template", "Default", "--dry-run", "--json-out", str(j)]) == 0
        finally:
            pc.settings.reading_validation_mode = saved[0]
            logging.getLogger("pydicom").setLevel(saved[1])
        capsys.readouterr()
        export = _export(tmp_path, "Structure: SYNTHETIC_PTV_ROI\nVolume [cm³]: 8.0\nMax Dose [cGy]: 5500.0\n"
                                   "Mean Dose [cGy]: 5000.0\nMedian Dose [cGy]: 5000.0\n\n"
                                   "Dose [cGy]    Ratio of Total Structure Volume [%]\n0 100\n4500 100\n5500 0\n")
        # The ingest samples every 0.5 mm, one 25 cGy dose step in x, so its values sit up to half a step (12.5 cGy)
        # from the continuous curve (e.g. max 5487.5 against 5500).
        code, out, err = _run(capsys, export, j, pct="1", cgy="15")
        assert code == 0, out + err
        assert "FAIL" not in out
        n_objectives = len(json.loads(j.read_text(encoding="utf-8"))["plans"][0]["slots"][0]["objectives"])
        assert out.count("PASS") == n_objectives + 1 + 3  # objectives, structure volume, Mean/Median/Max lines
        assert "export Median Dose" in out and "export Max Dose" in out
        # a tolerance below the sampling step finds the discretisation, so the check is not vacuous
        assert _run(capsys, export, j, pct="1", cgy="5")[0] == 1


class TestBadInput:
    def test_absolute_volume_export_rejected_with_message(self, tmp_path, capsys):
        export = _export(tmp_path, "Structure: SYNTHETIC_A\nVolume [cm³]: 10.0\n\n"
                                   "Dose [cGy]    Volume [cm³]\n0 10\n100 0\n")
        j = _write_json(tmp_path, [_plan(1, _good_slots())])
        code, out, err = _run(capsys, export, j)
        assert code == 2 and "column header" in err
        _assert_no_header(out, err)

    def test_duplicate_structure_name_rejected(self, tmp_path, capsys):
        block = ("Structure: SYNTHETIC_A\nVolume [cm³]: 10.0\n\n"
                 "Dose [cGy]    Ratio of Total Structure Volume [%]\n0 100\n100 0\n\n")
        export = _export(tmp_path, block + block)
        j = _write_json(tmp_path, [_plan(1, _good_slots())])
        code, out, err = _run(capsys, export, j)
        assert code == 2 and "more than once" in err
        _assert_no_header(out, err)

    @pytest.mark.parametrize("content", ["not json", "[]", '{"schema_version": 2, "plans": []}',
                                         '{"schema_version": 1}'])
    def test_bad_json_out(self, tmp_path, capsys, content):
        j = tmp_path / "bad.json"
        j.write_text(content)
        code, out, err = _run(capsys, FIXTURE, j)
        assert code == 2
        _assert_no_header(out, err)

    def test_unreadable_files(self, tmp_path, capsys):
        j = _write_json(tmp_path, [_plan(1, _good_slots())])
        assert _run(capsys, tmp_path / "missing.txt", j)[0] == 2
        assert _run(capsys, FIXTURE, tmp_path / "missing.json")[0] == 2

    def test_unparseable_objective_in_json(self, tmp_path, capsys):
        slots = [_slot("SYNTHETIC_PTV", ["D95%"], {"D95%": 1.0})]
        j = _write_json(tmp_path, [_plan(1, slots)])
        assert _run(capsys, FIXTURE, j)[0] == 2

    def test_rejection_path_prints_no_header_values(self, tmp_path, capsys):
        export = _export(tmp_path, "Structure: SYNTHETIC_A\nVolume [cm³]: 10.0\n\n"
                                   "Dose [cGy]    Ratio of Total Structure Volume [%]\n0 SYNTHETIC_ID\n")
        j = _write_json(tmp_path, [_plan(1, _good_slots())])
        code, out, err = _run(capsys, export, j)
        assert code == 2
        _assert_no_header(out, err)


# ---------------------------------------------------------------- as a script


class TestScript:
    def _cmd(self, export, j, plan, pct="0.5", cgy="1"):
        return [sys.executable, str(SCRIPT), str(export), str(j), "--plan", str(plan),
                "--tolerance-pct", pct, "--tolerance-cgy", cgy]

    def test_exit_codes_and_no_files_written(self, tmp_path):
        bad = _good_slots()
        bad[0]["metrics"]["DMean[cGy]"] = 9000.0
        j = _write_json(tmp_path, [_plan(1, _good_slots()), _plan(2, bad)])
        before = sorted(p.name for p in tmp_path.iterdir())
        ok = subprocess.run(self._cmd(FIXTURE, j, 1), capture_output=True, text=True, cwd=tmp_path)
        fail = subprocess.run(self._cmd(FIXTURE, j, 2), capture_output=True, text=True, cwd=tmp_path)
        junk = tmp_path / "junk.txt"
        junk.write_text("nothing\n")
        rej = subprocess.run(self._cmd(junk, j, 1), capture_output=True, text=True, cwd=tmp_path)
        assert (ok.returncode, fail.returncode, rej.returncode) == (0, 1, 2), (ok.stderr, fail.stderr, rej.stderr)
        assert sorted(p.name for p in tmp_path.iterdir()) == sorted([*before, "junk.txt"])
        for r in (ok, fail, rej):
            _assert_no_header(r.stdout, r.stderr)

    def test_missing_tolerance_is_bad_input_and_quiet(self, tmp_path):
        j = _write_json(tmp_path, [_plan(1, _good_slots())])
        r = subprocess.run([sys.executable, str(SCRIPT), str(FIXTURE), str(j), "--plan", "1"],
                           capture_output=True, text=True)
        assert r.returncode == 2
        assert str(FIXTURE) not in r.stderr and str(j) not in r.stderr  # argparse would echo arguments
        assert "Traceback" not in r.stderr
