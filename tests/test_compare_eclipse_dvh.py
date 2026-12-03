"""Tests for scripts/compare_eclipse_dvh.py (AC16) on the synthetic Eclipse export fixture.

Expected values are hand-derived from the piecewise-linear curves in the fixture, not from the script.
"""

import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pytest

from dvh_core.eclipse import ExportError, accumulator_from_curve, parse_eclipse_export
from dvh_core.metrics import parse_metric

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "compare_eclipse_dvh.py"
FIXTURE = ROOT / "tests" / "fixtures" / "SYNTHETIC_eclipse_dvh_export.txt"

_spec = importlib.util.spec_from_file_location("compare_eclipse_dvh", SCRIPT)
cmp = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(cmp)

# SYNTHETIC_PTV: 100 cm3; cGy; 100% to 4900, 50% at 5000, 0% at 5100.
PTV = {
    "D95%[cGy]": 4910.0,
    "D50%[cGy]": 5000.0,
    "D5%[cGy]": 5090.0,
    "V4950cGy[%]": 75.0,
    "V5050cGy[%]": 25.0,
    "V5000cGy[cc]": 50.0,
    "DMean[cGy]": 5000.0,
    "DMedian[cGy]": 5000.0,
    "D100%[cGy]": 4900.0,
}
# SYNTHETIC_OAR: 40 cm3; Gy columns; 100% to 1000 cGy, 60% at 1500, 10% at 3000, 0% at 4000 (asymmetric on purpose).
OAR = {
    "D95%[cGy]": 1062.5,
    "D50%[cGy]": 1800.0,
    "D5%[cGy]": 3500.0,
    "V2000cGy[%]": 130 / 3,
    "V3500cGy[%]": 5.0,
    "V2000cGy[cc]": 52 / 3,
    "D10cc[cGy]": 2550.0,
    "D50cc[cGy]": None,  # 50 cc is above the 40 cc structure
    "DMean[cGy]": 1975.0,
    "DMedian[cGy]": 1800.0,
}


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


# ---------------------------------------------------------------- parser


class TestParseExport:
    def test_fixture_structures_and_units(self):
        structs = parse_eclipse_export(FIXTURE.read_text(encoding="utf-8"))
        assert [s.name for s in structs] == ["SYNTHETIC_PTV", "SYNTHETIC_OAR", "SYNTHETIC_EXTRA"]
        ptv, oar, _ = structs
        assert ptv.volume_cc == 100.0 and oar.volume_cc == 40.0
        # the three-column block: dose is the Dose column, never the Relative dose column
        assert list(ptv.dose_cgy) == [0.0, 4900.0, 5000.0, 5100.0]
        assert list(ptv.volume_pct) == [100.0, 100.0, 50.0, 0.0]
        # Gy is converted to cGy
        assert list(oar.dose_cgy) == [0.0, 1000.0, 1500.0, 3000.0, 4000.0]

    @pytest.mark.parametrize("header", [
        "Dose [cGy]    Volume [cm³]",
        "Dose [cGy]    Ratio of Total Structure Volume [cm³]",
        "Dose [Sv]    Ratio of Total Structure Volume [%]",
        "Relative dose [%]    Ratio of Total Structure Volume [%]",
        "Dose [cGy]    Ratio of Total Structure Volume [%]    Extra",
    ])
    def test_rejects_other_headers(self, header):
        text = f"Structure: SYNTHETIC_A\nVolume [cm³]: 10.0\n\n{header}\n0 100\n10 0\n"
        with pytest.raises(ExportError, match="column header"):
            parse_eclipse_export(text)

    def test_rejects_no_structure_block(self):
        with pytest.raises(ExportError, match="Structure"):
            parse_eclipse_export("Patient Name: SYNTHETIC_PATIENT\nDose [cGy]    Ratio of Total Structure Volume [%]\n")

    def test_rejects_block_without_table(self):
        with pytest.raises(ExportError, match="no DVH table"):
            parse_eclipse_export("Structure: SYNTHETIC_A\nVolume [cm³]: 10.0\n")

    def test_rejects_missing_volume_line(self):
        with pytest.raises(ExportError, match="Volume"):
            parse_eclipse_export("Structure: SYNTHETIC_A\n\nDose [cGy]    Ratio of Total Structure Volume [%]\n0 100\n10 0\n")

    @pytest.mark.parametrize("rows", [
        "0 0\n10 50\n20 100\n",      # differential-looking: volume rises
        "0 100\n10 50\n10 0\n",      # dose not strictly increasing
        "0 100\n5 abc\n",            # not a number
        "0 100 7\n10 0 7\n",         # wrong column count
        "0 100\n",                   # a single row
        "0 150\n10 0\n",             # above 100 %
    ])
    def test_rejects_bad_rows(self, rows):
        text = ("Structure: SYNTHETIC_A\nVolume [cm³]: 10.0\n\n"
                f"Dose [cGy]    Ratio of Total Structure Volume [%]\n{rows}")
        with pytest.raises(ExportError):
            parse_eclipse_export(text)

    def test_header_block_is_ignored(self):
        text = "Weird: header\nnot a table\n\n" + "\n".join(FIXTURE.read_text(encoding="utf-8").splitlines()[7:])
        assert len(parse_eclipse_export(text)) == 3


# ---------------------------------------------------------------- metrics from the curve


class TestCurveMetrics:
    @pytest.fixture(scope="class")
    def accs(self):
        structs = {s.name: s for s in parse_eclipse_export(FIXTURE.read_text(encoding="utf-8"))}
        return {n: accumulator_from_curve(structs[n]) for n in ("SYNTHETIC_PTV", "SYNTHETIC_OAR")}

    @pytest.mark.parametrize("objective,expected", list(PTV.items()))
    def test_ptv(self, accs, objective, expected):
        got = parse_metric(objective).evaluate(accs["SYNTHETIC_PTV"])
        assert got == pytest.approx(expected, abs=0.1 if objective.endswith("[cGy]") else 0.01)

    @pytest.mark.parametrize("objective,expected", list(OAR.items()))
    def test_oar(self, accs, objective, expected):
        got = parse_metric(objective).evaluate(accs["SYNTHETIC_OAR"])
        if expected is None:
            assert got is None
        else:
            assert got == pytest.approx(expected, abs=0.1 if objective.endswith("[cGy]") else 0.01)

    def test_relative_to_covered_volume(self):
        # 80% of the structure is inside the dose grid; metrics are relative to that covered part (like ingest).
        text = ("Structure: SYNTHETIC_A\nVolume [cm³]: 100.0\n\n"
                "Dose [cGy]    Ratio of Total Structure Volume [%]\n0 80\n1000 80\n2000 0\n")
        acc = accumulator_from_curve(parse_eclipse_export(text)[0])
        assert acc.total_volume_cc == pytest.approx(80.0)
        assert parse_metric("V1500cGy[%]").evaluate(acc) == pytest.approx(50.0, abs=0.01)
        assert parse_metric("V1500cGy[cc]").evaluate(acc) == pytest.approx(40.0, abs=0.01)
        assert parse_metric("DMean[cGy]").evaluate(acc) == pytest.approx(1500.0, abs=0.1)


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
