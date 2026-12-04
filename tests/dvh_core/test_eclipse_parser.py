"""Eclipse DVH export parser and curve accumulator (dvh_core.eclipse), on the synthetic export fixture.

Moved from tests/test_compare_eclipse_dvh.py (#55); the script CLI tests stay there. Expected values are
hand-derived from the piecewise-linear curves in the fixture.
"""
from pathlib import Path

import pytest

from dvh_core.eclipse import ExportError, accumulator_from_curve, parse_eclipse_export
from dvh_core.metrics import parse_metric

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "SYNTHETIC_eclipse_dvh_export.txt"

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

    @pytest.mark.parametrize("header,rows", [
        ("Dose [cGy]    Relative dose [%]    Ratio of Total Structure Volume [%]", "0 0 100\n100 2 0\n"),
        ("Ratio of Total Structure Volume [%]    Dose [cGy]", "100 0\n0 100\n"),
        ("Relative dose [%]\tRatio of Total Structure Volume [%]\tDose [Gy]", "0 100 0\n2 0 1\n"),
    ])
    def test_columns_located_by_name(self, header, rows):
        # #12: columns are found by their header names, not by position
        (s,) = parse_eclipse_export(f"Structure: SYNTHETIC_A\nVolume [cm³]: 10.0\n\n{header}\n{rows}")
        assert s.dose_cgy.tolist() == [0.0, 100.0]
        assert s.volume_pct.tolist() == [100.0, 0.0]

    @pytest.mark.parametrize("header", [
        "Dose [cGy]    Dose [Gy]    Ratio of Total Structure Volume [%]",
        "Dose [cGy]    Ratio of Total Structure Volume [%]    Ratio of Total Structure Volume [%]",
        "Dose [cGy]Ratio of Total Structure Volume [%]",
    ])
    def test_rejects_repeated_or_run_together_columns(self, header):
        text = f"Structure: SYNTHETIC_A\nVolume [cm³]: 10.0\n\n{header}\n0 0 100\n10 1 0\n"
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
