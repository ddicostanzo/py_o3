"""Tests for the aria_load coded-value maps (spec 2026-12-04-aria-load.md, 5.1, 5.3, 5.4, 5.6, 5.7, 5.9)."""
from __future__ import annotations

import json
import re
from decimal import Decimal
from pathlib import Path

import pytest

from api.data_model import O3DataModel
from aria_load.maps import (
    AriaMaps,
    CodedMap,
    MapError,
    UnmappedCounter,
    load_maps,
)
from dicom_ingest.coded_values import load_delivery_device_map

ROOT = Path(__file__).resolve().parents[2]
MAPS_DIR = ROOT / "src" / "Resources" / "aria_maps"
FIXED_SCHEMA = ROOT / "src" / "Resources" / "O3_20261106_Fixed.json"
FINDINGS = ROOT / "docs" / "plans" / "aria-load" / "findings.md"

MAP_FILES = (
    "sex", "race", "language", "course_intent", "palliative_schedules", "xrt_technique", "brachy_technique",
    "machines", "facilities", "dx_site", "icd_site", "target_site_keywords",
    "brachy_sources",
)


@pytest.fixture(scope="module")
def o3_values() -> dict[str, list[str]]:
    """O3 standard values by attribute StringCode, from the real Fixed schema."""
    model = O3DataModel(str(FIXED_SCHEMA))
    out: dict[str, list[str]] = {}
    for key_element in model.key_elements.values():
        for attribute in key_element.list_attributes:
            out[attribute.string_code] = [v.value_name for v in attribute.standard_values_list]
    return out


@pytest.fixture(scope="module")
def maps() -> AriaMaps:
    return load_maps()


def _raw(name: str) -> dict:
    return json.loads((MAPS_DIR / f"{name}.json").read_text(encoding="utf-8"))


def _findings_section(start: str, end: str) -> str:
    text = FINDINGS.read_text(encoding="utf-8")
    return text.split(start, 1)[1].split(end, 1)[0]


def _observed_languages() -> list[str]:
    block = _findings_section("### PatientLanguage values seen in the DWH", "Rule (spec")
    block = block.split("\n\n", 1)[1]  # drop the heading line's trailing text
    names = []
    for item in " ".join(block.split()).split(", "):
        match = re.fullmatch(r"(.+) (\d+)\.?", item.strip())
        assert match, item
        if match.group(1) != "NULL":
            names.append(match.group(1))
    return names


class TestMapFiles:
    def test_every_map_file_ships_with_lf_and_trailing_newline(self):
        for name in MAP_FILES:
            raw = (MAPS_DIR / f"{name}.json").read_bytes()
            assert raw.endswith(b"\n"), name
            assert b"\r" not in raw, name
            json.loads(raw)

    def test_no_second_delivery_device_map(self, maps):
        assert sorted(p.stem for p in MAPS_DIR.glob("*.json")) == sorted(MAP_FILES)
        assert maps.delivery_devices == load_delivery_device_map()

    def test_site_machines_are_in_the_shared_device_map(self, maps):
        for machine in ("TB_SD_2022", "TrueB1", "STX1", "SBRT", "MXE", "Mobetron", "HA_ET_2062", "Gamma Knife"):
            assert machine.upper() in maps.delivery_devices
        for machine in ("PB360_TR1", "PB360_TR2", "H64A067", "H651517", "Y-90", "NA"):
            assert machine.upper() not in maps.delivery_devices


class TestBlankKeys:
    """#208: ``is_known`` is False for a blank value because no map can hold a blank key."""

    @pytest.mark.parametrize("key", ["", "   "])
    def test_a_coded_map_rejects_a_blank_key(self, key):
        with pytest.raises(ValueError, match="blank key"):
            CodedMap("synthetic", None, {key: "X", "FAKE_LABEL": "Y"})

    def test_is_known_is_false_for_blank_and_none(self):
        m = CodedMap("synthetic", None, {"FAKE_LABEL": None})
        assert m.is_known(" fake_label ") and not m.is_known("") and not m.is_known("  ") and not m.is_known(None)


class TestOutputsAreO3Values:
    @pytest.mark.parametrize(("attr", "column"), [
        ("sex", "Patient_SexAtBirth"),
        ("race", "Patient_Race"),
        ("ethnicity", "Patient_Ethnicity"),
        ("language", "PatientInformation_LanguageSpokenAtHome"),
        ("course_intent", "RTCourse_Objective"),
        ("xrt_technique", "RTTreatedPlanDetailsXRT_Technique"),
        ("brachy_technique", "RTTreatedPlanDetailsBrachytherapy_Technique"),
    ])
    def test_coded_map_outputs_are_standard_values(self, maps, o3_values, attr, column):
        cmap = getattr(maps, attr)
        assert cmap.o3_column == column
        assert column in o3_values, "the column must exist in the Fixed schema"
        outputs = {v for v in cmap.entries.values() if v is not None}
        assert outputs, attr
        assert outputs <= set(o3_values[column]), outputs - set(o3_values[column])

    def test_raw_files_name_the_same_columns(self):
        assert _raw("sex")["o3_column"] == "Patient_SexAtBirth"
        assert _raw("race")["o3_column"] == "Patient_Race"
        assert _raw("language")["o3_column"] == "PatientInformation_LanguageSpokenAtHome"
        assert _raw("course_intent")["o3_column"] == "RTCourse_Objective"
        assert _raw("xrt_technique")["o3_column"] == "RTTreatedPlanDetailsXRT_Technique"
        assert _raw("brachy_technique")["o3_column"] == "RTTreatedPlanDetailsBrachytherapy_Technique"

    def test_machine_overrides_are_o3_values(self, maps, o3_values):
        for machine_id in maps.machines.machine_ids:
            override = maps.machines.override_for(machine_id)
            if override.modality is not None:
                assert override.modality in o3_values["RTTreatedPlan_Modality"]
            if override.category is not None:
                assert override.category in o3_values["RTTreatedPlan_DoseDeliveryCategory"]
            if override.technique is not None:
                assert override.technique in o3_values["RTTreatedPlanDetailsXRT_Technique"]

    def test_site_class_outputs_are_the_documented_classes(self, maps):
        assert set(maps.dx_site.entries.values()) <= {"brain", "bone", "other", "unknown"}
        assert maps.dx_site.default == "other"
        assert set(maps.icd_site.groups) == {"brain", "bone"}
        assert maps.icd_site.default == "other"
        assert set(maps.target_site_keywords.groups) == {"brain", "spine"}

    def test_dose_delivery_categories_used_by_the_spec_exist(self, o3_values):
        for value in ("Conventional", "Moderately Hypofractionated", "Ultrahypofractionated", "SBRT", "SRS", "IORT"):
            assert value in o3_values["RTTreatedPlan_DoseDeliveryCategory"]


class TestSex:
    @pytest.mark.parametrize(("label", "expected"), [
        ("Male", "Male"), ("Female", "Female"), ("Unknown", "Not Disclosed"), ("Not Stated", "Not Disclosed"),
        ("Other", None), ("Transsexual", None),
    ])
    def test_spec_5_1(self, maps, label, expected):
        assert maps.sex.lookup(label) == expected
        assert maps.sex.is_known(label)


class TestRace:
    @pytest.mark.parametrize(("labels", "expected"), [
        (["White"], "White"),
        (["Black or African American", "Black", "African"], "Black or African American"),
        (["Asian", "Chinese", "Japanese", "Korean", "Vietnamese", "Cambodian", "East Indian"], "Asian"),
        (["American Indian or Alaska Native", "American Indian"], "American Indian or Alaska Native"),
        (["Native Hawaiian or Other Pacific Islander"], "Native Hawaiian or Other Pacific Islander"),
        (["Other", "Mixed Race", "Middle Eastern Or North African"], "Other"),
        (["Unknown", "Patient does not know", "Patient asked but has not provided"], "Indeterminate"),
        (["Hispanic"], None),
    ])
    def test_spec_5_9(self, maps, labels, expected):
        for label in labels:
            assert maps.race.is_known(label), label
            assert maps.race.lookup(label) == expected, label

    def test_hispanic_sets_ethnicity_only(self, maps):
        assert maps.ethnicity.lookup("Hispanic") == "Hispanic or Latino"
        assert maps.ethnicity.lookup("hispanic") == "Hispanic or Latino"
        assert maps.ethnicity.lookup("White") is None
        assert maps.ethnicity.is_known("White")
        assert not maps.ethnicity.is_known("SYNTHETIC_RACE")
        assert set(maps.ethnicity.allowed_inputs) == set(maps.race.allowed_inputs)


class TestLanguage:
    def test_every_observed_value_is_an_allowed_input(self, maps):
        observed = _observed_languages()
        assert len(observed) > 90
        for value in observed:
            assert maps.language.is_known(value), value
        assert maps.language.is_known("english") and maps.language.is_known("ENGLISH")

    @pytest.mark.parametrize("value", [
        "English", "Spanish", "Arabic", "Hindi", "French", "Russian", "Urdu", "Portuguese", "Bengali", "Japanese",
        "German", "Korean",
    ])
    def test_o3_languages_map_to_themselves(self, maps, value):
        assert maps.language.lookup(value) == value
        assert maps.language.lookup(value.upper()) == value

    def test_special_cases(self, maps):
        assert maps.language.lookup("CHINESE - MANDAR") == "Mandarin"
        assert maps.language.lookup("chinese - mandar") == "Mandarin"
        assert maps.language.lookup("CHINESE - CANTON") == "Cantonese"
        assert maps.language.lookup("SIGN LANGUAGE") == "Sign Language"
        assert maps.language.lookup("OTHER") == "Other"

    def test_every_other_observed_value_maps_to_other(self, maps):
        direct = {
            "english", "spanish", "arabic", "hindi", "french", "russian", "urdu", "portuguese", "bengali",
            "japanese", "german", "korean", "chinese - mandar", "chinese - canton", "sign language", "undefined",
            "na",
        }
        for value in _observed_languages():
            if value.casefold() not in direct:
                assert maps.language.lookup(value) == "Other", value

    def test_undefined_and_na_are_null_but_known(self, maps):
        for value in ("UNDEFINED", "undefined", "NA", "na"):
            assert maps.language.lookup(value) is None
            assert maps.language.is_known(value)

    def test_value_off_the_observed_list_is_null_and_unknown(self, maps):
        assert maps.language.lookup("SYNTHETIC_LANGUAGE") is None
        assert not maps.language.is_known("SYNTHETIC_LANGUAGE")


class TestCourseIntent:
    @pytest.mark.parametrize("value", [
        "Curative", "Definitive", "zCurative w/chemo", "zRadical", "zPre-op", "zPost-op", "zConcurrent",
        "zConcomitant",
    ])
    def test_definitive(self, maps, value):
        assert maps.course_intent.lookup(value) == "Definitive"

    @pytest.mark.parametrize("value", ["Palliative", "zPalliative w/chemo", "zEmergency"])
    def test_palliative(self, maps, value):
        assert maps.course_intent.lookup(value) == "Palliative"

    @pytest.mark.parametrize("value", ["NA", "xUnknown", "Other", "zProtocol", "zConsult Only", "zBenign"])
    def test_nothing(self, maps, value):
        assert maps.course_intent.is_known(value)
        assert maps.course_intent.lookup(value) is None

    def test_null_is_none(self, maps):
        assert maps.course_intent.lookup(None) is None


class TestPalliativeSchedules:
    def test_ten_schedules_in_spec_order(self, maps):
        got = [(s.fractions, s.total_gy) for s in maps.palliative_schedules]
        assert got == [(5, Decimal("20")), (10, Decimal("30")), (1, Decimal("8")), (4, Decimal("14.8")),
                       (4, Decimal("16")), (7, Decimal("21")), (3, Decimal("21")), (9, Decimal("27")),
                       (10, Decimal("9")), (1, Decimal("4"))]

    def test_counts_match_findings_r12_table(self, maps):
        block = _findings_section("### Palliative schedules (R12", "### PatientLanguage")
        rows = {}
        for line in block.splitlines():
            match = re.fullmatch(r"\| (\d+) \| ([\d.]+) \| (\d+) \| (\d+) \| (\d+) \| (\d+) \|", line.strip())
            if match:
                rows[(int(match.group(1)), Decimal(match.group(2)))] = tuple(int(g) for g in match.groups()[2:])
        assert len(rows) == 10
        for schedule in maps.palliative_schedules:
            counts = (schedule.n_palliative, schedule.n_curative, schedule.n_unknown, schedule.n_plans)
            assert rows[(schedule.fractions, schedule.total_gy)] == counts


class TestTechniques:
    @pytest.mark.parametrize(("inputs", "expected"), [
        (["ARC VMAT", "SRS VMAT"], "VMAT"),
        (["STATIC IMRT", "SRS IMRT"], "IMRT"),
        (["STATIC", "SRS STATIC", "ARC DYNAMIC", "ARC"], "3D"),
        (["MODULAT_SCANNING", "Mixed", "Other", "TOTAL", "HDTSE"], None),
    ])
    def test_xrt_5_6(self, maps, inputs, expected):
        for value in inputs:
            assert maps.xrt_technique.is_known(value), value
            assert maps.xrt_technique.lookup(value) == expected, value

    @pytest.mark.parametrize(("value", "expected"), [
        ("INTRACAVITARY", "CAV"), ("INTERSTITIAL", "INSTIT"), ("PERMANENT", "INSTIT"), ("INTRALUMENARY", "LUM"),
        ("CONTACT", "SURF"), ("INTRAVASCULAR", "VASC"),
    ])
    def test_brachy_5_6(self, maps, value, expected):
        assert maps.brachy_technique.lookup(value) == expected
        assert maps.brachy_technique.lookup(value.lower()) == expected
        assert set(maps.brachy_technique.allowed_inputs) == {
            "INTRACAVITARY", "INTERSTITIAL", "PERMANENT", "INTRALUMENARY", "CONTACT", "INTRAVASCULAR"}


class TestMachines:
    def test_overrides_5_9(self, maps):
        y90 = maps.machines.override_for("Y-90")
        assert (y90.modality, y90.category, y90.technique, y90.energy) == ("RADPHARM", None, None, None)
        gk = maps.machines.override_for("gamma knife")
        assert (gk.modality, gk.category, gk.technique, gk.energy) == (None, "SRS", None, "Co-60")
        mob = maps.machines.override_for(" MOBETRON ")
        assert (mob.modality, mob.category, mob.technique, mob.energy) == (None, "IORT", "IORT", None)

    def test_machine_without_override_is_none(self, maps):
        assert maps.machines.override_for("TB_SD_2022") is None
        assert maps.machines.override_for(None) is None
        assert sorted(maps.machines.machine_ids) == ["Gamma Knife", "Mobetron", "Y-90"]


class TestFacilities:
    def test_three_facilities_spec_5_3(self, maps):
        expected = {
            "OSUCCC - James": ("460 W 10th Ave, Columbus OH", "43210"),
            "JamesCare Comprehensive Breast Center": ("1145 Olentangy River Rd, Columbus OH", "43212"),
            "The James Outpatient Care": ("2121 Kenny Rd, Columbus OH", "43210"),
        }
        assert sorted(maps.facilities.names) == sorted(expected)
        for name, (address, postal) in expected.items():
            facility = maps.facilities.lookup(name)
            assert (facility.address, facility.postal_code) == (address, postal)
        assert maps.facilities.lookup("osuccc - james").postal_code == "43210"

    def test_unmapped_facility_is_none_and_unknown(self, maps):
        assert maps.facilities.lookup("SYNTHETIC_FACILITY") is None

    def test_facility_map_has_no_unused_reporting_helpers(self, maps):
        assert not hasattr(maps.facilities, "is_known") and not hasattr(maps.facilities, "report_label")


class TestSiteMaps:
    @pytest.mark.parametrize(("value", "expected"), [
        ("Brain", "brain"),
        ("Nervous System (Misc)", "brain"),
        ("Other Sites", "unknown"),
        ("Brain and Nervous System (Misc)", "other"),  # not a DWH label (R16)
        ("Bone", "bone"), ("Bone - Spine", "bone"), ("Bone - Pelvis", "bone"),
        ("NA", "unknown"),
        ("Lung", "other"), ("SYNTHETIC_SITE", "other"),
    ])
    def test_dx_site_5_7(self, maps, value, expected):
        assert maps.dx_site.lookup(value) == expected
        assert maps.dx_site.lookup(value.upper()) == expected

    def test_dx_site_blank_is_none(self, maps):
        assert maps.dx_site.lookup(None) is None
        assert maps.dx_site.lookup("  ") is None

    @pytest.mark.parametrize("code", [
        "C71", "C71.9", "c71.0", "C79.3", "C79.31", "D32", "D32.0", "D33.1", "D35.2", "D35.3", "D35.4", "191",
        "191.9", "198.3", "225", "225.2",
    ])
    def test_icd_brain(self, maps, code):
        assert maps.icd_site.lookup(code) == "brain"

    @pytest.mark.parametrize("code", ["C41.2", "C79.5", "C79.51", "170.2", "198.5"])
    def test_icd_bone(self, maps, code):
        assert maps.icd_site.lookup(code) == "bone"

    @pytest.mark.parametrize("code", ["C34.1", "C41.1", "D35.0", "D35.5", "C79.4", "170.1", "198.1", "A00"])
    def test_icd_other(self, maps, code):
        assert maps.icd_site.lookup(code) == "other"

    def test_icd_blank_is_none(self, maps):
        assert maps.icd_site.lookup(None) is None
        assert maps.icd_site.lookup("") is None

    @pytest.mark.parametrize(("name", "expected"), [
        ("Brain", "brain"), ("PTV_brain_5mm", "brain"), ("GTV_met", "brain"), ("gtv met 1", "brain"),
        ("SYNTHETIC_GTVmet", "brain"), ("GTVmets", "brain"), ("gtvmet", "brain"), ("PTVmet", None),
        ("PTV_mets", None),
        ("Cav", "brain"), ("C1", "spine"), ("PTV T12", "spine"), ("l5-ptv", "spine"), ("S1", "spine"),
        ("SPINE", "spine"), ("PTV_C7", "spine"),
        ("GTV_brain_C1", "brain"),
        ("PTV", None), ("met", None), ("brainstem", None), ("C8", None), ("T13", None), ("L6", None),
        ("S2", None), ("", None), (None, None),
    ])
    def test_target_keywords(self, maps, name, expected):
        assert maps.target_site_keywords.classify(name) == expected


class TestLookupSemantics:
    def test_case_and_whitespace_are_ignored(self, maps):
        assert maps.sex.lookup("  fEmAlE ") == "Female"
        assert maps.course_intent.lookup("ZRADICAL") == "Definitive"
        assert maps.xrt_technique.lookup("arc vmat") == "VMAT"

    def test_unmapped_input_returns_none(self, maps):
        assert maps.sex.lookup("SYNTHETIC_SEX") is None
        assert maps.race.lookup("SYNTHETIC_RACE") is None
        assert maps.sex.lookup(None) is None

    def test_report_label_echoes_only_allowed_inputs(self, maps):
        assert maps.race.report_label("white") == "White"
        assert maps.race.report_label("SYNTHETIC_RACE") == "<other>"
        assert maps.race.report_label(None) == "<other>"

    def test_counter_counts_every_null_outcome_of_a_nonblank_value(self, maps):
        counter = UnmappedCounter()
        counter.record(maps.language, "Somali")  # mapped to Other: not counted
        counter.record(maps.language, "English")  # mapped: not counted
        counter.record(maps.language, None)  # blank: not counted
        counter.record(maps.language, "  ")
        counter.record(maps.language, "undefined")  # on the allowed list, deliberately NULL: echoed
        counter.record(maps.language, "SYNTHETIC_LANGUAGE")  # off the list: <other>
        counter.record(maps.language, "SYNTHETIC_OTHER_LANGUAGE")
        counter.record(maps.sex, "SYNTHETIC_SEX")
        counter.record(maps.sex, "Other")  # on the allowed list, maps to NULL
        counter.record(maps.race, "Hispanic")
        assert counter.counts == {
            ("language", "UNDEFINED"): 1, ("language", "<other>"): 2, ("sex", "<other>"): 1, ("sex", "Other"): 1,
            ("race", "Hispanic"): 1,
        }

    def test_counter_never_holds_an_off_list_value(self, maps):
        counter = UnmappedCounter()
        counter.record(maps.dx_site, None)
        counter.record(maps.course_intent, "SYNTHETIC_INTENT")
        assert all("SYNTHETIC" not in label for _, label in counter.counts)


class TestMalformedMaps:
    def _copy_maps(self, tmp_path: Path) -> Path:
        for path in MAPS_DIR.glob("*.json"):
            (tmp_path / path.name).write_bytes(path.read_bytes())
        return tmp_path

    @pytest.mark.parametrize("name", MAP_FILES)
    def test_missing_file_names_the_file(self, tmp_path, name):
        directory = self._copy_maps(tmp_path)
        (directory / f"{name}.json").unlink()
        with pytest.raises(MapError) as exc:
            load_maps(directory)
        assert f"{name}.json" in str(exc.value)

    @pytest.mark.parametrize("name", MAP_FILES)
    def test_invalid_json_names_the_file(self, tmp_path, name):
        directory = self._copy_maps(tmp_path)
        (directory / f"{name}.json").write_text('{"SYNTHETIC_SECRET": ', encoding="utf-8")
        with pytest.raises(MapError) as exc:
            load_maps(directory)
        assert f"{name}.json" in str(exc.value)
        assert "SYNTHETIC_SECRET" not in str(exc.value)

    @pytest.mark.parametrize("name", MAP_FILES)
    def test_wrong_shape_names_the_file(self, tmp_path, name):
        directory = self._copy_maps(tmp_path)
        (directory / f"{name}.json").write_text("[1, 2]\n", encoding="utf-8")
        with pytest.raises(MapError) as exc:
            load_maps(directory)
        assert f"{name}.json" in str(exc.value)

    def test_non_string_output_is_rejected_without_echoing_values(self, tmp_path):
        directory = self._copy_maps(tmp_path)
        data = _raw("sex")
        data["entries"]["SYNTHETIC_KEY"] = 7
        (directory / "sex.json").write_text(json.dumps(data), encoding="utf-8")
        with pytest.raises(MapError) as exc:
            load_maps(directory)
        assert "sex.json" in str(exc.value)
        assert "SYNTHETIC_KEY" not in str(exc.value)

    def test_keys_that_collide_case_insensitively_are_rejected(self, tmp_path):
        directory = self._copy_maps(tmp_path)
        data = _raw("sex")
        data["entries"]["MALE"] = "Male"
        (directory / "sex.json").write_text(json.dumps(data), encoding="utf-8")
        with pytest.raises(MapError) as exc:
            load_maps(directory)
        assert "sex.json" in str(exc.value)
        assert "MALE" not in str(exc.value)

    def test_malformed_shared_device_map_names_its_file(self, tmp_path):
        bad = tmp_path / "delivery_device_map.json"
        bad.write_text('{"SYNTHETIC_MACHINE": "Not A Device"}\n', encoding="utf-8")
        with pytest.raises(MapError) as exc:
            load_maps(device_map_path=bad)
        assert "delivery_device_map.json" in str(exc.value)
        assert "SYNTHETIC_MACHINE" not in str(exc.value)

    def test_missing_shared_device_map_names_its_file(self, tmp_path):
        with pytest.raises(MapError) as exc:
            load_maps(device_map_path=tmp_path / "delivery_device_map.json")
        assert "delivery_device_map.json" in str(exc.value)

    def test_map_error_is_a_value_error(self):
        assert issubclass(MapError, ValueError)


class TestBrachySources:
    def test_shipped_entry_maps_gammamed_to_ir_192(self, maps):
        assert _raw("brachy_sources")["entries"] == {"gammamed plus hdr": "Ir-192"}
        assert maps.brachy_sources.lookup("GammaMed Plus HDR source 0.9 mm") == "Ir-192"
        assert maps.brachy_sources.lookup("GammaMed Plus HDR source 0.9mm (2012)") == "Ir-192"
        assert maps.brachy_sources.lookup("SYNTHETIC_SOURCE") is None
        assert maps.brachy_sources.lookup(None) is None

    def test_longest_matching_key_wins(self, tmp_path):
        directory = TestMalformedMaps()._copy_maps(tmp_path)
        data = {"entries": {"synthetic": "I-125", "synthetic seed": "Pd-103"}}
        (directory / "brachy_sources.json").write_text(json.dumps(data), encoding="utf-8")
        loaded = load_maps(directory)
        assert loaded.brachy_sources.lookup("FAKE SYNTHETIC SEED 1") == "Pd-103"
        assert loaded.brachy_sources.lookup("FAKE SYNTHETIC OTHER") == "I-125"

    @pytest.mark.parametrize("data", [
        {"entries": ["gammamed plus hdr"]},
        {"entries": "Ir-192"},
        {},
        {"entries": {"": "Ir-192"}},
        {"entries": {"  ": "Ir-192"}},
        {"entries": {"synthetic": "Sr-90"}},
        {"entries": {"synthetic": None}},
        {"entries": {"synthetic": 192}},
        {"entries": {"synthetic": "ir-192"}},
        {"entries": {"Synthetic": "Ir-192", "synthetic": "I-125"}},
    ])
    def test_malformed_entries_name_the_file_and_no_value(self, tmp_path, data):
        directory = TestMalformedMaps()._copy_maps(tmp_path)
        (directory / "brachy_sources.json").write_text(json.dumps(data), encoding="utf-8")
        with pytest.raises(MapError) as exc:
            load_maps(directory)
        assert "brachy_sources.json" in str(exc.value)
        assert "synthetic" not in str(exc.value).casefold().replace("brachy_sources", "")

    @pytest.mark.parametrize("entries", [
        {"Synthetic": "Ir-192", "synthetic": "I-125"},
        {"synthetic": "Ir-192", " SYNTHETIC ": "Ir-192"},
    ])
    def test_duplicate_keys_say_case_or_surrounding_whitespace(self, tmp_path, entries):
        directory = TestMalformedMaps()._copy_maps(tmp_path)
        (directory / "brachy_sources.json").write_text(json.dumps({"entries": entries}), encoding="utf-8")
        with pytest.raises(MapError) as exc:
            load_maps(directory)
        assert "brachy_sources.json" in str(exc.value)
        assert "case or surrounding whitespace" in str(exc.value)

    def test_shipped_description_names_the_column_and_the_element_first_order(self):
        description = _raw("brachy_sources")["description"]
        assert "FactBrachyTreatment.SourceIsotopeName" in description
        assert "DimBrachyPlan" not in description
        assert "element" in description and "before" in description

    def test_every_canonical_isotope_is_accepted(self, tmp_path):
        directory = TestMalformedMaps()._copy_maps(tmp_path)
        entries = {f"synthetic {i}": v for i, v in enumerate(("Ir-192", "I-125", "Pd-103", "Co-60", "Cs-131"))}
        (directory / "brachy_sources.json").write_text(json.dumps({"entries": entries}), encoding="utf-8")
        assert load_maps(directory).brachy_sources.lookup("synthetic 3") == "Co-60"
