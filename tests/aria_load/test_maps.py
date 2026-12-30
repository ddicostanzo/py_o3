"""Tests for the aria_load coded-value maps (spec 2026-12-04-aria-load.md, 5.1, 5.3, 5.4, 5.6, 5.7, 5.9)."""
from __future__ import annotations

import ast
import json
import re
import shutil
from decimal import Decimal
from pathlib import Path

import pytest

from api.data_model import O3DataModel
from api.standard_value_codes import StandardValueCodes
from aria_load import rules
from aria_load.maps import (
    AriaMaps,
    CodedMap,
    GroupMatch,
    MapError,
    TargetSiteKeywords,
    UnmappedCounter,
    load_maps,
    load_target_site_keywords,
)
from dicom_ingest.coded_values import DELIVERY_DEVICES, POSITION_MAP, load_delivery_device_map

ROOT = Path(__file__).resolve().parents[2]
MAPS_DIR = ROOT / "src" / "Resources" / "aria_maps"
FIXED_SCHEMA = ROOT / "src" / "Resources" / "O3_20261106_Fixed.json"
FINDINGS = ROOT / "docs" / "plans" / "aria-load" / "findings.md"

MAP_FILES = (
    "sex", "race", "language", "course_intent", "palliative_schedules", "xrt_technique", "brachy_technique",
    "rx_technique", "machines", "facilities", "dx_site", "icd_site", "target_site_keywords",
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
        # patient_class_rules.json is not a coded map (load_maps does not read it); aria_load.patient_class loads it
        shipped = [p.stem for p in MAPS_DIR.glob("*.json") if p.name != "patient_class_rules.json"]
        assert sorted(shipped) == sorted(MAP_FILES)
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
        ("rx_technique", "RTPhase_Technique"),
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
        assert _raw("rx_technique")["o3_column"] == "RTPhase_Technique"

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
        assert set(maps.target_site_keywords.groups) == {"brain", "spine", "bone", "lung"}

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
        (["Unknown", "Patient does not know", "Patient asked but has not provided",
          "Patient asked, but has not provided"], "Indeterminate"),
        (["Hispanic"], None),
        (["NA"], None),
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


RX_NULL_LABELS = (
    "Stereotactic", "IMPT", "TBI", "Hybrid 3D/IMRT/VMAT", "Electron field", "Intracavitary", "HIGH DOSE TREATMENT",
    "Superficial", "Interstitial and Intracavitary", "Interstitial", "MODULATED SCANNING", "tangents")


class TestRxTechnique:
    """The prescription Technique map (spec 2026-12-09-aria-prescription.md, section 5)."""

    @pytest.mark.parametrize(("inputs", "expected"), [
        (["IMRT"], "IMRT"),
        (["3D Conformal", "Conformal"], "3D"),
        (["2D Conformal", "AP:PA"], "2D"),
        (list(RX_NULL_LABELS), None),
    ])
    def test_spec_5_table(self, maps, inputs, expected):
        for value in inputs:
            for spelling in (value, value.lower(), value.upper(), f"  {value} "):
                assert maps.rx_technique.is_known(spelling), value
                assert maps.rx_technique.lookup(spelling) == expected, value

    def test_the_map_holds_exactly_the_spec_table(self, maps):
        assert set(maps.rx_technique.allowed_inputs) == {
            "IMRT", "3D Conformal", "Conformal", "2D Conformal", "AP:PA", *RX_NULL_LABELS}
        assert len(maps.rx_technique.allowed_inputs) == 5 + len(RX_NULL_LABELS)

    def test_unknown_label_is_null_and_not_on_the_list(self, maps):
        assert maps.rx_technique.lookup("SYNTHETIC_TECHNIQUE") is None
        assert not maps.rx_technique.is_known("SYNTHETIC_TECHNIQUE")
        assert maps.rx_technique.report_label("SYNTHETIC_TECHNIQUE") == "<other>"

    def test_allowed_label_with_null_output_is_known(self, maps):
        assert maps.rx_technique.lookup("Stereotactic") is None
        assert maps.rx_technique.is_known("Stereotactic")
        assert maps.rx_technique.report_label("stereotactic") == "Stereotactic"

    def test_blank_is_not_known(self, maps):
        assert not maps.rx_technique.is_known(None) and not maps.rx_technique.is_known("  ")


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
        ("PTV_mets", None), ("GTV_mets", "brain"), ("GTV mets", "brain"),
        ("Cav", "brain"), ("PTV T12", "spine"), ("PTV1_T12", "spine"), ("GTV_T5", "spine"),
        ("GTV_C2", "spine"), ("l5-ptv", "spine"), ("ctv_s1", "spine"), ("pPTV_L3", "spine"),
        ("PTV_T12_2", "spine"), ("Spine", "spine"), ("SPINE", "spine"), ("VB_T7", "spine"),
        ("sacrum", "spine"), ("PTV_C-Spine", "spine"), ("C_Spine", "spine"), ("PTV_Rib_T7", "spine"),
        ("PTV_C7", "spine"), ("SYNTHETIC_vert_body", "spine"), ("vertebral", "spine"), ("L4 vertebra", "spine"),
        ("GTV_brain_C1", "brain"), ("Brain", "brain"),
        ("Breast_L1", None), ("PTV_Breast_L1", None), ("T1+C", None), ("PTV_T1+C", None), ("T2", None),
        ("C1", None), ("S1", None), ("L1", None), ("Ring_PTV_T12", None), ("Ring2_T5", None),
        ("zPTV_T12", None), ("xPTV_L1", None), ("PTVT12", None), ("Spine_avoid", None), ("Sacrum_Ring", None),
        ("PTV_C2_opt", None), ("PTV1", None), ("GTV2", None), ("GTVmet1", None), ("C8", None),
        ("PTV", None), ("PTV_T12_T2_C", None), ("", None), (None, None),
        ("met", None), ("brainstem", None), ("T13", None), ("L6", None), ("S2", None), ("body", None),
        ("PTV_T12_c", "spine"), ("PTV_L2_post", None), ("PTV_T3_lung", "lung"), ("SYNTHETIC_PTV_T3_Kidneys", None),
        # spec 2026-12-08-aria-load-site-groups.md section 5: brain lobes, S2-S4, bone, lung, and the order
        ("PTV_Frontal", "brain"), ("AVM", "brain"), ("cerebellum_GTV", "brain"), ("frontal_ring", None),
        ("PTV_frontal_avoid", None), ("PTV_S3", "spine"), ("S3", None), ("GTV_liver_S4", None),
        ("R hip", "bone"), ("PTV_rib_6", "bone"), ("PTV_Femur_L", "bone"), ("PTV_rib_post", "bone"),
        ("PTV_RUL", "lung"), ("LLL_GTV", "lung"), ("Lungs", "lung"), ("PTV_RLL_T10", "lung"),
        ("PTV_rib_LUL", "lung"), ("PTV_T12_rib", "spine"), ("PTV_frontal_skull", "brain"), ("Lung_ring", None),
        ("hip_avoid", None), ("PTV_rib_breast", None), ("Brain_ring", None), ("cav_opt", None),
        # code review of PR #220: direction words are not brain, liver and skull base veto bone
        ("PTV_rib_front", "bone"), ("PTV_fron", None), ("PTV_Liver_rib", None), ("PTV_skull_base", None),
        ("PTV_skull", "bone"),
    ])
    def test_target_keywords(self, maps, name, expected):
        assert maps.target_site_keywords.classify(name) == expected


def _keywords(**over: dict) -> TargetSiteKeywords:
    """A synthetic one-group map with all six lists; ``over`` replaces lists."""
    spec = {"tokens": ("spine",), "token_sequences": (), "qualified_tokens": ("C2", "T5"),
            "context_tokens": ("ptv",), "exclude_tokens": ("ring",), "exclude_sequences": (("t1", "c"),)}
    spec.update(over)
    return TargetSiteKeywords({"spine": spec})


class TestExplain:
    def test_records_hold_triggers_and_vetoes_in_file_order(self, maps):
        got = maps.target_site_keywords.explain("PTV T12")
        assert list(got) == ["brain", "spine", "bone", "lung"]
        assert got["brain"].triggers == () and got["brain"].vetoes == ()
        assert got["spine"].triggers == ("T12",) and got["spine"].vetoes == ()

    def test_entries_are_as_written_in_the_file(self, maps):
        got = maps.target_site_keywords.explain("GTV_mets")
        assert got["brain"].triggers == (("gtv", "mets"),)
        got = maps.target_site_keywords.explain("sPiNe_PTV_c5_1")
        assert got["spine"].triggers == ("spine", "C5")

    def test_vetoes_are_listed_even_without_a_trigger(self, maps):
        got = maps.target_site_keywords.explain("Breast_L1")["spine"]
        assert got.triggers == () and got.vetoes == ("breast",)
        got = maps.target_site_keywords.explain("T1+C")["spine"]
        assert got.triggers == () and got.vetoes == (("t1", "c"),)

    def test_trigger_and_veto_together(self, maps):
        got = maps.target_site_keywords.explain("PTV_Breast_L1")["spine"]
        assert got.triggers == ("L1",) and got.vetoes == ("breast",)
        got = maps.target_site_keywords.explain("PTV_T1+C")["spine"]
        assert got.triggers == ("T1",) and got.vetoes == (("t1", "c"),)
        got = maps.target_site_keywords.explain("Spine_avoid")["spine"]
        assert got.triggers == ("spine",) and got.vetoes == ("avoid",)

    def test_qualified_levels_need_a_context_token(self, maps):
        assert maps.target_site_keywords.explain("T5 C2")["spine"].triggers == ()
        assert maps.target_site_keywords.explain("itv T5 C2")["spine"].triggers == ("C2", "T5")

    @pytest.mark.parametrize("name", ["", "  ", None, "_-+"])
    def test_blank_name_gives_empty_records(self, maps, name):
        got = maps.target_site_keywords.explain(name)
        assert list(got) == ["brain", "spine", "bone", "lung"]
        assert all(rec.triggers == () and rec.vetoes == () for rec in got.values())

    @pytest.mark.parametrize(("records", "expected"), [
        ({"brain": GroupMatch(("b",), ()), "spine": GroupMatch(("s",), ())}, "brain"),
        ({"brain": GroupMatch(("b",), ("v",)), "spine": GroupMatch(("s",), ())}, "spine"),
        ({"brain": GroupMatch((), ()), "spine": GroupMatch(("s",), ("v",))}, None),
        ({"spine": GroupMatch(("s",), ()), "brain": GroupMatch(("b",), ())}, "spine"),
    ])
    def test_classify_is_the_first_group_explain_gives_a_trigger_and_no_veto(self, monkeypatch, records, expected):
        seen = []

        def fake_explain(self, name):
            seen.append(name)
            return records

        monkeypatch.setattr(TargetSiteKeywords, "explain", fake_explain)
        assert _keywords().classify("SYNTHETIC_name") == expected
        assert seen == ["SYNTHETIC_name"]

    def test_context_and_exclude_tokens_compare_without_trailing_digits(self):
        kw = _keywords()
        assert kw.explain("PTV12_T5")["spine"].triggers == ("T5",)
        assert kw.explain("Ring2")["spine"].vetoes == ("ring",)
        assert kw.explain("RING_007")["spine"].vetoes == ("ring",)

    def test_a_qualified_token_is_never_stripped(self):
        kw = _keywords(exclude_tokens=("c", "ring"))
        got = kw.explain("PTV_C2")["spine"]
        assert got.triggers == ("C2",) and got.vetoes == ()
        assert kw.explain("PTV_T5 C3")["spine"].vetoes == ("c",)  # an unqualified c3 is stripped to c

    def test_all_digit_tokens_stay_as_they_are(self):
        kw = _keywords()
        got = kw.explain("123 T5 PTV")["spine"]
        assert got.triggers == ("T5",) and got.vetoes == ()

    def test_sequences_compare_exact_adjacent_tokens(self):
        kw = _keywords(tokens=("spine",), token_sequences=(("a", "b"),))
        assert kw.explain("a_b")["spine"].triggers == (("a", "b"),)
        assert kw.explain("a_x_b")["spine"].triggers == ()
        assert kw.explain("a1_b")["spine"].triggers == ()  # sequences are not stripped
        assert kw.explain("t1 x c")["spine"].vetoes == ()
        assert kw.explain("T1_C")["spine"].vetoes == (("t1", "c"),)

    def test_a_lone_c_does_not_veto(self, maps):
        assert maps.target_site_keywords.explain("PTV_C-Spine")["spine"].vetoes == ()
        assert maps.target_site_keywords.explain("PTV_T1")["spine"].vetoes == ()
        assert maps.target_site_keywords.explain("PTV_T2_C")["spine"].vetoes == (("t2", "c"),)

    def test_direct_construction_rejects_an_unknown_list(self):
        with pytest.raises(ValueError) as exc:
            _keywords(SYNTHETICX_list=("a",))
        assert "spine" in str(exc.value) and "SYNTHETICX" not in str(exc.value)

    def test_direct_construction_treats_a_missing_list_as_empty(self):
        kw = TargetSiteKeywords({"brain": {"tokens": ("brain",)}})
        assert kw.classify("Brain") == "brain" and kw.classify("PTV_T12") is None

    def test_groups_always_hold_six_keys(self, maps):
        for spec in maps.target_site_keywords.groups.values():
            assert list(spec) == ["tokens", "token_sequences", "qualified_tokens", "context_tokens",
                                  "exclude_tokens", "exclude_sequences"]


class TestShippedTargetKeywords:
    def test_vocabulary(self):
        spine = _raw("target_site_keywords")["groups"]["spine"]
        assert spine["tokens"] == ["spine", "vb", "vert", "vertebra", "vertebral", "sacrum"]
        assert spine["qualified_tokens"] == (
            [f"C{i}" for i in range(1, 8)] + [f"T{i}" for i in range(1, 13)] + [f"L{i}" for i in range(1, 6)]
            + ["S1", "S2", "S3", "S4"])
        assert spine["context_tokens"] == ["ptv", "gtv", "ctv", "itv", "sbrt", "pptv", "pgtv"]
        assert spine["exclude_tokens"] == [
            "breast", "bowel", "bronch", "bronchus", "brachial", "plexus", "lung", "lungs", "kidney", "kidneys",
            "post", "gad", "flair", "mr", "mri", "tri", "triangle", "ring", "opt", "avoid",
            "lul", "lll", "rul", "rml", "rll", "liver", "seg", "segment"]
        assert "rib" not in spine["exclude_tokens"]
        assert spine["exclude_sequences"] == [["t1", "c"], ["t2", "c"]]
        assert spine["token_sequences"] == []

    def test_groups_are_brain_spine_bone_lung_in_that_order(self):
        assert list(_raw("target_site_keywords")["groups"]) == ["brain", "spine", "bone", "lung"]

    def test_brain_vocabulary(self):
        brain = _raw("target_site_keywords")["groups"]["brain"]
        assert brain["tokens"] == [
            "brain", "cav", "gtvmet", "gtvmets", "frontal", "parietal", "occipital", "temporal",
            "cereb", "cere", "cerebell", "cerebellum", "avm"]
        assert brain["exclude_tokens"] == ["ring", "opt", "avoid"]

    def test_bone_vocabulary(self):
        bone = _raw("target_site_keywords")["groups"]["bone"]
        assert bone["tokens"] == [
            "hip", "femur", "rib", "ribs", "pelvis", "pelv", "iliac", "ilium", "ischium", "humerus", "shoulder",
            "scapula", "sternum", "skull", "calvarium"]
        assert "qualified_tokens" not in bone and "context_tokens" not in bone
        spine_exclude = _raw("target_site_keywords")["groups"]["spine"]["exclude_tokens"]
        assert bone["exclude_tokens"] == [
            "breast", "bowel", "bronch", "bronchus", "brachial", "plexus", "lung", "lungs", "kidney", "kidneys",
            "gad", "flair", "mr", "mri", "tri", "triangle", "ring", "opt", "avoid", "lul", "lll", "rul", "rml", "rll",
            "liver", "base"]
        assert "post" in spine_exclude and "post" not in bone["exclude_tokens"]
        assert bone["exclude_sequences"] == [["t1", "c"], ["t2", "c"]]

    def test_lung_vocabulary(self):
        lung = _raw("target_site_keywords")["groups"]["lung"]
        assert lung["tokens"] == ["lung", "lungs", "lul", "lll", "rul", "rml", "rll"]
        assert lung["exclude_tokens"] == ["ring", "opt", "avoid"]
        assert "qualified_tokens" not in lung and "context_tokens" not in lung

    def test_brain_gains_the_gtv_mets_sequence(self):
        brain = _raw("target_site_keywords")["groups"]["brain"]
        assert ["gtv", "mets"] in brain["token_sequences"] and ["gtv", "met"] in brain["token_sequences"]

    def test_description_states_the_context_rule(self):
        text = " ".join(_raw("target_site_keywords")["description"].split())
        for sentence in (
            "qualified_tokens, which count only when the name also holds a context_tokens entry",
            "Vetoes: exclude_tokens and exclude_sequences",
            "Context and exclude tokens are compared with the name token's trailing digits removed",
            "a token equal to one of the group's own qualified tokens is not stripped (only within that group)",
            "A group matches when it has at least one trigger and no veto; brain wins over spine, spine over bone, "
            "bone over lung",
        ):
            assert sentence in text

    def test_shipped_file_loads_through_the_public_loader(self, maps):
        assert load_target_site_keywords() == maps.target_site_keywords
        assert load_target_site_keywords(MAPS_DIR) == maps.target_site_keywords
        assert load_target_site_keywords(str(MAPS_DIR)) == maps.target_site_keywords

    def test_loader_reads_only_its_own_file(self, tmp_path):
        (tmp_path / "target_site_keywords.json").write_bytes((MAPS_DIR / "target_site_keywords.json").read_bytes())
        assert load_target_site_keywords(tmp_path).classify("PTV_T12") == "spine"

    def test_loader_fills_the_optional_lists(self, tmp_path):
        data = {"groups": {"brain": {"tokens": ["brain"], "token_sequences": []}}}
        (tmp_path / "target_site_keywords.json").write_text(json.dumps(data), encoding="utf-8")
        loaded = load_target_site_keywords(tmp_path)
        assert loaded.groups["brain"] == {
            "tokens": ("brain",), "token_sequences": (), "qualified_tokens": (), "context_tokens": (),
            "exclude_tokens": (), "exclude_sequences": ()}

    def test_missing_file_names_the_file(self, tmp_path):
        with pytest.raises(MapError) as exc:
            load_target_site_keywords(tmp_path)
        assert "target_site_keywords.json" in str(exc.value)


def _spine(**over):
    base = _raw("target_site_keywords")["groups"]["spine"]
    base.update(over)
    return base


def _rejected(tmp_path: Path, data: dict, marker: str | tuple[str, ...] = "SYNTHETICX",
              rule: str | None = None) -> None:
    (tmp_path / "target_site_keywords.json").write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises(MapError) as exc:
        load_target_site_keywords(tmp_path)
    assert "target_site_keywords.json" in str(exc.value)
    for m in (marker,) if isinstance(marker, str) else marker:
        assert m.casefold() not in str(exc.value).casefold()
    if rule is not None:
        assert rule in str(exc.value)


class TestTargetKeywordValidation:
    """One rejection per rule of spec 2026-12-08-aria-load-157-spine-context.md section 3."""

    @pytest.mark.parametrize("groups", [
        {}, [], "SYNTHETICX", {"brain": "SYNTHETICX"}, {"brain": ["SYNTHETICX"]},
    ])
    def test_groups_must_be_a_non_empty_object_of_objects(self, tmp_path, groups):
        _rejected(tmp_path, {"groups": groups})

    def test_group_name_other_than_the_four(self, tmp_path):
        # "vertebra" is a real entry of the spine group, so the "never quotes an entry" check is not vacuous
        _rejected(tmp_path, {"groups": {"SYNTHETICXGROUP": _spine()}}, marker=("SYNTHETICX", "vertebra"),
                  rule="a group name is not brain, spine, bone or lung")
        groups = _raw("target_site_keywords")["groups"]
        _rejected(tmp_path, {"groups": {"brain": groups["brain"], "liver": groups["lung"]}},
                  marker="liver", rule="a group name is not brain, spine, bone or lung")

    def test_unknown_group_key(self, tmp_path):
        _rejected(tmp_path, {"groups": {"spine": _spine(SYNTHETICXKEY=["a"])}})

    @pytest.mark.parametrize("over", [
        {"tokens": "SYNTHETICX"}, {"tokens": ["spine", 7]}, {"tokens": None},
        {"token_sequences": "SYNTHETICX"}, {"token_sequences": ["SYNTHETICX"]},
        {"token_sequences": [["SYNTHETICX"]]}, {"token_sequences": [["gtv", 7]]},
        {"qualified_tokens": "SYNTHETICX"}, {"qualified_tokens": [["SYNTHETICX"]]},
        {"context_tokens": {"SYNTHETICX": 1}}, {"context_tokens": [True]},
        {"exclude_tokens": "SYNTHETICX"}, {"exclude_tokens": [["SYNTHETICX", "b"]]},
        {"exclude_sequences": ["SYNTHETICX"]}, {"exclude_sequences": [["SYNTHETICX"]]},
        {"exclude_sequences": "SYNTHETICX"}, {"exclude_sequences": [["t1", 3]]},
    ])
    def test_wrong_list_shape(self, tmp_path, over):
        _rejected(tmp_path, {"groups": {"spine": _spine(**over)}})

    def test_required_lists_may_not_be_missing(self, tmp_path):
        spine = _spine()
        del spine["token_sequences"]
        _rejected(tmp_path, {"groups": {"spine": spine}})

    @pytest.mark.parametrize("entry", ["", "SYNTHETICX_A", "SYNTHETICX A", "SYNTHETICX-A", "SYNTHETICX+", " "])
    @pytest.mark.parametrize("key", ["tokens", "qualified_tokens", "context_tokens", "exclude_tokens"])
    def test_single_entry_with_a_separator_or_empty(self, tmp_path, key, entry):
        spine = _spine()
        spine[key] = [*spine[key], entry]
        _rejected(tmp_path, {"groups": {"spine": spine}}, rule=f"an entry of {key} is empty or holds a separator")

    @pytest.mark.parametrize("key", ["token_sequences", "exclude_sequences"])
    @pytest.mark.parametrize("entry", ["", "SYNTHETICX_A", "SYNTHETICX A", "SYNTHETICX.a"])
    def test_sequence_entry_with_a_separator_or_empty(self, tmp_path, key, entry):
        spine = _spine()
        spine[key] = [*spine[key], ["tok", entry]]
        _rejected(tmp_path, {"groups": {"spine": spine}}, rule=f"an entry of {key} is empty or holds a separator")

    @pytest.mark.parametrize("key", ["context_tokens", "exclude_tokens"])
    def test_context_or_exclude_entry_ending_in_a_digit(self, tmp_path, key):
        spine = _spine()
        spine[key] = [*spine[key], "SYNTHETICX1"]
        _rejected(tmp_path, {"groups": {"spine": spine}})

    def test_qualified_without_context(self, tmp_path):
        _rejected(tmp_path, {"groups": {"spine": _spine(context_tokens=[])}})

    def test_context_without_qualified(self, tmp_path):
        _rejected(tmp_path, {"groups": {"spine": _spine(qualified_tokens=[])}})

    def test_group_without_tokens_sequences_or_qualified(self, tmp_path):
        spine = _spine(tokens=[], token_sequences=[], qualified_tokens=[], context_tokens=[])
        _rejected(tmp_path, {"groups": {"spine": spine}})

    @pytest.mark.parametrize(("first", "second"), [
        ("tokens", "exclude_tokens"), ("tokens", "context_tokens"), ("tokens", "qualified_tokens"),
        ("qualified_tokens", "context_tokens"), ("qualified_tokens", "exclude_tokens"),
        ("context_tokens", "exclude_tokens"), ("tokens", "tokens"), ("exclude_tokens", "exclude_tokens"),
    ])
    def test_casefolded_duplicate_across_the_single_token_lists(self, tmp_path, first, second):
        spine = _spine()
        spine[first] = [*spine[first], "SYNTHETICX"]
        spine[second] = [*spine[second], "syntheticx"]
        _rejected(tmp_path, {"groups": {"spine": spine}})

    @pytest.mark.parametrize(("first", "second"), [
        ("token_sequences", "exclude_sequences"), ("token_sequences", "token_sequences"),
        ("exclude_sequences", "exclude_sequences"),
    ])
    def test_casefolded_duplicate_sequence_within_or_across_the_sequence_lists(self, tmp_path, first, second):
        spine = _spine()
        spine[first] = [*spine[first], ["SYNTHETICX", "a"]]
        spine[second] = [*spine[second], ["syntheticx", "A"]]
        _rejected(tmp_path, {"groups": {"spine": spine}}, rule="a sequence is listed twice")

    def test_a_sequence_and_its_reverse_are_different(self, tmp_path):
        spine = _spine(token_sequences=[["a", "b"]], exclude_sequences=[["b", "a"]])
        (tmp_path / "target_site_keywords.json").write_text(json.dumps({"groups": {"spine": spine}}), encoding="utf-8")
        assert load_target_site_keywords(tmp_path).groups["spine"]["exclude_sequences"] == (("b", "a"),)

    @pytest.mark.parametrize("order", [
        ["spine", "brain"], ["bone", "spine"], ["lung", "bone"], ["bone", "brain"], ["lung", "brain"],
        ["lung", "spine"], ["brain", "bone", "spine"], ["lung", "brain", "spine", "bone"],
        ["spine", "brain", "bone", "lung"],
    ])
    def test_groups_out_of_order_are_rejected(self, tmp_path, order):
        groups = _raw("target_site_keywords")["groups"]
        # the marker is a real entry of a group in the map, so the "never quotes an entry" check is not vacuous
        marker = "frontal" if "brain" in order else "hip" if "bone" in order else "lul"
        _rejected(tmp_path, {"groups": {name: groups[name] for name in order}}, marker=marker,
                  rule="groups must appear in the order brain, spine, bone, lung (the first matching group wins)")

    def test_an_unknown_name_is_reported_before_the_order(self, tmp_path):
        groups = _raw("target_site_keywords")["groups"]
        _rejected(tmp_path, {"groups": {"lung": groups["lung"], "brain": groups["brain"], "liver": groups["bone"]}},
                  marker="liver", rule="a group name is not brain, spine, bone or lung")

    @pytest.mark.parametrize("order", [
        ["bone"], ["spine", "lung"], ["brain", "bone"], ["brain", "spine", "bone", "lung"], ["brain", "lung"],
    ])
    def test_a_subset_in_order_loads(self, tmp_path, order):
        groups = _raw("target_site_keywords")["groups"]
        (tmp_path / "target_site_keywords.json").write_text(
            json.dumps({"groups": {name: groups[name] for name in order}}), encoding="utf-8")
        assert list(load_target_site_keywords(tmp_path).groups) == order

    def test_a_single_group_needs_no_order(self, tmp_path):
        data = {"groups": {"spine": _spine()}}
        (tmp_path / "target_site_keywords.json").write_text(json.dumps(data), encoding="utf-8")
        assert list(load_target_site_keywords(tmp_path).groups) == ["spine"]

    def test_load_maps_rejects_it_too(self, tmp_path):
        for path in MAPS_DIR.glob("*.json"):
            (tmp_path / path.name).write_bytes(path.read_bytes())
        data = {"groups": {"SYNTHETICXGROUP": _spine()}}
        (tmp_path / "target_site_keywords.json").write_text(json.dumps(data), encoding="utf-8")
        with pytest.raises(MapError) as exc:
            load_maps(tmp_path)
        assert "target_site_keywords.json" in str(exc.value)
        assert "SYNTHETICX" not in str(exc.value)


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
        assert maps.race.report_label("NA") == "NA"  # the DWH placeholder lookup row, counted by name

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


# ------------------------------------------------------------------ every coded value resolves to an O3 code (#253)

RULES_SOURCE = ROOT / "src" / "aria_load" / "rules.py"
PLAN_MODALITY = ("RTTreatedPlan_Modality", "RTPhase_Modality")
ANY_TECHNIQUE = ("RTTreatedPlanDetailsXRT_Technique", "RTPhase_Technique")
DOSE_UNITS = ("RTTreatedPlanTargetDose_DoseUnit", "RTPrescriptionTargetDose_DoseUnit", "RTPhaseTargetDose_DoseUnit")

# The value names hard-coded in rules.py (and in rows.py for the dose unit) that reach a coded column: function name
# in rules.py -> (the attributes the returned names feed, the names). ``TestCodedValuesResolve`` parses rules.py and
# fails when one of these functions returns a literal that is not listed.
RULES_LITERALS: dict[str, tuple[tuple[str, ...], frozenset[str]]] = {
    "_brachy_modality": (PLAN_MODALITY, frozenset({"PDR", "HDR", "LDR-PERM", "LDR-TEMP"})),
    "course_objective": (("RTCourse_Objective",), frozenset({"Palliative"})),
    "dose_delivery_category": (
        ("RTTreatedPlan_DoseDeliveryCategory",),
        frozenset({"SRS", "SBRT", "Conventional", "Moderately Hypofractionated", "Ultrahypofractionated"})),
    "vital_status": (("PatientInformation_VitalStatus",), frozenset({"Dead", "Alive"})),
}
RESULT_CONSTRUCTORS = ("DoseCategoryResult", "ObjectiveResult")


def _returned_literals(function: ast.FunctionDef | ast.AsyncFunctionDef) -> set[str]:
    """The string literals a function can return: directly, in a conditional or as the value of a result object."""
    found: set[str] = set()

    def collect(node: ast.AST) -> None:
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            found.add(node.value)
        elif isinstance(node, ast.IfExp):
            collect(node.body)
            collect(node.orelse)
        elif isinstance(node, ast.BoolOp):
            for value in node.values:
                collect(value)
        elif isinstance(node, ast.Tuple):
            for element in node.elts:
                collect(element)
        elif isinstance(node, ast.Call) and getattr(node.func, "id", None) in RESULT_CONSTRUCTORS and node.args:
            collect(node.args[0])

    for node in ast.walk(function):
        if isinstance(node, ast.Return) and node.value is not None:
            collect(node.value)
    return found


# A function of rules.py that returns a string literal but whose result never reaches ``RowSchema.coded_value``, so
# the literal is not an O3 value name. The reason is confirmed against the call sites in rows.py.
NOT_CODED_REASONS: dict[str, str] = {
    "_fold": "a case-folding helper used only inside rules.py comparisons and grouping keys; its result is never a column value",
    "classify_plan": ("its 'ebrt'/'brachy'/'radpharm' result is only compared in rows.py and counted in the report "
                      "(RowFacts.plan_class); it is never written to a column"),
}
NOT_CODED_FUNCTIONS = frozenset(NOT_CODED_REASONS)


def _functions_of(tree: ast.AST) -> list[ast.FunctionDef | ast.AsyncFunctionDef]:
    """Every function definition node, ``ast.walk`` order: two same-name defs give two nodes."""
    return [n for n in ast.walk(tree) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))]


def _the_function(functions: list[ast.FunctionDef | ast.AsyncFunctionDef],
                  name: str) -> ast.FunctionDef | ast.AsyncFunctionDef:
    """The one def called ``name``; fails (not asserts) when there are none or several, so a duplicate is caught."""
    found = [function for function in functions if function.name == name]
    if len(found) != 1:
        pytest.fail(f"expected exactly one def of {name}, found {len(found)}")
    return found[0]


def _unlisted_literal_functions(source: str) -> list[str]:
    """The functions of ``source`` that can return a string literal and are in neither list (``ast.walk`` order)."""
    return [function.name for function in _functions_of(ast.parse(source))
            if _returned_literals(function) and function.name not in RULES_LITERALS
            and function.name not in NOT_CODED_FUNCTIONS]


class TestCodedValuesResolve:
    """Database-free: every value name a coded column can receive resolves for the attribute it feeds."""

    @pytest.fixture(scope="class")
    def codes(self) -> StandardValueCodes:
        return StandardValueCodes(O3DataModel(str(FIXED_SCHEMA), clean=True))

    @staticmethod
    def _resolves(codes, attributes, names, where):
        assert names, where
        for attribute in attributes:
            assert codes.is_coded(attribute), attribute
            for name in sorted(names):
                code = codes.code_for(attribute, name)
                assert code in codes.codes_for(attribute), (where, attribute, name)
                assert re.fullmatch(r"O3_\d{7}_\d{5}", code), (where, attribute, name)

    @pytest.mark.parametrize(("name", "attributes"), [
        ("sex", ("Patient_SexAtBirth",)),
        ("race", ("Patient_Race",)),
        ("ethnicity", ("Patient_Ethnicity",)),
        ("language", ("PatientInformation_LanguageSpokenAtHome",)),
        ("course_intent", ("RTCourse_Objective",)),
        ("xrt_technique", ANY_TECHNIQUE),  # phase_technique copies the EBRT plans' technique into RTPhase
        ("brachy_technique", ("RTTreatedPlanDetailsBrachytherapy_Technique",)),
        ("rx_technique", ("RTPhase_Technique",)),
    ])
    def test_every_coded_map_output_resolves(self, maps, codes, name, attributes):
        cmap = getattr(maps, name)
        assert cmap.o3_column in attributes
        outputs = {v for v in cmap.entries.values() if v is not None}
        self._resolves(codes, attributes, outputs, name)

    def test_machine_overrides_resolve(self, maps, codes):
        by_field: dict[str, set[str]] = {"modality": set(), "category": set(), "technique": set()}
        for machine_id in maps.machines.machine_ids:
            override = maps.machines.override_for(machine_id)
            for field_name, names in by_field.items():
                if getattr(override, field_name) is not None:
                    names.add(getattr(override, field_name))
        self._resolves(codes, PLAN_MODALITY, by_field["modality"], "machines modality")
        self._resolves(codes, ("RTTreatedPlan_DoseDeliveryCategory",), by_field["category"], "machines category")
        self._resolves(codes, ANY_TECHNIQUE, by_field["technique"], "machines technique")

    def test_delivery_devices_resolve(self, maps, codes):
        self._resolves(codes, ("RTTreatedPlanDetailsXRT_DeliveryDevice",), set(maps.delivery_devices.values()),
                       "delivery_device_map")
        # the map loader accepts any of DELIVERY_DEVICES, so every one of them must resolve
        self._resolves(codes, ("RTTreatedPlanDetailsXRT_DeliveryDevice",), set(DELIVERY_DEVICES), "DELIVERY_DEVICES")

    def test_patient_positions_resolve(self, codes):
        self._resolves(codes, ("RTTreatedPlan_PatientPosition",), set(POSITION_MAP.values()), "POSITION_MAP")

    def test_rules_constants_resolve(self, codes):
        self._resolves(codes, PLAN_MODALITY, set(rules._RADIATION_MODALITY.values()), "_RADIATION_MODALITY")
        self._resolves(codes, DOSE_UNITS, {rules.TARGET_DOSE_UNIT}, "TARGET_DOSE_UNIT")
        # rows.py: a proton plan's plan-level target dose is in cobalt gray equivalent
        self._resolves(codes, ("RTTreatedPlanTargetDose_DoseUnit",), {"CGE", "Gy"}, "rows.build_target_dose_row")

    @pytest.mark.parametrize("function", sorted(RULES_LITERALS))
    def test_rules_literals_resolve(self, codes, function):
        attributes, names = RULES_LITERALS[function]
        self._resolves(codes, attributes, names, function)

    def test_rules_functions_return_no_literal_that_is_not_listed(self):
        """A new literal in a function that feeds a coded column must be added to ``RULES_LITERALS`` (and so resolved)."""
        tree = ast.parse(RULES_SOURCE.read_text(encoding="utf-8"))
        functions = _functions_of(tree)
        for name, (_, listed) in RULES_LITERALS.items():
            returned = _returned_literals(_the_function(functions, name))
            assert returned == listed, (name, sorted(returned ^ listed))

    def test_every_literal_returning_function_in_rules_is_listed_or_allowed(self):
        """Every function of ``rules.py`` that can return a string literal is in ``RULES_LITERALS`` or allowed."""
        assert _unlisted_literal_functions(RULES_SOURCE.read_text(encoding="utf-8")) == []

    def test_the_not_coded_allowlist_is_exactly_the_confirmed_pair(self):
        assert {"_fold", "classify_plan"} == NOT_CODED_FUNCTIONS
        assert set(NOT_CODED_REASONS) == NOT_CODED_FUNCTIONS
        assert all(reason and "\n" not in reason for reason in NOT_CODED_REASONS.values())
        assert not NOT_CODED_FUNCTIONS & set(RULES_LITERALS)

    def test_the_not_coded_functions_really_return_literals(self):
        """An allowlist entry that no longer returns a literal is stale: it must be dropped."""
        functions = _functions_of(ast.parse(RULES_SOURCE.read_text(encoding="utf-8")))
        for name in NOT_CODED_FUNCTIONS:
            assert _returned_literals(_the_function(functions, name)), name

    def test_the_guard_flags_a_new_literal_returning_function(self):
        """Self-test: the guard flags a synthetic function that is in neither ``RULES_LITERALS`` nor the allowlist."""
        source = (
            "def vital_status(x):\n    return 'Dead' if x else 'Alive'\n"
            "def _fold(x):\n    return ''\n"
            "def brand_new_category(x):\n    return 'SYNTHETIC_VALUE'\n"
            "def conditional_new(x):\n    return ('A' if x else None)\n"
            "def no_literal(x):\n    return x\n"
        )
        assert _unlisted_literal_functions(source) == ["brand_new_category", "conditional_new"]

    def test_the_guard_flags_a_new_literal_in_a_nested_function(self):
        source = "def outer(x):\n    def inner():\n        return 'SYNTHETIC_VALUE'\n    return inner\n"
        assert "inner" in _unlisted_literal_functions(source)

    def test_the_guard_is_quiet_for_listed_and_allowed_functions_only(self):
        source = "def course_objective(x):\n    return 'Palliative'\ndef classify_plan(x):\n    return 'ebrt'\n"
        assert _unlisted_literal_functions(source) == []

    def test_functions_of_returns_every_def_node_in_walk_order(self):
        """Two same-name defs give two nodes, and an async def is a node too."""
        source = (
            "def dup(x):\n    return 'A'\n"
            "async def fetch(x):\n    return 'B'\n"
            "def dup(x):\n    return 'C'\n"
        )
        functions = _functions_of(ast.parse(source))
        assert [(type(f), f.name) for f in functions] == [
            (ast.FunctionDef, "dup"), (ast.AsyncFunctionDef, "fetch"), (ast.FunctionDef, "dup")]

    def test_returned_literals_accepts_an_async_def(self):
        function = _functions_of(ast.parse("async def fetch(x):\n    return 'SYNTHETIC_VALUE'\n"))[0]
        assert _returned_literals(function) == {"SYNTHETIC_VALUE"}

    def test_the_guard_flags_an_unlisted_literal_returning_async_def(self):
        source = "async def brand_new_async(x):\n    return 'SYNTHETIC_VALUE'\n"
        assert _unlisted_literal_functions(source) == ["brand_new_async"]

    def test_the_guard_checks_two_unlisted_same_name_defs_separately(self):
        source = "def dup(x):\n    return 'A'\ndef dup(x):\n    return 'B'\n"
        assert _unlisted_literal_functions(source) == ["dup", "dup"]

    def test_the_function_returns_the_single_def_with_that_name(self):
        functions = _functions_of(ast.parse("def vital_status(x):\n    return 'Dead'\ndef other(x):\n    return x\n"))
        assert _the_function(functions, "vital_status") is functions[0]

    def test_the_function_fails_on_two_defs_with_the_same_name(self):
        source = "def vital_status(x):\n    return 'Dead'\ndef vital_status(x):\n    return 'Alive'\n"
        with pytest.raises(pytest.fail.Exception, match="vital_status") as raised:
            _the_function(_functions_of(ast.parse(source)), "vital_status")
        assert "2" in str(raised.value)

    def test_the_function_fails_on_a_missing_name(self):
        functions = _functions_of(ast.parse("def other(x):\n    return x\n"))
        with pytest.raises(pytest.fail.Exception, match="vital_status") as raised:
            _the_function(functions, "vital_status")
        assert "0" in str(raised.value)


def _broken_maps(tmp_path: Path, name: str, edit) -> Path:
    """A copy of the shipped maps with ``edit`` applied to the data of ``name``."""
    folder = tmp_path / "maps"
    shutil.copytree(MAPS_DIR, folder)
    path = folder / f"{name}.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    edit(data)
    path.write_text(json.dumps(data), encoding="utf-8")
    return folder


class TestBrokenMapFiles:
    """Every load-time rule refuses the file, naming the file and the rule, never a value from it."""

    @pytest.mark.parametrize("name, edit, rule", [
        ("dx_site", lambda d: d["entries"].update(SYNTHETICX=None), "every entry needs a class"),
        ("dx_site", lambda d: d.pop("default"), "a default class is required"),
        ("race", lambda d: d["ethnicity_entries"].update(SYNTHETICX=None), "must be a subset of entries"),
        ("palliative_schedules", lambda d: d["schedules"][0].update(fractions=0), "invalid value"),
        ("palliative_schedules", lambda d: d["schedules"][0].update(fractions=True), "invalid value"),
        ("palliative_schedules", lambda d: d["schedules"][0].update(n_plans=-1), "invalid value"),
        ("palliative_schedules", lambda d: d["schedules"][0].update(total_gy="0"), "invalid value"),
        ("palliative_schedules", lambda d: d["schedules"].append(d["schedules"][0]), "duplicate schedule"),
        ("machines", lambda d: d["machines"].update(SYNTHETICX={"SYNTHETICX_FIELD": "Photon"}), "known override fields"),
        ("machines", lambda d: d["machines"].update(SYNTHETICX={}), "known override fields"),
        ("icd_site", lambda d: d["groups"].update(SYNTHETICX=["c 71"]), "a prefix is listed twice"),   # another group
        ("icd_site", lambda d: d["groups"].update(SYNTHETICX=["Q99.1", "q991"]), "a prefix is listed twice"),
    ])
    def test_refused(self, tmp_path, name, edit, rule):
        with pytest.raises(MapError) as exc:
            load_maps(_broken_maps(tmp_path, name, edit))
        text = str(exc.value)
        assert name in text and rule in text and "SYNTHETICX" not in text

    def test_the_unedited_copy_loads(self, tmp_path):
        load_maps(_broken_maps(tmp_path, "race", lambda d: None))

    def test_an_icd_code_matches_without_its_spaces_and_dots(self, maps):
        assert maps.icd_site.lookup(" c 71.1 ") == maps.icd_site.lookup("C711") == "brain"
