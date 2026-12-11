"""Tests for the load-aria patient class helpers (spec 2026-12-11-aria-load-test-patients.md, decisions 3-5, 7, 8).

Plain invented names live in ``tests/fixtures/patient_class_cases.json``. Valid-MRN-shaped IDs are built here at
runtime (``MRN``) so no such literal is committed. Every negative case asserts the step or term that fired.
"""
from __future__ import annotations

import json
import unicodedata
from dataclasses import replace
from pathlib import Path

import pytest

from aria_load import patient_class as pc
from aria_load.maps import MapError

ROOT = Path(__file__).resolve().parents[2]
RULES_PATH = ROOT / "src" / "Resources" / "aria_maps" / "patient_class_rules.json"
CASES_PATH = ROOT / "tests" / "fixtures" / "patient_class_cases.json"

MRN = "9" + "0" * 8          # a valid MRN: 9 digits, first 9, second 0-8
LEGACY = "5" + "0" * 8       # 9 digits, not a valid MRN
PLACEHOLDERS = {"{MRN}": MRN, "{LEGACY}": LEGACY}

LIST_KEYS = (
    "distinctive_terms", "weak_terms", "strong_terms", "compound_terms", "multiword_terms", "do_not_use_terms",
    "s2_organization_names", "s2_organization_tokens", "s4_last_names", "s4_first_names",
    "s5_body_part_last_names", "r2b_last_names", "r8_prefixes", "interface_accounts",
)
TERM_KEYS = (
    "distinctive_terms", "weak_terms", "strong_terms", "compound_terms", "multiword_terms", "do_not_use_terms",
    "s2_organization_tokens",
)


def _expand(text: str) -> str:
    for token, value in PLACEHOLDERS.items():
        text = text.replace(token, value)
    return text


def _cases(section: str) -> list:
    data = json.loads(CASES_PATH.read_text(encoding="utf-8"))
    return data[section]


NAMES = json.loads(CASES_PATH.read_text(encoding="utf-8"))["names"]   # plain invented names (fixture only)
LAST, FIRST = NAMES["last"], NAMES["first"]
SHORT_LAST, SHORT_FIRST = NAMES["short_last"], NAMES["short_first"]
WEAK_LAST = NAMES["weak_last"]
ACCENT_LAST, ACCENT_FIRST, DECOMPOSED_FIRST = NAMES["accent_last"], NAMES["accent_first"], NAMES["decomposed_first"]


@pytest.fixture(scope="module")
def rules() -> pc.PatientClassRules:
    return pc.load_patient_class_rules(pc.DEFAULT_RULES_PATH)


def _raw() -> dict:
    return json.loads(RULES_PATH.read_text(encoding="utf-8"))


class TestRulesFile:
    def test_default_path_is_the_packaged_file(self):
        assert pc.DEFAULT_RULES_PATH == RULES_PATH
        assert RULES_PATH.is_file()

    def test_lf_with_trailing_newline(self):
        raw = RULES_PATH.read_bytes()
        assert raw.endswith(b"\n")
        assert b"\r" not in raw

    def test_version_and_keys(self):
        data = _raw()
        assert data["rules_version"] == "v5"
        for key in LIST_KEYS:
            assert isinstance(data[key], list) and data[key], key

    def test_weak_list_is_the_decision_5_list(self):
        weak = {term.casefold() for term in _raw()["weak_terms"]}
        assert weak == {
            "lucy", "syed", "couch", "marker", "atlas", "water", "board", "solid", "insert", "laser", "cushion",
            "sample", "study", "program", "practice", "emergency", "volunteer", "template", "workflow", "research",
            "student", "anon", "scanner", "gating", "cylinder", "applicator", "bolus", "aria", "rando", "siemens",
            "velocity", "halcyon", "ethos",
        }

    def test_strong_list_is_the_decision_5_list(self):
        strong = {term.casefold() for term in _raw()["strong_terms"]}
        assert strong == {
            "test", "phantom", "qa", "teaching", "training", "demo", "physics", "dummy", "fake", "study", "resident",
        }

    def test_do_not_use_list_is_the_decision_5_list(self):
        terms = {term.casefold() for term in _raw()["do_not_use_terms"]}
        assert terms == {
            "do not use", "don't use", "do note use", "dnu", "archived", "merged", "duplicate", "dup",
        }

    def test_no_term_sits_in_two_term_lists_except_strong_study(self):
        data = _raw()
        seen: dict[str, str] = {}
        both = set()
        for key in ("distinctive_terms", "weak_terms", "compound_terms", "multiword_terms", "do_not_use_terms"):
            for term in data[key]:
                folded = term.casefold()
                assert folded not in seen, (folded, key, seen.get(folded))
                seen[folded] = key
        for term in data["strong_terms"]:
            if term.casefold() in seen:
                both.add(term.casefold())
        assert both == {"study"}

    def test_the_original_qa_term_list_is_covered(self):
        original = [
            "test", "phantom", "QA", "teaching", "training", "resident", "student", "program", "demo", "anon",
            "physics", "physicist", "dosimetry", "study", "research", "sample", "template", "commissioning",
            "benchmark", "practice", "workflow", "site visit", "Winston-Lutz", "DailyQA", "MonthlyQA", "DQA",
            "Rando", "CatPhan", "CIRS", "Lucy", "MapCheck", "ArcCheck", "MatriXX", "MapRT", "QFix", "BrainLab",
            "Mobetron", "HyperSight", "Ethos", "Halcyon", "Radformation", "ProKnow", "Velocity", "iPlan",
            "ClearCalc", "CivaSheet", "GammaTile", "IROC", "RPC", "ICRU", "AAMD", "RTOG", "IMRT", "VMAT",
            "RapidArc", "SRS", "SBRT", "IGRT", "HDR", "brachy", "isocenter", "DLG", "MLC", "CBCT", "applicator",
            "cylinder", "tandem", "ovoid", "Syed", "fiducial", "marker", "bolus", "board", "cushion", "couch",
            "insert", "laser", "gating", "water", "solid", "scanner", "Varian", "Elekta", "Siemens", "ARIA",
            "Eclipse", "emergency", "cadaver", "atlas", "barium", "volunteer", "prototype",
        ]
        data = _raw()
        listed = {
            term.casefold()
            for key in ("distinctive_terms", "weak_terms", "strong_terms", "compound_terms", "multiword_terms")
            for term in data[key]
        }
        assert [t for t in original if t.casefold() not in listed] == []


class TestLoader:
    def test_loads_the_default_file(self, rules):
        assert rules.rules_version == "v5"
        assert "Aria" in rules.weak_terms
        assert isinstance(rules.strong_terms, tuple)

    def test_rules_are_frozen(self, rules):
        with pytest.raises(AttributeError):
            rules.rules_version = "v6"  # type: ignore[misc]

    def test_missing_file_names_the_file(self, tmp_path):
        with pytest.raises(MapError) as exc:
            pc.load_patient_class_rules(tmp_path / "SYNTHETIC_rules.json")
        assert "SYNTHETIC_rules.json" in str(exc.value)
        assert str(tmp_path) not in str(exc.value)

    def test_invalid_json_names_the_file(self, tmp_path):
        path = tmp_path / "SYNTHETIC_rules.json"
        path.write_text("{not json SYNTHETIC_LEAK", encoding="utf-8")
        with pytest.raises(MapError) as exc:
            pc.load_patient_class_rules(path)
        assert "SYNTHETIC_rules.json" in str(exc.value)
        assert "SYNTHETIC_LEAK" not in str(exc.value)

    def test_top_level_must_be_an_object(self, tmp_path):
        path = tmp_path / "SYNTHETIC_rules.json"
        path.write_text("[]", encoding="utf-8")
        with pytest.raises(MapError) as exc:
            pc.load_patient_class_rules(path)
        assert "SYNTHETIC_rules.json" in str(exc.value)

    def _write(self, tmp_path, data) -> Path:
        path = tmp_path / "SYNTHETIC_rules.json"
        path.write_text(json.dumps(data), encoding="utf-8")
        return path

    @pytest.mark.parametrize("key", LIST_KEYS + ("rules_version",))
    def test_a_missing_key_is_refused(self, tmp_path, key):
        data = _raw()
        del data[key]
        with pytest.raises(MapError) as exc:
            pc.load_patient_class_rules(self._write(tmp_path, data))
        assert "SYNTHETIC_rules.json" in str(exc.value)

    @pytest.mark.parametrize("key", LIST_KEYS)
    def test_a_non_list_is_refused_without_echoing_the_value(self, tmp_path, key):
        data = _raw()
        data[key] = "SYNTHETIC_LEAK"
        with pytest.raises(MapError) as exc:
            pc.load_patient_class_rules(self._write(tmp_path, data))
        assert "SYNTHETIC_rules.json" in str(exc.value)
        assert "SYNTHETIC_LEAK" not in str(exc.value)

    @pytest.mark.parametrize("key", LIST_KEYS)
    def test_a_non_string_entry_is_refused_without_echoing_the_value(self, tmp_path, key):
        data = _raw()
        data[key] = [*data[key], ["SYNTHETIC_LEAK"]]
        with pytest.raises(MapError) as exc:
            pc.load_patient_class_rules(self._write(tmp_path, data))
        assert "SYNTHETIC_rules.json" in str(exc.value)
        assert "SYNTHETIC_LEAK" not in str(exc.value)

    @pytest.mark.parametrize("key", LIST_KEYS)
    @pytest.mark.parametrize("blank", ["", "  "])
    def test_a_blank_entry_is_refused(self, tmp_path, key, blank):
        # an empty prefix starts every string and an empty term matches everything
        data = _raw()
        data[key] = [*data[key], blank]
        with pytest.raises(MapError) as exc:
            pc.load_patient_class_rules(self._write(tmp_path, data))
        assert "SYNTHETIC_rules.json" in str(exc.value)

    @pytest.mark.parametrize("key", TERM_KEYS)
    def test_a_term_without_letters_or_digits_is_refused(self, tmp_path, key):
        data = _raw()
        data[key] = [*data[key], "--"]
        with pytest.raises(MapError) as exc:
            pc.load_patient_class_rules(self._write(tmp_path, data))
        assert "SYNTHETIC_rules.json" in str(exc.value)

    @pytest.mark.parametrize("version", [5, None, "", ["v5"]])
    def test_rules_version_must_be_a_string(self, tmp_path, version):
        data = _raw()
        data["rules_version"] = version
        with pytest.raises(MapError) as exc:
            pc.load_patient_class_rules(self._write(tmp_path, data))
        assert "SYNTHETIC_rules.json" in str(exc.value)

    def test_a_valid_custom_file_loads(self, tmp_path):
        data = _raw()
        data["strong_terms"] = ["SYNTHETICTERM"]
        loaded = pc.load_patient_class_rules(self._write(tmp_path, data))
        assert loaded.strong_terms == ("SYNTHETICTERM",)
        assert [m.term for m in pc.term_matches(loaded, "SYNTHETICTERM2", field=pc.FIELD_ID)] == ["SYNTHETICTERM"]


class TestText:
    def test_none_is_the_empty_string(self):
        assert pc.normalize_text(None) == ""

    def test_trim(self):
        assert pc.normalize_text(" \t ab cd \u00a0") == "ab cd"

    def test_nfc(self):
        assert DECOMPOSED_FIRST != ACCENT_FIRST
        assert pc.normalize_text(DECOMPOSED_FIRST) == ACCENT_FIRST
        assert unicodedata.is_normalized("NFC", pc.normalize_text(DECOMPOSED_FIRST))

    def test_tokens_split_on_anything_that_is_not_a_letter_or_ascii_digit(self):
        assert pc.tokenize("a_b-c d.e/f'g") == ["a", "b", "c", "d", "e", "f", "g"]

    def test_tokens_never_split_on_case(self):
        assert pc.tokenize("PhantomHead") == ["phantomhead"]

    def test_tokens_are_case_folded(self):
        assert pc.tokenize("PHANTOM Head") == ["phantom", "head"]

    def test_a_non_ascii_digit_is_a_separator(self):
        assert pc.tokenize("ab\u0663cd") == ["ab", "cd"]
        assert pc.tokenize("ab\u00b2cd") == ["ab", "cd"]

    def test_unicode_letters_are_kept(self):
        assert pc.tokenize(f"{ACCENT_LAST} {ACCENT_FIRST}") == [ACCENT_LAST.casefold(), ACCENT_FIRST.casefold()]

    def test_ascii_digits_are_kept_in_tokens(self):
        assert pc.tokenize("TEST3 x9") == ["test3", "x9"]

    def test_clean_first_name_drops_digits_and_periods(self):
        assert pc.clean_first_name(" J. ") == "J"
        assert pc.clean_first_name("2024") == ""
        assert pc.clean_first_name("ab3cd") == "abcd"
        assert pc.clean_first_name(None) == ""

    def test_clean_first_name_keeps_non_ascii_digits(self):
        assert pc.clean_first_name("Ana\u0663") == "Ana\u0663"


class TestValidMrn:
    @pytest.mark.parametrize("value", [MRN, "9" + "8" + "1" * 7, f" {MRN} ", MRN + "\n"])
    def test_valid(self, value):
        assert pc.is_valid_mrn(value) is True

    @pytest.mark.parametrize(
        "value",
        [
            "9" + "9" + "0" * 7,        # second digit 9
            "8" + "0" * 8,              # first digit not 9
            "9" + "0" * 7,              # eight digits
            "9" + "0" * 9,              # ten digits
            "9" + "0" * 7 + "x",        # a letter
            "9" + "\u0660" * 8,         # non-ASCII digits
            "9" + "0" * 3 + " " + "0" * 5,   # embedded whitespace
            "",
            None,
        ],
    )
    def test_invalid(self, value):
        assert pc.is_valid_mrn(value) is False


class TestTermMatching:
    @pytest.mark.parametrize("case", _cases("term_matches"), ids=lambda c: f"{c['field']}:{c['text']}:{c['valid_mrn']}")
    def test_fixture_cases(self, rules, case):
        found = pc.term_matches(rules, case["text"], field=case["field"], kinds=pc.ALL_KINDS, valid_mrn=case["valid_mrn"])
        assert sorted((m.kind, m.term) for m in found) == sorted(tuple(pair) for pair in case["expect"])

    def test_plural_s_only_for_distinctive_strong_and_multiword(self, rules):
        plural = {kind: bool(pc.term_matches(rules, text, field=pc.FIELD_LAST, kinds=(kind,)))
                  for kind, text in (
                      (pc.KIND_STRONG, "TESTS"), (pc.KIND_DISTINCTIVE, "Varians"), (pc.KIND_WEAK, "Waters"),
                      (pc.KIND_COMPOUND, "DQAs"), (pc.KIND_MULTIWORD, "Winston Lutzs"),
                      (pc.KIND_DO_NOT_USE, "Dups"))}
        assert plural == {pc.KIND_STRONG: True, pc.KIND_DISTINCTIVE: True, pc.KIND_WEAK: False,
                          pc.KIND_COMPOUND: False, pc.KIND_MULTIWORD: True, pc.KIND_DO_NOT_USE: False}

    def test_digits_follow_every_kind(self, rules):
        for kind, text in ((pc.KIND_STRONG, "TEST3"), (pc.KIND_DISTINCTIVE, "Varian3"), (pc.KIND_WEAK, "Water3"),
                           (pc.KIND_COMPOUND, "DQA3"), (pc.KIND_MULTIWORD, "Winston Lutz3"),
                           (pc.KIND_DO_NOT_USE, "Dup3")):
            assert [m.kind for m in pc.term_matches(rules, text, field=pc.FIELD_LAST, kinds=(kind,))] == [kind], kind

    def test_a_term_matches_in_the_middle_of_a_run_of_tokens(self, rules):
        found = pc.term_matches(rules, "ab Do Not Use cd", field=pc.FIELD_LAST, kinds=(pc.KIND_DO_NOT_USE,))
        assert [m.term for m in found] == ["Do Not Use"]

    def test_every_strong_term_is_a_qa_term(self, rules):
        for term in rules.strong_terms:
            found = pc.term_matches(rules, term, field=pc.FIELD_LAST, valid_mrn=True)
            assert pc.KIND_STRONG in {m.kind for m in found}, term

    def test_strong_terms_are_never_ignored_for_a_valid_mrn(self, rules):
        for term in rules.strong_terms:
            assert pc.find_qa_term(rules, term, field=pc.FIELD_FIRST, valid_mrn=True) is not None, term

    def test_weak_terms_are_ignored_for_a_valid_mrn_and_count_otherwise(self, rules):
        for term in rules.weak_terms:
            if term.casefold() in {t.casefold() for t in rules.strong_terms}:
                continue
            assert pc.find_qa_term(rules, term, field=pc.FIELD_LAST, valid_mrn=True) is None, term
            match = pc.find_qa_term(rules, term, field=pc.FIELD_LAST, valid_mrn=False)
            assert match is not None and match.kind == pc.KIND_WEAK, term

    def test_every_listed_term_matches_itself(self, rules):
        for kind, terms in (
            (pc.KIND_DISTINCTIVE, rules.distinctive_terms), (pc.KIND_COMPOUND, rules.compound_terms),
            (pc.KIND_MULTIWORD, rules.multiword_terms), (pc.KIND_DO_NOT_USE, rules.do_not_use_terms),
            (pc.KIND_WEAK, rules.weak_terms), (pc.KIND_STRONG, rules.strong_terms),
        ):
            for term in terms:
                found = pc.term_matches(rules, term, field=pc.FIELD_ID, kinds=(kind,))
                assert term in [m.term for m in found], (kind, term)

    def test_unknown_field_is_refused(self, rules):
        with pytest.raises(ValueError):
            pc.term_matches(rules, "x", field="nope")

    def test_unknown_kind_is_refused(self, rules):
        with pytest.raises(ValueError):
            pc.term_matches(rules, "x", field=pc.FIELD_ID, kinds=("nope",))

    def test_none_text_matches_nothing(self, rules):
        assert pc.term_matches(rules, None, field=pc.FIELD_LAST) == ()

    def test_name_helper_matches_the_cleaned_first_name(self, rules):
        # digits and periods are removed before matching, so "Fa7ke." is "Fake"
        found = pc.name_term_matches(rules, LAST, "Fa7ke.")
        assert [(m.kind, m.term) for m in found] == [(pc.KIND_STRONG, "FAKE")]

    def test_name_helper_matches_the_last_name(self, rules):
        found = pc.name_term_matches(rules, "Phantom", FIRST)
        assert [(m.kind, m.term) for m in found] == [(pc.KIND_STRONG, "PHANTOM")]
        assert pc.name_term_matches(rules, LAST, FIRST) == ()

    def test_name_helper_applies_the_last_name_prefix_rules(self, rules):
        assert [m.term for m in pc.name_term_matches(rules, "ZZ" + LAST, FIRST)] == ["ZZ"]
        assert pc.name_term_matches(rules, LAST, "ZZ" + FIRST) == ()

    def test_id_helper_applies_the_id_prefix_rules(self, rules):
        found = pc.id_term_matches(rules, "QA_" + "1" * 3, kinds=(pc.KIND_PREFIX,))
        assert [m.term for m in found] == ["QA_"]

    def test_helpers_pass_kinds_and_valid_mrn_through(self, rules):
        assert pc.name_term_matches(rules, WEAK_LAST, FIRST, valid_mrn=True) == ()
        assert [m.kind for m in pc.name_term_matches(rules, WEAK_LAST, FIRST)] == [pc.KIND_WEAK]
        assert pc.name_term_matches(rules, WEAK_LAST, FIRST, kinds=(pc.KIND_STRONG,)) == ()


class TestPersonStyle:
    @pytest.mark.parametrize("case", _cases("person_style"), ids=lambda c: c["case"])
    def test_fixture_cases(self, rules, case):
        patient_id = _expand(case["id"])
        failed = pc.person_style_failed_step(
            rules, case["last"], case["first"], valid_mrn=pc.is_valid_mrn(patient_id),
            through=case.get("through", "S7"),
        )
        assert failed == case["expect"], case["case"]

    @pytest.mark.parametrize("case", _cases("last_name"), ids=lambda c: c["case"])
    def test_last_name_cases(self, rules, case):
        patient_id = _expand(case["id"])
        failed = pc.last_name_failed_step(rules, case["last"], valid_mrn=pc.is_valid_mrn(patient_id))
        assert failed == case["expect"], case["case"]

    def test_every_step_is_exercised_by_a_failing_fixture_case(self):
        failing = {case["expect"] for case in _cases("person_style") if case["expect"]}
        assert failing == set(pc.PERSON_STYLE_STEPS)

    def test_an_invalid_through_is_refused(self, rules):
        with pytest.raises(ValueError):
            pc.person_style_failed_step(rules, LAST, FIRST, valid_mrn=True, through="S2")

    def test_none_names_are_blank(self, rules):
        assert pc.person_style_failed_step(rules, None, FIRST, valid_mrn=True) == "S4"
        assert pc.person_style_failed_step(rules, LAST, None, valid_mrn=True) == "S4"

    def test_s3_and_s6_depend_on_the_id_not_the_names(self, rules):
        assert pc.person_style_failed_step(rules, SHORT_LAST, SHORT_FIRST, valid_mrn=True) is None
        assert pc.person_style_failed_step(rules, SHORT_LAST, SHORT_FIRST, valid_mrn=False) == "S3"
        assert pc.person_style_failed_step(rules, LAST, LAST, valid_mrn=True) is None
        assert pc.person_style_failed_step(rules, LAST, LAST, valid_mrn=False) == "S6"

    def test_a_blank_pair_with_a_legacy_id_stops_at_s3_before_s4(self, rules):
        # step order is part of the contract; a test of S4 alone needs a valid MRN or a longer first name
        assert pc.person_style_failed_step(rules, "", "", valid_mrn=False) == "S3"
        assert pc.person_style_failed_step(rules, "", "", valid_mrn=True) == "S4"

    def test_s2_lists_come_from_the_rules(self, rules):
        custom = replace(rules, s2_organization_names=("SYNTHETICORG",), s2_organization_tokens=())
        assert pc.person_style_failed_step(custom, LAST, "OSU", valid_mrn=True) is None
        assert pc.person_style_failed_step(custom, LAST, "SYNTHETICORG", valid_mrn=True) == "S2"

    def test_s4_lists_come_from_the_rules(self, rules):
        custom = replace(rules, s4_last_names=(LAST,), s4_first_names=())
        assert pc.person_style_failed_step(custom, LAST, FIRST, valid_mrn=True) == "S4"
        assert pc.person_style_failed_step(custom, "Doe", FIRST, valid_mrn=True) is None

    def test_s5_list_comes_from_the_rules(self, rules):
        custom = replace(rules, s5_body_part_last_names=(LAST,))
        assert pc.person_style_failed_step(custom, LAST, FIRST, valid_mrn=True) == "S5"
        assert pc.person_style_failed_step(custom, "Brain", FIRST, valid_mrn=True) is None


class TestOtherHelpers:
    def test_r8_prefix(self, rules):
        for prefix in rules.r8_prefixes:
            assert pc.has_r8_prefix(rules, prefix + "SYNTHETIC")
        assert not pc.has_r8_prefix(rules, "SYNTHETIC_" + rules.r8_prefixes[0])
        assert not pc.has_r8_prefix(rules, None)

    def test_interface_accounts(self, rules):
        assert pc.is_interface_account(rules, "acIntf")
        assert pc.is_interface_account(rules, " TXINTF ")
        assert not pc.is_interface_account(rules, "SYNTHETIC_user")
        assert not pc.is_interface_account(rules, None)
        assert not pc.is_interface_account(rules, "")

    def test_r2b_last_name(self, rules):
        assert pc.is_r2b_last_name(rules, "public")
        assert pc.is_r2b_last_name(rules, " ZZPublic ")
        assert not pc.is_r2b_last_name(rules, "Publican")
        assert not pc.is_r2b_last_name(rules, None)
