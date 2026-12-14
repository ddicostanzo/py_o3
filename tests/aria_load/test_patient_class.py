"""Tests for the load-aria patient class helpers (spec 2026-12-11-aria-load-test-patients.md, decisions 3-5, 7, 8).

Plain invented names live in ``tests/fixtures/patient_class_cases.json``. Valid-MRN-shaped IDs are built here at
runtime (``MRN``) so no such literal is committed. Every negative case asserts the step or term that fired.
"""
from __future__ import annotations

import ast
import json
import re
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
PLACEHOLDERS = {
    "{MRN}": MRN,
    "{LEGACY}": LEGACY,
    "{MRN_R8}": "987654" + "0" * 3,   # a valid MRN that starts with an R8 prefix
    "{ID19}": "7" * 19,
    "{ID20}": "7" * 20,
    "{ID21}": "7" * 21,
    "{SAME9}": "7" * 9,               # 9 digits, all the same
    "{LEAD0_9}": "0" + "5" * 8,       # 9 digits with a leading 0
    "{DATE9}": "12022020" + "1",      # MMDDYYYY plus one digit, first digit not 0
}

LIST_KEYS = (
    "distinctive_terms", "weak_terms", "strong_terms", "compound_terms", "multiword_terms", "do_not_use_terms",
    "s2_organization_names", "s2_organization_tokens", "s4_last_names", "s4_first_names",
    "s5_body_part_last_names", "r2b_last_names", "r8_prefixes", "interface_accounts",
)
TERM_KEYS = (
    "distinctive_terms", "weak_terms", "strong_terms", "compound_terms", "multiword_terms", "do_not_use_terms",
    "s2_organization_tokens",
)


def _expand(text: str | None) -> str | None:
    if text is None:
        return None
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


class TestCombiningMarks:
    """A combining mark NFC cannot compose counts with the letter it follows (decision 3, follow-up to #162)."""

    MARKED_LAST = LAST + "q\u0301"          # q + combining acute: no precomposed letter exists
    STACKED_LAST = LAST + "q\u0331\u0301"   # two marks on one letter, in canonical (NFC) order

    def test_nfc_leaves_the_mark_standing(self):
        assert pc.normalize_text(self.MARKED_LAST) == self.MARKED_LAST
        assert pc.normalize_text(self.STACKED_LAST) == self.STACKED_LAST
        assert unicodedata.category(self.MARKED_LAST[-1]).startswith("M")

    def test_a_mark_after_a_letter_stays_in_its_token(self):
        assert pc.tokenize(f"{self.MARKED_LAST} x") == [self.MARKED_LAST.casefold(), "x"]
        assert pc.tokenize(self.STACKED_LAST) == [self.STACKED_LAST.casefold()]

    def test_a_mark_after_a_digit_or_a_separator_is_a_separator(self):
        assert pc.tokenize("ab9\u0301cd") == ["ab9", "cd"]
        assert pc.tokenize("ab \u0301cd") == ["ab", "cd"]
        assert pc.tokenize("\u0301ab") == ["ab"]

    def test_a_marked_term_is_not_the_term(self, rules):
        assert pc.term_matches(rules, "PHANTOM\u0331", field=pc.FIELD_LAST) == ()

    def test_s1_allows_a_mark_after_a_letter(self, rules):
        for last in (self.MARKED_LAST, self.STACKED_LAST):
            assert pc.person_style_failed_step(rules, last, FIRST, valid_mrn=True) is None
            assert pc.person_style_failed_step(rules, LAST, last, valid_mrn=True) is None
            assert pc.last_name_failed_step(rules, last) is None

    @pytest.mark.parametrize("last", ["\u0301" + LAST, LAST + " \u0301", LAST + "-\u0301", LAST + "9\u0301"])
    def test_s1_refuses_a_mark_that_follows_no_letter(self, rules, last):
        assert pc.person_style_failed_step(rules, last, FIRST, valid_mrn=True) == "S1"
        assert pc.last_name_failed_step(rules, last) == "S1"

    def test_a_valid_mrn_with_a_marked_surname_loads(self, rules):
        assert pc.classify(_make(last=self.MARKED_LAST), rules) == pc.Classification("real", "R4")
        assert pc.classify(_make(first=self.STACKED_LAST), rules) == pc.Classification("real", "R4")

    def test_a_valid_mrn_with_a_stray_mark_is_still_r6(self, rules):
        assert pc.classify(_make(last="\u0301" + LAST), rules) == pc.Classification("archived", "R6")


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


# -- classify (decision 8) ---------------------------------------------------------------------------------------

GROUP_CASES = _cases("classify")
DEFAULT_RECORD = {
    "id": MRN, "last": LAST, "first": FIRST, "type": "Patient", "user": "SYNTHETIC_user", "dim": 1,
}


def _record(case: dict) -> pc.PatientRecord:
    fields = {**DEFAULT_RECORD, **{key: value for key, value in case.items() if key in DEFAULT_RECORD}}
    return pc.PatientRecord(
        dim_patient_id=fields["dim"], patient_id=_expand(fields["id"]), last_name=fields["last"],
        first_name=fields["first"], patient_type=fields["type"], hstry_user_name=fields["user"],
    )


def _make(**overrides) -> pc.PatientRecord:
    case = {**DEFAULT_RECORD, **overrides}
    return _record(case)


class TestClassifyTable:
    @pytest.mark.parametrize("case", GROUP_CASES, ids=lambda c: c["case"])
    def test_case(self, rules, case):
        result = pc.classify(_record(case), rules)
        assert (result.group, result.rule) == tuple(case["expect"]), case["case"]
        if case["role"] == "paired":
            # the condition of the rule under test is removed, so another rule decides (no vacuous green)
            assert result.rule != case["rule"], case["case"]
        else:
            assert result.rule == case["rule"], case["case"]

    def test_every_rule_has_a_positive_case_and_a_paired_case(self):
        roles: dict[str, set[str]] = {}
        for case in GROUP_CASES:
            roles.setdefault(case["rule"], set()).add("paired" if case["role"] == "paired" else "positive")
        for label in pc.RULE_LABELS:
            if label == pc.RULE_UNSURE:
                continue
            assert roles.get(label) == {"positive", "paired"}, label
        assert set(roles) <= set(pc.RULE_LABELS)

    def test_the_documented_outcomes_of_each_rule_are_covered(self):
        positives = {(c["rule"], tuple(c["expect"])) for c in GROUP_CASES if c["role"] != "paired"}
        for pair in (
            ("R1", ("qa", "R1")), ("R1", ("archived", "R1")), ("R2a", ("qa", "R2a")), ("R2a", ("archived", "R2a")),
            ("R2b", ("qa", "R2b")), ("R2c", ("qa", "R2c")), ("R2c", ("archived", "R2c")), ("R3", ("qa", "R3")),
            ("R4", ("real", "R4")), ("R11", ("real", "R11")),
        ):
            assert pair in positives, pair

    def test_each_paired_case_expects_a_rule_other_than_its_own(self):
        for case in GROUP_CASES:
            if case["role"] == "paired":
                assert case["expect"][1] != case["rule"], case["case"]

    def test_the_fixture_holds_no_nine_digit_literal(self):
        raw = CASES_PATH.read_text(encoding="utf-8")
        assert re.search(r"(?<![0-9])[0-9]{9}(?![0-9])", raw) is None


class TestClassifyOrder:
    """The rule order is part of the contract (decision 2); each case names the rule that wins."""

    def test_study_first_name_with_a_person_style_surname_is_r3_not_r4(self, rules):
        result = pc.classify(_make(first="Study"), rules)
        assert (result.group, result.rule) == ("qa", "R3")

    def test_a_qa_term_in_a_non_person_style_valid_mrn_name_is_r5_not_r10(self, rules):
        result = pc.classify(_make(last="Doe", first="Phantom"), rules)
        assert (result.group, result.rule) == ("qa", "R5")
        assert pc.person_style_failed_step(rules, "Doe", "Phantom", valid_mrn=True) == "S4"

    @pytest.mark.parametrize(
        ("patient_id", "user", "later"),
        [(LEGACY, "SYNTHETIC_user", "R11"), ("42", "acIntf", "R12"), ("zabc", "SYNTHETIC_user", "R13"),
         ("abc", "SYNTHETIC_user", "R14"), ("", "SYNTHETIC_user", "R15")],
        ids=["R11", "R12", "R13", "R14", "R15"],
    )
    def test_a_failing_name_with_a_non_mrn_id_is_r10_not_r11_to_r15(self, rules, patient_id, user, later):
        failing = pc.classify(_make(id=patient_id, user=user, last="Doe"), rules)
        passing = pc.classify(_make(id=patient_id, user=user), rules)
        assert (failing.group, failing.rule) == ("qa", "R10")
        assert passing.rule == later

    def test_a_record_exhausting_r0_to_r14_with_a_person_style_name_is_r15(self, rules):
        record = _make(id="ABC123456")
        assert pc.person_style_failed_step(rules, LAST, FIRST, valid_mrn=False) is None
        result = pc.classify(record, rules)
        assert (result.group, result.rule) == ("archived", "R15")
        assert result.group != pc.GROUP_UNSURE and result.rule != pc.RULE_UNSURE

    def test_blank_pid_with_valid_names_is_r15_and_never_unsure(self, rules):
        for patient_id in ("", None, "   "):
            result = pc.classify(_make(id=patient_id), rules)
            assert (result.group, result.rule) == ("archived", "R15")

    def test_weak_terms_follow_the_id_shape(self, rules):
        for name in ({"first": "Lucy"}, {"last": "Couch"}, {"first": "Aria"}):
            assert pc.classify(_make(id=MRN, **name), rules) == pc.Classification("real", "R4")
            assert pc.classify(_make(id=LEGACY, **name), rules) == pc.Classification("qa", "R5")

    def test_a_legacy_id_does_not_get_the_valid_mrn_protections(self, rules):
        # S3 and S6 are skipped, and weak terms ignored, for a valid MRN only
        assert pc.classify(_make(id=MRN, last=SHORT_LAST, first=SHORT_FIRST), rules).rule == "R4"
        assert pc.classify(_make(id=LEGACY, last=SHORT_LAST, first=SHORT_FIRST), rules).rule == "R10"

    def test_a_surname_with_a_term_inside_stays_real(self, rules):
        for last in ("TESTA", "ISHAQ", "RANDOLPH"):
            assert pc.classify(_make(id=MRN, last=last), rules) == pc.Classification("real", "R4"), last

    def test_the_first_name_is_cleaned_before_the_rules_read_it(self, rules):
        assert pc.classify(_make(first="J."), rules).rule == "R4"
        assert pc.classify(_make(first="2024"), rules).rule == "R10"
        assert pc.clean_first_name("J.") == "J"
        assert pc.clean_first_name("2024") == ""

    def test_r12_reads_the_history_user_case_insensitively(self, rules):
        for user in ("acIntf", "ACINTF", "txintf", " TxIntf "):
            assert pc.classify(_make(id="42", user=user), rules) == pc.Classification("archived", "R12"), user
        for user in ("", None, "acIntf2", "SYNTHETIC_user"):
            assert pc.classify(_make(id="42", user=user), rules).rule == "R15", user

    def test_r12_id_conditions(self, rules):
        for patient_id in ("1", "42424242", "a@b", "@"):
            assert pc.classify(_make(id=patient_id, user="acIntf"), rules).rule == "R12", patient_id
        for patient_id in (PLACEHOLDERS["{SAME9}"], "a1", "ab"):
            assert pc.classify(_make(id=patient_id, user="acIntf"), rules).rule != "R12", patient_id


class TestClassifyRecord:
    def test_record_and_result_are_frozen(self, rules):
        record = _make()
        with pytest.raises(AttributeError):
            record.patient_id = "x"  # type: ignore[misc]
        result = pc.classify(record, rules)
        with pytest.raises(AttributeError):
            result.group = "real"  # type: ignore[misc]

    def test_record_field_order(self):
        names = [f.name for f in pc.PatientRecord.__dataclass_fields__.values()]
        assert names == ["dim_patient_id", "patient_id", "last_name", "first_name", "patient_type", "hstry_user_name"]

    def test_repr_holds_no_name_or_id(self):
        record = pc.PatientRecord(7, "SYNTHETIC_ID_LEAK", "SYNTHETIC_LAST_LEAK", "SYNTHETIC_FIRST_LEAK", "T", "SYNTHETIC_USER_LEAK")
        text = repr(record)
        assert "LEAK" not in text and "SYNTHETIC" not in text

    def test_result_is_comparable(self):
        assert pc.Classification("real", "R4") == pc.Classification(pc.GROUP_REAL, pc.RULE_R4)

    def test_null_fields_are_empty_strings(self, rules):
        record = pc.PatientRecord(1, None, None, None, None, None)
        assert pc.classify(record, rules) == pc.Classification("qa", "R10")  # blank surname fails S4 (R15 needs S4 to pass)

    def test_constants(self):
        assert (pc.GROUP_REAL, pc.GROUP_QA, pc.GROUP_ARCHIVED, pc.GROUP_UNSURE) == ("real", "qa", "archived", "unsure")
        assert pc.GROUPS == ("real", "qa", "archived", "unsure")
        assert pc.RULE_LABELS == (
            "R0", "R1", "R2a", "R2b", "R2c", "R3", "R4", "R5", "R6", "R7", "R8", "R9", "R10", "R11", "R12", "R13",
            "R14", "R15", "unsure",
        )
        assert pc.RULE_UNSURE == "unsure"
        assert tuple(label for label in pc.RULE_LABELS if label not in ("R4", "R11")) == pc.EXCLUDING_RULE_LABELS

    def test_every_result_uses_a_known_group_and_rule(self, rules):
        for case in GROUP_CASES:
            result = pc.classify(_record(case), rules)
            assert result.group in pc.GROUPS and result.rule in pc.RULE_LABELS

    def test_only_r4_and_r11_load(self, rules):
        loaded = {pc.classify(_record(case), rules).rule for case in GROUP_CASES
                  if pc.classify(_record(case), rules).group == pc.GROUP_REAL}
        assert loaded == {"R4", "R11"}

    def test_classify_does_not_touch_the_rules_or_the_record(self, rules):
        record = _make(last="Phantom")
        before = (record, rules)
        pc.classify(record, rules)
        assert (record, rules) == before


class TestClassifyPrivacy:
    def test_nothing_is_printed_or_logged(self, rules, capsys, caplog):
        with caplog.at_level("DEBUG"):
            for case in GROUP_CASES:
                pc.classify(_record(case), rules)
        captured = capsys.readouterr()
        assert captured.out == "" and captured.err == ""
        assert caplog.records == []

    def test_the_module_never_prints_or_logs(self):
        tree = ast.parse(Path(pc.__file__).read_text(encoding="utf-8"))
        names = {node.id for node in ast.walk(tree) if isinstance(node, ast.Name)}
        imported = {alias.name for node in ast.walk(tree) if isinstance(node, ast.Import) for alias in node.names}
        assert "print" not in names and "logging" not in imported and "logging" not in names

    def test_a_bad_rules_object_raises_without_the_record_text(self):
        record = pc.PatientRecord(1, "SYNTHETIC_ID_LEAK", "SYNTHETIC_LAST_LEAK", "SYNTHETIC_FIRST_LEAK", "T", "u")
        with pytest.raises(Exception) as exc:
            pc.classify(record, None)  # type: ignore[arg-type]
        assert "LEAK" not in str(exc.value)

