"""StandardValueCodes: (attribute string code, value name) -> the O3 NumericCode the lookup table stores (#253)."""
import json
from pathlib import Path

import pytest

from api.data_model import O3DataModel
from api.standard_value_codes import StandardValueCodes, UnknownStandardValue
from base.o3_standard_value import has_standard_values, is_coded
from helpers.string_helpers import leave_only_letters_numbers_or_underscore
from tests.test_attribute_to_column import _BUILDABLE

_ROOT = Path(__file__).resolve().parent.parent
_RESOURCES = _ROOT / "src" / "Resources"
_SYNTHETIC_A = _ROOT / "tests" / "fixtures" / "migrations" / "synthetic" / "SYNTHETIC_O3_A.json"

_HISTOLOGY = "DiagStaging_Histology"
_AMBIGUOUS_2025 = "Basaloid squamous cell carcinoma"  # two codes in the 2025 release
_REPEATED_2025 = "Adenosquamous carcinoma"  # O3_0030070_00015 listed twice, identically


@pytest.fixture(scope="module")
def model_2026() -> O3DataModel:
    return O3DataModel(str(_RESOURCES / "O3_20261106_Fixed.json"), clean=True)


@pytest.fixture(scope="module")
def model_2025() -> O3DataModel:
    return O3DataModel(str(_RESOURCES / "O3_20250128_Fixed.json"), clean=True)


@pytest.fixture(scope="module")
def codes_2026(model_2026) -> StandardValueCodes:
    return StandardValueCodes(model_2026)


@pytest.fixture(scope="module")
def codes_2025(model_2025) -> StandardValueCodes:
    return StandardValueCodes(model_2025)


def _synthetic() -> list[dict]:
    return json.loads(_SYNTHETIC_A.read_text(encoding="utf-8"))


def _plan_status(data: list[dict]) -> dict:
    for key_element in data:
        for attribute in key_element["list_attributes"]:
            if attribute["StringCode"] == "SYNTHETIC_Plan_Status":
                return attribute
    raise AssertionError("SYNTHETIC_Plan_Status missing from the fixture")


def _all_values(model):
    return [sv for ke in model.key_elements.values() for a in ke.list_attributes for sv in a.standard_values_list]


class TestCodeFor:
    def test_returns_the_numeric_code(self, codes_2026):
        assert codes_2026.code_for("Patient_SexAtBirth", "Female") == "O3_0010100_00002"

    def test_same_name_in_another_attribute_has_its_own_code(self, codes_2026):
        assert codes_2026.code_for("PatientInformation_GenderIdentity", "Male") == "O3_0020040_00004"
        assert codes_2026.code_for("Patient_SexAtBirth", "Male") != "O3_0020040_00004"

    def test_symbol_value_name(self, codes_2026):
        assert codes_2026.code_for("DVHMetric_ComparisonType", "=") == "O3_0430040_00011"

    def test_none_in_none_out(self, codes_2026):
        assert codes_2026.code_for("Patient_SexAtBirth", None) is None

    def test_none_in_for_an_unknown_attribute_is_still_none(self, codes_2026):
        assert codes_2026.code_for("FAKE_Attribute", None) is None

    def test_every_value_resolves_to_its_own_code_in_2026(self, model_2026, codes_2026):
        for sv in _all_values(model_2026):
            assert codes_2026.code_for(sv.attribute.string_code, sv.value_name) == sv.numeric_code

    def test_return_is_a_str(self, codes_2026):
        assert type(codes_2026.code_for("Patient_SexAtBirth", "Female")) is str


class TestUnknown:
    def test_unknown_value_raises(self, codes_2026):
        with pytest.raises(UnknownStandardValue):
            codes_2026.code_for("Patient_SexAtBirth", "FAKE_VALUE")

    def test_unknown_attribute_raises(self, codes_2026):
        with pytest.raises(UnknownStandardValue):
            codes_2026.code_for("FAKE_Attribute", "Female")

    def test_an_attribute_without_standard_values_raises(self, codes_2026):
        with pytest.raises(UnknownStandardValue):
            codes_2026.code_for("Patient_MRN", "FAKE_VALUE")

    def test_is_a_value_error(self):
        assert issubclass(UnknownStandardValue, ValueError)

    def test_value_name_is_matched_exactly(self, codes_2026):
        for near_miss in ("female", "Female ", " Female"):
            with pytest.raises(UnknownStandardValue):
                codes_2026.code_for("Patient_SexAtBirth", near_miss)

    def test_message_names_the_attribute_and_the_value_only(self, codes_2026):
        with pytest.raises(UnknownStandardValue) as caught:
            codes_2026.code_for("Patient_SexAtBirth", "FAKE_VALUE")
        message = str(caught.value)
        assert "Patient_SexAtBirth" in message
        assert "FAKE_VALUE" in message
        assert "O3_" not in message

    def test_unknown_attribute_message_names_the_attribute_and_the_value(self, codes_2026):
        with pytest.raises(UnknownStandardValue) as caught:
            codes_2026.code_for("FAKE_Attribute", "FAKE_VALUE")
        assert "FAKE_Attribute" in str(caught.value)
        assert "FAKE_VALUE" in str(caught.value)


class TestAmbiguous2025:
    def test_a_name_with_two_codes_raises(self, model_2025, codes_2025):
        histology = [sv for sv in _all_values(model_2025)
                     if sv.attribute.string_code == _HISTOLOGY and sv.value_name == _AMBIGUOUS_2025]
        assert len({sv.numeric_code for sv in histology}) == 2  # the premise: two different codes
        with pytest.raises(UnknownStandardValue):
            codes_2025.code_for(_HISTOLOGY, _AMBIGUOUS_2025)

    def test_message_names_the_attribute_and_the_value_only(self, codes_2025):
        with pytest.raises(UnknownStandardValue) as caught:
            codes_2025.code_for(_HISTOLOGY, _AMBIGUOUS_2025)
        message = str(caught.value)
        assert _HISTOLOGY in message
        assert _AMBIGUOUS_2025 in message
        assert "O3_" not in message

    def test_an_identical_repeat_is_not_ambiguous(self, codes_2025):
        assert codes_2025.code_for(_HISTOLOGY, _REPEATED_2025) == "O3_0030070_00015"

    def test_the_repeat_premise_holds(self, model_2025):
        rows = [sv for sv in _all_values(model_2025)
                if sv.attribute.string_code == _HISTOLOGY and sv.numeric_code == "O3_0030070_00015"]
        assert len(rows) == 2

    def test_an_unambiguous_name_next_to_it_still_resolves(self, codes_2025):
        assert codes_2025.code_for("Patient_SexAtBirth", "Female") == "O3_0010100_00002"


class TestCodesFor:
    def test_lists_each_numeric_code_of_the_attribute(self, model_2026, codes_2026):
        attribute = next(a for ke in model_2026.key_elements.values() for a in ke.list_attributes
                         if a.string_code == "Patient_SexAtBirth")
        assert list(codes_2026.codes_for("Patient_SexAtBirth")) == [sv.numeric_code
                                                                   for sv in attribute.standard_values_list]
        assert "O3_0010100_00002" in codes_2026.codes_for("Patient_SexAtBirth")

    def test_a_repeated_code_is_listed_once_in_order(self, model_2025, codes_2025):
        listed = codes_2025.codes_for(_HISTOLOGY)
        assert len(listed) == len(set(listed))
        attribute = next(a for ke in model_2025.key_elements.values() for a in ke.list_attributes
                         if a.string_code == _HISTOLOGY)
        assert list(listed) == list(dict.fromkeys(sv.numeric_code for sv in attribute.standard_values_list))

    def test_ambiguous_names_do_not_affect_it(self, model_2025, codes_2025):
        listed = codes_2025.codes_for(_HISTOLOGY)
        both = {sv.numeric_code for sv in _all_values(model_2025)
                if sv.attribute.string_code == _HISTOLOGY and sv.value_name == _AMBIGUOUS_2025}
        assert len(both) == 2
        assert both <= set(listed)

    def test_raw_release_with_ambiguous_names_still_builds_and_lists(self):
        raw = O3DataModel(str(_RESOURCES / "O3_20250128.json"))
        resolver = StandardValueCodes(raw)
        assert _AMBIGUOUS_2025 in {sv.value_name for sv in _all_values(raw)}
        assert resolver.is_coded(_HISTOLOGY)
        assert len(resolver.codes_for(_HISTOLOGY)) > 0

    def test_the_whole_lookup_is_the_union_of_the_lists(self, model_2026, codes_2026):
        listed = {code for ke in model_2026.key_elements.values() for a in ke.list_attributes
                  if codes_2026.is_coded(a.string_code) for code in codes_2026.codes_for(a.string_code)}
        assert listed == {sv.numeric_code for sv in _all_values(model_2026)}

    def test_unknown_attribute_raises(self, codes_2026):
        with pytest.raises(UnknownStandardValue) as caught:
            codes_2026.codes_for("FAKE_Attribute")
        assert "FAKE_Attribute" in str(caught.value)
        assert "O3_" not in str(caught.value)

    def test_an_attribute_without_standard_values_raises(self, codes_2026):
        with pytest.raises(UnknownStandardValue):
            codes_2026.codes_for("Patient_MRN")


class TestIsCoded:
    def test_a_coded_attribute(self, codes_2026):
        assert codes_2026.is_coded("Patient_SexAtBirth") is True

    def test_an_attribute_without_standard_values(self, codes_2026):
        assert codes_2026.is_coded("Patient_MRN") is False

    def test_an_unknown_attribute(self, codes_2026):
        assert codes_2026.is_coded("FAKE_Attribute") is False

    def test_matches_the_shared_coding_predicate(self, model_2026, codes_2026, model_2025, codes_2025):
        for model, codes in ((model_2026, codes_2026), (model_2025, codes_2025)):
            seen = 0
            for key_element in model.key_elements.values():
                for attribute in key_element.list_attributes:
                    assert codes.is_coded(attribute.string_code) == is_coded(attribute)
                    seen += 1
            assert seen > 400

    def test_a_placeholder_only_attribute_is_not_coded_on_a_non_clean_model(self):
        raw = O3DataModel(str(_RESOURCES / "O3_20250128_Fixed.json"), clean=False)
        attribute = next(a for ke in raw.key_elements.values() for a in ke.list_attributes
                         if a.string_code == "DiagStaging_PrimaryICDCodesWhenTreatingSecondary")
        assert has_standard_values(attribute) and not is_coded(attribute)
        codes = StandardValueCodes(raw)
        assert codes.is_coded(attribute.string_code) is False
        with pytest.raises(UnknownStandardValue):
            codes.codes_for(attribute.string_code)


class TestSanitizedCodes:
    """The code a writer sends must equal the lookup's stored NumericCode, which is sanitized."""

    def test_every_real_code_is_unchanged_by_the_sanitizer(self, model_2026, model_2025):
        for model in (model_2026, model_2025):
            for sv in _all_values(model):
                assert leave_only_letters_numbers_or_underscore(sv.numeric_code) == sv.numeric_code

    def test_the_synthetic_code_shapes_pass_through(self):
        resolver = StandardValueCodes(O3DataModel.from_dict(_synthetic()))
        assert resolver.code_for("SYNTHETIC_Plan_Status", "Planned") == "O3_9000003_9_0"
        assert resolver.codes_for("SYNTHETIC_Plan_Kind") == ("O3_9000003_5_0", "O3_9000003_5_1")

    def test_no_format_is_enforced(self):
        data = _synthetic()
        _plan_status(data)["StandardValuesList"] = ["FAKE_Odd {FAKE_9-1}"]
        resolver = StandardValueCodes(O3DataModel.from_dict(data))
        assert resolver.code_for("SYNTHETIC_Plan_Status", "FAKE_Odd") == "FAKE_91"  # as the lookup stores it

    def test_the_code_is_sanitized_as_the_lookup_stores_it(self):
        data = _synthetic()
        _plan_status(data)["StandardValuesList"] = ["FAKE_Odd {FAKE 9.1}", "FAKE_Other {FAKE_9_2}"]
        model = O3DataModel.from_dict(data)
        resolver = StandardValueCodes(model)
        assert resolver.code_for("SYNTHETIC_Plan_Status", "FAKE_Odd") == "FAKE91"
        assert resolver.codes_for("SYNTHETIC_Plan_Status") == ("FAKE91", "FAKE_9_2")


class TestSyntheticAmbiguity:
    def test_a_name_with_two_codes_in_one_attribute_raises(self):
        data = _synthetic()
        _plan_status(data)["StandardValuesList"] = ["FAKE_Name {FAKE_A_0}", "FAKE_Name {FAKE_A_1}"]
        resolver = StandardValueCodes(O3DataModel.from_dict(data))
        with pytest.raises(UnknownStandardValue):
            resolver.code_for("SYNTHETIC_Plan_Status", "FAKE_Name")
        assert resolver.codes_for("SYNTHETIC_Plan_Status") == ("FAKE_A_0", "FAKE_A_1")

    def test_a_name_repeated_with_one_code_is_not_ambiguous(self):
        data = _synthetic()
        _plan_status(data)["StandardValuesList"] = ["FAKE_Name {FAKE_A_0}", "FAKE_Name {FAKE_A_0}"]
        resolver = StandardValueCodes(O3DataModel.from_dict(data))
        assert resolver.code_for("SYNTHETIC_Plan_Status", "FAKE_Name") == "FAKE_A_0"
        assert resolver.codes_for("SYNTHETIC_Plan_Status") == ("FAKE_A_0",)

    def test_the_same_name_in_two_attributes_keeps_each_code(self):
        data = _synthetic()
        _plan_status(data)["StandardValuesList"] = ["Primary {FAKE_S_1}"]
        resolver = StandardValueCodes(O3DataModel.from_dict(data))
        assert resolver.code_for("SYNTHETIC_Plan_Status", "Primary") == "FAKE_S_1"
        assert resolver.code_for("SYNTHETIC_Plan_Kind", "Primary") == "O3_9000003_5_0"


def _plain_attribute(data: list[dict]) -> dict:
    """An attribute of the synthetic fixture without standard values."""
    for key_element in data:
        for attribute in key_element["list_attributes"]:
            if not attribute.get("StandardValuesList"):
                return attribute
    raise AssertionError("no plain attribute in the fixture")


class TestSharedStringCode:
    """A coded attribute whose string code another attribute uses is refused (D8)."""

    def test_a_coded_attribute_sharing_its_code_with_a_plain_one_raises(self):
        data = _synthetic()
        _plain_attribute(data)["StringCode"] = "SYNTHETIC_Plan_Status"
        with pytest.raises(ValueError) as caught:
            StandardValueCodes(O3DataModel.from_dict(data))
        assert str(caught.value) == "Attribute string code SYNTHETIC_Plan_Status is not unique in the model"

    def test_two_coded_attributes_sharing_a_code_raise(self):
        data = _synthetic()
        status = _plan_status(data)
        status["StringCode"] = "SYNTHETIC_Plan_Kind"
        with pytest.raises(ValueError) as caught:
            StandardValueCodes(O3DataModel.from_dict(data))
        message = str(caught.value)
        assert message == "Attribute string code SYNTHETIC_Plan_Kind is not unique in the model"

    def test_the_message_names_only_the_string_code(self):
        data = _synthetic()
        status = _plan_status(data)
        values = list(status["StandardValuesList"])
        _plain_attribute(data)["StringCode"] = status["StringCode"]
        with pytest.raises(ValueError) as caught:
            StandardValueCodes(O3DataModel.from_dict(data))
        message = str(caught.value)
        assert "O3_" not in message
        for value in values:
            assert value.split(" {")[0] not in message

    def test_two_plain_attributes_sharing_a_code_are_not_refused(self):
        data = _synthetic()
        plain = [a for ke in data for a in ke["list_attributes"] if not a.get("StandardValuesList")]
        assert len(plain) >= 2
        plain[1]["StringCode"] = plain[0]["StringCode"]
        resolver = StandardValueCodes(O3DataModel.from_dict(data))
        assert resolver.is_coded(plain[0]["StringCode"]) is False

    def test_the_synthetic_fixture_itself_is_unique(self):
        StandardValueCodes(O3DataModel.from_dict(_synthetic()))

    def test_the_docstring_names_the_error(self):
        doc = StandardValueCodes.__doc__
        assert "Raises" in doc and "ValueError" in doc

    def test_the_packaged_schema_constructs(self, model_2026):
        StandardValueCodes(model_2026)

    @pytest.mark.parametrize("clean", [False, True], ids=["raw", "clean"])
    @pytest.mark.parametrize("schema", _BUILDABLE)
    def test_every_buildable_schema_constructs(self, schema, clean):
        StandardValueCodes(O3DataModel(str(_RESOURCES / f"{schema}.json"), clean=clean))


if __name__ == "__main__":
    pass
