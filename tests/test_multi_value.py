"""Multi-value predicate, flag validation and value-table names (#270, task-01)."""
from __future__ import annotations

import contextlib
import io
import json
import warnings
from unittest.mock import MagicMock

import pytest

from api.data_model import O3DataModel
from base.o3_standard_value import allows_multiple_values, is_multi_coded
from cli import main
from helpers.enums import SupportedSQLServers
from sql.data_model_to_sql.attribute_to_column import column_name_for
from sql.data_model_to_sql.foreign_keys import parent_foreign_key_name, value_table_name
from sql.o3_probes import (
    CODED_FK_PARENT_TABLE,
    PACKAGED_SCHEMA_FILE,
    RACE_COLUMN,
    RACE_STRING_CODE,
    RACE_VALUE_TABLE,
)
from tests.schema_builders import _attr, _ke

_REGISTRATION_BASIS_FLAG = "No for Component Reirradiation Value Type, Yes for Cumulative Reirradiation Value Types"
_MULTI_FLAGS = ["Yes", "yes", "Yes, if IsPlanSum = True", _REGISTRATION_BASIS_FLAG]
_SINGLE_FLAGS = ["", "No", "no"]


def _make_attribute(flag, values: tuple[str, ...] = (), key_element: str = "SYNTHETIC_Elem",
                    value_name: str = "SYNTHETIC_Attr"):
    """A stand-in attribute with the fields the predicates read."""
    attr = MagicMock()
    attr.key_element.key_element_name = key_element
    attr.value_name = value_name
    attr.more_than_one_value_allowed = flag
    attr.standard_values_list = list(values)
    return attr


def _schema(flag, values: tuple[str, ...] = ()) -> list[dict]:
    attr = _attr("SYNTHETIC_Elem_Attr", "O3_9000001_00001", values=values)
    attr["MoreThanOneValueAllowed"] = flag
    return [_ke("SYNTHETIC_Elem", "O3_9000000_00001", [attr])]


def _load(path, clean: bool) -> O3DataModel:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return O3DataModel(str(path), clean=clean)


class TestAllowsMultipleValues:
    @pytest.mark.parametrize("flag", _MULTI_FLAGS)
    def test_multi_forms(self, flag):
        assert allows_multiple_values(_make_attribute(flag)) is True

    @pytest.mark.parametrize("flag", _SINGLE_FLAGS)
    def test_single_forms(self, flag):
        assert allows_multiple_values(_make_attribute(flag)) is False

    @pytest.mark.parametrize("flag", ["  YES ", "\tno\n", "YES, IF ISPLANSUM = TRUE", _REGISTRATION_BASIS_FLAG.upper()])
    def test_flag_is_trimmed_and_lower_cased(self, flag):
        assert allows_multiple_values(_make_attribute(flag)) is flag.strip().lower().startswith(("yes", "no for"))

    @pytest.mark.parametrize("flag", ["SYNTHETIC_maybe", "Y", "Yes, if IsPlanSum", "Yes,", "No for", "true"])
    def test_unknown_text_raises_naming_element_attribute_and_text(self, flag):
        attr = _make_attribute(flag, key_element="SYNTHETIC_KE", value_name="SYNTHETIC_Attribute")
        with pytest.raises(ValueError) as exc:
            allows_multiple_values(attr)
        message = str(exc.value)
        assert "SYNTHETIC_KE" in message and "SYNTHETIC_Attribute" in message and repr(flag) in message

    @pytest.mark.parametrize("flag", [None, True, False, 1, ["Yes"], b"Yes"])
    def test_non_string_flag_raises(self, flag):
        with pytest.raises(ValueError, match="SYNTHETIC_KE"):
            allows_multiple_values(_make_attribute(flag, key_element="SYNTHETIC_KE"))


class TestModelValidatesEveryFlag:
    @pytest.mark.parametrize("values", [(), ("one", "two")], ids=["plain", "coded"])
    def test_from_dict_rejects_unknown_flag(self, values):
        with pytest.raises(ValueError, match="SYNTHETIC_maybe") as exc:
            O3DataModel.from_dict(_schema("SYNTHETIC_maybe", values))
        assert str(exc.value) == ("Unrecognized MoreThanOneValueAllowed flag 'SYNTHETIC_maybe' on attribute "
                                  "'Elem_Attr' of key element 'SYNTHETIC_Elem'")

    def test_from_dict_accepts_every_known_form(self):
        for flag in _MULTI_FLAGS + _SINGLE_FLAGS:
            O3DataModel.from_dict(_schema(flag))

    def test_file_constructor_rejects_unknown_flag(self, tmp_path):
        path = tmp_path / "SYNTHETIC_schema.json"
        path.write_text(json.dumps(_schema("SYNTHETIC_maybe")), encoding="utf-8")
        with pytest.raises(ValueError, match="SYNTHETIC_maybe"):
            O3DataModel(str(path))

    def test_cli_fails_on_unknown_flag_with_the_message(self, tmp_path):
        path = tmp_path / "SYNTHETIC_schema.json"
        path.write_text(json.dumps(_schema("SYNTHETIC_maybe")), encoding="utf-8")
        out = tmp_path / "o3.sql"
        err = io.StringIO()
        with contextlib.redirect_stderr(err), contextlib.redirect_stdout(io.StringIO()):
            code = main(["-i", str(path), "-o", str(out)])
        assert code != 0
        assert "SYNTHETIC_maybe" in err.getvalue() and "SYNTHETIC_Elem" in err.getvalue()
        assert not out.exists()


class TestIsMultiCoded:
    def test_a_flag_that_reads_as_neither_form_raises_on_a_coded_attribute(self):
        with pytest.raises(ValueError, match="SYNTHETIC_maybe"):
            is_multi_coded(_make_attribute("SYNTHETIC_maybe", values=("one",)))

    @pytest.mark.parametrize("flag, values, expected", [
        ("Yes", ("one",), True),
        ("Yes", (), False),
        ("Yes", ("Reference System(s) for Values: ICD-10",), False),
        ("No", ("one",), False),
        ("", ("one",), False),
        ("Yes, if IsPlanSum = True", ("one",), True),
    ])
    def test_is_multi_coded_is_coded_and_multi(self, flag, values, expected):
        attr = _make_attribute(flag, values=tuple(MagicMock(__str__=lambda s, v=v: v) for v in values))
        assert is_multi_coded(attr) is expected

    def test_no_cached_result_survives_a_flag_change(self):
        attr = _make_attribute("Yes", values=("one",))
        assert is_multi_coded(attr) is True
        attr.more_than_one_value_allowed = "No"
        assert is_multi_coded(attr) is False
        attr.more_than_one_value_allowed = "Yes"
        assert is_multi_coded(attr) is True


@pytest.mark.parametrize("clean", [True, False])
def test_packaged_schema_has_79_multi_coded_attributes_and_patient_race(clean):
    """AC1 / AC21: the count and the D10 sentinel, read through the packaged-schema constant."""
    model = _load(PACKAGED_SCHEMA_FILE, clean)
    multi = [a for ke in model.key_elements.values() for a in ke.list_attributes if is_multi_coded(a)]
    assert len(multi) == 79
    race = [a for a in multi if a.string_code == RACE_STRING_CODE]
    assert len(race) == 1 and race[0].key_element.key_element_name == CODED_FK_PARENT_TABLE
    column = column_name_for(race[0].string_code, True)
    assert column == RACE_COLUMN and value_table_name(CODED_FK_PARENT_TABLE, column) == RACE_VALUE_TABLE


@pytest.mark.parametrize("clean", [True, False])
def test_packaged_schema_validates_every_flag(clean):
    model = _load(PACKAGED_SCHEMA_FILE, clean)
    count = sum(allows_multiple_values(a) for ke in model.key_elements.values() for a in ke.list_attributes)
    assert count == 128  # 79 multi-coded plus 49 plain multi attributes (which keep their column)


class TestNames:
    def test_value_table_name(self):
        assert value_table_name("Patient", "RaceId") == "Patient_Race"
        assert value_table_name("RTTreatedPlan", "ImageGuidanceId") == "RTTreatedPlan_ImageGuidance"
        assert value_table_name("HCO_SiteStaff", "SiteStaffTypeId") == "HCO_SiteStaff_SiteStaffType"

    def test_only_a_trailing_id_is_removed(self):
        assert value_table_name("T", "IdentifierId") == "T_Identifier"
        assert value_table_name("T", "IdIdId") == "T_IdId"

    @pytest.mark.parametrize("server", [SupportedSQLServers.MSSQL, SupportedSQLServers.PSQL])
    def test_parent_foreign_key_name(self, server):
        assert parent_foreign_key_name("Patient_Race", "Patient", server) == "fk_Patient_Race_Patient"

    def test_long_psql_name_is_shortened_like_the_dialect_does(self):
        value_table = "LongTableName" + "A" * 30 + "_" + "LongAttributeName" + "B" * 30
        name = parent_foreign_key_name(value_table, "LongTableName" + "A" * 30, SupportedSQLServers.PSQL)
        assert name == "fk_LongTableNameAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA_LongAtt_33ad9d66"
        assert len(name.encode()) <= 63
        assert '"' not in name

    def test_reserved_word_is_not_quoted(self):
        # "Order" is an MSSQL reserved word; the name starts with fk_ so it is not quoted, and quotes are stripped anyway
        name = parent_foreign_key_name("Order_Item", "Order", SupportedSQLServers.MSSQL)
        assert name == "fk_Order_Item_Order"
