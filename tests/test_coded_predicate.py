"""One definition of "coded" (#258): the placeholder, naming and coding predicates in ``base.o3_standard_value``.

A standard values list that holds only placeholder entries ("Reference System(s) for Values: ..." or "Current ICD
standard ...") is not coded: its column keeps the ``...Id`` name and the String type, with no ``varchar(32)`` and no
lookup FK. Guardrail [[two-validators-define-valid-differently-derive-dont-duplicate]]: every consumer derives from the
base/ functions, and one test checks that they agree on every attribute of every buildable schema.
"""
from __future__ import annotations

import re
import warnings
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from api.data_model import O3DataModel
from api.standard_value_codes import StandardValueCodes, UnknownStandardValue
from base.o3_standard_value import (
    O3StandardValue,
    has_standard_values,
    is_coded,
    is_multi_coded,
    is_placeholder_value,
)
from helpers.enums import SupportedSQLServers
from migrations.diff import snapshot_model
from sql.data_model_to_sql.attribute_to_column import AttributeToSQLColumn
from sql.data_model_to_sql.foreign_keys import coded_columns, value_table_name
from sql.data_model_to_sql.table_generator import KeyElementTableCreator
from tests.test_attribute_to_column import _BUILDABLE, _make_attribute

_RESOURCES = Path(__file__).resolve().parent.parent / "src" / "Resources"
_MSSQL, _PSQL = SupportedSQLServers.MSSQL, SupportedSQLServers.PSQL
_REFERENCE = "Reference System(s) for Values: SYNTHETIC_ICD {O3_9000001_00001}"
_CURRENT = "Current ICD standard value set eg SYNTHETIC_ICD {O3_9000001_00002}"
_REAL = "SYNTHETIC_Yes {O3_9000001_00003}"


def _entry(raw: str) -> O3StandardValue:
    return O3StandardValue(MagicMock(), MagicMock(), raw)


def _holder(values) -> MagicMock:
    attribute = MagicMock()
    attribute.standard_values_list = values
    return attribute


def _load(schema: str, clean: bool) -> O3DataModel:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return O3DataModel(str(_RESOURCES / f"{schema}.json"), clean=clean)


@pytest.fixture(scope="module", params=[(s, c) for s in _BUILDABLE for c in (False, True)],
                ids=[f"{s}-{'clean' if c else 'raw'}" for s in _BUILDABLE for c in (False, True)])
def model_and_mode(request):
    schema, clean = request.param
    return _load(schema, clean), clean


class TestIsPlaceholderValue:
    @pytest.mark.parametrize("name", ["Reference System(s) for Values: SYNTHETIC_ICD",
                                      "Current ICD standard value set eg ICD10",
                                      "SYNTHETIC_prefix Reference System in the middle",
                                      "Current ICD standard"])
    def test_the_two_placeholder_wordings_are_placeholders(self, name):
        assert is_placeholder_value(name) is True

    @pytest.mark.parametrize("name", ["", "SYNTHETIC_Yes", "reference system", "current icd standard",
                                      "Current ICD Standard", "Reference Sys"])
    def test_anything_else_is_not_a_placeholder(self, name):
        # case-sensitive substring test, exactly the old --clean filter
        assert is_placeholder_value(name) is False


class TestHasStandardValues:
    def test_an_empty_list_has_none(self):
        assert has_standard_values(_holder([])) is False

    @pytest.mark.parametrize("values", [["SYNTHETIC_A"], [_entry(_REFERENCE)], [_entry(_REAL), _entry(_CURRENT)]])
    def test_any_entry_counts_placeholder_or_not(self, values):
        assert has_standard_values(_holder(values)) is True


class TestIsCoded:
    def test_an_empty_list_is_not_coded(self):
        assert is_coded(_holder([])) is False

    @pytest.mark.parametrize("raw", [_REFERENCE, _CURRENT])
    def test_a_placeholder_only_list_is_not_coded(self, raw):
        assert is_coded(_holder([_entry(raw)])) is False

    def test_two_placeholders_are_not_coded(self):
        assert is_coded(_holder([_entry(_REFERENCE), _entry(_CURRENT)])) is False

    def test_a_mixed_list_is_coded(self):
        assert is_coded(_holder([_entry(_REFERENCE), _entry(_REAL)])) is True

    def test_a_real_only_list_is_coded(self):
        assert is_coded(_holder([_entry(_REAL)])) is True

    def test_plain_string_entries_are_read_through_str(self):
        assert is_coded(_holder(["SYNTHETIC_A", "SYNTHETIC_B"])) is True
        assert is_coded(_holder(["Reference System(s) for Values: SYNTHETIC_ICD"])) is False
        assert is_coded(_holder(["Current ICD standard value set", "SYNTHETIC_A"])) is True

    def test_the_functions_are_module_level_not_attribute_properties(self):
        from base.o3_attribute import O3Attribute
        assert not hasattr(O3Attribute, "is_coded") and not hasattr(O3Attribute, "has_standard_values")


class TestColumnOfAPlaceholderOnlyAttribute:
    @pytest.mark.parametrize("server, expected", [(_MSSQL, "varchar(max)"), (_PSQL, "text")])
    @pytest.mark.parametrize("raw", [_REFERENCE, _CURRENT])
    def test_keeps_the_id_name_and_the_string_type(self, server, expected, raw):
        attr = _make_attribute(string_code="DiagStaging_ICDCode", value_data_type="String",
                               standard_values_list=[_entry(raw)])
        col = AttributeToSQLColumn(attr, False, server)
        assert col.column_name == "ICDCodeId"
        assert col.is_coded is False
        assert col.column_spec.sql_type == expected == col.dialect.type_map["String"]

    def test_a_non_string_data_type_still_becomes_the_string_type(self):
        attr = _make_attribute(string_code="DiagStaging_Grade", value_data_type="Integer",
                               standard_values_list=[_entry(_REFERENCE)])
        col = AttributeToSQLColumn(attr, False, _MSSQL)
        assert col.column_data_type == "String" and col.column_spec.sql_type == "varchar(max)"

    @pytest.mark.parametrize("server", [_MSSQL, _PSQL])
    def test_a_mixed_list_stays_coded_and_short(self, server):
        attr = _make_attribute(string_code="DiagStaging_Basis", standard_values_list=[_entry(_REFERENCE), _entry(_REAL)])
        col = AttributeToSQLColumn(attr, False, server)
        assert col.column_name == "BasisId" and col.is_coded is True
        assert col.column_spec.sql_type == col.dialect.string_type_short(32)


class TestCleanFilterUsesThePlaceholderPredicate:
    def test_clean_removes_exactly_the_placeholder_entries(self):
        raw, clean = _load("O3_20261106", False), _load("O3_20261106", True)
        seen = 0
        for ke_name, ke in raw.key_elements.items():
            for attr in ke.list_attributes:
                cleaned = next(a for a in clean.key_elements[ke_name].list_attributes
                               if a.string_code == attr.string_code)
                kept = [str(v) for v in attr.standard_values_list if not is_placeholder_value(str(v))]
                assert [str(v) for v in cleaned.standard_values_list] == kept
                seen += len(attr.standard_values_list) - len(kept)
        assert seen > 0


class TestBuildableSchemas:
    def test_the_packaged_2026_lists_hold_no_placeholder(self):
        """Structural pin: the default build is unchanged because naming and coding agree on every attribute."""
        model = _load("O3_20261106_Fixed", False)
        total = 0
        for ke in model.key_elements.values():
            for attr in ke.list_attributes:
                assert not any(is_placeholder_value(str(v)) for v in attr.standard_values_list), attr.string_code
                assert has_standard_values(attr) == is_coded(attr)
                total += 1
        assert total > 400

    @pytest.mark.parametrize("schema", _BUILDABLE)
    def test_non_clean_coded_count_equals_the_clean_count(self, schema):
        for server in (_MSSQL, _PSQL):
            assert (len(coded_columns(_load(schema, False), server))
                    == len(coded_columns(_load(schema, True), server)))

    @pytest.mark.parametrize("schema, clean, expected", [("O3_20261106", False, 236), ("O3_20261106", True, 236),
                                                         ("O3_20250128_Fixed", False, 161),
                                                         ("O3_20250128_Fixed", True, 161),
                                                         ("O3_20261106_Fixed", False, 218),
                                                         ("O3_20261106_Fixed", True, 218)])
    def test_coded_counts(self, schema, clean, expected):
        assert len(coded_columns(_load(schema, clean), _MSSQL)) == expected

    def test_every_consumer_agrees_on_every_attribute(self, model_and_mode):
        """AttributeToSQLColumn.is_coded, coded_columns, StandardValueCodes and the snapshot say the same.

        A multi-coded attribute's pair is the value table's (``value_table_name``, column), not the parent's (#270),
        and the snapshot's coded foreign keys (the lookup FKs of its tables) are that same set."""
        model, _ = model_and_mode
        in_fk_set = set(coded_columns(model, _MSSQL))
        codes = StandardValueCodes(model)
        snapshot = snapshot_model(model)
        snapshot_fk_set = {(fk.table, re.search(r"FOREIGN KEY \((\w+)\)", fk.text).group(1))
                           for t in snapshot.tables.values() for fk in t.foreign_keys
                           if fk.referenced_table == "StandardValuesLookup"}
        assert snapshot_fk_set == in_fk_set
        seen = coded = multi = 0
        for ke in model.key_elements.values():
            table = KeyElementTableCreator(_MSSQL, ke).table_name
            columns = {c.name: c for c in snapshot.tables[table].columns}
            for attr in ke.list_attributes:
                col = AttributeToSQLColumn(attr, False, _MSSQL)
                expected = is_coded(attr)
                assert col.is_coded is expected, attr.string_code
                is_multi = is_multi_coded(attr)
                pair = (value_table_name(table, col.column_name) if is_multi else table, col.column_name)
                assert (pair in in_fk_set) is expected, attr.string_code
                assert ((table, col.column_name) in in_fk_set) is (expected and not is_multi), attr.string_code
                assert col.is_multi_coded is is_multi, attr.string_code
                assert columns[col.column_name].multi is is_multi, attr.string_code
                assert codes.is_coded(attr.string_code) is expected, attr.string_code
                assert columns[col.column_name].coded is expected, attr.string_code
                assert col.column_name.endswith("Id") is has_standard_values(attr), attr.string_code
                seen += 1
                coded += expected
                multi += is_multi
        assert seen > 300 and coded > 100 and multi > 50

    def test_raw_releases_have_placeholder_only_attributes(self):
        counts = {}
        for schema in ("O3_20261106", "O3_20250128_Fixed"):
            model = _load(schema, False)
            counts[schema] = sum(1 for ke in model.key_elements.values() for a in ke.list_attributes
                                 if has_standard_values(a) and not is_coded(a))
        assert counts == {"O3_20261106": 12, "O3_20250128_Fixed": 1}


class TestStandardValueCodesOnARawModel:
    def test_placeholder_only_attributes_are_not_coded_and_raise(self):
        model = _load("O3_20261106", False)
        codes = StandardValueCodes(model)
        only = [a for ke in model.key_elements.values() for a in ke.list_attributes
                if has_standard_values(a) and not is_coded(a)]
        assert len(only) == 12
        for attr in only:
            assert codes.is_coded(attr.string_code) is False
            with pytest.raises(UnknownStandardValue):
                codes.codes_for(attr.string_code)
            with pytest.raises(UnknownStandardValue):
                codes.code_for(attr.string_code, str(attr.standard_values_list[0]))

    def test_a_mixed_list_is_coded_and_includes_the_placeholder_code(self):
        model = _load("O3_20261106", False)
        codes = StandardValueCodes(model)
        mixed = [a for ke in model.key_elements.values() for a in ke.list_attributes
                 if is_coded(a) and any(is_placeholder_value(str(v)) for v in a.standard_values_list)]
        assert mixed
        for attr in mixed:
            placeholder_codes = {v.numeric_code for v in attr.standard_values_list
                                 if is_placeholder_value(str(v))}
            assert codes.is_coded(attr.string_code) is True
            assert placeholder_codes <= set(codes.codes_for(attr.string_code))


if __name__ == "__main__":
    pass
