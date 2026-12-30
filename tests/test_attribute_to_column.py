"""Tests for AttributeToSQLColumn class."""

import inspect
import re
import warnings
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from api.data_model import O3DataModel
from api.standard_value_codes import StandardValueCodes
from base.o3_attribute import O3Attribute
from base.o3_standard_value import has_standard_values, is_coded
from helpers.enums import SupportedSQLServers
from sql.column_spec import ColumnSpec, render_column
from sql.data_model_to_sql.attribute_to_column import (
    AttributeToSQLColumn,
    column_name_for,
)


def _make_attribute(string_code="Patient_Name", value_name="Name", value_data_type="String",
                    standard_values_list=None, reference_system="", allow_null="Yes",
                    key_element_string_code="Patient"):
    attr = MagicMock()
    attr.string_code = string_code
    attr.value_name = value_name
    attr.value_data_type = value_data_type
    attr.standard_values_list = standard_values_list or []
    attr.reference_system_for_values = reference_system if reference_system else None
    attr.allow_null_values = allow_null
    ke = MagicMock()
    ke.string_code = key_element_string_code
    attr.key_element = ke
    return attr


# ---------------------------------------------------------------------------
# Data type resolution tests
# ---------------------------------------------------------------------------
class TestSetDateForISO8601:
    """ISO 8601 reference system should produce Date type."""

    def test_iso8601_sets_date_type(self):
        attr = _make_attribute(reference_system="ISO 8601", value_data_type="String")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert col.column_data_type == "Date"

    def test_iso8601_partial_match(self):
        attr = _make_attribute(reference_system="ISO 8601 date format", value_data_type="String")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert col.column_data_type == "Date"


class TestSetStandardValuesDataType:
    """Standard values list present should produce String type."""

    def test_standard_values_sets_string(self):
        attr = _make_attribute(value_data_type="Integer", standard_values_list=["A", "B"])
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        # ISO 8601 won't match (no ref system), standard values comes second
        # but standard values should override since it comes before integer in the chain
        # Actually: the chain runs in order and stops at first match.
        # __set_date_for_iso8601 -> no match (ref is None)
        # __set_standard_values_data_type -> match (list is non-empty) -> "String"
        assert col.column_data_type == "String"


class TestSetEmptyValueTypes:
    """Empty value data type should produce String type."""

    def test_empty_value_data_type_sets_string(self):
        attr = _make_attribute(value_data_type="")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert col.column_data_type == "String"


class TestSetStringDataType:
    """String value data type should produce String type."""

    def test_string_data_type(self):
        attr = _make_attribute(value_data_type="String")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert col.column_data_type == "String"

    def test_string_case_insensitive(self):
        attr = _make_attribute(value_data_type="string")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.PSQL)
        assert col.column_data_type == "String"


class TestSetIntDataType:
    """Int/Integer value data type should produce Integer type."""

    def test_integer_data_type(self):
        attr = _make_attribute(value_data_type="Integer")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert col.column_data_type == "Integer"

    def test_int_data_type(self):
        attr = _make_attribute(value_data_type="Int")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert col.column_data_type == "Integer"


class TestSetDecimalDataType:
    """Decimal/Numeric value data type should produce Decimal type."""

    def test_decimal_data_type(self):
        attr = _make_attribute(value_data_type="Decimal")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert col.column_data_type == "Decimal"

    def test_numeric_data_type(self):
        attr = _make_attribute(value_data_type="Numeric")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.PSQL)
        assert col.column_data_type == "Decimal"


class TestSetBoolDataType:
    """Boolean value data type should produce Boolean type."""

    def test_boolean_data_type(self):
        attr = _make_attribute(value_data_type="Boolean")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert col.column_data_type == "Boolean"

    def test_boolean_case_insensitive(self):
        attr = _make_attribute(value_data_type="boolean")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.PSQL)
        assert col.column_data_type == "Boolean"


class TestSetBinaryDataType:
    """DICOM value data type should produce Binary type."""

    def test_dicom_data_type(self):
        attr = _make_attribute(value_data_type="DICOM")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert col.column_data_type == "Binary"

    def test_dicom_case_insensitive(self):
        attr = _make_attribute(value_data_type="dicom image")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.PSQL)
        assert col.column_data_type == "Binary"


class TestSetGuidDataType:
    """O3 'uniqueidentifier' maps to the Guid column type."""

    def test_guid_mssql(self):
        attr = _make_attribute(value_data_type="uniqueidentifier", allow_null="No")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert col.column_data_type == "Guid"
        assert col.column_creation_text == "Name uniqueidentifier NOT NULL"

    def test_guid_psql(self):
        attr = _make_attribute(value_data_type="uniqueidentifier")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.PSQL)
        assert col.column_data_type == "Guid"
        assert " uuid " in col.column_creation_text

    @pytest.mark.parametrize("clean", [False, True])
    def test_o3_attribute_recognizes_uniqueidentifier(self, clean):
        item_dict = {
            "ValueName": "Guid Attr", "ValueType": "Attribute", "StringCode": "KE_GuidAttr",
            "NumericCode": "1", "Definition": "", "ValuePriority": "1", "MoreThanOneValueAllowed": "No",
            "SCTID": "", "NCITC": "", "NCIMT": "", "ValueDataType": "uniqueidentifier",
            "StandardValuesUse": "", "StandardValuesList": [], "ReferenceSystemForValues": None,
            "AllowNullValues": "No", "ValueExample": "",
        }
        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter("always")
            attr = O3Attribute(MagicMock(), item_dict, clean=clean)
        assert not [x for x in w if "unrecognized data type" in str(x.message)]
        assert attr.value_data_type == "uniqueidentifier"
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert col.column_data_type == "Guid"


class TestSetDateDataType:
    """Date in value name or value_data_type should produce Date type."""

    def test_date_in_value_name(self):
        attr = _make_attribute(value_name="Birth Date", value_data_type="SomethingUnknown")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert col.column_data_type == "Date"

    def test_date_value_data_type(self):
        attr = _make_attribute(value_data_type="Date")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert col.column_data_type == "Date"


def _nullability(col):
    """``(nullable, default)`` of the column as the DDL and the migration snapshot read them."""
    return col.column_spec.nullable, col.column_spec.default


# ---------------------------------------------------------------------------
# Nullable logic tests
# ---------------------------------------------------------------------------
class TestNullableAlwaysNullable:
    """Attributes with allow_null in _ALWAYS_NULLABLE should be NULL."""

    def test_yes_is_null(self):
        attr = _make_attribute(allow_null="Yes")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert _nullability(col) == (True, None)

    def test_true_bool_is_null(self):
        attr = _make_attribute(allow_null=True)
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert _nullability(col) == (True, None)

    def test_secondary_cancer_is_null(self):
        attr = _make_attribute(allow_null="Yes, if diagnosis is for secondary cancer")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert _nullability(col) == (True, None)


class TestNullableAlwaysNotNull:
    """Attributes with allow_null 'No' should be NOT NULL."""

    def test_no_is_not_null(self):
        attr = _make_attribute(allow_null="No")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert _nullability(col) == (False, None)

    @pytest.mark.parametrize("server", [SupportedSQLServers.MSSQL, SupportedSQLServers.PSQL])
    def test_default_to_equalto_is_not_null_default_equals(self, server):
        attr = _make_attribute(allow_null="No, Default to EqualTo")
        col = AttributeToSQLColumn(attr, False, server)
        assert _nullability(col) == (False, "'='")
        assert col.column_creation_text.endswith("NOT NULL DEFAULT '='")


class TestNullablePHIDependent:
    """PHI-dependent nullable logic."""

    def test_alloing_typo_phi_allowed(self):
        attr = _make_attribute(
            allow_null="No for systems alloing PHI. Yes for systems not allowing PHI"
        )
        col = AttributeToSQLColumn(attr, True, SupportedSQLServers.MSSQL)
        assert _nullability(col) == (False, None)

    def test_alloing_typo_phi_not_allowed(self):
        attr = _make_attribute(
            allow_null="No for systems alloing PHI. Yes for systems not allowing PHI"
        )
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert _nullability(col) == (True, None)

    def test_allowing_phi_allowed(self):
        attr = _make_attribute(
            allow_null="No for systems allowing PHI. Yes for systems not allowing PHI"
        )
        col = AttributeToSQLColumn(attr, True, SupportedSQLServers.MSSQL)
        assert _nullability(col) == (False, None)

    def test_allowing_phi_not_allowed(self):
        attr = _make_attribute(
            allow_null="No for systems allowing PHI. Yes for systems not allowing PHI"
        )
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert _nullability(col) == (True, None)

    def test_reverse_phi_dependent_phi_allowed(self):
        attr = _make_attribute(
            allow_null="Yes for systems allowing PHI. No for systems not allowing PHI"
        )
        col = AttributeToSQLColumn(attr, True, SupportedSQLServers.MSSQL)
        assert _nullability(col) == (True, None)

    def test_reverse_phi_dependent_phi_not_allowed(self):
        attr = _make_attribute(
            allow_null="Yes for systems allowing PHI. No for systems not allowing PHI"
        )
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert _nullability(col) == (False, None)


class TestNullableMRNOverride:
    """Patient_MRN nullable flips based on PHI."""

    def test_mrn_phi_allowed_not_null(self):
        attr = _make_attribute(string_code="Patient_MRN", allow_null="Yes")
        col = AttributeToSQLColumn(attr, True, SupportedSQLServers.MSSQL)
        assert _nullability(col) == (False, None)

    def test_mrn_phi_not_allowed_null(self):
        attr = _make_attribute(string_code="Patient_MRN", allow_null="Yes")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert _nullability(col) == (True, None)


class TestNullableAnonPatIDOverride:
    """Patient_AnonPatID nullable flips based on PHI (opposite of MRN)."""

    def test_anonpatid_phi_allowed_null(self):
        attr = _make_attribute(string_code="Patient_AnonPatID", allow_null="No")
        col = AttributeToSQLColumn(attr, True, SupportedSQLServers.MSSQL)
        assert _nullability(col) == (True, None)

    def test_anonpatid_phi_not_allowed_not_null(self):
        attr = _make_attribute(string_code="Patient_AnonPatID", allow_null="No")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert _nullability(col) == (False, None)


class TestNullableUnknownWording:
    """Unrecognised AllowNullValues wording must fail the build, never default to NULL (#46)."""

    @pytest.mark.parametrize("phi_allowed", [True, False])
    def test_unknown_wording_raises_naming_attribute(self, phi_allowed):
        attr = _make_attribute(string_code="Patient_Name",
                               allow_null="No for systems that allow PHI. Yes otherwise")
        with pytest.raises(ValueError, match=r"Unrecognised AllowNullValues wording .* for attribute 'Patient_Name'"):
            AttributeToSQLColumn(attr, phi_allowed, SupportedSQLServers.MSSQL)

    def test_unknown_wording_does_not_warn(self):
        attr = _make_attribute(allow_null="SomeUnknownValue")
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            with pytest.raises(ValueError, match="SomeUnknownValue"):
                AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)


_PATIENT_ID_RULE = ("There must be either a PatIDAnon value, a PatientMRN value or both. "
                    "Both cannot be blank.")


class TestNullablePatientIdentifierRule:
    """The patient-identifier rule wording is resolved only by the string-code overrides (#46)."""

    @pytest.mark.parametrize("code, phi_allowed, expected", [
        ("Patient_MRN", True, False), ("Patient_MRN", False, True),
        ("Patient_AnonPatID", True, True), ("Patient_AnonPatID", False, False),
    ])
    def test_override_resolves_rule_wording(self, code, phi_allowed, expected):
        attr = _make_attribute(string_code=code, allow_null=_PATIENT_ID_RULE)
        assert _nullability(AttributeToSQLColumn(attr, phi_allowed, SupportedSQLServers.MSSQL)) == (expected, None)

    def test_rule_wording_on_renamed_mrn_code_raises(self):  # 2022-era string code
        attr = _make_attribute(string_code="PatientMRN", allow_null=_PATIENT_ID_RULE)
        with pytest.raises(ValueError, match="PatientMRN"):
            AttributeToSQLColumn(attr, True, SupportedSQLServers.MSSQL)


_RESOURCES = Path(__file__).resolve().parent.parent / "src" / "Resources"
# Raw releases from 2025-01-19 on plus the _Fixed variants; earlier releases do not build (see test_migration_releases).
_BUILDABLE = ["O3_20250119", "O3_20250128", "O3_20250128_Fixed", "O3_20250709", "O3_20261106", "O3_20261106_Fixed"]


@pytest.fixture(scope="module", params=[(s, c) for s in _BUILDABLE for c in (False, True)],
                ids=[f"{s}-{'clean' if c else 'raw'}" for s in _BUILDABLE for c in (False, True)])
def buildable_model(request):
    schema, clean = request.param
    return O3DataModel(str(_RESOURCES / f"{schema}.json"), clean=clean)


class TestBuildableSchemasNullability:
    """Every AllowNullValues wording in every buildable schema resolves (#46)."""

    def test_every_allow_null_value_is_recognised(self, buildable_model):
        for ke in buildable_model.key_elements.values():
            for attr in ke.list_attributes:
                for phi_allowed in (True, False):
                    col = AttributeToSQLColumn(attr, phi_allowed, SupportedSQLServers.MSSQL)  # raises if unknown
                    nullable, default = _nullability(col)
                    assert default is None or (not nullable and re.fullmatch(r"'(=|O3_\d{7}_\d{5})'", default))

    @pytest.mark.parametrize("phi_allowed, expected", [(True, False), (False, True)])
    def test_mrn_nullability_follows_phi(self, buildable_model, phi_allowed, expected):
        mrn = next(a for ke in buildable_model.key_elements.values() for a in ke.list_attributes
                   if a.string_code == "Patient_MRN")
        assert _nullability(AttributeToSQLColumn(mrn, phi_allowed, SupportedSQLServers.MSSQL)) == (expected, None)


def _member(value_name, numeric_code):
    member = MagicMock()
    member.value_name = value_name
    member.numeric_code = numeric_code
    return member


def _find_attribute(model, string_code):
    return next(a for ke in model.key_elements.values() for a in ke.list_attributes if a.string_code == string_code)


_DEFAULT_EQUALS = "No, Default to EqualTo"


class TestCodedColumnType:
    """A coded attribute stores its O3 NumericCode in a short string column (#253)."""

    def test_sex_at_birth_is_varchar_32_on_mssql(self):
        model = O3DataModel(str(_RESOURCES / "O3_20261106_Fixed.json"))
        col = AttributeToSQLColumn(_find_attribute(model, "Patient_SexAtBirth"), False, SupportedSQLServers.MSSQL)
        assert (col.column_spec.name, col.column_spec.sql_type) == ("SexAtBirthId", "varchar(32)")
        assert col.column_creation_text.startswith("SexAtBirthId varchar(32) ")

    def test_coded_type_is_the_dialects_short_string_on_psql(self):
        # no-change guard: PostgreSQL string_type_short is already text
        model = O3DataModel(str(_RESOURCES / "O3_20261106_Fixed.json"))
        col = AttributeToSQLColumn(_find_attribute(model, "Patient_SexAtBirth"), False, SupportedSQLServers.PSQL)
        assert col.column_spec.sql_type == col.dialect.string_type_short(32) == "text"

    @pytest.mark.parametrize("server", [SupportedSQLServers.MSSQL, SupportedSQLServers.PSQL])
    @pytest.mark.parametrize("phi_allowed", [False, True])
    def test_every_coded_attribute_has_the_short_type_and_no_other_does(self, buildable_model, server, phi_allowed):
        coded = 0
        for ke in buildable_model.key_elements.values():
            for attr in ke.list_attributes:
                col = AttributeToSQLColumn(attr, phi_allowed, server)
                assert col.column_name.endswith("Id") is has_standard_values(attr)
                if is_coded(attr):
                    coded += 1
                    assert col.column_spec.sql_type == col.dialect.string_type_short(32)
                else:  # no values, or placeholders only (#258): the type map entry of the column's data type
                    assert col.column_spec.sql_type == col.dialect.type_map[col.column_data_type]
        assert coded > 0

    def test_non_coded_string_keeps_the_unbounded_type(self):
        attr = _make_attribute(string_code="Patient_Note", value_data_type="String")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert col.column_spec.sql_type == "varchar(max)"


class TestEqualToDefault:
    """The DEFAULT EqualTo wording defaults a coded column to the code of its own '=' member (#253)."""

    @pytest.mark.parametrize("schema, name, code", [("O3_20261106_Fixed", "=", "O3_0560040_00011"),
                                                    ("O3_20250709", "EqualTo", "O3_0560040_00005")])
    @pytest.mark.parametrize("server", [SupportedSQLServers.MSSQL, SupportedSQLServers.PSQL])
    def test_comparison_type_defaults_to_its_equal_code(self, schema, name, code, server):
        model = O3DataModel(str(_RESOURCES / f"{schema}.json"))
        attr = _find_attribute(model, "ReirradiationEvaluation_DVHMetric_ComparisonType")
        col = AttributeToSQLColumn(attr, False, server)
        # byte for byte the code the lookup stores and the writers resolve (task-03's resolver)
        assert col.column_spec.default == f"'{StandardValueCodes(model).code_for(attr.string_code, name)}'"
        assert col.column_spec.nullable is False
        assert col.column_spec.default == f"'{code}'"

    @pytest.mark.parametrize("name", ["=", "EqualTo", "equalto", "EQUALTO"])
    def test_member_name_is_matched_case_insensitively(self, name):
        attr = _make_attribute(string_code="SYNTHETICPatient_Cmp", allow_null=_DEFAULT_EQUALS,
                               standard_values_list=[_member("<", "O3_9000001_00001"), _member(name, "O3_9000001_00002")])
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert col.column_spec == ColumnSpec("CmpId", "varchar(32)", nullable=False, default="'O3_9000001_00002'")

    def test_the_code_is_sanitised_as_the_lookup_stores_it(self):
        attr = _make_attribute(string_code="SYNTHETICPatient_Cmp", allow_null=_DEFAULT_EQUALS,
                               standard_values_list=[_member("=", "O3_9000001-00002'x")])
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert col.column_spec.default == "'O3_900000100002x'"

    def test_a_repeated_equal_member_with_the_same_code_resolves(self):
        attr = _make_attribute(string_code="SYNTHETICPatient_Cmp", allow_null=_DEFAULT_EQUALS,
                               standard_values_list=[_member("=", "O3_9000001_00002"), _member("=", "O3_9000001_00002")])
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert col.column_spec.default == "'O3_9000001_00002'"

    def test_coded_attribute_without_an_equal_member_raises_naming_the_attribute(self):
        attr = _make_attribute(string_code="SYNTHETICPatient_Cmp", allow_null=_DEFAULT_EQUALS,
                               standard_values_list=[_member("<", "O3_9000001_00001"), _member(">", "O3_9000001_00003")])
        with pytest.raises(ValueError, match="SYNTHETICPatient_Cmp"):
            AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)

    def test_two_equal_members_with_different_codes_raise_naming_the_attribute(self):
        attr = _make_attribute(string_code="SYNTHETICPatient_Cmp", allow_null=_DEFAULT_EQUALS,
                               standard_values_list=[_member("=", "O3_9000001_00002"),
                                                     _member("EqualTo", "O3_9000001_00004")])
        with pytest.raises(ValueError, match="SYNTHETICPatient_Cmp"):
            AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)

    def test_non_coded_attribute_keeps_the_literal_equals_default(self):
        attr = _make_attribute(string_code="SYNTHETICPatient_Eq", allow_null=_DEFAULT_EQUALS)
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert col.column_spec == ColumnSpec("Eq", "varchar(max)", nullable=False, default="'='")


class TestColumnSpec:
    """Nullability and DEFAULT are structured fields; the DDL text is rendered from them (#47)."""

    def test_default_rides_in_default_not_nullable(self):
        attr = _make_attribute(string_code="SYNTHETICPatient_Eq", allow_null="No, Default to EqualTo")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert col.column_spec == ColumnSpec("Eq", "varchar(max)", nullable=False, default="'='")

    @pytest.mark.parametrize("phi, nullable", [(True, False), (False, True)])
    def test_mrn_nullability_is_a_bool(self, phi, nullable):
        attr = _make_attribute(string_code="Patient_MRN", allow_null="Yes")
        assert AttributeToSQLColumn(attr, phi, SupportedSQLServers.PSQL).column_spec.nullable is nullable

    @pytest.mark.parametrize("server", [SupportedSQLServers.MSSQL, SupportedSQLServers.PSQL])
    @pytest.mark.parametrize("phi_allowed", [False, True])
    def test_creation_text_is_rendered_from_spec(self, buildable_model, server, phi_allowed):
        for ke in buildable_model.key_elements.values():
            for attr in ke.list_attributes:
                col = AttributeToSQLColumn(attr, phi_allowed, server)
                assert col.column_creation_text == render_column(col.column_spec, col.dialect)
                assert col.column_spec.name == col.column_name
                if not is_coded(attr):  # a placeholder-only column has the type map's type too (#258)
                    assert col.column_spec.sql_type == col.dialect.type_map[col.column_data_type]


# ---------------------------------------------------------------------------
# Column name tests
# ---------------------------------------------------------------------------
class TestColumnName:
    """Tests for column_name property."""

    def test_column_name_without_standard_values(self):
        attr = _make_attribute(string_code="Patient_Name")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert col.column_name == "Name"

    def test_column_name_with_standard_values(self):
        attr = _make_attribute(string_code="Patient_Gender", standard_values_list=["M", "F"])
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert col.column_name == "GenderId"

    def test_column_name_multi_segment(self):
        attr = _make_attribute(string_code="Diagnosis_Primary_Site")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert col.column_name == "PrimarySite"

    def test_column_name_with_special_chars_stripped(self):
        # string_code with special chars after split should be cleaned
        attr = _make_attribute(string_code="Patient_Some-Thing")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert col.column_name == "SomeThing"


# ---------------------------------------------------------------------------
# Column creation text tests
# ---------------------------------------------------------------------------
class TestColumnCreationText:
    """Tests for column_creation_text property."""

    def test_creation_text_format_mssql(self):
        attr = _make_attribute(value_data_type="String", allow_null="Yes")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        text = col.column_creation_text
        assert "varchar(max)" in text
        assert "NULL" in text
        assert col.column_name in text

    def test_creation_text_format_psql(self):
        attr = _make_attribute(value_data_type="Integer", allow_null="No")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.PSQL)
        text = col.column_creation_text
        assert "integer" in text
        assert "NOT NULL" in text

    def test_creation_text_boolean_mssql(self):
        attr = _make_attribute(value_data_type="Boolean", allow_null="Yes")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert "bit" in col.column_creation_text

    def test_creation_text_boolean_psql(self):
        attr = _make_attribute(value_data_type="Boolean", allow_null="Yes")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.PSQL)
        assert "boolean" in col.column_creation_text

    def test_creation_text_decimal_mssql(self):
        attr = _make_attribute(value_data_type="Decimal", allow_null="No")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert "decimal" in col.column_creation_text

    def test_creation_text_decimal_psql(self):
        attr = _make_attribute(value_data_type="Decimal", allow_null="No")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.PSQL)
        assert "numeric" in col.column_creation_text

    def test_creation_text_date_mssql(self):
        attr = _make_attribute(value_data_type="Date", allow_null="Yes")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)
        assert "datetime2" in col.column_creation_text

    def test_creation_text_date_psql(self):
        attr = _make_attribute(value_data_type="Date", allow_null="Yes")
        col = AttributeToSQLColumn(attr, False, SupportedSQLServers.PSQL)
        assert "timestamptz" in col.column_creation_text


# ---------------------------------------------------------------------------
# Unsupported SQL server type
# ---------------------------------------------------------------------------
class TestUnresolvableDataType:
    """Completely unrecognizable data type should raise ValueError."""

    def test_unresolvable_data_type_raises(self):
        attr = _make_attribute(
            value_data_type="ComplexNumber",
            value_name="SomeField",
            standard_values_list=[],
            reference_system="",
        )
        with pytest.raises(ValueError, match="Could not determine SQL data type"):
            AttributeToSQLColumn(attr, False, SupportedSQLServers.MSSQL)

    def test_error_message_includes_attribute_name(self):
        attr = _make_attribute(
            value_data_type="Quaternion",
            value_name="RotationField",
            standard_values_list=[],
            reference_system="",
        )
        with pytest.raises(ValueError, match="RotationField"):
            AttributeToSQLColumn(attr, False, SupportedSQLServers.PSQL)

    def test_error_message_includes_data_type(self):
        attr = _make_attribute(
            value_data_type="Quaternion",
            value_name="RotationField",
            standard_values_list=[],
            reference_system="",
        )
        with pytest.raises(ValueError, match="Quaternion"):
            AttributeToSQLColumn(attr, False, SupportedSQLServers.PSQL)


class TestUnsupportedSQLServer:
    """Unsupported SQL server type should raise an error."""

    def test_invalid_server_type_raises(self):
        attr = _make_attribute()
        with pytest.raises(ValueError):
            AttributeToSQLColumn(attr, False, "INVALID")


class TestColumnNameForSignature:
    """The second parameter is ``has_values``: ``has_standard_values`` is the predicate function's name."""

    def test_parameter_names(self):
        assert list(inspect.signature(column_name_for).parameters) == ["string_code", "has_values"]

    def test_positional_calls_name_the_column(self):
        assert column_name_for("Patient_Name", False) == "Name"
        assert column_name_for("Patient_Sex", True) == "SexId"
