# tests/etl/test_loader.py
import os
import re
from unittest.mock import MagicMock

import pytest

from api.data_model import O3DataModel
from api.workflow import create_tables, value_table_creators
from etl.mapping.mapping_store import CrosswalkEntry
from etl.pipeline.extractor import ExtractQuery
from etl.pipeline.loader import Loader, TargetMapping
from helpers.enums import SupportedSQLServers


def _make_entry(**overrides) -> CrosswalkEntry:
    base = {
        "dwh_table": "DWH.FactActivityBilling",
        "dwh_column": "DimPatientID",
        "model_name": "dwActivityBillingModel",
        "model_alias": "PatientId",
        "model_expr": "PatientId",
        "o3_key_element": "Patient",
        "o3_attribute": "Patient MRN",
        "confidence": 0.92,
        "status": "confirmed",
    }
    base.update(overrides)
    return CrosswalkEntry(**base)


def _make_extract_query(entries=None) -> ExtractQuery:
    return ExtractQuery(
        entry_point="billing",
        model_name="dwActivityBillingModel",
        base_table="DWH.FactActivityBilling",
        sql="SELECT ...",
        date_key="DimDateID_FromDateOfService",
        joins=[],
        columns_mapped=entries or [_make_entry()],
    )


def _attr(value_name, string_code, standard_values=(), more_than_one_value_allowed="No"):
    attr = MagicMock()
    attr.value_name = value_name
    attr.string_code = string_code
    attr.standard_values_list = list(standard_values)
    attr.more_than_one_value_allowed = more_than_one_value_allowed  # a valid flag: is_multi_coded reads it (#270)
    return attr


def _mock_o3_model(extra_attrs=()):
    model = MagicMock()
    ke = MagicMock()
    ke.string_code = "KEL_Patient"
    ke.key_element_name = "Patient"
    ke.list_attributes = [
        _attr("Patient MRN", "Patient_MRN"),
        _attr("Sex at Birth", "Patient_SexAtBirth", ["Male", "Female"]),
        *extra_attrs,
    ]
    model.key_elements = {"Patient": ke}
    return model


def _two_element_model():
    model = _mock_o3_model()
    enc = MagicMock(string_code="PatientEncounter", key_element_name="Patient Encounter")
    enc.list_attributes = [_attr("Encounter Type", "PatientEncounter_EncounterType")]
    model.key_elements["Patient Encounter"] = enc
    return model


def _columns(model, entry) -> dict:
    """The column map of a single-entry extract."""
    (mapping,) = Loader(model).target_map(_make_extract_query([entry]))
    return mapping.column_map


class TestTargetMap:
    def test_single_entry_maps_one_column(self):
        maps = Loader(_mock_o3_model()).target_map(_make_extract_query())
        assert maps == [TargetMapping("Patient", "KEL_Patient", {"MRN": "PatientId"})]

    def test_columns_are_grouped_per_key_element_table(self):
        entries = [
            _make_entry(o3_key_element="Patient Encounter", o3_attribute="Encounter Type", model_alias="EncType"),
            _make_entry(),
        ]
        maps = Loader(_two_element_model()).target_map(_make_extract_query(entries))
        assert maps == [
            TargetMapping("Patient", "KEL_Patient", {"MRN": "PatientId"}),
            TargetMapping("Patient Encounter", "PatientEncounter", {"EncounterType": "EncType"}),
        ]

    def test_two_entries_for_one_column_raise(self):
        entries = [_make_entry(), _make_entry(dwh_column="Other", model_alias="Other")]
        with pytest.raises(ValueError, match=r"KEL_Patient\.\[MRN\].*PatientId.*Other"):
            Loader(_mock_o3_model()).target_map(_make_extract_query(entries))

    def test_repeated_identical_entry_is_not_a_collision(self):
        maps = Loader(_mock_o3_model()).target_map(_make_extract_query([_make_entry(), _make_entry()]))
        assert maps[0].column_map == {"MRN": "PatientId"}

    def test_alias_falls_back_to_dwh_column(self):
        assert _columns(_mock_o3_model(), _make_entry(model_alias=None)) == {"MRN": "DimPatientID"}

    def test_inactive_entries_are_skipped(self):
        entries = [_make_entry(), _make_entry(dwh_column="Other", model_alias="Other", status="rejected")]
        maps = Loader(_mock_o3_model()).target_map(_make_extract_query(entries))
        assert maps[0].column_map == {"MRN": "PatientId"}

    def test_no_active_entries_raise(self):
        with pytest.raises(ValueError, match="No O3 key elements"):
            Loader(_mock_o3_model()).target_map(_make_extract_query([_make_entry(status="rejected")]))


class TestColumnResolution:
    def test_coded_attribute_gets_id_suffix(self):
        entry = _make_entry(o3_attribute="Sex at Birth", model_alias="Sex")
        assert _columns(_mock_o3_model(), entry) == {"SexAtBirthId": "Sex"}

    def test_unknown_value_name_raises(self):
        entry = _make_entry(o3_attribute="No Such Attribute")
        with pytest.raises(ValueError, match="does not exist in the data model"):
            Loader(_mock_o3_model()).target_map(_make_extract_query([entry]))

    def test_value_name_in_other_key_element_raises(self):
        entry = _make_entry(o3_key_element="Course")
        model = _mock_o3_model()
        model.key_elements["Course"] = MagicMock(list_attributes=[])
        with pytest.raises(ValueError, match="does not exist in the data model"):
            Loader(model).target_map(_make_extract_query([entry]))

    def test_duplicate_value_name_raises(self):
        model = _mock_o3_model([_attr("Patient MRN", "Patient_MRN2")])
        with pytest.raises(ValueError, match="not unique"):
            Loader(model).target_map(_make_extract_query())


_RES = os.path.join(os.path.dirname(__file__), "..", "..", "src", "Resources")
_FIXED_2026 = os.path.join(_RES, "O3_20261106_Fixed.json")


def _ddl_columns(ddl: dict) -> dict:
    """Parse {key element: [column, ...]} out of CREATE TABLE text, independent of the column-name rule."""
    tables = {}
    for name, text in ddl.items():
        lines = text.replace("[", "").replace("]", "").replace('"', "").splitlines()
        tables[name] = [m.group(1) for m in (re.match(r"(\w+)\s+\w", ln) for ln in lines[1:]) if m]
    return tables


class TestAC18ColumnNamesMatchDDL:
    @pytest.fixture(scope="class")
    def model(self):
        return O3DataModel(_FIXED_2026, clean=True)

    @pytest.fixture(scope="class")
    def ddl_columns(self, model):
        return _ddl_columns(create_tables(model, SupportedSQLServers.MSSQL, True))

    @pytest.fixture(scope="class")
    def value_ddl_columns(self, model):
        return _ddl_columns({c.table_name: c.sql_table()
                             for c in value_table_creators(model, SupportedSQLServers.MSSQL, True)})

    def test_every_attribute_matches_ddl(self, model, ddl_columns, value_ddl_columns):
        loader = Loader(model)
        checked = 0
        multi = 0
        for ke_name, ke in model.key_elements.items():
            # KeyElementTableCreator emits: identity, child-of FK columns, the single attributes in order, then
            # history. A multi-coded attribute is not there: its value table holds the column (#270).
            first_attr = 1 + len(ke.child_of_relationships)
            position = 0
            for attr in ke.list_attributes:
                entry = _make_entry(o3_key_element=ke_name, o3_attribute=attr.value_name)
                (mapping,) = loader.target_map(_make_extract_query([entry]))
                (col,) = mapping.column_map
                if mapping.table in value_ddl_columns:
                    # <ParentTable>Id, then the value column, then HistoryUser and the history columns
                    expected = value_ddl_columns[mapping.table][1]
                    multi += 1
                else:
                    expected = ddl_columns[ke_name][first_attr + position]
                    position += 1
                assert col == expected, (ke_name, attr.value_name, col, expected)
                checked += 1
        assert checked > 100
        assert multi == len(value_ddl_columns) == 79

    @pytest.mark.parametrize("value_name, expected", [
        ("Sex at Birth", "SexAtBirthId"),  # coded
        ("Patient MRN", "MRN"),  # StringCode renamed from the value name
        ("Date of Birth", "DateOfBirth"),  # plain
    ])
    def test_named_columns(self, model, ddl_columns, value_name, expected):
        entry = _make_entry(o3_key_element="Patient", o3_attribute=value_name)
        assert list(_columns(model, entry)) == [expected]
        assert expected in ddl_columns["Patient"]


class TestMultiCodedValueTables:
    """#270 D12, AC22: a multi-coded attribute maps to its value table and value column."""

    @staticmethod
    def _model():
        return O3DataModel(_FIXED_2026, clean=True)

    def test_patient_race_maps_to_value_table(self):
        entry = _make_entry(o3_attribute="Patient Reported Race", model_alias="Race")
        (mapping,) = Loader(self._model()).target_map(_make_extract_query([entry]))
        assert mapping == TargetMapping("Patient", "Patient_Race", {"RaceId": "Race"})

    def test_single_attributes_keep_the_key_element_table(self):
        entries = [
            _make_entry(o3_attribute="Patient MRN", model_alias="Mrn"),
            _make_entry(o3_attribute="Sex at Birth", model_alias="Sex"),
        ]
        (mapping,) = Loader(self._model()).target_map(_make_extract_query(entries))
        assert mapping == TargetMapping("Patient", "Patient", {"MRN": "Mrn", "SexAtBirthId": "Sex"})

    def test_parent_and_value_table_are_separate_mappings_of_one_key_element(self):
        entries = [
            _make_entry(o3_attribute="Patient Reported Race", model_alias="Race"),
            _make_entry(o3_attribute="Sex at Birth", model_alias="Sex"),
        ]
        maps = Loader(self._model()).target_map(_make_extract_query(entries))
        assert maps == [
            TargetMapping("Patient", "Patient", {"SexAtBirthId": "Sex"}),
            TargetMapping("Patient", "Patient_Race", {"RaceId": "Race"}),
        ]

    def test_duplicate_target_in_a_value_table_still_raises(self):
        entries = [
            _make_entry(o3_attribute="Patient Reported Race", model_alias="Race"),
            _make_entry(o3_attribute="Patient Reported Race", dwh_column="Other", model_alias="Other"),
        ]
        with pytest.raises(ValueError, match=r"Patient_Race\.\[RaceId\].*Race.*Other"):
            Loader(self._model()).target_map(_make_extract_query(entries))

    def test_every_attribute_targets_value_table_iff_multi_coded(self):
        from base.o3_standard_value import is_multi_coded
        from sql.data_model_to_sql.foreign_keys import value_table_name

        model = self._model()
        loader = Loader(model)
        multi = 0
        for ke_name, ke in model.key_elements.items():
            for attr in ke.list_attributes:
                entry = _make_entry(o3_key_element=ke_name, o3_attribute=attr.value_name)
                (mapping,) = loader.target_map(_make_extract_query([entry]))
                (col,) = mapping.column_map
                parent = ke.string_code
                if is_multi_coded(attr):
                    multi += 1
                    assert mapping.table == value_table_name(parent, col), (ke_name, attr.value_name)
                else:
                    assert mapping.table == parent, (ke_name, attr.value_name)
                assert mapping.key_element == ke_name
        assert multi == 79

    def test_runner_comment_names_the_value_table(self):
        from etl.pipeline.runner import ETLRunner

        entry = _make_entry(o3_attribute="Patient Reported Race", model_alias="Race")
        extractor = MagicMock()
        extractor.generate_query.return_value = _make_extract_query([entry])
        text = ETLRunner(extractor, Loader(self._model()))._ETLRunner__render("billing", None, None)
        assert "-- Patient_Race.[RaceId] <- [Race]" in text
