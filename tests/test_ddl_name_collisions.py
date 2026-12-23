"""The DDL name check refuses every collision, value table or not (#272 SP-3, spec #270 D6, #272 D1 and D4).

Synthetic schemas use SYNTHETIC_ names and are built with ``O3DataModel.from_dict``; the packaged schemas are built
once per schema and ``clean`` pair and then rendered for every flag combination.
"""
from __future__ import annotations

import re
import warnings
from pathlib import Path

import pytest

import api.workflow as workflow
from api.data_model import O3DataModel
from api.workflow import ddl_commands, value_table_creators
from helpers.enums import SupportedSQLServers

_RESOURCES = Path(__file__).resolve().parent.parent / "src" / "Resources"
_MSSQL, _PSQL = SupportedSQLServers.MSSQL, SupportedSQLServers.PSQL
_SERVERS = [_MSSQL, _PSQL]
# every packaged schema that builds on master (O3_20240918 fails on its `Decimial` type before the check)
_PACKAGED = ["O3_20250119", "O3_20250128", "O3_20250128_Fixed", "O3_20250709", "O3_20261106", "O3_20261106_Fixed"]
_HISTORY_PREFIX = "the history table of "


def _attr(code: str, numeric: str) -> dict:
    return {
        "ValueName": code.split("_", 1)[1], "ValueType": "Attribute", "StringCode": code, "NumericCode": numeric,
        "Definition": "", "ValuePriority": "Required", "MoreThanOneValueAllowed": "No", "ValueDataType": "String",
        "StandardValuesUse": "None Specified", "StandardValuesList": [], "ReferenceSystemForValues": None,
        "AllowNullValues": "No", "ValueExample": "", "SCTID": None, "NCITC": None, "NCIMT": None,
    }


def _ke(code: str, numeric: str, attrs: list[dict], parents: tuple[str, ...] = ()) -> dict:
    header = {"SubjectElement": "Subject Element", "RelationshipCategory": "Relationship",
              "PredicateElement": "Predicate Element", "Cardinality": "Cardinality"}
    rels = [header] + [{"SubjectElement": code, "RelationshipCategory": "ChildElement-Of",
                        "PredicateElement": p, "Cardinality": "ManyToOne"} for p in parents]
    return {
        "KeyElementName": code,
        "keyelementdetail": {"ValueName": code, "ValueType": "Key Element", "StringCode": code,
                             "NumericCode": numeric, "Definition": "", "ValuePriority": "Required",
                             "MoreThanOneValueAllowed": "Yes", "IsLongitudinalKeyElement": False,
                             "SCTID": "_", "NCITC": "_", "NCIMT": "_"},
        "list_attributes": attrs, "list_longitudinalattributes": [], "list_relationships": rels,
    }


def _from_dict(*elements: dict) -> O3DataModel:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return O3DataModel.from_dict(list(elements))


def _packaged(schema: str, clean: bool) -> O3DataModel:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return O3DataModel(str(_RESOURCES / f"{schema}.json"), clean=clean)


def _ddl(model: O3DataModel, server: SupportedSQLServers, tmp_path: Path, **flags) -> str:
    schema = tmp_path / "SYNTHETIC_O3.json"
    schema.write_text("[]")  # ddl_commands hashes the schema file
    return "".join(ddl_commands(model, server, str(schema), **flags))


class TestSyntheticCollisions:
    def test_mssql_a_relationship_fk_named_like_a_table_is_refused(self, tmp_path):
        # the relationship FK of SYNTHETIC_A to SYNTHETIC_B is fk_SYNTHETIC_A_SYNTHETIC_B, a table name here
        model = _from_dict(_ke("SYNTHETIC_A", "1", [_attr("SYNTHETIC_ANote", "2")], parents=("SYNTHETIC_B",)),
                           _ke("SYNTHETIC_B", "3", []),
                           _ke("FK_synthetic_a_synthetic_b", "4", [_attr("FK_synthetic_a_synthetic_b_Note", "5")]))
        assert value_table_creators(model, _MSSQL, False) == []
        with pytest.raises(ValueError) as err:
            _ddl(model, _MSSQL, tmp_path)
        message = str(err.value)
        assert "foreign key 'fk_SYNTHETIC_A_SYNTHETIC_B' on table 'SYNTHETIC_A'" in message
        assert "table 'FK_synthetic_a_synthetic_b'" in message

    def test_mssql_two_tables_differing_only_in_case_are_refused(self, tmp_path):
        model = _from_dict(_ke("SYNTHETIC_Plan", "1", [_attr("SYNTHETIC_PlanNote", "2")]),
                           _ke("synthetic_plan", "3", [_attr("synthetic_planNote", "4")]))
        with pytest.raises(ValueError) as err:
            _ddl(model, _MSSQL, tmp_path)
        assert "table 'SYNTHETIC_Plan'" in str(err.value) and "table 'synthetic_plan'" in str(err.value)

    def test_psql_a_table_named_like_another_tables_history_is_refused(self, tmp_path):
        model = _from_dict(_ke("SYNTHETIC_Plan", "1", [_attr("SYNTHETIC_PlanNote", "2")]),
                           _ke("SYNTHETIC_PlanHistory", "3", [_attr("SYNTHETIC_PlanHistoryNote", "4")]))
        assert value_table_creators(model, _PSQL, False) == []
        with pytest.raises(ValueError):  # the build fails (an earlier PostgreSQL backstop may speak first)
            _ddl(model, _PSQL, tmp_path)
        # the widened check itself, run alone on a build with no value table
        with pytest.raises(ValueError) as err:
            workflow._check_value_table_names(model, _PSQL, False, [], include_patient_hash=False)
        message = str(err.value)
        assert "the history table of table 'SYNTHETIC_Plan'" in message
        assert "table 'SYNTHETIC_PlanHistory'" in message

    def test_mssql_the_same_collision_is_refused_too(self, tmp_path):
        model = _from_dict(_ke("SYNTHETIC_Plan", "1", [_attr("SYNTHETIC_PlanNote", "2")]),
                           _ke("SYNTHETIC_PlanHistory", "3", [_attr("SYNTHETIC_PlanHistoryNote", "4")]))
        with pytest.raises(ValueError, match="SYNTHETIC_PlanHistory"):
            _ddl(model, _MSSQL, tmp_path)

    @pytest.mark.parametrize("server", _SERVERS)
    def test_a_schema_without_collisions_builds(self, server, tmp_path):
        model = _from_dict(_ke("SYNTHETIC_Plan", "1", [_attr("SYNTHETIC_PlanNote", "2")]),
                           _ke("SYNTHETIC_Other", "3", [_attr("SYNTHETIC_OtherNote", "4")]))
        assert "SYNTHETIC_Plan" in _ddl(model, server, tmp_path)

    def test_the_registry_names_both_objects_and_needs_no_value_table_flag(self):
        registry = workflow._NameRegistry("object", "SQL Server compares names ignoring case")
        registry.add("table 'SYNTHETIC_A'", "SYNTHETIC_A")
        with pytest.raises(ValueError) as err:
            registry.add("table 'synthetic_a'", "synthetic_a")
        assert "table 'SYNTHETIC_A' and table 'synthetic_a'" in str(err.value)
        with pytest.raises(TypeError):
            registry.add("table 'x'", "x", value_table=True)  # the keyword is gone


@pytest.fixture(scope="module")
def _models() -> dict[tuple[str, bool], O3DataModel]:
    """One model per schema and clean pair; the models are only read."""
    return {(schema, clean): _packaged(schema, clean) for schema in _PACKAGED for clean in (False, True)}


def _history_reservations(monkeypatch) -> list[str]:
    """Wrap ``_NameRegistry.add`` and collect the names it reserves for history tables, as it is asked."""
    reserved: list[str] = []
    original = workflow._NameRegistry.add

    def recording(self, description, name, **kwargs):
        if description.startswith(_HISTORY_PREFIX) and self._namespace in ("object", "relation"):
            reserved.append(name)
        return original(self, description, name, **kwargs)

    monkeypatch.setattr(workflow._NameRegistry, "add", recording)
    return reserved


def _created_history_tables(ddl: str, server: SupportedSQLServers) -> set[str]:
    if server is _MSSQL:
        found = re.findall(r"HISTORY_TABLE = dbo\.(\S+?)\)", ddl)
    else:
        found = re.findall(r"^CREATE TABLE (\S+History\S*) \(LIKE ", ddl, re.M)
    return {name.strip('"[]') for name in found}


class TestPackagedSchemas:
    @pytest.mark.parametrize("server", _SERVERS, ids=["mssql", "psql"])
    def test_every_packaged_schema_builds_with_every_flag_combination(self, _models, server, tmp_path):
        schema = tmp_path / "SYNTHETIC_O3.json"
        schema.write_text("[]")
        built = 0
        for (name, clean), model in _models.items():
            for phi_allowed in (False, True):
                for patient_hash in (False, True):
                    commands = ddl_commands(model, server, str(schema), clean=clean, phi_allowed=phi_allowed,
                                            include_patient_hash=patient_hash)
                    assert commands, (name, clean, phi_allowed, patient_hash)
                    built += 1
        assert built == len(_PACKAGED) * 2 * 2 * 2

    @pytest.mark.parametrize("server", _SERVERS, ids=["mssql", "psql"])
    def test_every_reserved_history_table_is_created(self, server, tmp_path, monkeypatch):
        reserved = _history_reservations(monkeypatch)
        model = _packaged("O3_20261106_Fixed", clean=True)
        ddl = _ddl(model, server, tmp_path, clean=True, phi_allowed=True, include_patient_hash=True)
        assert reserved, "the check reserved no history table names"
        created = _created_history_tables(ddl, server)
        assert {n.strip('"[]') for n in reserved} == created
        assert "PatientIdentifierHashHistory" in created and "DVHIngestSourceHistory" in created
        # the plain tables get no history table, so no name is reserved for them
        assert not {"O3SchemaVersionHistory", "AriaSourceKeyHistory"} & {n.strip('"[]') for n in reserved}
