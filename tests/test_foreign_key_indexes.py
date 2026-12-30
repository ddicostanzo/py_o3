"""The index on every relationship foreign key column and on DVHIngestSource.DVHCurveId."""
import re
from pathlib import Path

import pytest

import api.workflow as workflow
from api.data_model import O3DataModel
from api.workflow import ddl_commands
from helpers.enums import SupportedSQLServers
from sql.data_model_to_sql.foreign_keys import foreign_key_columns, foreign_key_index_name, foreign_key_index_text

_SCHEMA = Path(__file__).resolve().parent.parent / "src" / "Resources" / "O3_20261106_Fixed.json"
_MSSQL, _PSQL = SupportedSQLServers.MSSQL, SupportedSQLServers.PSQL
_SERVERS = pytest.mark.parametrize("server", [_MSSQL, _PSQL], ids=["mssql", "psql"])
_INDEX = re.compile(r"^CREATE (?:NONCLUSTERED )?INDEX (\S+) ON (\S+) \((\S+)\);$", re.M)


@pytest.fixture(scope="module")
def model():
    return O3DataModel(str(_SCHEMA), clean=True)


@_SERVERS
def test_every_relationship_foreign_key_and_the_sidecars_has_one_index(model, server):
    ddl = "".join(ddl_commands(model, server, str(_SCHEMA), clean=True))
    fks = set(re.findall(r"^ALTER TABLE (\S+) ADD CONSTRAINT \S+ FOREIGN KEY \((\S+)\) REFERENCES (?!StandardValuesLookup )",
                         ddl, re.M))
    value_tables = {c.table_name for c in workflow.value_table_creators(model, server)}  # their primary key covers it
    indexes = _INDEX.findall(ddl)
    assert len(indexes) == 73  # 72 relationships and DVHIngestSource
    assert {(table, column) for _, table, column in indexes} == {fk for fk in fks if fk[0] not in value_tables}
    assert len({name.lower() for name, _, _ in indexes}) == 73
    assert max(len(name) for name, _, _ in indexes) <= (63 if server is _PSQL else 128)


@_SERVERS
def test_an_index_comes_after_its_table_and_foreign_key(model, server):
    ddl = "".join(ddl_commands(model, server, str(_SCHEMA), clean=True))
    for table, column in foreign_key_columns(model):
        index = ddl.index(foreign_key_index_text(table, column, server))
        assert ddl.index(f"CREATE TABLE {table} (") < ddl.index(f"FOREIGN KEY ({column})") < index


def test_a_long_postgresql_index_name_is_shortened_and_stays_distinct():
    first, second = (foreign_key_index_name("SYNTHETIC_" + "x" * 60, f"{p}Id", _PSQL) for p in ("ParentA", "ParentB"))
    assert len(first) <= 63 and len(second) <= 63 and first != second
    assert f"INDEX {first} ON " in foreign_key_index_text("SYNTHETIC_" + "x" * 60, "ParentAId", _PSQL)


def test_postgresql_refuses_an_index_named_like_a_table_and_sql_server_does_not(model, monkeypatch):
    """PostgreSQL keeps tables and indexes in one namespace; a SQL Server index name is scoped to its table."""
    monkeypatch.setattr(workflow, "foreign_key_index_name", lambda table, column, server: f"{table}_{column}"
                        if (table, column) != ("DiagStaging", "PatientId") else "Patient")
    with pytest.raises(ValueError, match="table 'Patient' and the index on foreign key column PatientId of table "
                                         "'DiagStaging'"):
        ddl_commands(model, _PSQL, str(_SCHEMA))
    assert ddl_commands(model, _MSSQL, str(_SCHEMA))
