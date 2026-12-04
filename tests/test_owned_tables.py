"""Tests for the py_o3-owned tables (not part of O3): DVHIngestSource and O3SchemaVersion (#49)."""
import pytest

from api.workflow import dvh_ingest_source_table, o3_schema_version_table
from helpers.enums import SupportedSQLServers
from sql.dialects import get_dialect
from sql.owned_tables import DVHIngestSource, schema_version_create, schema_version_insert


@pytest.mark.parametrize("server", list(SupportedSQLServers))
def test_dvh_ingest_source_is_an_owned_table(server):
    table = DVHIngestSource(server)
    assert dvh_ingest_source_table(server) == [table.sql_table(), table.foreign_key]
    assert table.sql_table().startswith("CREATE TABLE DVHIngestSource (\nDVHIngestSourceId ")


def test_table_generator_no_longer_defines_dvh_ingest_source():
    import sql.data_model_to_sql.table_generator as tg

    assert not hasattr(tg, "DVHIngestSource")


@pytest.mark.parametrize("server", list(SupportedSQLServers))
def test_schema_version_create_uses_dialect_primitives(server):
    d = get_dialect(server)
    create = schema_version_create(server)
    assert create.startswith(f"CREATE TABLE O3SchemaVersion ({d.identity_column('O3SchemaVersion')}, ")
    assert create.endswith(f"{d.utc_now_column('AppliedAt')});\n")
    assert "SYSTEM_VERSIONING" not in create and "REFERENCES" not in create and "History" not in create


@pytest.mark.parametrize("server", list(SupportedSQLServers))
def test_o3_schema_version_table_delegates_to_owned_tables(tmp_path, server):
    schema = tmp_path / "FAKE_o3.json"
    schema.write_bytes(b"{}")
    assert o3_schema_version_table(str(schema), server, "clean") == [
        schema_version_create(server), schema_version_insert(str(schema), server, "clean")]


def test_workflow_no_longer_holds_hand_written_create():
    import api.workflow as wf

    assert not hasattr(wf, "_SCHEMA_VERSION_CREATE")
