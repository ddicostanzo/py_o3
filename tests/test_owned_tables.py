"""Tests for the py_o3-owned tables (not part of O3): DVHIngestSource and O3SchemaVersion (#49)."""
import pathlib
import warnings

import pytest

from api.workflow import create_model, ddl_commands, dvh_ingest_source_table, o3_schema_version_table
from cli import main as cli_main
from helpers.enums import SupportedSQLServers
from sql.dialects import get_dialect
from sql.owned_tables import DVHIngestSource, schema_version_create, schema_version_insert

_SCHEMA = str(pathlib.Path(__file__).parent.parent / "src" / "Resources" / "O3_20261106_Fixed.json")
_ALL_FLAGS = {"clean": True, "phi_allowed": True, "include_lookup": True, "include_patient_hash": True}


class TestDVHIngestSource:
    @pytest.mark.parametrize("server", list(SupportedSQLServers))
    def test_dvh_ingest_source_is_an_owned_table(self, server):
        table = DVHIngestSource(server)
        assert dvh_ingest_source_table(server) == [table.sql_table(), table.foreign_key]
        assert table.sql_table().startswith("CREATE TABLE DVHIngestSource (\nDVHIngestSourceId ")

    def test_table_generator_no_longer_defines_dvh_ingest_source(self):
        import sql.data_model_to_sql.table_generator as tg

        assert not hasattr(tg, "DVHIngestSource")


class TestSchemaVersion:
    @pytest.mark.parametrize("server", list(SupportedSQLServers))
    def test_schema_version_create_uses_dialect_primitives(self, server):
        d = get_dialect(server)
        create = schema_version_create(server)
        assert create.startswith(f"CREATE TABLE O3SchemaVersion ({d.identity_column('O3SchemaVersion')}, ")
        assert create.endswith(f"{d.utc_now_column('AppliedAt')});\n")
        assert "SYSTEM_VERSIONING" not in create and "REFERENCES" not in create and "History" not in create

    @pytest.mark.parametrize("server", list(SupportedSQLServers))
    def test_o3_schema_version_table_delegates_to_owned_tables(self, tmp_path, server):
        schema = tmp_path / "FAKE_o3.json"
        schema.write_bytes(b"{}")
        assert o3_schema_version_table(str(schema), server, "clean") == [
            schema_version_create(server), schema_version_insert(str(schema), server, "clean")]

    def test_workflow_no_longer_holds_hand_written_create(self):
        import api.workflow as wf

        assert not hasattr(wf, "_SCHEMA_VERSION_CREATE")


class TestDDLCommands:
    @pytest.mark.parametrize("server", list(SupportedSQLServers))
    @pytest.mark.parametrize("flags", [{}, _ALL_FLAGS], ids=["no-flags", "all-flags"])
    def test_ddl_commands_equals_cli_output(self, tmp_path, server, flags):
        out = tmp_path / "out.sql"
        argv = ["-i", _SCHEMA, "-o", str(out), "-s", server.name.lower()]
        argv += [f"--{k.replace('_', '-')}" for k in flags]
        with warnings.catch_warnings():  # --clean warns about an HPV status data type; expected
            warnings.simplefilter("ignore")
            assert cli_main(argv) == 0
            model = create_model(_SCHEMA, clean=flags.get("clean", False))
        commands = ddl_commands(model, server, _SCHEMA, **flags)
        assert "".join(commands) == out.read_text(encoding="utf-8")
