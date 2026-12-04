"""Tests for the py_o3-owned tables (not part of O3): DVHIngestSource and O3SchemaVersion (#49)."""
import pytest

from api.workflow import dvh_ingest_source_table
from helpers.enums import SupportedSQLServers
from sql.owned_tables import DVHIngestSource


@pytest.mark.parametrize("server", list(SupportedSQLServers))
def test_dvh_ingest_source_is_an_owned_table(server):
    table = DVHIngestSource(server)
    assert dvh_ingest_source_table(server) == [table.sql_table(), table.foreign_key]
    assert table.sql_table().startswith("CREATE TABLE DVHIngestSource (\nDVHIngestSourceId ")


def test_table_generator_no_longer_defines_dvh_ingest_source():
    import sql.data_model_to_sql.table_generator as tg

    assert not hasattr(tg, "DVHIngestSource")
