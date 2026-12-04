"""#45: standard value list tables get constraint and index names unique to the table."""
import re
import warnings
from collections import Counter
from pathlib import Path

import pytest

from api.data_model import O3DataModel
from api.workflow import create_individual_standard_value_tables
from cli import main as cli_main
from helpers.enums import SupportedSQLServers
from sql.data_model_to_sql.table_generator import LookupTableCreator, StandardListTableCreator

_RESOURCES = Path(__file__).resolve().parent.parent / "src" / "Resources"
_SERVERS = [SupportedSQLServers.MSSQL, SupportedSQLServers.PSQL]
_PG_NAMEDATALEN = 63
_NAME = re.compile(r"\b(?:CONSTRAINT|INDEX)\s+\[?(\w+)", re.I)


def _names(ddl: str, server: SupportedSQLServers = SupportedSQLServers.MSSQL) -> Counter:
    """Constraint and index names, case-folded (unquoted identifiers are case-insensitive on both servers) and, for
    PostgreSQL, cut to the 63 bytes it keeps, so a name it would silently truncate into another counts as a
    duplicate (#80)."""
    names = (n.lower() for n in _NAME.findall(ddl))
    if server is SupportedSQLServers.PSQL:
        names = (n.encode()[:_PG_NAMEDATALEN].decode(errors="ignore") for n in names)
    return Counter(names)


def _ddl(creator: StandardListTableCreator) -> str:
    return creator.sql_table() + "".join(creator.insert_commands())


@pytest.mark.parametrize("server", _SERVERS, ids=lambda s: s.name)
class TestStandardListNames:
    def test_two_lists_get_disjoint_constraint_and_index_names(self, server):
        kind = StandardListTableCreator(server, "SYNTHETIC_Plan_Kind", [])
        status = StandardListTableCreator(server, "SYNTHETIC_Plan_Status", [])
        assert _names(_ddl(kind)) and _names(_ddl(status))
        assert not set(_names(_ddl(kind))) & set(_names(_ddl(status)))

    def test_names_derive_from_the_table_name(self, server):
        kind = StandardListTableCreator(server, "SYNTHETIC_Plan_Kind", [])
        ddl = _ddl(kind)
        assert f"INDEX IX_{kind.table_name}_NumericCode ON {kind.table_name} " in ddl
        if server is SupportedSQLServers.MSSQL:
            assert f"CONSTRAINT AK_{kind.table_name}_NumericCode Unique(NumericCode)" in ddl

    def test_lookup_keeps_its_deployed_names(self, server):
        ddl = _ddl(LookupTableCreator(server, []))
        assert "IX_StandardValueLookup_NumericCode ON StandardValuesLookup" in ddl
        if server is SupportedSQLServers.MSSQL:
            assert "CONSTRAINT AK_NumericCode Unique(NumericCode)" in ddl


# O3_20261106 (raw) has two attribute codes that share a 63-byte prefix, so it collided on PSQL before #80
@pytest.mark.parametrize("schema", ["O3_20261106_Fixed", "O3_20261106"])
@pytest.mark.parametrize("server", _SERVERS, ids=lambda s: s.name)
def test_individual_tables_for_a_real_schema_have_unique_names(server, schema):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        model = O3DataModel(str(_RESOURCES / f"{schema}.json"))
    ddl = "\n".join(create_individual_standard_value_tables(model, server).values())
    # the workflow emits sql_table() only; each table's index comes from insert_commands()[0]
    ddl += "".join(StandardListTableCreator(server, attr, items).insert_commands()[0]
                   for (_, attr), items in model.standard_value_lists.items())
    dupes = {n: c for n, c in _names(ddl, server).items() if c > 1}
    assert not dupes


@pytest.mark.parametrize("server", ["mssql", "psql"])
def test_full_cli_build_has_unique_constraint_and_index_names(server, tmp_path):
    out = tmp_path / f"o3_{server}.sql"
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        assert cli_main(["-i", str(_RESOURCES / "O3_20261106_Fixed.json"), "-o", str(out), "-s", server,
                         "--include-lookup", "--include-patient-hash"]) == 0
    names = _names(out.read_text(encoding="utf-8"), SupportedSQLServers[server.upper()])
    assert names and not {n: c for n, c in names.items() if c > 1}
