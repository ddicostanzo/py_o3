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
_NAME = re.compile(r"\b(?:CONSTRAINT|INDEX)\s+\[?(\w+)", re.I)


def _names(ddl: str) -> Counter:
    """Constraint and index names, case-folded (unquoted identifiers are case-insensitive on both servers).

    PostgreSQL's 63-character identifier truncation is not modelled here; it is tracked in #80."""
    return Counter(n.lower() for n in _NAME.findall(ddl))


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


@pytest.mark.parametrize("server", _SERVERS, ids=lambda s: s.name)
def test_individual_tables_for_a_real_schema_have_unique_names(server):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        model = O3DataModel(str(_RESOURCES / "O3_20261106_Fixed.json"))
    ddl = "\n".join(create_individual_standard_value_tables(model, server).values())
    # the workflow emits sql_table() only; each table's index comes from insert_commands()[0]
    ddl += "".join(StandardListTableCreator(server, attr, items).insert_commands()[0]
                   for (_, attr), items in model.standard_value_lists.items())
    dupes = {n: c for n, c in _names(ddl).items() if c > 1}
    assert not dupes


@pytest.mark.parametrize("server", ["mssql", "psql"])
def test_full_cli_build_has_unique_constraint_and_index_names(server, tmp_path):
    out = tmp_path / f"o3_{server}.sql"
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        assert cli_main(["-i", str(_RESOURCES / "O3_20261106_Fixed.json"), "-o", str(out), "-s", server,
                         "--include-lookup", "--include-patient-hash"]) == 0
    names = _names(out.read_text(encoding="utf-8"))
    assert names and not {n: c for n, c in names.items() if c > 1}
