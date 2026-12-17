"""#19: StandardValuesLookup labels are the raw O3 value names, escaped per dialect (not sanitized).

The lookup used to strip every character outside letters, digits, space, underscore and dash, so ``=`` became an empty
label. A label is now the value name verbatim, rendered through ``SQLDialect.string_literal``.
"""
import re
from pathlib import Path
from unittest.mock import MagicMock

import pglast
import pytest

from api.data_model import O3DataModel
from api.workflow import canonical_build_flags, create_standard_value_lookup_table
from helpers.enums import SupportedSQLServers
from migrations.mssql_script import lookup_refresh_script
from sql.data_model_to_sql.table_generator import LookupTableCreator
from sql.dialects import get_dialect

_RESOURCES = Path(__file__).resolve().parent.parent / "src" / "Resources"
_SCHEMA = _RESOURCES / "O3_20261106_Fixed.json"
_SERVERS = [SupportedSQLServers.MSSQL, SupportedSQLServers.PSQL]
_EQUALS_CODE = "O3_0430040_00011"  # DVHMetric_ComparisonType '='
_ROW = re.compile(r"^\('([^']*)', '([^']*)', (.*), '([^']*)', 'db_creation'\)[,;]$", re.M)


@pytest.fixture(scope="module")
def model() -> O3DataModel:
    return O3DataModel(str(_SCHEMA))


def _make_value(name: str, code: str = "FAKE_O3_0000000_00001") -> MagicMock:
    """A synthetic O3StandardValue; the element and attribute codes are FAKE_ values."""
    value = MagicMock()
    value.key_element.string_code = "FAKE_KeyElement"
    value.attribute.string_code = "FAKE_Attribute"
    value.value_name = name
    value.numeric_code = code
    return value


def _rows(server: SupportedSQLServers, items: list) -> dict[str, str]:
    """NumericCode -> the label exactly as written in the INSERT (a literal or, on MSSQL, an expression)."""
    commands = LookupTableCreator(server, items).insert_commands()
    rows = {code: label for cmd in commands for _, _, label, code in _ROW.findall(cmd)}
    assert len(rows) == len(items)
    return rows


@pytest.mark.parametrize("server", _SERVERS, ids=lambda s: s.name)
class TestLookupLabels:
    def test_equals_label_sits_beside_its_code(self, server, model):
        lookup = create_standard_value_lookup_table(model, server)
        rows = _rows(server, lookup.items)
        assert rows[_EQUALS_CODE] == "'='"

    def test_no_row_has_an_empty_label(self, server, model):
        lookup = create_standard_value_lookup_table(model, server)
        rows = _rows(server, lookup.items)
        assert len(rows) == 1350
        assert [code for code, label in rows.items() if label in ("''", "N''")] == []

    def test_label_is_the_raw_value_name_through_string_literal(self, server, model):
        dialect = get_dialect(server)
        lookup = create_standard_value_lookup_table(model, server)
        rows = _rows(server, lookup.items)
        for item in lookup.items:
            assert rows[str(item.numeric_code)] == dialect.string_literal(item.value_name)

    def test_quote_is_doubled_and_punctuation_survives(self, server):
        name = "O'Neil (a/b), c."  # FAKE_ value
        rows = _rows(server, [_make_value(name)])
        assert rows["FAKE_O3_0000000_00001"] == "'O''Neil (a/b), c.'"


class TestStringLiteral:
    def test_mssql_doubles_quotes_and_stays_ascii(self):
        dialect = get_dialect(SupportedSQLServers.MSSQL)
        assert dialect.string_literal("a'b") == "'a''b'"
        literal = dialect.string_literal("FAKE \u201cquoted\u201d it's")
        assert literal.isascii()
        assert literal == "(N'FAKE ' + NCHAR(8220) + N'quoted' + NCHAR(8221) + N' it''s')"

    def test_psql_doubles_quotes_and_passes_non_ascii_through(self):
        dialect = get_dialect(SupportedSQLServers.PSQL)
        assert dialect.string_literal("a'b") == "'a''b'"
        assert dialect.string_literal("FAKE \u201cq\u201d \\") == "'FAKE \u201cq\u201d \\'"

    def test_psql_literals_parse_back_to_the_value(self):
        dialect = get_dialect(SupportedSQLServers.PSQL)
        for value in ("O'Neil (a/b), c.", "=", "\\", "FAKE \u201cq\u201d", "''"):
            stmt = pglast.parse_sql(f"SELECT {dialect.string_literal(value)}")[0].stmt
            assert stmt.targetList[0].val.val.sval == value


class TestPostgresDdlParses:
    def test_lookup_inserts_parse_and_keep_the_equals_label(self, model):
        lookup = create_standard_value_lookup_table(model, SupportedSQLServers.PSQL)
        found = {}
        for cmd in lookup.insert_commands():
            for raw in pglast.parse_sql(cmd):
                stmt = raw.stmt
                if type(stmt).__name__ != "InsertStmt":
                    continue
                for row in stmt.selectStmt.valuesLists:
                    found[row[3].val.sval] = row[2].val.sval
        assert len(found) == 1350
        assert found[_EQUALS_CODE] == "=" and "" not in found.values()


class TestRefreshScript:
    def test_refresh_carries_equals_beside_its_code(self):
        script = lookup_refresh_script(_SCHEMA, canonical_build_flags(include_lookup=True, phi_allowed=True))
        assert f", '=', '{_EQUALS_CODE}')" in script
        assert script.isascii()
        labels = [m[2] for m in _ROW_MERGE.findall(script)]
        assert len(labels) == 1350 and "''" not in labels


_ROW_MERGE = re.compile(r"^\('([^']*)', '([^']*)', (.*), '([^']*)'\)[,;]$", re.M)
