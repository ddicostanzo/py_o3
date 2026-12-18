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
from migrations.mssql_script import MigrationScriptError, _lookup_merge_lines, lookup_refresh_script
from sql.data_model_to_sql.table_generator import LookupTableCreator, StandardListTableCreator
from sql.dialects import get_dialect

_RESOURCES = Path(__file__).resolve().parent.parent / "src" / "Resources"
_SCHEMA = _RESOURCES / "O3_20261106_Fixed.json"
_SERVERS = [SupportedSQLServers.MSSQL, SupportedSQLServers.PSQL]
_EQUALS_CODE = "O3_0430040_00011"  # DVHMetric_ComparisonType '='
_ROW = re.compile(r"^\('([^']*)', '([^']*)', (.*), '([^']*)', 'db_creation'\)[,;]$", re.M)


@pytest.fixture(scope="module")
def model() -> O3DataModel:
    return O3DataModel(str(_SCHEMA))


def _make_value(name: str, code: str = "FAKE_O3_0000000_00001", attribute: str = "FAKE_Attribute") -> MagicMock:
    """A synthetic O3StandardValue; the element and attribute codes are FAKE_ values."""
    value = MagicMock()
    value.key_element.string_code = "FAKE_KeyElement"
    value.attribute.string_code = attribute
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


_DUPLICATE_CODE = "O3_0030070_00015"  # 2025 _Fixed DiagStaging_Histology "Adenosquamous carcinoma", listed twice (#20)
_SCHEMA_2025 = _RESOURCES / "O3_20250128_Fixed.json"
_SYNTHETIC_CODE = "O3_9999999_00001"


def _fake_model(*values: MagicMock) -> MagicMock:
    model = MagicMock()
    model.standard_value_lists = {("FAKE_KeyElement", "FAKE_List"): list(values)}
    return model


@pytest.mark.parametrize("server", _SERVERS, ids=lambda s: s.name)
class TestOneRowPerNumericCode:
    """#20: rows identical in (attribute string code, value name, numeric code) are written once; a code reused for
    anything else fails the build."""

    @pytest.mark.parametrize("clean, distinct", [(False, 1055), (True, 1053)], ids=["raw", "clean"])
    def test_2025_fixed_lookup_has_each_code_once(self, server, clean, distinct):
        lookup = create_standard_value_lookup_table(O3DataModel(str(_SCHEMA_2025), clean=clean), server)
        text = "".join(lookup.insert_commands())
        assert text.count(f"'{_DUPLICATE_CODE}'") == 1
        assert len(_ROW.findall(text)) == len(lookup.items) == distinct

    def test_identical_duplicate_is_kept_once_in_first_position(self, server):
        first = _make_value("FAKE one", "FAKE_1")
        other = _make_value("FAKE two", "FAKE_2")
        lookup = LookupTableCreator(server, [first, other, _make_value("FAKE one", "FAKE_1")])
        assert lookup.items == [first, other]
        assert list(_rows(server, lookup.items)) == ["FAKE_1", "FAKE_2"]

    def test_same_code_with_another_name_raises_naming_the_code(self, server):
        items = [_make_value("FAKE one", _SYNTHETIC_CODE), _make_value("FAKE other", _SYNTHETIC_CODE)]
        with pytest.raises(ValueError, match=_SYNTHETIC_CODE) as caught:
            LookupTableCreator(server, items)
        message = str(caught.value)
        assert "two value names under attribute FAKE_Attribute" in message
        assert "attributes FAKE_Attribute and FAKE_Attribute" not in message
        assert "FAKE one" not in message and "FAKE other" not in message  # never a value name

    def test_same_code_in_another_attribute_raises_naming_the_code(self, server):
        items = [_make_value("FAKE one", _SYNTHETIC_CODE, attribute="FAKE_A"),
                 _make_value("FAKE one", _SYNTHETIC_CODE, attribute="FAKE_B")]
        with pytest.raises(ValueError, match=_SYNTHETIC_CODE) as caught:
            LookupTableCreator(server, items)
        assert "attributes FAKE_A and FAKE_B" in str(caught.value)
        assert "FAKE one" not in str(caught.value)

    def test_equal_but_distinct_tuples_are_one_row(self, server):
        # the rule compares values, not object identity: equal (attribute, value name) built separately collapse
        first = _make_value("FAKE " + "one", "FAKE_1")
        again = _make_value("".join(["FAKE", " one"]), "FAKE_1")
        assert LookupTableCreator(server, [first, again]).items == [first]

    def test_per_list_tables_follow_the_same_rule(self, server):
        twice = [_make_value("FAKE one", "FAKE_1"), _make_value("FAKE one", "FAKE_1")]
        text = "".join(StandardListTableCreator(server, "FAKE_List", twice).insert_commands())
        assert text.count("'FAKE_1'") == 1
        clash = [_make_value("FAKE one", "FAKE_1"), _make_value("FAKE two", "FAKE_1")]
        with pytest.raises(ValueError, match="FAKE_1"):
            StandardListTableCreator(server, "FAKE_List", clash)


class TestRefreshOneRowPerNumericCode:
    def test_identical_duplicate_collapses(self):
        model = _fake_model(_make_value("FAKE one", _SYNTHETIC_CODE), _make_value("FAKE one", _SYNTHETIC_CODE))
        text = "\n".join(_lookup_merge_lines(model))
        assert text.count(f"'{_SYNTHETIC_CODE}'") == 1

    def test_conflicting_duplicate_raises_naming_the_code(self):
        model = _fake_model(_make_value("FAKE one", _SYNTHETIC_CODE), _make_value("FAKE two", _SYNTHETIC_CODE))
        with pytest.raises(MigrationScriptError, match=_SYNTHETIC_CODE):
            _lookup_merge_lines(model)

    @pytest.mark.parametrize("clean, distinct", [(False, 1055), (True, 1053)], ids=["raw", "clean"])
    def test_2025_fixed_refresh_carries_each_code_once(self, clean, distinct):
        flags = canonical_build_flags(include_lookup=True, clean=clean, phi_allowed=True)
        script = lookup_refresh_script(_SCHEMA_2025, flags)
        labels = _ROW_MERGE.findall(script)
        assert len(labels) == distinct
        assert script.count(f"'{_DUPLICATE_CODE}'") == 1


_ROW_MERGE = re.compile(r"^\('([^']*)', '([^']*)', (.*), '([^']*)'\)[,;]$", re.M)


_SQLCMD_VARIABLE = "Cost $(USD) and $(FAKE_VAR)"


class TestSqlcmdVariablesCannotFormInMssqlOutput:
    """sqlcmd substitutes $(name) anywhere in a script, even inside a string literal, and every MSSQL script py_o3
    writes is run with sqlcmd; raw labels (#19) must never put ``$(`` into the text."""

    def test_string_literal_splits_dollar_paren_and_keeps_the_value(self):
        literal = get_dialect(SupportedSQLServers.MSSQL).string_literal(_SQLCMD_VARIABLE)
        assert "$(" not in literal
        assert literal == "(N'Cost $' + N'(USD) and $' + N'(FAKE_VAR)')"

    def test_lookup_ddl_has_no_dollar_paren(self):
        commands = LookupTableCreator(SupportedSQLServers.MSSQL, [_make_value(_SQLCMD_VARIABLE)]).insert_commands()
        assert "$(" not in "".join(commands)

    def test_refresh_script_has_no_dollar_paren(self):
        lines = _lookup_merge_lines(_fake_model(_make_value(_SQLCMD_VARIABLE, code=_SYNTHETIC_CODE)))
        assert "$(" not in "\n".join(lines)

    @pytest.mark.parametrize("schema", ["O3_20250128_Fixed.json", "O3_20261106_Fixed.json"])
    def test_full_mssql_ddl_has_no_dollar_paren(self, schema):
        from api.workflow import create_model, ddl_commands
        path = str(_RESOURCES / schema)
        ddl = "".join(ddl_commands(create_model(path, True), SupportedSQLServers.MSSQL, path, clean=True,
                                   phi_allowed=True, include_lookup=True, include_patient_hash=True))
        assert "$(" not in ddl


class TestPostgresDdlDeclaresItsEncoding:
    """The PostgreSQL DDL is UTF-8 and may hold non-ASCII labels (#19); it must not depend on the client's settings."""

    def test_ddl_sets_client_encoding_and_standard_strings_first(self):
        from api.workflow import create_model, ddl_commands
        path = str(_RESOURCES / "O3_20250128_Fixed.json")
        ddl = "".join(ddl_commands(create_model(path, True), SupportedSQLServers.PSQL, path, clean=True,
                                   phi_allowed=True, include_lookup=True, include_patient_hash=True))
        first, second = (s.stmt for s in pglast.parse_sql(ddl)[:2])
        assert (first.name, first.args[0].val.sval) == ("client_encoding", "UTF8")
        assert (second.name, second.args[0].val.sval) == ("standard_conforming_strings", "on")
        assert not ddl.isascii()  # the curly-quoted 2025 label is why the declaration matters
