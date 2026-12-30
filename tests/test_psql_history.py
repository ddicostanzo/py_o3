"""PostgreSQL trigger-based history (#44), checked with libpg_query, the real PostgreSQL parser (via pglast).

No PostgreSQL server runs here: the triggers' run-time behavior is checked by scripts/mssql_integration.sh on a Docker
host. These tests prove, for every buildable schema, that the emitted PostgreSQL DDL parses as PostgreSQL parses it
(plpgsql bodies and the dynamic INSERT included) and that the parse tree has the history objects on exactly the
tables that carry HistoryDateTime.
"""
import json
import re
import warnings
from pathlib import Path

import pglast
import pytest
from pglast import ast

from api.data_model import O3DataModel
from api.workflow import create_individual_standard_value_tables, create_model, create_tables, history_preamble
from cli import main
from helpers.enums import SupportedSQLServers
from helpers.string_helpers import leave_only_letters_numbers_or_underscore
from sql.dialects.psql_dialect import PSQLDialect

_RESOURCES = Path(__file__).resolve().parent.parent / "src" / "Resources"
# every schema the DDL CLI builds, raw and --clean (#35: O3_20220908, OORO_20220908, O3_20240221 and O3_20240918 do
# not; the last parses as a model but has a "Decimial" data type; O3_20261106 has foreign keys to missing tables)
_BUILDABLE = ["O3_20250119.json", "O3_20250128.json", "O3_20250128_Fixed.json",
              "O3_20250709.json", "O3_20261106_Fixed.json"]
_ALL_FLAGS = ["--include-patient-hash", "--phi-allowed"]
_PG_NAMEDATALEN = 63  # longest PostgreSQL identifier in bytes; the PSQL dialect shortens longer names (#80)
_PLAIN = {"o3schemaversion", "ariasourcekey"}  # owned tables without history
_FUNCTIONS = {"o3_history_stamp", "o3_history_capture", "o3_history_no_truncate", "o3_history_read_only"}
_BASE_TRIGGERS = {"o3_history_stamp", "o3_history_capture", "o3_history_no_truncate"}  # on each <T>
_HISTORY_TRIGGERS = {"o3_history_read_only", "o3_history_no_truncate"}  # on each <T>History (#92)


def _psql_ddl(tmp_path, schema: str, clean: bool, flags: list[str]) -> str:
    out = tmp_path / "o3.sql"
    with warnings.catch_warnings():  # --clean warns about data types in some schemas; expected
        warnings.simplefilter("ignore")
        assert main(["-i", str(_RESOURCES / schema), "-o", str(out), "-s", "psql",
                     *(["--clean"] if clean else []), *flags]) == 0
    return out.read_text(encoding="utf-8")


def _names(nodes) -> list[str]:
    return [n.sval for n in nodes]


class _Tree:
    """The history-relevant parts of a parsed PostgreSQL DDL file. Names are as PostgreSQL stores them: unquoted
    identifiers fold to lower case."""

    def __init__(self, ddl: str):
        # the tables as the DDL spells them (no table name of a buildable schema is long enough to be shortened)
        self.logical = {name.lower(): name for name in re.findall(r"^CREATE TABLE (\w+) \(", ddl, re.M)}
        self.stmts = [raw.stmt for raw in pglast.parse_sql(ddl)]  # raises pglast.parser.ParseError on bad SQL
        self.columns: dict[str, set[str]] = {}  # plain tables -> lower-case column names
        self.like: dict[str, str] = {}  # history table -> the table it copies
        self.added: dict[str, list[ast.ColumnDef]] = {}  # table -> columns added by ALTER TABLE
        self.triggers: dict[str, dict[str, ast.CreateTrigStmt]] = {}  # table -> trigger name -> statement
        self.functions: dict[str, ast.CreateFunctionStmt] = {}
        for stmt in self.stmts:
            if isinstance(stmt, ast.CreateStmt):
                elts = stmt.tableElts or ()
                likes = [e for e in elts if isinstance(e, ast.TableLikeClause)]
                if likes:
                    assert len(elts) == 1
                    self.like[stmt.relation.relname] = likes[0].relation.relname
                else:
                    self.columns[stmt.relation.relname] = {e.colname.lower() for e in elts
                                                           if isinstance(e, ast.ColumnDef)}
            elif isinstance(stmt, ast.AlterTableStmt):
                for cmd in stmt.cmds:
                    if isinstance(cmd.def_, ast.ColumnDef):
                        self.added.setdefault(stmt.relation.relname, []).append(cmd.def_)
            elif isinstance(stmt, ast.CreateTrigStmt):
                table = self.triggers.setdefault(stmt.relation.relname, {})
                assert stmt.trigname not in table
                table[stmt.trigname] = stmt
            elif isinstance(stmt, ast.CreateFunctionStmt):
                self.functions[_names(stmt.funcname)[-1]] = stmt

    def history_name(self, table: str) -> str:
        """The folded name of ``table``'s history table: ``<T>History``, shortened over 63 bytes (a value table of the
        2026 schema, #270: ``HCO_SiteImgTrtUnitQA_SiteImgTrtUnitQARegulatoryRequirement``)."""
        plain = f"{table}history"
        if len(plain.encode()) <= _PG_NAMEDATALEN:
            return plain  # the literal rule, for every table whose history name fits
        return PSQLDialect.history_table_name(self.logical[table]).lower()

    def history_bearing(self) -> set[str]:
        return {t for t, cols in self.columns.items() if "historydatetime" in cols}


@pytest.fixture(scope="module", params=[(s, c) for s in _BUILDABLE for c in (False, True)],
                ids=[f"{s.removesuffix('.json')}-{'clean' if c else 'raw'}" for s in _BUILDABLE for c in (False, True)])
def built(request, tmp_path_factory):
    schema, clean = request.param
    ddl = _psql_ddl(tmp_path_factory.mktemp("ddl"), schema, clean, _ALL_FLAGS)
    return ddl, _Tree(ddl)


class TestEveryBuildableSchema:
    def test_preamble_is_emitted_once_before_the_first_table(self, built):
        ddl, tree = built
        assert ddl.startswith(PSQLDialect().history_preamble())
        assert set(tree.functions) == _FUNCTIONS
        assert sum(isinstance(s, ast.CreateFunctionStmt) for s in tree.stmts) == 4
        first_table = next(i for i, s in enumerate(tree.stmts) if isinstance(s, ast.CreateStmt))
        # the session settings the UTF-8 file relies on (#19), then only the trigger functions
        assert [(s.name, s.args[0].val.sval) for s in tree.stmts[:2]] == [
            ("client_encoding", "UTF8"), ("standard_conforming_strings", "on")]
        assert all(isinstance(s, ast.CreateFunctionStmt) for s in tree.stmts[2:first_table])

    def test_history_objects_on_exactly_the_tables_with_historydatetime(self, built):
        _, tree = built
        bearing = tree.history_bearing()
        assert set(tree.columns) >= _PLAIN and not _PLAIN & bearing
        assert {"patient", "patientidentifierhash", "standardvalueslookup", "dvhingestsource"} <= bearing
        assert bearing == set(tree.columns) - _PLAIN
        assert tree.like == {tree.history_name(t): t for t in bearing}
        assert set(tree.triggers) == bearing | set(tree.like)
        assert set(tree.added) == set(tree.like)

    def test_history_table_adds_a_not_null_validto(self, built):
        _, tree = built
        for history, cols in tree.added.items():
            assert len(cols) == 1, history
            col = cols[0]
            assert col.colname.lower() == "validto"
            assert _names(col.typeName.names)[-1] == "timestamptz"
            assert any(c.contype == pglast.enums.ConstrType.CONSTR_NOTNULL for c in col.constraints or ())

    def test_triggers_call_the_shared_functions_with_the_right_timing(self, built):
        _, tree = built
        before, after = pglast.enums.TRIGGER_TYPE_BEFORE, pglast.enums.TRIGGER_TYPE_AFTER
        ins, upd, dele, trunc = (pglast.enums.TRIGGER_TYPE_INSERT, pglast.enums.TRIGGER_TYPE_UPDATE,
                                 pglast.enums.TRIGGER_TYPE_DELETE, pglast.enums.TRIGGER_TYPE_TRUNCATE)
        for table in tree.history_bearing():
            triggers = tree.triggers[table]
            assert set(triggers) == _BASE_TRIGGERS, table
            for name, trig in triggers.items():
                assert _names(trig.funcname) == [name]
            stamp, capture, truncate = (triggers[n] for n in
                                        ("o3_history_stamp", "o3_history_capture", "o3_history_no_truncate"))
            assert (stamp.timing, stamp.events, stamp.row, stamp.args) == (before, ins | upd, True, None)
            assert (capture.timing, capture.events, capture.row) == (after, upd | dele, True)
            # the history table is passed as the argument, and it is the table created LIKE this one
            (argument,) = _names(capture.args)
            assert argument.lower() == tree.history_name(table)  # cast to regclass, it folds like an unquoted name
            assert tree.like[argument.lower()] == table
            assert (truncate.timing, truncate.events, truncate.row, truncate.args) == (before, trunc, False, None)

    def test_history_tables_refuse_dml_and_truncate(self, built):
        # #92: only o3_history_capture writes history rows, as SQL Server refuses DML on a history table (13559)
        _, tree = built
        e = pglast.enums
        assert tree.like
        for history in tree.like:
            triggers = tree.triggers.get(history, {})
            assert set(triggers) == _HISTORY_TRIGGERS, history
            for name, trig in triggers.items():
                assert _names(trig.funcname) == [name]
            guard, trunc = triggers["o3_history_read_only"], triggers["o3_history_no_truncate"]
            assert (guard.timing, guard.events, guard.row, guard.args) == (
                e.TRIGGER_TYPE_BEFORE, e.TRIGGER_TYPE_INSERT | e.TRIGGER_TYPE_UPDATE | e.TRIGGER_TYPE_DELETE, True, None)
            assert (trunc.timing, trunc.events, trunc.row, trunc.args) == (
                e.TRIGGER_TYPE_BEFORE, e.TRIGGER_TYPE_TRUNCATE, False, None)

    def test_history_names_fit_in_a_postgresql_identifier(self, built):
        # measured on the DDL text: the parser has already truncated names to 63 bytes in the tree
        ddl, tree = built
        names = re.findall(r'^CREATE TABLE "?(\w+)"? \(', ddl, re.M)
        assert {n.lower() for n in names} == set(tree.like) | set(tree.columns)  # every table, as written
        for name in names:
            assert len(name.encode()) <= _PG_NAMEDATALEN, name


class TestPreamblePlpgsql:
    """The plpgsql bodies parse, and so does every SQL expression inside them (parse_plpgsql alone does not
    check embedded expressions)."""

    @staticmethod
    def _function_sql() -> list[str]:
        statements = [s.strip() + ";" for s in pglast.split(PSQLDialect().history_preamble())]
        assert statements[:2] == ["SET client_encoding = 'UTF8';", "SET standard_conforming_strings = on;"]
        return statements[2:]

    @staticmethod
    def _exprs(node):
        if isinstance(node, dict):
            for key, value in node.items():
                if key == "PLpgSQL_expr":
                    yield value["query"]
                else:
                    yield from TestPreamblePlpgsql._exprs(value)
        elif isinstance(node, list):
            for value in node:
                yield from TestPreamblePlpgsql._exprs(value)

    def test_each_function_body_and_expression_parses(self):
        functions = self._function_sql()
        assert len(functions) == 4
        seen = []
        for sql in functions:
            parsed = pglast.parse_plpgsql(sql)
            assert json.dumps(parsed)  # a plain JSON tree came back
            for query in self._exprs(parsed):
                target, sep, rhs = query.partition(":=")
                if sep:  # an assignment: PostgreSQL parses the right-hand side as an expression
                    assert target.strip() == "NEW.HistoryDateTime"
                    query = rhs
                pglast.parse_sql(f"SELECT {query}")
                seen.append(query.strip())
        assert "now()" in seen
        assert any(q.startswith("format(") for q in seen)  # the EXECUTE string
        assert any(q.startswith("to_jsonb(OLD)") for q in seen)  # the USING value
        assert "TG_TABLE_NAME" in seen  # the RAISE parameter
        assert "TG_OP = 'INSERT' AND pg_trigger_depth() > 1" in seen  # the read-only guard's capture exception

    def test_the_dynamic_insert_parses_for_a_history_table(self):
        # format('...%1$s...', regclass) substitutes the history table name, schema-qualified when it is not the
        # first match on search_path; $1 is the USING value (one jsonb_populate_record call in FROM; "(f(...)).*"
        # would evaluate it once per column)
        template = "INSERT INTO %1$s SELECT * FROM jsonb_populate_record(NULL::%1$s, $1)"
        # resolved in the triggering table's schema, never through search_path (pg_temp is searched first)
        target = "(quote_ident(TG_TABLE_SCHEMA) || '.' || TG_ARGV[0])::regclass"
        assert f"format('{template}',\n                   {target})" in PSQLDialect().history_preamble()
        (raw,) = pglast.parse_sql(template.replace("%1$s", 'public."patienthistory"'))
        assert isinstance(raw.stmt, ast.InsertStmt)
        assert (raw.stmt.relation.schemaname, raw.stmt.relation.relname) == ("public", "patienthistory")

    def test_capture_refuses_a_period_that_would_end_before_it_starts(self):
        # SQL Server refuses this too (error 13535); serialization_failure tells the client to retry
        preamble = PSQLDialect().history_preamble()
        capture = preamble[preamble.index("o3_history_capture()"):preamble.index("o3_history_no_truncate()")]
        assert "o3_history_read_only" not in capture
        assert "IF now() < OLD.HistoryDateTime THEN" in capture
        assert "USING ERRCODE = 'serialization_failure'" in capture
        assert capture.index("RAISE EXCEPTION") < capture.index("EXECUTE format(")


class TestOtherHistoryTables:
    def test_individual_standard_value_tables_parse_with_history(self):
        # API only (the CLI never emits these). Their names are attribute string codes of up to 69 characters, so 8
        # plain <T>History names would pass 63 bytes, and 3 would truncate to their own base table's name. The
        # shortened history names keep every history table distinct, and base names over 63 bytes are shortened the
        # same way (#80), so the tree holds the shortened name, never a truncated one.
        dialect = PSQLDialect()
        model = O3DataModel(str(_RESOURCES / "O3_20261106_Fixed.json"), clean=False)
        sql = create_individual_standard_value_tables(model, SupportedSQLServers.PSQL)
        tables = [leave_only_letters_numbers_or_underscore(t) for t in sql]  # the names CustomTable writes
        shortened = {t for t in tables if dialect.history_table_name(t) != f"{t}History"}
        assert len(shortened) == 8
        tree = _Tree(dialect.history_preamble() + "".join(sql.values()))
        assert len(tree.columns) == len(tree.like) == len(tables)
        assert tree.history_bearing() == set(tree.columns)
        assert set(tree.triggers) == set(tree.columns) | set(tree.like)
        assert tree.like == {dialect.history_table_name(t).lower(): dialect.identifier(t).lower() for t in tables}
        assert any(dialect.identifier(t) != t for t in tables)  # the API path has base names over 63 bytes
        for table in tree.columns:
            (argument,) = _names(tree.triggers[table]["o3_history_capture"].args)
            assert tree.like[argument.lower()] == table
        for t in tables:
            assert len(dialect.history_table_name(t).encode()) <= _PG_NAMEDATALEN, t

    def test_the_api_preamble_defines_every_function_the_api_tables_call(self):
        # the README's Python API path: history_preamble(sql_type) + create_tables(...), as write_sql_to_text gets it
        model = create_model(str(_RESOURCES / "O3_20261106_Fixed.json"), clean=False)
        assert history_preamble(SupportedSQLServers.MSSQL) == []
        tree = _Tree("".join(history_preamble(SupportedSQLServers.PSQL)
                             + list(create_tables(model, SupportedSQLServers.PSQL, phi_allowed=True).values())))
        called = {_names(t.funcname)[-1] for triggers in tree.triggers.values() for t in triggers.values()}
        assert called == _FUNCTIONS == set(tree.functions)
        assert set(tree.triggers) == tree.history_bearing() | set(tree.like)
        assert tree.history_bearing() == set(tree.columns)

    def test_without_optional_tables_the_ddl_still_has_history(self, tmp_path):
        tree = _Tree(_psql_ddl(tmp_path, "O3_20261106_Fixed.json", False, []))
        assert tree.history_bearing() == set(tree.columns) - _PLAIN
        assert set(tree.triggers) == tree.history_bearing() | set(tree.like)

    def test_mssql_ddl_has_no_psql_history_objects(self, tmp_path):
        out = tmp_path / "o3.sql"
        assert main(["-i", str(_RESOURCES / "O3_20261106_Fixed.json"), "-o", str(out), "-s", "mssql"]) == 0
        assert "o3_history" not in out.read_text(encoding="utf-8")
