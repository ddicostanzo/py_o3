"""PostgreSQL identifiers stay within 63 bytes and distinct after shortening (#80).

PostgreSQL silently truncates identifiers over 63 bytes (NAMEDATALEN - 1), so two long names that share a 63-byte
prefix collide. The PSQL dialect shortens such names to a deterministic hash-suffixed form, and the DDL builders
refuse any set of names PostgreSQL would still merge.
"""
from __future__ import annotations

import hashlib
import re
import warnings
from pathlib import Path
from unittest.mock import MagicMock

import pglast
import pytest
from pglast import ast, parser

from api.data_model import O3DataModel
from api.workflow import create_individual_standard_value_tables, ddl_commands
from helpers.enums import SupportedSQLServers
from sql.data_model_to_sql.table_generator import StandardListTableCreator
from sql.dialects.mssql_dialect import MSSQLDialect
from sql.dialects.psql_dialect import PSQLDialect
from tests.test_migration_diff import _attr, _ke

_RESOURCES = Path(__file__).resolve().parent.parent / "src" / "Resources"
_PG_NAMEDATALEN = 63
_CLI = ["O3_20250119", "O3_20250128", "O3_20250128_Fixed", "O3_20250709", "O3_20261106", "O3_20261106_Fixed"]
_API = ["O3_20240918", *_CLI]


def _model(schema: str, clean: bool) -> O3DataModel:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return O3DataModel(str(_RESOURCES / f"{schema}.json"), clean=clean)


def _from_dict(elements: list[dict]) -> O3DataModel:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return O3DataModel.from_dict(elements)


def _long_identifiers(ddl: str) -> list[str]:
    """Identifiers over 63 bytes as written; the parse tree already holds them truncated, so read the scanner."""
    raw = (ddl[t.start:t.end + 1].strip('"') for t in parser.scan(ddl) if t.name == "IDENT")
    return sorted({n for n in raw if len(n.encode()) > _PG_NAMEDATALEN})


def _relations(ddl: str) -> list[str]:
    """Tables and indexes as PostgreSQL stores them (one pg_class namespace per schema)."""
    out = []
    for raw in pglast.parse_sql(ddl):
        if isinstance(raw.stmt, ast.CreateStmt):
            out.append(raw.stmt.relation.relname)
        elif isinstance(raw.stmt, ast.IndexStmt):
            out.append(raw.stmt.idxname)
    return out


def _value() -> MagicMock:
    v = MagicMock(value_name="SYNTHETIC_Value", numeric_code="1")
    v.key_element.string_code = "SYNTHETIC_KE"
    v.attribute.string_code = "SYNTHETIC_Attr"
    return v


def _schema_file(tmp_path: Path) -> str:
    schema = tmp_path / "SYNTHETIC_O3.json"
    schema.write_text("[]")  # ddl_commands hashes the schema file
    return str(schema)


class TestShorten:
    def test_names_that_fit_are_unchanged(self):
        d = PSQLDialect()
        assert d.identifier("Patient") == "Patient"
        assert d.identifier("T" * 63) == "T" * 63
        assert d.identifier("Order") == '"Order"'  # still quotes reserved words

    def test_long_names_are_shortened_deterministically_and_stay_distinct(self):
        d = PSQLDialect()
        a = "SYNTHETIC_" + "x" * 54 + "Driving"
        b = "SYNTHETIC_" + "x" * 54 + "DrivingUnits"
        assert a[:63] == b[:63]  # PostgreSQL would fold these together
        sa, sb = d.identifier(a), d.identifier(b)
        assert len(sa.encode()) == len(sb.encode()) == 63 and sa.lower() != sb.lower()
        assert sa == d.identifier(a)
        assert sa[:54] == a[:54] and re.fullmatch(r"_[0-9a-f]{8}", sa[54:])
        assert sa[55:] == hashlib.sha256(a.encode()).hexdigest()[:8]

    def test_history_names_are_unchanged(self):
        t = "A" * 70
        expected = "A" * 47 + "_" + hashlib.sha256(t.encode()).hexdigest()[:8] + "History"
        assert PSQLDialect.history_table_name(t) == expected
        assert PSQLDialect.history_table_name("A" * 56) == "A" * 56 + "History"  # 63 bytes: fits

    def test_mssql_is_untouched(self):
        d = MSSQLDialect()
        assert d.identifier("x" * 84) == "x" * 84
        assert d.identifier("Order") == "[Order]"


def test_a_long_standard_value_table_is_named_consistently():
    title = "SYNTHETIC_" + "DistanceToPatientPrimaryResidence" * 2  # 76 characters
    creator = StandardListTableCreator(SupportedSQLServers.PSQL, title, [_value()])
    ddl = PSQLDialect().history_preamble() + creator.sql_table() + "".join(creator.insert_commands())
    assert _long_identifiers(ddl) == []
    stmts = [r.stmt for r in pglast.parse_sql(ddl)]
    creates = [s for s in stmts if isinstance(s, ast.CreateStmt)]
    (table,) = [s.relation.relname for s in creates if any(isinstance(e, ast.ColumnDef) for e in s.tableElts)]
    likes = {e.relation.relname for s in creates for e in s.tableElts if isinstance(e, ast.TableLikeClause)}
    (history,) = [s.relation.relname for s in creates if any(isinstance(e, ast.TableLikeClause) for e in s.tableElts)]
    targets = {s.relation.relname for s in stmts if isinstance(s, (ast.IndexStmt, ast.InsertStmt, ast.CreateTrigStmt))}
    assert likes == targets - {history} == {table}  # the history table carries only its own guard triggers (#92)
    assert {s.relation.relname for s in stmts if isinstance(s, ast.CreateTrigStmt)} == {table, history}
    assert table != title[:63].lower()  # shortened, not truncated


@pytest.mark.parametrize("clean", [False, True], ids=["raw", "clean"])
@pytest.mark.parametrize("schema", _API)
def test_individual_standard_value_tables_fit_and_are_distinct(schema, clean):
    model = _model(schema, clean)
    parts = [PSQLDialect().history_preamble()]
    for (_, attr), items in model.standard_value_lists.items():
        creator = StandardListTableCreator(SupportedSQLServers.PSQL, attr, items)
        parts += [creator.sql_table(), *creator.insert_commands()]
    ddl = "".join(parts)
    assert _long_identifiers(ddl) == []
    relations = _relations(ddl)
    assert len(relations) == len(set(relations))
    create_individual_standard_value_tables(model, SupportedSQLServers.PSQL)  # the build-time check passes


def test_foreign_keys_to_a_long_key_element_stay_consistent(tmp_path):
    parent = "SYNTHETIC_" + "VeryLongParentKeyElementName" * 2 + "X"  # 67 characters
    child = "SYNTHETIC_Child"
    model = _from_dict([_ke(parent, "1", [_attr("SYNTHETIC_ParentNote", "2")]),
                        _ke(child, "3", [_attr("SYNTHETIC_ChildNote", "4")], parents=(parent,))])
    ddl = "".join(ddl_commands(model, SupportedSQLServers.PSQL, _schema_file(tmp_path)))
    assert _long_identifiers(ddl) == []
    stmts = [r.stmt for r in pglast.parse_sql(ddl)]
    tables = {s.relation.relname: {e.colname for e in s.tableElts if isinstance(e, ast.ColumnDef)}
              for s in stmts if isinstance(s, ast.CreateStmt)
              and any(isinstance(e, ast.ColumnDef) for e in s.tableElts)}
    (fk,) = [c.def_ for s in stmts if isinstance(s, ast.AlterTableStmt) and s.relation.relname == child.lower()
             for c in s.cmds if isinstance(c.def_, ast.Constraint) and c.def_.pktable is not None]
    (pk_col,), (fk_col,) = [a.sval for a in fk.pk_attrs], [a.sval for a in fk.fk_attrs]
    assert fk.pktable.relname in tables and fk.pktable.relname != parent[:63].lower()
    assert pk_col in tables[fk.pktable.relname] and fk_col in tables[child.lower()]


class TestCheckUniqueIdentifiers:
    def test_distinct_names_that_fit_pass(self):
        PSQLDialect.check_unique_identifiers("relation", ["SYNTHETIC_Plan", "SYNTHETIC_PlanHistory", "x" * 63])

    def test_rejects_case_folded_duplicates(self):
        with pytest.raises(ValueError, match="SYNTHETIC_Plan"):
            PSQLDialect.check_unique_identifiers("relation", ["SYNTHETIC_Plan", "synthetic_plan"])

    def test_rejects_overlong_names(self):
        with pytest.raises(ValueError, match="63"):
            PSQLDialect.check_unique_identifiers("relation", ["x" * 64])

    def test_ddl_commands_fails_on_a_relation_postgresql_would_merge(self, tmp_path):
        model = _from_dict([_ke("SYNTHETIC_Plan", "1", [_attr("SYNTHETIC_PlanNote", "2")]),
                            _ke("synthetic_plan", "3", [_attr("synthetic_planNote", "4")])])
        with pytest.raises(ValueError, match="(?i)synthetic_plan"):
            ddl_commands(model, SupportedSQLServers.PSQL, _schema_file(tmp_path))

    @pytest.mark.parametrize("name", ["AriaSourceKey", "UQ_AriaSourceKey_Source", "uq_ariasourcekey_o3row"])
    def test_ddl_commands_fails_on_a_relation_that_collides_with_aria_source_key(self, tmp_path, name):
        model = _from_dict([_ke(name, "1", [_attr(f"{name}_Note", "2")])])
        with pytest.raises(ValueError, match="(?i)" + name):
            ddl_commands(model, SupportedSQLServers.PSQL, _schema_file(tmp_path))

    def test_ddl_commands_on_mssql_refuses_tables_differing_only_in_case(self, tmp_path):
        # SQL Server compares names ignoring case, so the build refuses what a default collation would refuse at
        # load (#272 SP-3: any collision fails the build); before #272 only a value-table collision did
        model = _from_dict([_ke("SYNTHETIC_Plan", "1", [_attr("SYNTHETIC_PlanNote", "2")]),
                            _ke("synthetic_plan", "3", [_attr("synthetic_planNote", "4")])])
        with pytest.raises(ValueError) as err:
            ddl_commands(model, SupportedSQLServers.MSSQL, _schema_file(tmp_path))
        assert "table 'SYNTHETIC_Plan'" in str(err.value) and "table 'synthetic_plan'" in str(err.value)

    def test_individual_tables_fail_on_a_relation_postgresql_would_merge(self):
        model = _from_dict([_ke("SYNTHETIC_KE", "1", [_attr("SYNTHETIC_Color", "2", values=("Red",)),
                                                      _attr("synthetic_color", "3", values=("Blue",))])])
        with pytest.raises(ValueError, match="(?i)synthetic_color"):
            create_individual_standard_value_tables(model, SupportedSQLServers.PSQL)


@pytest.mark.parametrize("clean", [False, True], ids=["raw", "clean"])
@pytest.mark.parametrize("schema", _CLI)
def test_cli_ddl_fits_without_shortening(schema, clean):
    path = str(_RESOURCES / f"{schema}.json")
    ddl = "".join(ddl_commands(_model(schema, clean), SupportedSQLServers.PSQL, path, clean=clean,
                               include_patient_hash=True))
    assert _long_identifiers(ddl) == []
