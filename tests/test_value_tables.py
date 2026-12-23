"""Value-table DDL for coded attributes that allow several values (#270, task-02, AC2-AC6).

Every test that needs the new storage turns the temporary switch on with the ``multi_value_storage`` fixture and
builds its model inside the test, never from a module-scoped fixture. Synthetic data uses SYNTHETIC_ names.
"""
from __future__ import annotations

import hashlib
import re
import warnings
from pathlib import Path

import pglast
import pytest
from pglast import ast
from pglast.enums import ConstrType

from api.data_model import O3DataModel
from api.workflow import (
    _check_psql_ddl_names,
    coded_foreign_key_constraints,
    create_value_tables,
    ddl_commands,
    value_table_creators,
    value_table_parent_foreign_keys,
)
from base.o3_standard_value import allows_multiple_values, is_coded
from helpers.enums import SupportedSQLServers
from helpers.string_helpers import leave_only_letters_numbers_or_underscore
from sql.data_model_to_sql.attribute_to_column import AttributeToSQLColumn, column_name_for
from sql.data_model_to_sql.foreign_keys import (
    CodedForeignKey,
    ForeignKeysConstraints,
    coded_columns,
    coded_foreign_key_name,
    parent_foreign_key_name,
    value_table_name,
)
from sql.data_model_to_sql.table_generator import KeyElementTableCreator, ValueTableCreator
from sql.dialects.psql_dialect import PSQLDialect
from tests.test_migration_diff import _attr, _ke

_RESOURCES = Path(__file__).resolve().parent.parent / "src" / "Resources"
_FIXED_2026 = _RESOURCES / "O3_20261106_Fixed.json"
_MSSQL, _PSQL = SupportedSQLServers.MSSQL, SupportedSQLServers.PSQL
_SERVERS = [_MSSQL, _PSQL]
_NO_ACTION = "ON DELETE NO ACTION ON UPDATE NO ACTION;\n"
_CREATE_TABLE = re.compile(r"^CREATE TABLE (\S+) \(\n(.*?)\n\)\n", re.S | re.M)


def _load(path: Path, clean: bool = True) -> O3DataModel:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return O3DataModel(str(path), clean=clean)


def _model(*elements: dict) -> O3DataModel:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return O3DataModel.from_dict(list(elements))


def _coded(code: str, numeric: str, *, multi: bool, allow: str = "Yes") -> dict:
    """A coded synthetic attribute; ``allow`` is its AllowNullValues wording ('No' makes the column NOT NULL)."""
    attr = _attr(code, numeric, values=("SYNTHETIC_one", "SYNTHETIC_two"), allow=allow)
    attr["MoreThanOneValueAllowed"] = "Yes" if multi else "No"
    return attr


def _ddl(model: O3DataModel, sql_type: SupportedSQLServers, *, phi_allowed: bool = False) -> list[str]:
    return ddl_commands(model, sql_type, str(_FIXED_2026), clean=True, phi_allowed=phi_allowed)


def _tables(ddl: str) -> dict[str, list[str]]:
    """Table name -> its column and constraint lines (trailing separators stripped), in file order."""
    return {m.group(1): [line.rstrip(", ") for line in m.group(2).split("\n")] for m in _CREATE_TABLE.finditer(ddl)}


def _expected_multi(model: O3DataModel) -> list[tuple[str, str, str]]:
    """(parent table, column, value table) of every coded multi attribute, from the predicates and the name rules."""
    found = []
    for key_element in model.key_elements.values():
        parent = leave_only_letters_numbers_or_underscore(key_element.string_code)
        for attribute in key_element.list_attributes:
            if is_coded(attribute) and allows_multiple_values(attribute):
                column = column_name_for(attribute.string_code, True)
                found.append((parent, column, f"{parent}_{column[:-2]}"))
    return found


def _count_lookup_fks(ddl: str) -> int:
    return len(re.findall(r"REFERENCES StandardValuesLookup \(NumericCode\)", ddl))


@pytest.fixture
def ddl_2026(multi_value_storage):
    """Both dialects' 2026 _Fixed DDL with the switch on, and the model that built it."""
    model = _load(_FIXED_2026)
    return model, {s: "".join(_ddl(model, s, phi_allowed=True)) for s in _SERVERS}


class TestValueTablesInTheDDL:
    @pytest.mark.parametrize("server", _SERVERS)
    def test_79_value_tables_with_exactly_the_documented_columns(self, ddl_2026, server):
        model, ddl = ddl_2026
        multi = _expected_multi(model)
        assert len(multi) == 79
        tables = _tables(ddl[server])
        dialect = PSQLDialect() if server is _PSQL else None
        ident = dialect.identifier if dialect else (lambda name: name)
        string = "text" if server is _PSQL else "varchar(32)"
        history_user = "HistoryUser text NOT NULL" if server is _PSQL else "HistoryUser varchar(max) NOT NULL"
        history = (["HistoryDateTime timestamptz DEFAULT CURRENT_TIMESTAMP"] if server is _PSQL else
                   ["ValidFrom datetime2 GENERATED ALWAYS AS ROW Start",
                    "ValidTo datetime2 GENERATED ALWAYS AS ROW End",
                    "PERIOD FOR SYSTEM_TIME(ValidFrom, ValidTo)"])
        for parent, column, value_table in multi:
            expected = [f"{ident(parent + 'Id')} INT NOT NULL", f"{ident(column)} {string} NOT NULL", history_user,
                        *history,
                        f"CONSTRAINT {ident('PK_' + value_table)} PRIMARY KEY ({ident(parent + 'Id')}, {ident(column)})"]
            assert tables[ident(value_table)] == expected, value_table

    @pytest.mark.parametrize("server", _SERVERS)
    def test_no_value_table_has_an_identity_column(self, ddl_2026, server):
        model, ddl = ddl_2026
        tables = _tables(ddl[server])
        for _, _, value_table in _expected_multi(model):
            text = "\n".join(tables[PSQLDialect().identifier(value_table) if server is _PSQL else value_table])
            assert "IDENTITY" not in text and "SERIAL" not in text

    @pytest.mark.parametrize("server", _SERVERS)
    def test_the_attribute_column_is_gone_from_the_parent_table(self, ddl_2026, server):
        model, ddl = ddl_2026
        tables = _tables(ddl[server])
        ident = PSQLDialect().identifier if server is _PSQL else (lambda name: name)
        for parent, column, _ in _expected_multi(model):
            names = {line.split(" ")[0] for line in tables[ident(parent)]}
            assert ident(column) not in names, (parent, column)
        assert "RaceId" not in {line.split(" ")[0] for line in tables["Patient"]}

    def test_mssql_history_is_system_versioning_with_the_history_table_named_after_the_value_table(self, ddl_2026):
        model, ddl = ddl_2026
        for _, _, value_table in _expected_multi(model):
            block = ddl[_MSSQL].split(f"CREATE TABLE {value_table} (\n", 1)[1].split("\n\n", 1)[0]
            assert block.endswith(f")\nWITH (SYSTEM_VERSIONING = ON (HISTORY_TABLE = dbo.{value_table}History));")

    def test_psql_history_block_is_exactly_table_suffix(self, ddl_2026):
        model, ddl = ddl_2026
        dialect = PSQLDialect()
        for _, _, value_table in _expected_multi(model):
            marker = f"CREATE TABLE {dialect.identifier(value_table)} (\n"
            block = ddl[_PSQL].split(marker, 1)[1]
            body_end = block.index("\n)\n") + len("\n)\n")
            suffix = dialect.table_suffix(value_table)
            assert block[body_end:].startswith(suffix + "\n"), value_table

    def test_value_tables_come_after_the_key_element_tables_and_before_the_lookup(self, ddl_2026):
        model, ddl = ddl_2026
        for server in _SERVERS:
            order = list(_tables(ddl[server]))
            ident = PSQLDialect().identifier if server is _PSQL else (lambda name: name)
            positions = {name: order.index(ident(name)) for name in
                         [vt for _, _, vt in _expected_multi(model)]}
            key_tables = [leave_only_letters_numbers_or_underscore(ke.string_code) for ke in model.key_elements.values()]
            last_key = max(order.index(ident(t)) for t in key_tables)
            assert last_key < min(positions.values())
            assert max(positions.values()) < order.index("StandardValuesLookup")


class TestValueTableForeignKeys:
    @pytest.mark.parametrize("server", _SERVERS)
    def test_each_value_table_has_two_no_action_foreign_keys(self, ddl_2026, server):
        model, ddl = ddl_2026
        q = PSQLDialect().identifier if server is _PSQL else (lambda name: name)
        for parent, column, value_table in _expected_multi(model):
            statements = re.findall(rf"^ALTER TABLE {re.escape(q(value_table))} ADD CONSTRAINT .*$", ddl[server], re.M)
            parent_fk = q(parent_foreign_key_name(value_table, parent, server))
            lookup_fk = q(coded_foreign_key_name(value_table, column, server))
            assert statements == [
                f"ALTER TABLE {q(value_table)} ADD CONSTRAINT {parent_fk} FOREIGN KEY ({q(parent + 'Id')}) "
                f"REFERENCES {q(parent)} ({q(parent + 'Id')}) {_NO_ACTION.strip()}",
                f"ALTER TABLE {q(value_table)} ADD CONSTRAINT {lookup_fk} FOREIGN KEY ({q(column)}) "
                f"REFERENCES StandardValuesLookup (NumericCode) {_NO_ACTION.strip()}",
            ], value_table

    def test_psql_relationship_foreign_keys_keep_restrict_and_cascade(self, ddl_2026):
        model, ddl = ddl_2026
        relationships = [rel for ke in model.key_elements.values() for rel in ke.child_of_relationships]
        assert relationships
        for rel in relationships:
            statement = ForeignKeysConstraints(rel, _PSQL).column_creation_text
            assert statement.endswith("ON DELETE RESTRICT ON UPDATE CASCADE;\n")
            assert statement in ddl[_PSQL]

    @pytest.mark.parametrize("server", _SERVERS)
    def test_every_value_table_foreign_key_is_literally_no_action(self, ddl_2026, server):
        model, ddl = ddl_2026
        value_names = {vt for _, _, vt in _expected_multi(model)}
        statements = [line for line in ddl[server].split("\n")
                      if line.startswith("ALTER TABLE ") and line.split(" ")[2] in value_names]
        assert len(statements) == 2 * 79
        assert all(line.endswith(_NO_ACTION.strip()) for line in statements)

    @pytest.mark.parametrize("server", _SERVERS)
    def test_parent_foreign_keys_follow_the_relationship_keys_and_precede_the_coded_ones(self, ddl_2026, server):
        model, ddl = ddl_2026
        lines = [line for line in ddl[server].split("\n") if line.startswith("ALTER TABLE ") and " FOREIGN KEY " in line]
        value_names = {vt for _, _, vt in _expected_multi(model)}
        kind = []
        for line in lines:
            table = line.split(" ")[2]
            if "REFERENCES StandardValuesLookup" in line:
                kind.append("coded")
            elif table in value_names:
                kind.append("parent")
            elif table in ("DVHIngestSource",):
                kind.append("owned")
            else:
                kind.append("relationship")
        text = "".join({"relationship": "r", "parent": "p", "coded": "c", "owned": "o"}[k] for k in kind)
        assert re.fullmatch(r"r+p{79}c{218}o", text), text

    @pytest.mark.parametrize("server", _SERVERS)
    def test_the_foreign_key_functions_agree_with_the_ddl(self, ddl_2026, server):
        model, ddl = ddl_2026
        creators = value_table_creators(model, server, True)
        assert len(creators) == 79
        for statement in value_table_parent_foreign_keys(creators, server):
            assert statement in ddl[server]
        for statement in coded_foreign_key_constraints(model, server, True):
            assert statement in ddl[server]
        creator = creators[0]
        assert CodedForeignKey(creator.table_name, creator.column_name, server).column_creation_text in ddl[server]
        assert create_value_tables(model, server, True)[creator.table_name] in ddl[server]


class TestCodedColumnsAndTheLookupLimit:
    def test_coded_columns_returns_the_value_table_pair_in_place(self, multi_value_storage):
        model = _load(_FIXED_2026)
        pairs = coded_columns(model, _MSSQL, True)
        assert len(pairs) == 218
        assert ("Patient_Race", "RaceId") in pairs
        assert ("Patient", "RaceId") not in pairs
        for parent, column, value_table in _expected_multi(model):
            assert (value_table, column) in pairs
            assert value_table == value_table_name(parent, column)

    def test_218_lookup_foreign_keys_with_the_switch_on(self, ddl_2026):
        _, ddl = ddl_2026
        assert _count_lookup_fks(ddl[_MSSQL]) == 218

    def test_218_lookup_foreign_keys_with_the_switch_off(self):
        model = _load(_FIXED_2026)
        ddl = "".join(_ddl(model, _MSSQL, phi_allowed=True))
        assert _count_lookup_fks(ddl) == 218
        assert "CREATE TABLE Patient_Race" not in ddl  # the switch is off: no value table

    def test_a_synthetic_model_with_254_coded_columns_some_multi_is_refused_and_253_passes(self, multi_value_storage):
        def elements(count_pairs: int, extra_plain: bool) -> list[dict]:
            built = [_ke(f"SYNTHETIC_E{i}", f"O3_{9100000 + i}_00001",
                         [_coded(f"SYNTHETIC_E{i}_Multi", f"O3_{9200000 + i}_00001", multi=True),
                          _coded(f"SYNTHETIC_E{i}_Plain", f"O3_{9300000 + i}_00001", multi=False)])
                     for i in range(count_pairs)]
            if extra_plain:
                built.append(_ke("SYNTHETIC_Extra", "O3_9400000_00001",
                                 [_coded("SYNTHETIC_Extra_One", "O3_9400001_00001", multi=False)]))
            return built

        over = _model(*elements(127, False))  # 127 multi + 127 plain = 254 coded columns
        assert len(coded_columns(over, _MSSQL)) == 254
        with pytest.raises(ValueError, match="254") as err:
            _ddl(over, _MSSQL)
        assert "253" in str(err.value) and "MERGE" in str(err.value)
        _ddl(over, _PSQL)  # PostgreSQL has no limit

        exact = _model(*elements(126, True))  # 126 + 126 + 1 = 253
        assert len(coded_columns(exact, _MSSQL)) == 253
        assert len(_ddl(exact, _MSSQL)) > 0


class TestNameCollisions:
    """AC5: each synthetic collision fails the build with a message that names both objects."""

    @staticmethod
    def _plan(code: str = "SYNTHETIC_Plan", attr: str = "SYNTHETIC_Tag", numeric: int = 1) -> dict:
        return _ke(code, f"O3_95{numeric:05d}_00001", [_coded(attr, f"O3_96{numeric:05d}_00001", multi=True)])

    @pytest.mark.parametrize("server", _SERVERS)
    @pytest.mark.parametrize("other", ["SYNTHETIC_Plan_Tag", "SYNTHETIC_PLAN_TAG"])
    def test_a_value_table_named_like_another_table_ignoring_case(self, multi_value_storage, server, other):
        model = _model(self._plan(), _ke(other, "O3_9500009_00001", []))
        with pytest.raises(ValueError) as err:
            _ddl(model, server)
        message = str(err.value)
        assert "value table 'SYNTHETIC_Plan_Tag'" in message and f"table '{other}'" in message

    @pytest.mark.parametrize("server", _SERVERS)
    @pytest.mark.parametrize("other", ["SYNTHETIC_Plan_Tag", "SYNTHETIC_PLAN_TAG"])
    def test_a_value_table_history_named_like_a_table(self, multi_value_storage, server, other):
        # the history table of value table Plan_Tag is Plan_TagHistory
        model = _model(self._plan(), _ke(f"{other}History", "O3_9500009_00001", []))
        with pytest.raises(ValueError) as err:
            _ddl(model, server)
        message = str(err.value)
        assert "the history table of value table 'SYNTHETIC_Plan_Tag'" in message
        assert f"table '{other}History'" in message

    @pytest.mark.parametrize("server", _SERVERS)
    def test_a_table_history_named_like_a_value_table(self, multi_value_storage, server):
        # key element SYNTHETIC_Plan_Tag has the history table SYNTHETIC_Plan_TagHistory = the value table of
        # attribute SYNTHETIC_Plan_TagHistory of SYNTHETIC_Plan
        model = _model(self._plan(attr="SYNTHETIC_TagHistory"), _ke("SYNTHETIC_Plan_Tag", "O3_9500009_00001", []))
        with pytest.raises(ValueError) as err:
            _ddl(model, server)
        assert "the history table of table 'SYNTHETIC_Plan_Tag'" in str(err.value)
        assert "value table 'SYNTHETIC_Plan_TagHistory'" in str(err.value)

    @pytest.mark.parametrize("server", _SERVERS)
    def test_two_equal_constraint_names_on_one_value_table(self, multi_value_storage, server):
        # parent RaceId, column RaceId: the parent FK and the lookup FK are both fk_RaceId_Race_RaceId
        model = _model(_ke("RaceId", "O3_9500001_00001", [_coded("RaceId_Race", "O3_9600001_00001", multi=True)]))
        with pytest.raises(ValueError) as err:
            _ddl(model, server)
        message = str(err.value)
        assert "fk_RaceId_Race_RaceId" in message
        assert "parent table" in message and "StandardValuesLookup" in message

    def test_two_equal_mssql_constraint_names_on_two_tables(self, multi_value_storage):
        # the relationship FK of A to B_A is fk_A_B_A; the parent FK of value table A_B (parent A) is too
        parent = _ke("A", "O3_9500001_00001", [_coded("A_B", "O3_9600001_00001", multi=True)], parents=("B_A",))
        model = _model(parent, _ke("B_A", "O3_9500002_00001", []))
        with pytest.raises(ValueError) as err:
            _ddl(model, _MSSQL)
        message = str(err.value)
        assert "fk_A_B_A" in message
        assert "foreign key 'fk_A_B_A' on table 'A'" in message
        assert "foreign key of value table 'A_B' to its parent table" in message
        _ddl(model, _PSQL)  # the two keys are on different tables, which PostgreSQL allows

    def test_psql_value_table_names_equal_after_shortening(self, multi_value_storage):
        long_parent = "SYNTHETIC" + "P" * 61  # 70 bytes
        first = f"{long_parent}_Tag"
        shortened = PSQLDialect().identifier(first)
        assert len(shortened) == 63 and shortened != first
        prefix, digest = shortened.rsplit("_", 1)
        assert digest == hashlib.sha256(first.encode()).hexdigest()[:8]
        model = _model(
            _ke(long_parent, "O3_9500001_00001", [_coded(f"{long_parent}_Tag", "O3_9600001_00001", multi=True)]),
            _ke(prefix, "O3_9500002_00001", [_coded(f"{prefix}_{digest}", "O3_9600002_00001", multi=True)]))
        assert value_table_name(prefix, f"{digest}Id") == shortened
        with pytest.raises(ValueError) as err:
            _ddl(model, _PSQL)
        message = str(err.value)
        assert f"value table '{first}'" in message and f"value table '{shortened}'" in message
        assert repr(shortened) in message
        _ddl(model, _MSSQL)  # 128 characters are not reached: no collision on SQL Server

    def test_the_psql_backstop_names_include_value_tables(self, multi_value_storage):
        long_parent = "SYNTHETIC" + "P" * 61
        first = f"{long_parent}_Tag"
        prefix, digest = PSQLDialect().identifier(first).rsplit("_", 1)
        model = _model(
            _ke(long_parent, "O3_9500001_00001", [_coded(f"{long_parent}_Tag", "O3_9600001_00001", multi=True)]),
            _ke(prefix, "O3_9500002_00001", [_coded(f"{prefix}_{digest}", "O3_9600002_00001", multi=True)]))
        with pytest.raises(ValueError, match="collide"):
            _check_psql_ddl_names(model, include_patient_hash=False)

    @pytest.mark.parametrize("server", _SERVERS)
    def test_a_primary_key_name_equal_to_a_table_name_is_refused(self, multi_value_storage, server):
        # PK_SYNTHETIC_Plan_Tag shares the object namespace on SQL Server and the relation namespace (its index) on
        # PostgreSQL with a key element of that name
        model = _model(self._plan(), _ke("PK_SYNTHETIC_Plan_Tag", "O3_9500009_00001", []))
        with pytest.raises(ValueError) as err:
            _ddl(model, server)
        assert "the primary key of value table 'SYNTHETIC_Plan_Tag'" in str(err.value)
        assert "table 'PK_SYNTHETIC_Plan_Tag'" in str(err.value)

    def test_a_clean_synthetic_model_builds_on_both_dialects(self, multi_value_storage):
        model = _model(self._plan(), _ke("SYNTHETIC_Other", "O3_9500009_00001", []))
        for server in _SERVERS:
            assert "SYNTHETIC_Plan_Tag" in "".join(_ddl(model, server))

    def test_nothing_is_refused_while_the_switch_is_off(self):
        model = _model(self._plan(), _ke("SYNTHETIC_Plan_Tag", "O3_9500009_00001", []))
        for server in _SERVERS:
            _ddl(model, server)  # no value tables, so no new check runs


class TestPostgresDDLParses:
    def test_the_2026_psql_ddl_with_value_tables_parses_and_the_value_tables_have_history(self, ddl_2026):
        model, ddl = ddl_2026
        stmts = [raw.stmt for raw in pglast.parse_sql(ddl[_PSQL])]
        dialect = PSQLDialect()
        creates = {s.relation.relname: s for s in stmts if isinstance(s, ast.CreateStmt)}
        history_of = {name: [e for e in s.tableElts if isinstance(e, ast.TableLikeClause)]
                      for name, s in creates.items()}
        triggers = {}
        for s in stmts:
            if isinstance(s, ast.CreateTrigStmt):
                triggers.setdefault(s.relation.relname, set()).add(s.trigname)
        for _, _, value_table in _expected_multi(model):
            name = dialect.identifier(value_table).lower()  # PostgreSQL folds unquoted names to lower case
            history = dialect.history_table_name(value_table).lower()
            assert name in creates and history in creates, value_table
            assert [like.relation.relname for like in history_of[history]] == [name]
            assert triggers[name] == {"o3_history_stamp", "o3_history_capture", "o3_history_no_truncate"}
            assert triggers[history] == {"o3_history_read_only", "o3_history_no_truncate"}

    def test_the_value_table_foreign_keys_are_no_action_and_the_primary_key_covers_both_ids(self, ddl_2026):
        model, ddl = ddl_2026
        stmts = [raw.stmt for raw in pglast.parse_sql(ddl[_PSQL])]
        value_names = {PSQLDialect().identifier(vt).lower() for _, _, vt in _expected_multi(model)}
        foreign = [s for s in stmts if isinstance(s, ast.AlterTableStmt) and s.relation.relname.lower() in value_names]
        assert len(foreign) == 2 * 79
        for s in foreign:
            constraint = s.cmds[0].def_
            assert constraint.contype == ConstrType.CONSTR_FOREIGN
            assert constraint.fk_del_action == "a" and constraint.fk_upd_action == "a"  # NO ACTION
        for s in stmts:
            if isinstance(s, ast.CreateStmt) and s.relation.relname.lower() in value_names:
                primary = [e for e in s.tableElts if isinstance(e, ast.Constraint)]
                assert len(primary) == 1 and primary[0].contype == ConstrType.CONSTR_PRIMARY
                assert len(primary[0].keys) == 2


class TestKeyElementTableCreator:
    def test_the_creator_leaves_multi_coded_columns_out_and_exposes_them(self, multi_value_storage):
        model = _load(_FIXED_2026)
        patient = KeyElementTableCreator(_MSSQL, model.key_elements["Patient"], True)
        patient.sql_table()
        assert "RaceId" not in [c.column_spec.name for c in patient.columns if hasattr(c, "column_spec")]
        exposed = patient.multi_coded_attributes
        assert [c.column_name for c in exposed] == ["RaceId"]
        assert all(isinstance(c, AttributeToSQLColumn) and c.is_multi_coded for c in exposed)
        assert [c.table_name for c in patient.value_table_creators()] == ["Patient_Race"]

    def test_with_the_switch_off_the_column_stays_and_nothing_is_exposed(self):
        model = _load(_FIXED_2026)
        patient = KeyElementTableCreator(_MSSQL, model.key_elements["Patient"], True)
        patient.sql_table()
        assert "RaceId" in [c.column_spec.name for c in patient.columns if hasattr(c, "column_spec")]
        assert patient.multi_coded_attributes == [] and patient.value_table_creators() == []

    def test_a_table_whose_attributes_are_all_multi_keeps_its_identity_and_history_columns(self, multi_value_storage):
        model = _model(_ke("SYNTHETIC_Only", "O3_9500001_00001",
                           [_coded("SYNTHETIC_Only_Tag", "O3_9600001_00001", multi=True)]))
        text = KeyElementTableCreator(_MSSQL, model.key_elements["SYNTHETIC_Only"]).sql_table()
        assert text.startswith("CREATE TABLE SYNTHETIC_Only (\nSYNTHETIC_OnlyId INT IDENTITY(1, 1)")
        assert "TagId" not in text and "HistoryUser" in text

    def test_a_placeholder_only_multi_attribute_stays_a_plain_column(self, multi_value_storage):
        attr = _attr("SYNTHETIC_Elem_Ref", "O3_9600001_00001", values=("Reference System(s) for Values: SYNTHETIC",))
        attr["MoreThanOneValueAllowed"] = "Yes"
        model = _model(_ke("SYNTHETIC_Elem", "O3_9500001_00001", [attr]))
        assert KeyElementTableCreator(_MSSQL, model.key_elements["SYNTHETIC_Elem"]).multi_coded_attributes == []


class TestValueTableCreator:
    def test_it_refuses_an_uncoded_attribute(self, multi_value_storage):
        model = _model(_ke("SYNTHETIC_Elem", "O3_9500001_00001", [_attr("SYNTHETIC_Elem_Plain", "O3_9600001_00001")]))
        column = AttributeToSQLColumn(model.key_elements["SYNTHETIC_Elem"].list_attributes[0], False, _MSSQL)
        with pytest.raises(ValueError, match="SYNTHETIC_Elem_Plain"):
            ValueTableCreator(_MSSQL, "SYNTHETIC_Elem", column)

    def test_the_psql_primary_key_name_is_shortened(self, multi_value_storage):
        parent = "SYNTHETIC" + "P" * 61
        model = _model(_ke(parent, "O3_9500001_00001", [_coded(f"{parent}_Tag", "O3_9600001_00001", multi=True)]))
        (creator,) = value_table_creators(model, _PSQL)
        assert len(creator.primary_key_name.encode()) == 63
        assert creator.primary_key_name == PSQLDialect().identifier(f"PK_{creator.table_name}")
        assert creator.primary_key_name in creator.sql_table()
        (mssql,) = value_table_creators(model, _MSSQL)
        assert mssql.primary_key_name == f"PK_{parent}_Tag"


class TestRequired:
    """``AttributeToSQLColumn.required`` is True exactly when the current rule makes the column NOT NULL."""

    @staticmethod
    def _not_null_by_name(model: O3DataModel, phi_allowed: bool) -> dict[tuple[str, str], bool]:
        result = {}
        for key_element in model.key_elements.values():
            creator = KeyElementTableCreator(_MSSQL, key_element, phi_allowed)
            for column in creator._attribute_columns():
                result[(creator.table_name, column.column_name)] = "NOT NULL" in column.column_creation_text
        return result

    @pytest.mark.parametrize("phi_allowed", [False, True])
    def test_required_equals_not_null_for_every_attribute_and_multi_ones_keep_their_old_answer(
            self, monkeypatch, phi_allowed):
        model = _load(_FIXED_2026)
        before = self._not_null_by_name(model, phi_allowed)  # the switch is off: today's columns
        monkeypatch.setattr("base.o3_standard_value._MULTI_VALUE_STORAGE", True)
        multi_required = set()
        for key_element in model.key_elements.values():
            creator = KeyElementTableCreator(_MSSQL, key_element, phi_allowed)
            for column in creator._attribute_columns():
                assert column.required is before[(creator.table_name, column.column_name)]
                if column.is_multi_coded and column.required:
                    multi_required.add((creator.table_name, column.column_name))
        assert len(multi_required) == 22
        assert ("PatientTreatmentOutcome", "DiseaseStatusId") in multi_required
        assert ("SysTherCycleDrugsChemo", "DrugNameId") in multi_required
        assert ("HCO_SiteStaff", "SiteStaffTypeId") in multi_required

    def test_the_2026_fixed_schema_has_22_required_multi_attributes(self, multi_value_storage):
        model = _load(_FIXED_2026)
        required = [(creator.table_name, column.column_name)
                    for key_element in model.key_elements.values()
                    for creator in [KeyElementTableCreator(_MSSQL, key_element, False)]
                    for column in creator.multi_coded_attributes if column.required]
        assert len(required) == 22

    @pytest.mark.parametrize("phi_allowed, expected", [(True, False), (False, True)])
    def test_a_phi_dependent_wording_follows_phi_allowed(self, phi_allowed, expected):
        attr = _attr("SYNTHETIC_Elem_Tag", "O3_9600001_00001", values=("SYNTHETIC_one",),
                     allow="Yes for systems allowing PHI. No for systems not allowing PHI")
        model = _model(_ke("SYNTHETIC_Elem", "O3_9500001_00001", [attr]))
        column = AttributeToSQLColumn(model.key_elements["SYNTHETIC_Elem"].list_attributes[0], phi_allowed, _MSSQL)
        assert column.required is expected
        assert ("NOT NULL" in column.column_creation_text) is expected

    def test_a_default_to_equal_to_attribute_is_required(self):
        attr = _attr("SYNTHETIC_Elem_Cmp", "O3_9600001_00001", values=("=", "<"), allow="No, Default to EqualTo")
        model = _model(_ke("SYNTHETIC_Elem", "O3_9500001_00001", [attr]))
        column = AttributeToSQLColumn(model.key_elements["SYNTHETIC_Elem"].list_attributes[0], False, _MSSQL)
        assert column.required is True
