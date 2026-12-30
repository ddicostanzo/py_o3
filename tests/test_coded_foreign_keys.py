"""Every coded ``...Id`` column is a foreign key to StandardValuesLookup(NumericCode) (#253, task-05).

The FK list is derived from the predicate that gives a column the ``varchar(32)`` type (``AttributeToSQLColumn.is_coded``),
the lookup is always emitted, and FK names come from one public naming function (``coded_foreign_key_name``).
"""
from __future__ import annotations

import re
import warnings
from pathlib import Path

import pglast
import pytest
from pglast import ast
from pglast.enums import ConstrType

from api.data_model import O3DataModel
from api.standard_value_codes import StandardValueCodes
from api.workflow import (
    canonical_build_flags,
    coded_foreign_key_constraints,
    ddl_commands,
    foreign_key_constraints,
    value_table_creators,
    value_table_parent_foreign_keys,
)
from base.o3_standard_value import is_multi_coded
from helpers.enums import SupportedSQLServers
from sql.data_model_to_sql.attribute_to_column import column_name_for
from sql.data_model_to_sql.foreign_keys import (
    MSSQL_MAX_LOOKUP_FOREIGN_KEYS,
    ForeignKeysConstraints,
    check_lookup_foreign_key_limit,
    coded_columns,
    coded_foreign_key_name,
    value_table_name,
)
from sql.data_model_to_sql.table_generator import KeyElementTableCreator
from sql.dialects import get_dialect
from tests.schema_builders import _attr, _ke

_RESOURCES = Path(__file__).resolve().parent.parent / "src" / "Resources"
_MSSQL, _PSQL = SupportedSQLServers.MSSQL, SupportedSQLServers.PSQL
_SERVERS = [_MSSQL, _PSQL]
_FIXED_2026 = _RESOURCES / "O3_20261106_Fixed.json"
_FIXED_2025 = _RESOURCES / "O3_20250128_Fixed.json"
_FK_STATEMENT = re.compile(r"ALTER TABLE (\S+) ADD CONSTRAINT (\S+) FOREIGN KEY \((\S+)\) "
                           r"REFERENCES StandardValuesLookup \(NumericCode\) "
                           r"ON DELETE NO ACTION ON UPDATE NO ACTION;\n")


def _load(path: Path, clean: bool = True) -> O3DataModel:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return O3DataModel(str(path), clean=clean)


@pytest.fixture(scope="module")
def model_2026() -> O3DataModel:
    return _load(_FIXED_2026)


@pytest.fixture(scope="module")
def model_2025() -> O3DataModel:
    return _load(_FIXED_2025)


@pytest.fixture(scope="module")
def ddl_2026(model_2026) -> dict[SupportedSQLServers, list[str]]:
    return {s: ddl_commands(model_2026, s, str(_FIXED_2026), clean=True, phi_allowed=True) for s in _SERVERS}


def _coded_pairs_from_columns(model: O3DataModel, sql_type: SupportedSQLServers) -> list[tuple[str, str]]:
    """The (table, column) pairs whose generated column type is the coded varchar(32): the column side of the contract.

    A multi-coded attribute's column is on its value table (#270): the pair is (value table, column), in attribute
    order."""
    short = get_dialect(sql_type).string_type_short(32)
    pairs = []
    for ke in model.key_elements.values():
        creator = KeyElementTableCreator(sql_type, ke)
        creator.sql_table()
        value_table_of = {id(vt.column.attribute): vt.table_name for vt in creator.value_table_creators()}
        order = {id(attribute): i for i, attribute in enumerate(ke.list_attributes)}
        columns = [c for c in creator.columns if getattr(c, "is_coded", False)] + creator.multi_coded_attributes
        columns.sort(key=lambda c: order[id(c.attribute)])
        pairs += [(value_table_of.get(id(c.attribute), creator.table_name), c.column_spec.name) for c in columns
                  if c.column_spec.sql_type == short]
    return pairs


class TestCodedColumnSet:
    @pytest.mark.parametrize("sql_type", _SERVERS)
    def test_2026_fixed_has_218_coded_columns(self, model_2026, sql_type):
        assert len(coded_columns(model_2026, sql_type)) == 218

    @pytest.mark.parametrize("sql_type", _SERVERS)
    def test_fk_set_equals_the_varchar32_column_set(self, model_2026, model_2025, sql_type):
        for model in (model_2026, model_2025):
            assert coded_columns(model, sql_type) == _coded_pairs_from_columns(model, sql_type)

    def test_fk_set_equals_the_standard_value_codes_predicate(self, model_2026):
        codes = StandardValueCodes(model_2026)
        expected = []
        for ke in model_2026.key_elements.values():
            table = KeyElementTableCreator(_MSSQL, ke).table_name
            for a in ke.list_attributes:
                if codes.is_coded(a.string_code):
                    column = column_name_for(a.string_code, True)
                    # a multi-coded attribute's foreign key is on its value table (#270)
                    expected.append((value_table_name(table, column) if is_multi_coded(a) else table, column))
        assert len(expected) == 218
        assert sum(1 for t, _ in expected if t not in model_2026.key_elements_by_string_code) == 79
        assert coded_columns(model_2026, _MSSQL) == expected

    @pytest.mark.parametrize("path, clean, expected", [(_RESOURCES / "O3_20261106.json", False, 236),
                                                       (_RESOURCES / "O3_20261106.json", True, 236),
                                                       (_FIXED_2025, False, 161), (_FIXED_2025, True, 161),
                                                       (_FIXED_2026, False, 218), (_FIXED_2026, True, 218)])
    def test_coded_counts_do_not_depend_on_clean(self, path, clean, expected):
        """#258: a placeholder-only list is not coded, so the non-clean count equals the clean count."""
        assert len(coded_columns(_load(path, clean), _MSSQL)) == expected

    @pytest.mark.parametrize("schema", ["O3_20250119", "O3_20250128", "O3_20250128_Fixed", "O3_20250709",
                                        "O3_20261106", "O3_20261106_Fixed"])
    def test_every_buildable_schema_has_the_same_coded_count_clean_and_raw(self, schema):
        for sql_type in _SERVERS:
            assert (len(coded_columns(_load(_RESOURCES / f"{schema}.json", False), sql_type))
                    == len(coded_columns(_load(_RESOURCES / f"{schema}.json", True), sql_type)))

    def test_no_foreign_key_is_emitted_for_a_placeholder_only_column(self):
        raw = _load(_FIXED_2025, False)
        pairs = coded_columns(raw, _MSSQL)
        assert ("DiagStaging", "PrimaryICDCodesWhenTreatingSecondaryId") not in pairs
        for sql_type in _SERVERS:
            statements = coded_foreign_key_constraints(raw, sql_type)
            assert len(statements) == 161
            assert not [s for s in statements if "PrimaryICDCodesWhenTreatingSecondaryId" in s]


class TestCodedForeignKeyStatements:
    @pytest.mark.parametrize("sql_type", _SERVERS)
    def test_one_fk_per_coded_column_in_order(self, model_2026, sql_type):
        statements = coded_foreign_key_constraints(model_2026, sql_type)
        pairs = coded_columns(model_2026, sql_type)
        assert len(statements) == len(pairs) == 218
        for statement, (table, column) in zip(statements, pairs, strict=True):
            m = _FK_STATEMENT.fullmatch(statement)
            assert m, statement
            assert m.group(1) == table
            assert m.group(3) == column
            assert m.group(2) == coded_foreign_key_name(table, column, sql_type)

    @pytest.mark.parametrize("sql_type", _SERVERS)
    def test_both_dialects_use_no_action_on_delete_and_update(self, model_2026, sql_type):
        for statement in coded_foreign_key_constraints(model_2026, sql_type):
            assert statement.endswith("ON DELETE NO ACTION ON UPDATE NO ACTION;\n")
            assert "CASCADE" not in statement

    def test_foreign_key_constraints_stays_relationship_only(self, model_2026):
        for statement in foreign_key_constraints(model_2026, _PSQL):
            assert "StandardValuesLookup" not in statement
            assert "ON UPDATE CASCADE" in statement  # relationship FKs keep the PostgreSQL CASCADE

    def test_name_is_lowercase_fk_prefix_table_column(self):
        assert coded_foreign_key_name("Patient", "SexAtBirthId", _MSSQL) == "fk_Patient_SexAtBirthId"


class TestNamingFunction:
    """Guardrail [[generated-index-name-truncation-breaks-constraint-specific-catch]]: the emitted name and the
    function's name never diverge, also when PostgreSQL shortens a long name."""

    @staticmethod
    def _long_model() -> O3DataModel:
        table = "LongTableName" + "A" * 30
        column = "LongAttributeName" + "B" * 30
        attrs = [_attr(f"{table}_{column}", "O3_9000001_00001", values=("one", "two")),
                 _attr(f"{table}_{column}X", "O3_9000001_00002", values=("one", "two"))]
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            return O3DataModel.from_dict([_ke(table, "O3_9000000_00001", attrs)])

    def test_emitted_names_equal_the_function_on_every_2026_fk(self, model_2026):
        for sql_type in _SERVERS:
            for statement, (table, column) in zip(coded_foreign_key_constraints(model_2026, sql_type),
                                                  coded_columns(model_2026, sql_type), strict=True):
                assert _FK_STATEMENT.fullmatch(statement).group(2) == coded_foreign_key_name(table, column, sql_type)

    def test_long_psql_name_is_shortened_by_the_function_and_the_statement(self):
        model = self._long_model()
        names = [coded_foreign_key_name(t, c, _PSQL) for t, c in coded_columns(model, _PSQL)]
        assert len(names) == 2 and len(set(names)) == 2
        assert all(len(n.encode()) <= 63 for n in names)
        for statement, name in zip(coded_foreign_key_constraints(model, _PSQL), names, strict=True):
            assert _FK_STATEMENT.fullmatch(statement).group(2) == name
        # mssql keeps the whole name
        assert [len(coded_foreign_key_name(t, c, _MSSQL)) > 63 for t, c in coded_columns(model, _MSSQL)] == [True, True]

    def test_long_psql_name_in_the_full_ddl_is_the_functions_name(self, tmp_path):
        model = self._long_model()
        schema = tmp_path / "s.json"
        schema.write_text("[]")
        ddl = "".join(ddl_commands(model, _PSQL, str(schema)))
        parsed = [raw.stmt for raw in pglast.parse_sql(ddl)]
        stored = {s.cmds[0].def_.conname for s in parsed
                  if isinstance(s, ast.AlterTableStmt) and isinstance(s.cmds[0].def_, ast.Constraint)
                  and s.cmds[0].def_.contype == ConstrType.CONSTR_FOREIGN}
        for table, column in coded_columns(model, _PSQL):
            assert coded_foreign_key_name(table, column, _PSQL).lower() in stored  # the parser folds unquoted names

    def test_2026_fixed_has_real_names_over_63_bytes_that_psql_shortens(self, model_2026):
        long_logical = [(t, c) for t, c in coded_columns(model_2026, _PSQL) if len(f"fk_{t}_{c}".encode()) > 63]
        # 9 on key element tables, as before, and 35 more on value tables (their names are longer: #270)
        assert len(long_logical) == 44
        assert sum(1 for t, _ in long_logical if t in model_2026.key_elements_by_string_code) == 9
        for t, c in long_logical:
            assert len(coded_foreign_key_name(t, c, _PSQL).encode()) <= 63
            assert coded_foreign_key_name(t, c, _MSSQL) == f"fk_{t}_{c}"

    def test_name_is_stable_for_the_same_input(self):
        a = coded_foreign_key_name("T" * 40, "C" * 40, _PSQL)
        assert a == coded_foreign_key_name("T" * 40, "C" * 40, _PSQL)
        assert a != coded_foreign_key_name("T" * 40, "C" * 39 + "D", _PSQL)

    def test_psql_check_covers_relationship_and_coded_names_together(self, tmp_path):
        """A coded FK named like a relationship FK on the same table is refused (PostgreSQL scopes names per table)."""
        # relationship FK: fk_<subject>_<predicate>; a coded column named <predicate> + 'Id' gives
        # fk_<subject>_<predicate>Id, so colliding needs an attribute whose column name equals another predicate.
        # Construct it: child table "Kid" with parent "P" (fk_Kid_P) and a coded attribute Kid_P (column PId) cannot
        # collide, so instead make the parent's name end in 'Id': parent "PId", attribute Kid_P coded -> column PId.
        # fk_Kid_PId (relationship, subject Kid, predicate PId) and fk_Kid_PId (coded, column PId) are the same name.
        parent = _ke("PId", "O3_9000000_00001", [])
        kid = _ke("Kid", "O3_9000000_00002", [_attr("Kid_P", "O3_9000001_00001", values=("one",))], parents=("PId",))
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            model = O3DataModel.from_dict([parent, kid])
        schema = tmp_path / "s.json"
        schema.write_text("[]")
        with pytest.raises(ValueError, match="fk_Kid_PId"):
            ddl_commands(model, _PSQL, str(schema))


class TestMssqlNamesAreUniqueSchemaWide:
    @pytest.mark.parametrize("path", [_FIXED_2026, _FIXED_2025])
    @pytest.mark.parametrize("clean", [True, False])
    def test_relationship_and_coded_fk_names_are_unique_and_short(self, path, clean):
        model = _load(path, clean)
        names = [ForeignKeysConstraints(rel, _MSSQL).fk_name
                 for ke in model.key_elements.values() for rel in ke.child_of_relationships]
        names += [coded_foreign_key_name(t, c, _MSSQL) for t, c in coded_columns(model, _MSSQL)]
        assert len(names) == len(set(names))
        assert max(len(n) for n in names) <= 128

    @pytest.mark.parametrize("path", [_FIXED_2026, _FIXED_2025])
    def test_psql_names_are_unique_per_table(self, path):
        model = _load(path)
        per_table: dict[str, list[str]] = {}
        for ke in model.key_elements.values():
            for rel in ke.child_of_relationships:
                fk = ForeignKeysConstraints(rel, _PSQL)
                per_table.setdefault(fk.subject_table_name.lower(), []).append(
                    get_dialect(_PSQL).identifier(fk.fk_name).lower())
        for t, c in coded_columns(model, _PSQL):
            per_table.setdefault(t.lower(), []).append(coded_foreign_key_name(t, c, _PSQL).lower())
        for table, names in per_table.items():
            assert len(names) == len(set(names)), table


class TestDdlCommands:
    @pytest.mark.parametrize("sql_type", _SERVERS)
    def test_lookup_is_emitted_without_any_flag(self, ddl_2026, sql_type):
        text = "".join(ddl_2026[sql_type])
        assert "CREATE TABLE StandardValuesLookup" in text
        assert text.count("INSERT INTO StandardValuesLookup") > 0

    @pytest.mark.parametrize("sql_type", _SERVERS)
    def test_218_coded_fks_after_the_lookup_and_the_relationship_fks(self, model_2026, ddl_2026, sql_type):
        commands = ddl_2026[sql_type]
        coded = [i for i, c in enumerate(commands) if _FK_STATEMENT.fullmatch(c)]
        assert len(coded) == 218
        assert coded == list(range(coded[0], coded[0] + 218))  # one contiguous block
        lookup_table = next(i for i, c in enumerate(commands) if c.startswith("CREATE TABLE StandardValuesLookup"))
        last_insert = max(i for i, c in enumerate(commands) if c.startswith("INSERT INTO StandardValuesLookup"))
        assert lookup_table < last_insert < coded[0]
        relationship = foreign_key_constraints(model_2026, sql_type)
        first_rel = commands.index(relationship[0])
        assert commands[first_rel:first_rel + len(relationship)] == relationship
        # the indexes and the value tables' parent foreign keys (#270) sit between the relationship FKs and the coded block
        parent_fks = value_table_parent_foreign_keys(value_table_creators(model_2026, sql_type, True), sql_type)
        assert len(parent_fks) == 79
        after_rel = first_rel + 2 * len(relationship)
        assert all(" INDEX IX_" in c for c in commands[first_rel + len(relationship):after_rel])
        assert commands[after_rel:after_rel + len(parent_fks)] == parent_fks
        assert after_rel + len(parent_fks) == coded[0]
        assert commands[coded[0]:coded[-1] + 1] == coded_foreign_key_constraints(model_2026, sql_type)

    @pytest.mark.parametrize("sql_type", _SERVERS)
    def test_build_flags_record_include_lookup(self, ddl_2026, sql_type):
        assert "'clean,include_lookup,phi_allowed'" in "".join(ddl_2026[sql_type])

    def test_include_lookup_argument_is_accepted_ignored_and_warns(self, model_2026):
        plain = ddl_commands(model_2026, _MSSQL, str(_FIXED_2026), clean=True)
        for value in (True, False):
            with pytest.warns(DeprecationWarning, match="include_lookup"):
                assert ddl_commands(model_2026, _MSSQL, str(_FIXED_2026), clean=True, include_lookup=value) == plain

    def test_no_warning_when_the_argument_is_not_passed(self, model_2026):
        with warnings.catch_warnings():
            warnings.simplefilter("error", DeprecationWarning)
            ddl_commands(model_2026, _MSSQL, str(_FIXED_2026), clean=True)

    def test_canonical_build_flags_always_include_the_lookup(self):
        assert canonical_build_flags() == "include_lookup"
        assert canonical_build_flags(include_lookup=False, phi_allowed=True) == "include_lookup,phi_allowed"
        assert canonical_build_flags(include_lookup=False, clean=True) == "clean,include_lookup"

    def test_psql_history_tables_carry_no_lookup_fk(self, ddl_2026):
        parsed = [raw.stmt for raw in pglast.parse_sql("".join(ddl_2026[_PSQL]))]
        history = {s.relation.relname for s in parsed
                   if isinstance(s, ast.CreateStmt) and s.relation.relname.lower().endswith("history")}
        assert len(history) > 50
        for s in parsed:
            if isinstance(s, ast.AlterTableStmt) and s.relation.relname in history:
                assert not [c for c in s.cmds if isinstance(c.def_, ast.Constraint)]
            if isinstance(s, ast.CreateStmt) and s.relation.relname in history:
                assert not [e for e in s.tableElts or () if isinstance(e, ast.Constraint)]
                assert [r.relname for r in s.inhRelations or ()] == []  # LIKE appears as a TableLikeClause, not inheritance
        assert not [e for s in parsed if isinstance(s, ast.CreateStmt) and s.relation.relname in history
                    for e in s.tableElts if isinstance(e, ast.TableLikeClause) and e.options]

    def test_psql_ddl_parses_with_the_coded_foreign_keys(self, ddl_2026):
        parsed = [raw.stmt for raw in pglast.parse_sql("".join(ddl_2026[_PSQL]))]
        coded = [s for s in parsed if isinstance(s, ast.AlterTableStmt)
                 and getattr(s.cmds[0].def_, "pktable", None) is not None
                 and s.cmds[0].def_.pktable.relname.lower() == "standardvalueslookup"]
        assert len(coded) == 218


class TestLookupForeignKeyLimit:
    """SQL Server cannot MERGE into a table that more than 253 foreign keys reference; --refresh-lookup MERGEs."""

    def test_limit_is_253(self):
        assert MSSQL_MAX_LOOKUP_FOREIGN_KEYS == 253

    def test_253_passes_and_254_fails_on_mssql(self):
        check_lookup_foreign_key_limit(253, _MSSQL)
        with pytest.raises(ValueError, match="254") as err:
            check_lookup_foreign_key_limit(254, _MSSQL)
        assert "253" in str(err.value) and "MERGE" in str(err.value)

    def test_postgresql_has_no_limit(self):
        check_lookup_foreign_key_limit(10_000, _PSQL)

    def test_2026_fixed_is_under_the_limit(self, model_2026):
        check_lookup_foreign_key_limit(len(coded_columns(model_2026, _MSSQL)), _MSSQL)

    @staticmethod
    def _fake_pairs(count: int):
        return lambda *args, **kwargs: [(f"FAKETable{i}", f"FAKEColumn{i}Id") for i in range(count)]

    def test_ddl_commands_refuses_a_synthetic_254_pair_mssql_build(self, model_2026, monkeypatch):
        monkeypatch.setattr("api.workflow.coded_columns", self._fake_pairs(254))
        with pytest.raises(ValueError, match="254") as err:
            ddl_commands(model_2026, _MSSQL, str(_FIXED_2026), clean=True)
        assert "253" in str(err.value)
        ddl_commands(model_2026, _PSQL, str(_FIXED_2026), clean=True)  # PostgreSQL has no such limit

    def test_ddl_commands_accepts_exactly_253_pairs(self, model_2026, monkeypatch):
        monkeypatch.setattr("api.workflow.coded_columns", self._fake_pairs(253))
        statements = coded_foreign_key_constraints(model_2026, _MSSQL)
        assert len(statements) == 253

    def test_the_limit_constant_is_also_honoured_by_a_real_build(self, model_2026, monkeypatch):
        monkeypatch.setattr("sql.data_model_to_sql.foreign_keys.MSSQL_MAX_LOOKUP_FOREIGN_KEYS", 217)
        with pytest.raises(ValueError, match="218"):
            ddl_commands(model_2026, _MSSQL, str(_FIXED_2026), clean=True)

    def test_the_raw_2026_schema_is_236_coded_columns(self):
        # 248 before #258: the 12 placeholder-only lists of the raw release were coded, uncodably
        raw = _load(_RESOURCES / "O3_20261106.json", clean=False)
        assert len(coded_columns(raw, _MSSQL)) == 236
        check_lookup_foreign_key_limit(236, _MSSQL)
