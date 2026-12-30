"""One name function per value-table name (#272 W3, M3, D2, D3, D5; spec AC4, AC7, AC10, AC11, AC13, AC20).

``foreign_keys`` owns the value table's parent-id column (``value_table_parent_column``), its primary key name
(``value_table_primary_key_name``) and the ``Id`` suffix rule of ``value_table_name``. Every place that needs one of
them calls the function; each site is pinned twice, by its output and by a source check of the named function.
Synthetic names only; the builders are the shared ones of ``tests.schema_builders``.
"""
from __future__ import annotations

import ast
import inspect
import json
import textwrap
import warnings
from pathlib import Path

import pytest

import dicom_ingest.o3_writer as ingest_writer
import migrations.mssql_script as mssql_script
from api.data_model import O3DataModel
from api.workflow import canonical_build_flags, value_table_creators
from dicom_ingest.coded_values import DELIVERY_DEVICE_VALUE_TABLE, XRT_TABLE
from helpers.enums import SupportedSQLServers
from migrations.decisions import load_decisions, sha256_of
from migrations.mssql_script import migration_script
from sql.data_model_to_sql import foreign_keys
from sql.data_model_to_sql.attribute_to_column import AttributeToSQLColumn
from sql.data_model_to_sql.foreign_keys import (
    parent_foreign_key_name,
    parent_foreign_key_text,
    value_table_name,
    value_table_parent_column,
    value_table_primary_key_name,
)
from sql.data_model_to_sql.table_generator import ValueTableCreator
from sql.dialects import get_dialect
from tests.schema_builders import _attr, _ke

_MSSQL, _PSQL = SupportedSQLServers.MSSQL, SupportedSQLServers.PSQL
_SERVERS = [_MSSQL, _PSQL]
_SRC = Path(__file__).resolve().parent.parent / "src"
LIST = ("SYNTHETIC_one", "SYNTHETIC_two")
P = "SYNTHETICP"
R = "SYNTHETICR"
LONG_PARENT = "SYNTHETIC" + "L" * 60  # 69 bytes: its history and constraint names are shortened on PostgreSQL


# ---------------------------------------------------------------- builders


def _coded(code: str, numeric: str, *, multi: bool = False) -> dict:
    """A coded synthetic attribute with the LIST values and AllowNullValues Yes; ``multi`` sets the flag."""
    attr = _attr(code, numeric, values=LIST, allow="Yes")
    attr["MoreThanOneValueAllowed"] = "Yes" if multi else "No"
    return attr


def _model(*elements: dict) -> O3DataModel:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return O3DataModel.from_dict(list(elements))


def _creator(server: SupportedSQLServers, parent: str, attribute: str = "Tag") -> ValueTableCreator:
    model = _model(_ke(parent, "O3_9500001_00001", [_coded(f"{parent}_{attribute}", "O3_9600001_00001", multi=True)]))
    (creator,) = value_table_creators(model, server)
    return creator


def _function_source(obj) -> str:
    return textwrap.dedent(inspect.getsource(obj))


def _called_names(source: str) -> set[str]:
    """Names of the functions called in the source (``name(...)`` or ``module.name(...)``)."""
    names = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Call):
            func = node.func
            names.add(func.id if isinstance(func, ast.Name) else func.attr if isinstance(func, ast.Attribute) else "")
    return names


def _string_constants(tree: ast.AST) -> list[str]:
    """Every string constant of the tree that is not a docstring (f-string literal parts included)."""
    docstrings = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Module | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef) and node.body:
            first = node.body[0]
            if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant):
                docstrings.add(id(first.value))
    return [n.value for n in ast.walk(tree)
            if isinstance(n, ast.Constant) and isinstance(n.value, str) and id(n) not in docstrings]


# ---------------------------------------------------------------- the functions


class TestFunctions:
    def test_the_parent_column_is_the_table_name_and_id(self):
        assert value_table_parent_column("SYNTHETIC_Parent") == "SYNTHETIC_ParentId"
        assert value_table_parent_column(XRT_TABLE) == "RTTreatedPlanDetailsXRTId"

    @pytest.mark.parametrize("server", _SERVERS)
    def test_the_primary_key_name_is_pk_and_the_table_through_the_dialect(self, server):
        table = "SYNTHETICP_Tag"
        assert value_table_primary_key_name(table, server) == f"PK_{table}"
        long_table = f"{LONG_PARENT}_Tag"
        expected = get_dialect(server).identifier(f"PK_{long_table}").strip('"[]')
        assert value_table_primary_key_name(long_table, server) == expected
        assert len(expected.encode()) == (63 if server is _PSQL else len(f"PK_{long_table}".encode()))

    def test_the_primary_key_name_checks_the_server_type(self):
        with pytest.raises(ValueError):
            value_table_primary_key_name("SYNTHETICP_Tag", "oracle")  # type: ignore[arg-type]

    @pytest.mark.parametrize("function", [value_table_parent_column, value_table_primary_key_name])
    def test_the_new_functions_have_numpy_docstrings(self, function):
        doc = inspect.getdoc(function)
        assert doc and "Parameters\n----------" in doc and "Returns\n-------" in doc


class TestIdSuffix:
    def test_a_column_without_the_id_suffix_is_refused_naming_the_column(self):
        with pytest.raises(ValueError, match="Note"):
            value_table_name("T", "Note")

    def test_the_message_names_no_other_text(self):
        with pytest.raises(ValueError) as caught:
            value_table_name("SYNTHETIC_Parent", "Note")
        assert str(caught.value) == ("The column 'Note' of table 'SYNTHETIC_Parent' does not end with 'Id', so it has "
                                     "no value table name")

    @pytest.mark.parametrize(("parent", "column", "expected"), [
        ("Patient", "RaceId", "Patient_Race"),
        ("T", "XId", "T_X"),
        ("T", "IdId", "T_Id"),
        ("SYNTHETIC_P", "Tag_OneId", "SYNTHETIC_P_Tag_One"),
    ])
    def test_a_name_with_the_suffix_is_unchanged(self, parent, column, expected):
        assert value_table_name(parent, column) == expected


class TestValueColumnNamedLikeTheParentId:
    @pytest.mark.parametrize("server", _SERVERS)
    def test_the_creator_refuses_a_value_column_named_parent_id(self, server):
        # key element "Tag": its parent id column is TagId; attribute Tag_Tag has the coded column TagId
        model = _model(_ke("Tag", "O3_9500001_00001", [_coded("Tag_Tag", "O3_9600001_00001", multi=True)]))
        column = AttributeToSQLColumn(model.key_elements["Tag"].list_attributes[0], False, server)
        assert column.column_name == "TagId" and column.is_coded
        with pytest.raises(ValueError, match="two columns named TagId"):
            ValueTableCreator(server, "Tag", column)

    def test_the_refusal_is_case_insensitive(self):
        model = _model(_ke("Tag", "O3_9500001_00001", [_coded("Tag_Tag", "O3_9600001_00001", multi=True)]))
        column = AttributeToSQLColumn(model.key_elements["Tag"].list_attributes[0], False, _MSSQL)
        with pytest.raises(ValueError, match="two columns"):
            ValueTableCreator(_MSSQL, "TAG", column)


# ---------------------------------------------------------------- the users of value_table_parent_column


class TestValueTableCreatorSite:
    @pytest.mark.parametrize("server", _SERVERS)
    @pytest.mark.parametrize("parent", ["SYNTHETIC_Elem", LONG_PARENT])
    def test_the_parent_id_column_is_the_function_output(self, server, parent):
        creator = _creator(server, parent)
        parent_column = value_table_parent_column(parent)
        assert creator.parent_id_column == parent_column
        quoted = get_dialect(server).identifier(parent_column)
        assert creator.static_columns["parent_id"].startswith(f"{quoted} ")
        assert f"PRIMARY KEY ({quoted}, " in creator.static_columns["primary_key"]

    @pytest.mark.parametrize("server", _SERVERS)
    def test_the_parent_id_is_typed_by_the_dialect_integer_type(self, server):
        creator = _creator(server, "SYNTHETIC_Elem")
        expected = "INT" if server is _MSSQL else "INTEGER"
        column = value_table_parent_column("SYNTHETIC_Elem")
        assert creator.static_columns["parent_id"] == f"{column} {expected} NOT NULL"
        assert get_dialect(server).integer_type.upper() == expected

    def test_the_docstring_says_int_on_mssql_and_integer_on_postgresql(self):
        doc = inspect.getdoc(ValueTableCreator)
        assert "INT NOT NULL" in doc and "INTEGER" in doc and "PostgreSQL" in doc

    def test_the_source_calls_the_shared_functions(self):
        source = _function_source(ValueTableCreator.__init__)
        calls = _called_names(source)
        assert {"value_table_parent_column", "value_table_primary_key_name"} <= calls
        assert 'f"{parent_table_name}Id"' not in source and 'f"PK_' not in source
        assert "integer_type" in source

    @pytest.mark.parametrize("server", _SERVERS)
    def test_the_primary_key_name_is_the_function_output(self, server):
        for parent in ("SYNTHETIC_Elem", LONG_PARENT):
            creator = _creator(server, parent)
            assert creator.primary_key_name == value_table_primary_key_name(creator.table_name, server)
        assert len(_creator(_PSQL, LONG_PARENT).primary_key_name.encode()) == 63  # shortened, as before


class TestParentForeignKeySite:
    @pytest.mark.parametrize("server", _SERVERS)
    @pytest.mark.parametrize("parent", ["SYNTHETIC_Elem", LONG_PARENT])
    def test_the_text_is_unchanged_and_uses_the_function_for_the_fk_column(self, server, parent):
        table = value_table_name(parent, "TagId")
        q = get_dialect(server).identifier
        old_column = q(f"{parent}Id")  # how the text was built before the split
        name = parent_foreign_key_name(table, parent, server)
        expected = (f"ALTER TABLE {q(table)} ADD CONSTRAINT {q(name)} FOREIGN KEY ({old_column}) "
                    f"REFERENCES {q(parent)} ({old_column}) ON DELETE NO ACTION ON UPDATE NO ACTION;\n")
        assert parent_foreign_key_text(table, parent, server) == expected
        assert q(value_table_parent_column(parent)) == old_column

    def test_a_long_postgresql_column_is_shortened_in_both_places(self):
        table = value_table_name(LONG_PARENT, "TagId")
        text = parent_foreign_key_text(table, LONG_PARENT, _PSQL)
        shortened = get_dialect(_PSQL).identifier(f"{LONG_PARENT}Id")
        assert len(shortened.strip('"').encode()) == 63
        assert text.count(shortened) == 2

    def test_the_source_takes_the_fk_column_from_the_function_and_the_referenced_one_from_the_identity_rule(self):
        source = _function_source(parent_foreign_key_text)
        assert {"value_table_parent_column", "_identity_column_name"} <= _called_names(source)
        assert 'f"{parent_table}Id"' not in source
        helper = _function_source(foreign_keys._identity_column_name)
        assert "identity_column(table_name).split()[0].strip('\"[]')" in helper


class TestIngestSite:
    def test_the_constants_are_split(self):
        assert f"{XRT_TABLE}Id" == ingest_writer._XRT_IDENTITY_COLUMN
        assert value_table_parent_column(XRT_TABLE) == ingest_writer._XRT_PARENT_COLUMN

    def test_the_parent_constant_is_assigned_from_the_function(self):
        tree = ast.parse((_SRC / "dicom_ingest" / "o3_writer.py").read_text(encoding="utf-8"))
        assigned = {t.id: node.value for node in tree.body if isinstance(node, ast.Assign)
                    for t in node.targets if isinstance(t, ast.Name)}
        value = assigned["_XRT_PARENT_COLUMN"]
        assert isinstance(value, ast.Call) and isinstance(value.func, ast.Name)
        assert value.func.id == "value_table_parent_column"
        assert ast.unparse(value.args[0]) == "XRT_TABLE"

    def test_the_identity_constant_is_not_the_function(self):
        tree = ast.parse((_SRC / "dicom_ingest" / "o3_writer.py").read_text(encoding="utf-8"))
        assigned = {t.id: node.value for node in tree.body if isinstance(node, ast.Assign)
                    for t in node.targets if isinstance(t, ast.Name)}
        assert "value_table_parent_column" not in ast.dump(assigned["_XRT_IDENTITY_COLUMN"])
        assert "_XRT_ID_COLUMN" not in assigned

    def test_the_xrt_identity_rows_use_the_identity_constant_and_the_set_statements_the_parent_one(self):
        tree = ast.parse((_SRC / "dicom_ingest" / "o3_writer.py").read_text(encoding="utf-8"))
        names = {t.id: {n.id for n in ast.walk(node.value) if isinstance(n, ast.Name)}
                 for node in tree.body if isinstance(node, ast.Assign) for t in node.targets
                 if isinstance(t, ast.Name)}
        for name in ("_SELECT_XRT_ROWS", "_LOCK_XRT_ROW"):
            assert "_XRT_IDENTITY_COLUMN" in names[name] and "_XRT_PARENT_COLUMN" not in names[name], name
        for name in ("_SELECT_DEVICE_SET", "_INSERT_DEVICE", "_STAMP_DEVICE", "_DELETE_DEVICE"):
            assert "_XRT_PARENT_COLUMN" in names[name] and "_XRT_IDENTITY_COLUMN" not in names[name], name

    def test_every_sql_constant_text_is_unchanged(self):
        vt = DELIVERY_DEVICE_VALUE_TABLE
        assert vt == "RTTreatedPlanDetailsXRT_DeliveryDevice"
        xrt, xrt_id = "RTTreatedPlanDetailsXRT", "RTTreatedPlanDetailsXRTId"
        expected = {
            "_SELECT_XRT_ROWS": f"SELECT {xrt_id} FROM {xrt} WHERE RTTreatedPlanId = ?",
            "_LOCK_XRT_ROW": f"SELECT {xrt_id} FROM {xrt} WITH (UPDLOCK, HOLDLOCK) WHERE {xrt_id} = ?",
            "_SELECT_DEVICE_SET": f"SELECT DeliveryDeviceId FROM {vt} WHERE {xrt_id} = ?",
            "_INSERT_DEVICE": f"INSERT INTO {vt} ({xrt_id}, DeliveryDeviceId, HistoryUser) VALUES (?, ?, ?)",
            "_STAMP_DEVICE": f"UPDATE {vt} SET HistoryUser = ? WHERE {xrt_id} = ? AND DeliveryDeviceId = ?",
            "_DELETE_DEVICE": f"DELETE FROM {vt} WHERE {xrt_id} = ? AND DeliveryDeviceId = ?",
        }
        assert {name: getattr(ingest_writer, name) for name in expected} == expected


def _write(path: Path, *elements: dict) -> Path:
    path.write_text(json.dumps(list(elements)), encoding="utf-8", newline="")
    return path


def _rename_step(tmp_path: Path) -> str:
    """A synthetic step that renames table P to R; P has the multi-coded Plan attribute (a value table)."""
    def table(name: str) -> dict:
        return _ke(name, "O3_1", [_coded(f"{name}_Plan", "O3_1_1", multi=True), _coded(f"{name}_Kind", "O3_1_2")])

    old_path, new_path = _write(tmp_path / "SYN_OLD.json", table(P)), _write(tmp_path / "SYN_NEW.json", table(R))
    decisions = {"version": 1, "from": {"file": old_path.name, "sha256": sha256_of(old_path)},
                 "to": {"file": new_path.name, "sha256": sha256_of(new_path)},
                 "renames": {"tables": [{"from": P, "to": R, "decision": "rename", "reason": "SYNTHETIC reason"}],
                             "columns": []},
                 "toggles": [], "type_changes": [], "removals": [], "backfills": []}
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        validated = load_decisions(decisions, tmp_path)
        return migration_script(validated, canonical_build_flags(), schemas_dir=tmp_path)


class TestMigrationSite:
    def test_the_rename_and_the_guard_columns_are_the_function_output(self, tmp_path):
        script = _rename_step(tmp_path)
        old, new = value_table_name(P, "PlanId"), value_table_name(R, "PlanId")
        old_column, new_column = value_table_parent_column(P), value_table_parent_column(R)
        assert f"EXEC @rc = sp_rename '[dbo].[{new}].[{old_column}]', '{new_column}', N'COLUMN';" in script
        assert f"('{old}', '{old_column}', 'int', NULL, NULL, NULL, 0)" in script  # the guard column of the value table
        assert f"('{old}', NULL, NULL, NULL, NULL, NULL, NULL)" in script  # and its table-level row

    def test_the_source_of_each_script_site_calls_the_function(self):
        builder = mssql_script._Builder
        for method in ("_plan", "_rename_value_table"):
            source = _function_source(getattr(builder, method))
            assert "value_table_parent_column" in _called_names(source), method
        plan = _function_source(builder._plan)
        assert "value_table_parent_column(parent)" in plan and 'f"{parent}Id"' not in plan
        rename = _function_source(builder._rename_value_table)
        assert 'f"{old_parent}Id"' not in rename and 'f"{new_parent}Id"' not in rename

    def test_the_table_identity_sites_are_not_value_table_users(self):
        plan = _function_source(mssql_script._Builder._plan)
        assert 'f"{old_name}Id"' in plan  # a table's own identity column: another concept (W3 split)


class TestPrimaryKeySite:
    def test_the_script_names_the_pk_as_the_creator_does(self):
        creator = _creator(_MSSQL, "SYNTHETIC_Elem")
        assert mssql_script._Builder._object_names(creator.table_name)[2] == creator.primary_key_name
        assert mssql_script._Builder._object_names(creator.table_name) == (
            creator.table_name, f"{creator.table_name}History", creator.primary_key_name)

    def test_object_names_calls_the_shared_function(self):
        source = _function_source(mssql_script._Builder._object_names)
        assert "value_table_primary_key_name" in _called_names(source)

    def test_no_string_in_the_script_module_builds_pk(self):
        tree = ast.parse((_SRC / "migrations" / "mssql_script.py").read_text(encoding="utf-8"))
        assert [s for s in _string_constants(tree) if "PK_" in s] == []

    def test_the_helper_finds_a_pk_literal(self):
        tree = ast.parse('def f():\n    """PK_ in a docstring"""\n    return f"PK_{x}"\n')
        assert _string_constants(tree) == ["PK_"]


class TestIdentitySplit:
    @pytest.mark.parametrize("server", _SERVERS)
    @pytest.mark.parametrize("parent", ["SYNTHETIC_Elem", XRT_TABLE, LONG_PARENT])
    def test_the_parents_identity_column_equals_the_value_table_parent_column(self, server, parent):
        identity = get_dialect(server).identity_column(parent).split()[0].strip('"[]')
        assert identity == get_dialect(server).identifier(value_table_parent_column(parent)).strip('"[]')

    def test_the_two_names_are_equal_on_mssql_for_a_synthetic_parent_and_the_xrt_table(self):
        for parent in ("SYNTHETIC_Elem", XRT_TABLE):
            assert get_dialect(_MSSQL).identity_column(parent).split()[0] == value_table_parent_column(parent)
        assert ingest_writer._XRT_IDENTITY_COLUMN == ingest_writer._XRT_PARENT_COLUMN


def _forbidden_test_imports(source: str) -> list[str]:
    """The imports of a ``tests`` module other than exactly ``tests.schema_builders`` (the shared builders)."""
    shared, found = "tests.schema_builders", []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            found += [a.name for a in node.names if a.name.split(".")[0] == "tests" and a.name != shared]
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            if node.level == 1:  # this module sits in tests/, so `.x` is `tests.x`
                module = f"tests.{module}" if module else "tests"
            elif node.level > 1:
                found.append("." * node.level + module)
                continue
            if module.split(".")[0] != "tests":
                continue
            if module == "tests":
                found += [f"tests.{a.name}" for a in node.names if f"tests.{a.name}" != shared]
            elif module != shared:
                found.append(module)
    return found


def test_the_module_reads_no_other_test_module():
    # the detection first, on small sources: every other tests module is found, the shared builders are not
    for rejected in ("from tests.test_x import _attr", "from tests import test_x", "import tests.test_x",
                     "import tests.test_x as other", "from tests import schema_builders, test_x",
                     "from tests.helpers import _attr", "from . import test_x", "from .test_x import _attr",
                     "from . import schema_builders, test_x", "from .. import tests"):
        assert _forbidden_test_imports(rejected), rejected
    for allowed in ("from tests.schema_builders import _attr, _ke", "from tests import schema_builders",
                    "import tests.schema_builders", "import json\nfrom pathlib import Path",
                    "from . import schema_builders", "from .schema_builders import _attr"):
        assert _forbidden_test_imports(allowed) == [], allowed
    source = Path(__file__).read_text(encoding="utf-8")
    assert _forbidden_test_imports(source) == []
    assert "from tests.schema_builders import _attr, _ke" in source
