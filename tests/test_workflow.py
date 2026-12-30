"""Tests for the workflow orchestration functions in api/workflow.py."""
import hashlib
import json
import os
import tempfile
import warnings
from unittest.mock import MagicMock, patch

import pytest

from api.workflow import (
    canonical_build_flags,
    create_individual_standard_value_tables,
    create_key_element_tables,
    create_model,
    create_standard_value_lookup_table,
    create_tables,
    ddl_commands,
    foreign_key_constraints,
    o3_schema_version_table,
    write_sql_to_text,
)
from helpers.enums import SupportedSQLServers
from sql.dialects import get_dialect
from sql.owned_tables import aria_source_key_create
from tests.schema_builders import _attr, _ke


def _mock_relationship(subject="Patient", category="ChildElement-Of", predicate="Diagnosis"):
    rel = MagicMock()
    rel.subject_element = subject
    rel.relationship_category = category
    rel.predicate_element = predicate
    return rel


def _mock_key_element(name="Patient", string_code="Patient", attributes=None,
                      relationships=None, child_of_relationships=None):
    ke = MagicMock()
    ke.key_element_name = name
    ke.string_code = string_code
    ke.list_attributes = attributes or []
    ke.relationships = relationships or []
    ke.child_of_relationships = child_of_relationships or []
    return ke


def _mock_model(key_elements=None, standard_value_lists=None):
    model = MagicMock()
    model.key_elements = key_elements or {}
    model.standard_value_lists = standard_value_lists or {}
    return model


class TestCreateKeyElementTables:
    def test_returns_dict_with_table_names(self):
        ke = _mock_key_element(name="Patient", string_code="Patient")
        model = _mock_model(key_elements={"Patient": ke})

        with patch("api.workflow.KeyElementTableCreator") as mock_creator:
            mock_creator.return_value.sql_table.return_value = "CREATE TABLE Patient (...)"
            result = create_key_element_tables(model, SupportedSQLServers.MSSQL, phi_allowed=True)

        assert "Patient" in result
        assert result["Patient"] == "CREATE TABLE Patient (...)"

    def test_creates_table_for_each_key_element(self):
        ke1 = _mock_key_element(name="Patient")
        ke2 = _mock_key_element(name="Diagnosis")
        model = _mock_model(key_elements={"Patient": ke1, "Diagnosis": ke2})

        with patch("api.workflow.KeyElementTableCreator") as mock_creator:
            mock_creator.return_value.sql_table.return_value = "SQL"
            result = create_key_element_tables(model, SupportedSQLServers.PSQL, phi_allowed=False)

        assert len(result) == 2
        assert mock_creator.call_count == 2

    def test_empty_model_returns_empty_dict(self):
        model = _mock_model(key_elements={})
        result = create_key_element_tables(model, SupportedSQLServers.MSSQL, phi_allowed=False)
        assert result == {}


class TestCreateTables:
    def test_delegates_to_create_key_element_tables(self):
        ke = _mock_key_element(name="Patient")
        model = _mock_model(key_elements={"Patient": ke})

        with patch("api.workflow.KeyElementTableCreator") as mock_creator:
            mock_creator.return_value.sql_table.return_value = "SQL"
            result = create_tables(model, SupportedSQLServers.MSSQL, phi_allowed=True)

        assert "Patient" in result


class TestCreateIndividualStandardValueTables:
    def test_creates_table_per_standard_value_list(self):
        sv1 = [MagicMock()]
        sv2 = [MagicMock()]
        model = _mock_model(standard_value_lists={("Patient", "Patient_Gender"): sv1,
                                                  ("Tumor", "Tumor_Laterality"): sv2})

        with patch("api.workflow.StandardListTableCreator") as mock_creator:
            # distinct names per table, as the real creator gives, for the PSQL name check (#80)
            mock_creator.side_effect = lambda _server, name, _items: MagicMock(
                table_name=name, index_name=f"IX_{name}_NumericCode", **{"sql_table.return_value": "SQL"})
            result = create_individual_standard_value_tables(model, SupportedSQLServers.PSQL)

        assert sorted(result) == ["Patient_Gender", "Tumor_Laterality"]  # named by attribute string code (#40)

    def test_empty_standard_values_returns_empty(self):
        model = _mock_model(standard_value_lists={})
        result = create_individual_standard_value_tables(model, SupportedSQLServers.MSSQL)
        assert result == {}


class TestCreateStandardValueLookupTable:
    def test_returns_lookup_table_creator(self):
        sv = [MagicMock(), MagicMock()]
        model = _mock_model(standard_value_lists={("Patient", "Patient_Gender"): sv})

        with patch("api.workflow.LookupTableCreator") as mock_creator:
            mock_creator.return_value = MagicMock()
            result = create_standard_value_lookup_table(model, SupportedSQLServers.MSSQL)

        assert result is mock_creator.return_value

    def test_passes_all_standard_values(self):
        sv1 = [MagicMock(), MagicMock()]
        sv2 = [MagicMock()]
        model = _mock_model(standard_value_lists={("KE", "KE_A"): sv1, ("KE", "KE_B"): sv2})

        with patch("api.workflow.LookupTableCreator") as mock_creator:
            create_standard_value_lookup_table(model, SupportedSQLServers.PSQL)

        args = mock_creator.call_args
        assert len(args[0][1]) == 3  # All items flattened


class TestForeignKeyConstraints:
    def test_generates_constraint_per_child_relationship(self):
        rel1 = _mock_relationship()
        rel2 = _mock_relationship(subject="Treatment", predicate="Patient")
        ke = _mock_key_element(child_of_relationships=[rel1, rel2])
        model = _mock_model(key_elements={"Patient": ke})

        with patch("api.workflow.ForeignKeysConstraints") as mock_fk:
            mock_fk.return_value.column_creation_text = "ALTER TABLE ..."
            result = foreign_key_constraints(model, SupportedSQLServers.MSSQL)

        assert len(result) == 2
        assert mock_fk.call_count == 2

    def test_no_child_relationships_returns_empty(self):
        ke = _mock_key_element(child_of_relationships=[])
        model = _mock_model(key_elements={"Patient": ke})

        result = foreign_key_constraints(model, SupportedSQLServers.PSQL)
        assert result == []


class TestWriteSqlToText:
    def test_writes_commands_to_file(self):
        with tempfile.NamedTemporaryFile(mode='w', suffix='.sql', delete=False) as f:
            path = f.name

        try:
            write_sql_to_text(path, ["CREATE TABLE t1;\n", "CREATE TABLE t2;\n"], write_mode='w')
            with open(path) as f:
                content = f.read()
            assert "CREATE TABLE t1;" in content
            assert "CREATE TABLE t2;" in content
        finally:
            os.unlink(path)

    def test_append_mode_adds_to_existing(self):
        with tempfile.NamedTemporaryFile(mode='w', suffix='.sql', delete=False) as f:
            f.write("-- existing\n")
            path = f.name

        try:
            write_sql_to_text(path, ["-- appended\n"], write_mode='a')
            with open(path) as f:
                content = f.read()
            assert "-- existing" in content
            assert "-- appended" in content
        finally:
            os.unlink(path)

    def test_default_mode_is_append(self):
        with tempfile.NamedTemporaryFile(mode='w', suffix='.sql', delete=False) as f:
            f.write("-- first\n")
            path = f.name

        try:
            write_sql_to_text(path, ["-- second\n"])
            with open(path) as f:
                content = f.read()
            assert "-- first" in content
            assert "-- second" in content
        finally:
            os.unlink(path)

    def test_writes_lf_line_endings_on_every_os(self, tmp_path):
        out = tmp_path / "out.sql"
        write_sql_to_text(str(out), ["CREATE TABLE t1;\n"], write_mode="w")
        write_sql_to_text(str(out), ["CREATE TABLE t2;\n"], write_mode="a")
        assert out.read_bytes() == b"CREATE TABLE t1;\nCREATE TABLE t2;\n"

    def test_append_refuses_a_file_that_is_not_utf8(self, tmp_path):
        out = tmp_path / "legacy.sql"
        out.write_bytes("-- café\n".encode("cp1252"))
        with pytest.raises(ValueError, match="not valid UTF-8"):
            write_sql_to_text(str(out), ["-- next\n"], write_mode="a")
        assert out.read_bytes() == "-- café\n".encode("cp1252")  # untouched

    def test_append_to_utf8_file_still_works(self, tmp_path):
        out = tmp_path / "ok.sql"
        out.write_bytes("-- café\n".encode())
        write_sql_to_text(str(out), ["-- next\n"], write_mode="a")
        assert out.read_bytes() == "-- café\n-- next\n".encode()

    def test_append_creates_a_missing_file(self, tmp_path):
        out = tmp_path / "new.sql"
        write_sql_to_text(str(out), ["-- first\n"], write_mode="a")
        assert out.read_bytes() == b"-- first\n"


class TestWriteSqlToTextValidation:
    def test_rejects_read_mode(self):
        with pytest.raises(ValueError, match="write_mode must be 'w' or 'a'"):
            write_sql_to_text("/tmp/test.sql", ["SELECT 1;"], write_mode='r')

    def test_rejects_arbitrary_mode(self):
        with pytest.raises(ValueError, match="write_mode must be 'w' or 'a'"):
            write_sql_to_text("/tmp/test.sql", ["SELECT 1;"], write_mode='rb')


_SCHEMA_PATH = os.path.join(
    os.path.dirname(__file__), '..', 'src', 'Resources', 'O3_20250128.json'
)


class TestCreateModel:
    @pytest.mark.skipif(
        not os.path.exists(_SCHEMA_PATH),
        reason="Schema file O3_20250128.json not available in Resources/"
    )
    def test_create_model_with_valid_json(self):
        model = create_model(_SCHEMA_PATH, clean=True)
        assert len(model.key_elements) > 0

    def test_create_model_file_not_found(self):
        with pytest.raises(FileNotFoundError):
            create_model("/nonexistent/path/schema.json", clean=False)


_MSSQL_CREATE = (
    "CREATE TABLE O3SchemaVersion (O3SchemaVersionId INT IDENTITY(1, 1) NOT NULL PRIMARY KEY, "
    "SchemaFile nvarchar(256) NOT NULL, SchemaSha256 char(64) NOT NULL, BuildFlags varchar(256) NOT NULL, "
    "AppliedAt datetime2 NOT NULL DEFAULT SYSUTCDATETIME());\n"
)
_PSQL_CREATE = (
    "CREATE TABLE O3SchemaVersion (O3SchemaVersionId SERIAL PRIMARY KEY, "
    "SchemaFile text NOT NULL, SchemaSha256 char(64) NOT NULL, BuildFlags text NOT NULL, "
    "AppliedAt timestamptz NOT NULL DEFAULT CURRENT_TIMESTAMP);\n"
)


class TestO3SchemaVersionTable:
    @pytest.mark.parametrize("server, create", [
        (SupportedSQLServers.MSSQL, _MSSQL_CREATE),
        (SupportedSQLServers.PSQL, _PSQL_CREATE),
    ])
    def test_exact_ddl_text(self, tmp_path, server, create):
        schema = tmp_path / "FAKE_o3.json"
        schema.write_bytes(b"synthetic bytes\r\n")
        sha = hashlib.sha256(b"synthetic bytes\r\n").hexdigest()

        result = o3_schema_version_table(str(schema), server, "clean,include_lookup")

        assert result == [
            create,
            "INSERT INTO O3SchemaVersion (SchemaFile, SchemaSha256, BuildFlags) "
            f"VALUES ('FAKE_o3.json', '{sha}', 'clean,include_lookup');\n",
        ]

    def test_plain_table_without_versioning_or_fk(self, tmp_path):
        schema = tmp_path / "FAKE_o3.json"
        schema.write_bytes(b"{}")
        for server in SupportedSQLServers:
            create = o3_schema_version_table(str(schema), server, "")[0]
            assert "SYSTEM_VERSIONING" not in create
            assert "FOREIGN KEY" not in create and "REFERENCES" not in create

    def test_single_quote_in_basename_is_doubled(self, tmp_path):
        schema = tmp_path / "FAKE_o3'x.json"
        schema.write_bytes(b"{}")

        insert = o3_schema_version_table(str(schema), SupportedSQLServers.MSSQL, "")[1]

        assert "VALUES ('FAKE_o3''x.json', " in insert

    def test_mssql_schema_file_literal_is_unicode_and_ascii(self, tmp_path):
        # SchemaFile is nvarchar on MSSQL (#21): non-ASCII is spliced in with NCHAR, so the DDL stays pure ASCII
        schema = tmp_path / "FAKE_o3_é.json"
        schema.write_bytes(b"{}")

        insert = o3_schema_version_table(str(schema), SupportedSQLServers.MSSQL, "")[1]

        assert "VALUES ((N'FAKE_o3_' + NCHAR(233) + N'.json'), '" in insert
        assert insert.isascii()

    def test_psql_schema_file_literal_passes_non_ascii_through(self, tmp_path):
        schema = tmp_path / "FAKE_o3_é.json"
        schema.write_bytes(b"{}")

        insert = o3_schema_version_table(str(schema), SupportedSQLServers.PSQL, "")[1]

        assert "VALUES ('FAKE_o3_é.json', '" in insert

    def test_mssql_dollar_paren_in_basename_is_split(self, tmp_path):
        # sqlcmd substitutes $(name) even inside a string literal (#255)
        schema = tmp_path / "FAKE_$(x).json"
        schema.write_bytes(b"{}")

        insert = o3_schema_version_table(str(schema), SupportedSQLServers.MSSQL, "")[1]

        assert "$(" not in insert
        assert "VALUES ((N'FAKE_$' + N'(x).json'), '" in insert

    @pytest.mark.parametrize("server", list(SupportedSQLServers))
    def test_literals_come_from_the_dialect(self, tmp_path, server):
        schema = tmp_path / "FAKE_o3'é.json"
        schema.write_bytes(b"{}")
        dialect = get_dialect(server)

        insert = o3_schema_version_table(str(schema), server, "clean,include_lookup")[1]

        assert insert.startswith(f"INSERT INTO O3SchemaVersion (SchemaFile, SchemaSha256, BuildFlags) "
                                 f"VALUES ({dialect.string_literal(schema.name)}, '")
        assert insert.endswith(f", {dialect.string_literal('clean,include_lookup')});\n")

    def test_basename_only_and_lowercase_hash(self, tmp_path):
        schema = tmp_path / "FAKE_dir" / "FAKE_o3.json"
        schema.parent.mkdir()
        schema.write_bytes(b"{}")

        insert = o3_schema_version_table(str(schema), SupportedSQLServers.PSQL, "")[1]

        assert "('FAKE_o3.json', '" in insert and "FAKE_dir" not in insert
        sha = insert.split(", '")[1].split("'")[0]
        assert sha == sha.lower() and len(sha) == 64


class TestCanonicalBuildFlags:
    def test_the_lookup_flag_is_always_set(self):
        assert canonical_build_flags() == "include_lookup"
        assert canonical_build_flags(include_lookup=False) == "include_lookup"  # deprecated argument, ignored

    def test_all_flags_sorted_without_spaces(self):
        assert canonical_build_flags(
            phi_allowed=True, include_patient_hash=True, clean=True
        ) == "clean,include_lookup,include_patient_hash,phi_allowed"

    @pytest.mark.parametrize("kwargs, expected", [
        ({"phi_allowed": True}, "include_lookup,phi_allowed"),
        ({"include_lookup": False, "phi_allowed": True}, "include_lookup,phi_allowed"),
        ({"clean": True, "include_patient_hash": True}, "clean,include_lookup,include_patient_hash"),
    ])
    def test_subsets(self, kwargs, expected):
        assert canonical_build_flags(**kwargs) == expected

    def test_flags_are_keyword_only(self):
        with pytest.raises(TypeError):
            canonical_build_flags(True)  # type: ignore[misc]


_FIXED_2026 = os.path.join(os.path.dirname(__file__), '..', 'src', 'Resources', 'O3_20261106_Fixed.json')


class TestAriaSourceKeyInDDL:
    @pytest.mark.parametrize("server", list(SupportedSQLServers))
    @pytest.mark.parametrize("flags", [{}, {"clean": True, "phi_allowed": True,
                                            "include_patient_hash": True}], ids=["no-flags", "all-flags"])
    def test_emitted_exactly_once_before_the_schema_version(self, server, flags):
        model = create_model(_FIXED_2026, clean=flags.get("clean", False))

        commands = ddl_commands(model, server, _FIXED_2026, **flags)

        create = aria_source_key_create(server)
        assert commands.count(create) == 1
        assert "".join(commands).count("CREATE TABLE AriaSourceKey ") == 1
        assert commands[commands.index(create) + 1].startswith("CREATE TABLE O3SchemaVersion")


class TestRelationshipChecks:
    """A foreign key to a table that is not built is refused; a relationship row that is ignored is warned about."""

    @staticmethod
    def _model(tmp_path, child_parents=("SynParent",), rows=()):
        """SynParent and SynChild; ``rows`` are extra (subject, category, predicate) rows of SynChild."""
        child = _ke("SynChild", "K2", [_attr("SynChild_Name", "A2")], parents=child_parents)
        child["list_relationships"] += [
            {"SubjectElement": s, "RelationshipCategory": c, "PredicateElement": p, "Cardinality": "ManyToOne"}
            for s, c, p in rows]
        path = tmp_path / "SYNTHETIC_O3.json"
        path.write_text(json.dumps([_ke("SynParent", "K1", [_attr("SynParent_Name", "A1")]), child]), encoding="utf-8")
        return create_model(str(path), clean=False), str(path)

    @pytest.mark.parametrize("server", list(SupportedSQLServers))
    def test_a_parent_that_is_not_a_key_element_is_refused(self, tmp_path, server):
        model, path = self._model(tmp_path, child_parents=("SynParent", "SynGone"))

        with pytest.raises(ValueError, match="SynChild -> SynGone") as err:
            ddl_commands(model, server, path)

        assert "_Fixed" in str(err.value)
        assert "SynParent" not in str(err.value)

    def test_every_missing_parent_is_named_once(self, tmp_path):
        model, path = self._model(tmp_path, child_parents=("SynGone", "SynLost", "SynGone"))

        with pytest.raises(ValueError, match="SynChild -> SynGone, SynChild -> SynLost;"):
            ddl_commands(model, SupportedSQLServers.MSSQL, path)

    def test_a_row_that_names_neither_side_warns_and_makes_no_foreign_key(self, tmp_path):
        model, path = self._model(tmp_path, rows=[("SynOther", "ChildElement-Of", "SynParent")])

        with pytest.warns(UserWarning, match="SynChild.*SynOther -> SynParent"):
            ddl = "".join(ddl_commands(model, SupportedSQLServers.MSSQL, path))

        assert "fk_SynOther" not in ddl

    @pytest.mark.parametrize("row", [
        ("SynOther", "InstanceAssociated-with", "SynGone"),  # not a ChildElement-Of row
        ("SynParent", "ChildElement-Of", "SynChild"),  # listed on the parent side
    ])
    def test_other_rows_are_silent(self, tmp_path, row):
        model, path = self._model(tmp_path, rows=[row])

        with warnings.catch_warnings():
            warnings.simplefilter("error")
            ddl_commands(model, SupportedSQLServers.MSSQL, path)

    @pytest.mark.parametrize("clean", [False, True], ids=["raw", "clean"])
    def test_the_raw_2026_release_is_refused(self, clean):
        path = _FIXED_2026.replace("_Fixed", "")
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")  # --clean warns about data types
            model = create_model(path, clean=clean)

            with pytest.raises(ValueError, match="DiagnosisAndStaging.*O3Measurement -> An O3 Key Element|"
                                                 "O3Measurement -> An O3 Key Element.*DiagnosisAndStaging"):
                ddl_commands(model, SupportedSQLServers.MSSQL, path)


def test_a_schema_with_raw_utf8_text_is_read_as_utf8(tmp_path):
    element = _ke("SynParent", "K1", [_attr("SynParent_Name", "A1")])
    element["keyelementdetail"]["Definition"] = "dose \u2265 1 Gy"
    path = tmp_path / "SYNTHETIC_O3.json"
    path.write_text(json.dumps([element], ensure_ascii=False), encoding="utf-8")

    (key_element,) = create_model(str(path), clean=False).key_elements.values()

    assert key_element.definition == "dose \u2265 1 Gy"
