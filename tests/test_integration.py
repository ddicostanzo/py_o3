"""Integration tests that load the real O3 JSON schema and exercise the full pipeline."""

import json
import pathlib

import pytest

from api.data_model import O3DataModel
from api.workflow import coded_foreign_key_constraints, create_standard_value_lookup_table, ddl_commands
from helpers.enums import SupportedSQLServers
from sql.data_model_to_sql.foreign_keys import (
    ForeignKeysConstraints,
    coded_columns,
    coded_foreign_key_name,
)
from sql.data_model_to_sql.table_generator import (
    KeyElementTableCreator,
    StandardListTableCreator,
)
from sql.dialects import get_dialect

_JSON_PATH = pathlib.Path(__file__).parent.parent / 'src' / 'Resources' / 'O3_20250128_Fixed.json'


@pytest.fixture(scope="module")
def model():
    """Load the real O3 data model with cleaning enabled."""
    return O3DataModel(str(_JSON_PATH), clean=True)


class TestModelParsing:
    """Verify the data model parses the JSON without exceptions."""

    def test_key_elements_non_empty(self, model):
        assert len(model.key_elements) > 0

    def test_key_elements_have_names(self, model):
        for name, ke in model.key_elements.items():
            assert name == ke.key_element_name

    def test_all_key_elements_have_string_codes(self, model):
        for ke in model.key_elements.values():
            assert ke.string_code is not None
            assert len(ke.string_code) > 0

    def test_string_code_index_populated(self, model):
        assert len(model.key_elements_by_string_code) == len(model.key_elements)

    def test_string_code_index_maps_correctly(self, model):
        for code, ke in model.key_elements_by_string_code.items():
            assert code == ke.string_code

    def test_string_code_lookup_finds_patient(self, model):
        assert "Patient" in model.key_elements_by_string_code
        assert model.key_elements_by_string_code["Patient"].key_element_name == "Patient"

    def test_patient_key_element_exists(self, model):
        assert "Patient" in model.key_elements

    def test_attributes_exist_on_key_elements(self, model):
        has_attrs = any(len(ke.list_attributes) > 0 for ke in model.key_elements.values())
        assert has_attrs

    def test_relationships_exist_on_key_elements(self, model):
        has_rels = any(len(ke.relationships) > 0 for ke in model.key_elements.values())
        assert has_rels

    def test_standard_value_lists_non_empty(self, model):
        assert len(model.standard_value_lists) > 0

    def test_value_data_types_non_empty(self, model):
        assert len(model.value_data_types) > 0

    def test_allow_nulls_non_empty(self, model):
        assert len(model.allow_nulls) > 0


class TestFromDict:
    """Test O3DataModel.from_dict() classmethod."""

    def test_from_dict_creates_same_key_elements(self):
        with open(_JSON_PATH) as f:
            text = f.read()
            text = text.replace('(\\u002B Other)', 'Other')
            text = text.replace('(\\u002BOther)', 'Other')
            data = json.loads(text)

        model = O3DataModel.from_dict(data, clean=True)
        assert len(model.key_elements) > 0
        assert "Patient" in model.key_elements

    def test_from_dict_string_code_index_populated(self):
        with open(_JSON_PATH) as f:
            text = f.read()
            text = text.replace('(\\u002B Other)', 'Other')
            text = text.replace('(\\u002BOther)', 'Other')
            data = json.loads(text)

        model = O3DataModel.from_dict(data, clean=True)
        assert len(model.key_elements_by_string_code) == len(model.key_elements)

    def test_from_dict_json_file_is_none(self):
        with open(_JSON_PATH) as f:
            text = f.read()
            text = text.replace('(\\u002B Other)', 'Other')
            text = text.replace('(\\u002BOther)', 'Other')
            data = json.loads(text)

        model = O3DataModel.from_dict(data)
        assert model.json_file is None


class TestMSSQLTableGeneration:
    """Generate MSSQL tables from the model and verify structure."""

    def test_create_table_for_each_key_element(self, model):
        for ke in model.key_elements.values():
            creator = KeyElementTableCreator(SupportedSQLServers.MSSQL, ke)
            sql = creator.sql_table()
            assert "CREATE TABLE" in sql
            assert creator.table_name in sql

    def test_patient_table_has_columns(self, model):
        ke = model.key_elements["Patient"]
        creator = KeyElementTableCreator(SupportedSQLServers.MSSQL, ke, phi_allowed=True)
        sql = creator.sql_table()
        assert "CREATE TABLE" in sql
        assert len(creator.columns) > 0

    def test_phi_allowed_does_not_raise(self, model):
        ke = model.key_elements["Patient"]
        creator = KeyElementTableCreator(SupportedSQLServers.MSSQL, ke, phi_allowed=True)
        sql = creator.sql_table()
        assert isinstance(sql, str)

    def test_phi_not_allowed_does_not_raise(self, model):
        ke = model.key_elements["Patient"]
        creator = KeyElementTableCreator(SupportedSQLServers.MSSQL, ke, phi_allowed=False)
        sql = creator.sql_table()
        assert isinstance(sql, str)


class TestPSQLTableGeneration:
    """Generate PSQL tables from the model and verify structure."""

    def test_create_table_for_each_key_element(self, model):
        for ke in model.key_elements.values():
            creator = KeyElementTableCreator(SupportedSQLServers.PSQL, ke)
            sql = creator.sql_table()
            assert "CREATE TABLE" in sql
            assert creator.table_name in sql

    def test_patient_table_has_columns(self, model):
        ke = model.key_elements["Patient"]
        creator = KeyElementTableCreator(SupportedSQLServers.PSQL, ke, phi_allowed=False)
        sql = creator.sql_table()
        assert "CREATE TABLE" in sql
        assert len(creator.columns) > 0


class TestForeignKeysIntegration:
    """Generate FK constraints from real relationships."""

    def test_fk_constraints_for_child_relationships(self, model):
        generated = 0
        for ke in model.key_elements.values():
            for rel in ke.child_of_relationships:
                fk = ForeignKeysConstraints(rel, SupportedSQLServers.MSSQL)
                text = fk.column_creation_text
                assert "ALTER TABLE" in text
                assert "FOREIGN KEY" in text
                assert "REFERENCES" in text
                generated += 1
        # There should be at least some child-of relationships in the model
        assert generated > 0

    def test_fk_constraints_psql(self, model):
        for ke in model.key_elements.values():
            for rel in ke.child_of_relationships:
                fk = ForeignKeysConstraints(rel, SupportedSQLServers.PSQL)
                text = fk.column_creation_text
                assert "ALTER TABLE" in text
                assert "FOREIGN KEY" in text


class TestStandardListIntegration:
    """Generate standard list and lookup tables from real data."""

    def test_standard_list_table_creation(self, model):
        for (_, name), items in model.standard_value_lists.items():
            creator = StandardListTableCreator(SupportedSQLServers.MSSQL, name, items)
            sql = creator.sql_table()
            assert "CREATE TABLE" in sql

    def test_standard_list_insert_commands(self, model):
        for (_, name), items in model.standard_value_lists.items():
            creator = StandardListTableCreator(SupportedSQLServers.MSSQL, name, items)
            inserts = creator.insert_commands()
            assert isinstance(inserts, list)
            assert len(inserts) > 0
            break  # one is enough

    def test_lookup_table_creation(self, model):
        creator = create_standard_value_lookup_table(model, SupportedSQLServers.MSSQL)
        sql = creator.sql_table()
        assert "CREATE TABLE StandardValuesLookup" in sql

    def test_lookup_table_psql(self, model):
        creator = create_standard_value_lookup_table(model, SupportedSQLServers.PSQL)
        sql = creator.sql_table()
        assert "CREATE TABLE StandardValuesLookup" in sql

    def test_lookup_insert_commands(self, model):
        creator = create_standard_value_lookup_table(model, SupportedSQLServers.MSSQL)
        inserts = creator.insert_commands()
        assert len(inserts) > 1  # index + at least one INSERT batch + trailing newline

    def test_lookup_has_one_row_per_numeric_code(self, model):
        """#20: the schema lists O3_0030070_00015 twice; the lookup holds it once, so the build loads."""
        creator = create_standard_value_lookup_table(model, SupportedSQLServers.MSSQL)
        text = "".join(creator.insert_commands())
        assert text.count("'O3_0030070_00015'") == 1
        assert len(creator.items) == 1053  # distinct codes with clean=True; the list has 1054 values


class TestCodedColumnsIntegration:
    """#253: every build holds the lookup and one foreign key per coded column (the container run loads the DDL)."""

    @pytest.mark.parametrize("sql_type", [SupportedSQLServers.MSSQL, SupportedSQLServers.PSQL])
    def test_every_coded_column_has_one_foreign_key_to_the_lookup(self, model, sql_type):
        pairs = coded_columns(model, sql_type, True)
        constraints = coded_foreign_key_constraints(model, sql_type, True)
        assert len(constraints) == len(pairs) > 100
        for (table, column), text in zip(pairs, constraints, strict=True):
            assert f"ADD CONSTRAINT {coded_foreign_key_name(table, column, sql_type)} " in text
            assert "REFERENCES StandardValuesLookup (NumericCode)" in text

    @pytest.mark.parametrize("sql_type", [SupportedSQLServers.MSSQL, SupportedSQLServers.PSQL])
    def test_the_ddl_always_includes_the_lookup_and_its_foreign_keys(self, model, sql_type):
        text = "".join(ddl_commands(model, sql_type, str(_JSON_PATH), clean=True, phi_allowed=True))
        assert "CREATE TABLE StandardValuesLookup" in text
        assert text.count("REFERENCES StandardValuesLookup (NumericCode)") == len(coded_columns(model, sql_type, True))
        assert "'clean,include_lookup,phi_allowed'" in text  # the recorded BuildFlags always name the lookup

    @pytest.mark.parametrize("sql_type", [SupportedSQLServers.MSSQL, SupportedSQLServers.PSQL])
    def test_the_curly_quote_label_is_written_as_the_models_raw_value_name(self, model, sql_type):
        """#255: O3_0030070_00026 is the one non-ASCII value name; the lookup row carries the dialect's literal of the
        model's name, unsanitized (the container run reads it back from SQL Server and PostgreSQL)."""
        (label,) = {x.value_name for values in model.standard_value_lists.values() for x in values
                    if str(x.numeric_code) == "O3_0030070_00026"}
        assert not label.isascii() and "\u201c" in label
        literal = get_dialect(sql_type).string_literal(label)
        row = f"('DiagStaging', 'DiagStaging_Histology', {literal}, 'O3_0030070_00026', 'db_creation')"
        creator = create_standard_value_lookup_table(model, sql_type)
        assert row in "".join(creator.insert_commands())
