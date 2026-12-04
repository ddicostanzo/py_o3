"""Reserved-word identifier quoting per dialect (task-04)."""
from unittest.mock import MagicMock

import pytest

from helpers.enums import SupportedSQLServers
from sql.column_spec import ColumnSpec
from sql.data_model_to_sql.attribute_to_column import AttributeToSQLColumn
from sql.data_model_to_sql.foreign_keys import ForeignKeysConstraints
from sql.data_model_to_sql.relationship_to_column import ChildRelationshipToColumn
from sql.data_model_to_sql.table_generator import KeyElementTableCreator
from sql.dialects import get_dialect

MSSQL = SupportedSQLServers.MSSQL
PSQL = SupportedSQLServers.PSQL
_QUOTED = {MSSQL: "[{}]", PSQL: '"{}"'}


def _attribute(string_code="RTTreatedPlanQAMeasurement_References", value_name="References"):
    attr = MagicMock()
    attr.string_code = string_code
    attr.value_name = value_name
    attr.value_data_type = "String"
    attr.standard_values_list = []
    attr.reference_system_for_values = None
    attr.allow_null_values = "Yes"
    return attr


def _key_element(string_code, attributes=None, relationships=None):
    ke = MagicMock()
    ke.string_code = string_code
    ke.list_attributes = attributes or []
    ke.child_of_relationships = relationships or []
    return ke


def _relationship(subject, predicate):
    rel = MagicMock()
    rel.subject_element = subject
    rel.predicate_element = predicate
    rel.relationship_category = "ChildElement-Of"
    rel.cardinality = "1:N"
    return rel


@pytest.mark.parametrize("server", [MSSQL, PSQL])
class TestQuoteIdentifier:
    def test_reserved_word_is_quoted_case_insensitively(self, server):
        d = get_dialect(server)
        for word in ("References", "REFERENCES", "references"):
            assert d.quote_identifier(word) == _QUOTED[server].format(word)

    @pytest.mark.parametrize("name", ["Value", "Parameters", "Name", "Description", "Type", "OrderId",
                                      "fk_OrderHistory_Order", "OrderHistory"])
    def test_non_reserved_is_unchanged(self, server, name):
        assert get_dialect(server).quote_identifier(name) == name


class TestDialectSpecificSets:
    def test_mssql_only_word_is_not_quoted_on_psql(self):
        # PLAN is T-SQL reserved; LIMIT is PostgreSQL reserved
        assert get_dialect(MSSQL).quote_identifier("Plan") == "[Plan]"
        assert get_dialect(PSQL).quote_identifier("Plan") == "Plan"
        assert get_dialect(PSQL).quote_identifier("Limit") == '"Limit"'
        assert get_dialect(MSSQL).quote_identifier("Limit") == "Limit"


@pytest.mark.parametrize("server", [MSSQL, PSQL])
class TestColumnQuoting:
    def test_references_column_is_quoted_but_column_name_is_not(self, server):
        col = AttributeToSQLColumn(_attribute(), False, server)
        assert col.column_name == "References"
        assert col.column_creation_text.startswith(_QUOTED[server].format("References") + " ")

    def test_non_reserved_column_unchanged(self, server):
        col = AttributeToSQLColumn(_attribute("Patient_Name", "Name"), False, server)
        assert col.column_creation_text.startswith("Name ")

    def test_fk_column_definition_quotes_reserved_only(self, server):
        assert ChildRelationshipToColumn(_relationship("Child", "Order"), server).column_creation_text.startswith(
            "OrderId ")
        # a whole-identifier match: the derived column name "<X>Id" is checked, not X
        assert ChildRelationshipToColumn(_relationship("Child", "Key"), server).column_creation_text.startswith(
            "KeyId ")


@pytest.mark.parametrize("server, sql_type", [(MSSQL, "INT"), (PSQL, "INTEGER")])
def test_child_relationship_spec(server, sql_type):
    col = ChildRelationshipToColumn(_relationship("SYNTHETICChild", "SYNTHETICParent"), server)
    assert col.column_spec == ColumnSpec("SYNTHETICParentId", sql_type, nullable=False)
    assert col.column_creation_text == f"SYNTHETICParentId {sql_type} NOT NULL"


@pytest.mark.parametrize("server", [MSSQL, PSQL])
class TestOrderKeyElement:
    def test_history_table_stays_unquoted(self, server):
        sql = KeyElementTableCreator(server, _key_element("Order")).sql_table()
        if server == MSSQL:
            assert "dbo.OrderHistory)" in sql
        else:  # #44: the history table copies the quoted table; its own name and the trigger argument stay plain
            assert 'CREATE TABLE OrderHistory (LIKE "Order");' in sql
            assert "o3_history_capture('OrderHistory')" in sql
            assert '"OrderHistory"' not in sql

    def test_create_table_quotes_table_name_only(self, server):
        q = _QUOTED[server].format("Order")
        sql = KeyElementTableCreator(server, _key_element("Order")).sql_table()
        assert f"CREATE TABLE {q} (" in sql
        assert "OrderId " in sql
        assert "[OrderId]" not in sql and '"OrderId"' not in sql

    def test_fk_to_order_quotes_references_target(self, server):
        q = _QUOTED[server].format("Order")
        text = ForeignKeysConstraints(_relationship("Child", "Order"), server).column_creation_text
        assert f"REFERENCES {q} (OrderId)" in text
        assert "ALTER TABLE Child ADD CONSTRAINT fk_Child_Order FOREIGN KEY (OrderId)" in text

    def test_fk_from_order_quotes_alter_table_subject(self, server):
        q = _QUOTED[server].format("Order")
        text = ForeignKeysConstraints(_relationship("Order", "Patient"), server).column_creation_text
        assert text.startswith(f"ALTER TABLE {q} ADD CONSTRAINT fk_Order_Patient ")
