from unittest.mock import MagicMock

import pytest

from helpers.enums import SupportedSQLServers
from helpers.validate_sql_server_type import check_sql_server_type
from sql.data_model_to_sql.attribute_to_column import AttributeToSQLColumn
from sql.data_model_to_sql.foreign_keys import ForeignKeysConstraints
from sql.data_model_to_sql.relationship_to_column import ChildRelationshipToColumn
from sql.data_model_to_sql.table_generator import SQLTable


class TestCheckSQLServerType:
    def test_mssql_is_valid(self):
        assert check_sql_server_type(SupportedSQLServers.MSSQL) is True

    def test_psql_is_valid(self):
        assert check_sql_server_type(SupportedSQLServers.PSQL) is True

    def test_invalid_string_raises_value_error(self):
        with pytest.raises(ValueError):
            check_sql_server_type("MySQL")

    def test_invalid_int_raises_value_error(self):
        with pytest.raises(ValueError):
            check_sql_server_type(99)

    def test_none_raises_value_error(self):
        with pytest.raises(ValueError):
            check_sql_server_type(None)



class TestGeneratorsShareTheServerTypeError:
    """Every DDL generator rejects an unknown server type with check_sql_server_type's message (#48)."""

    @pytest.mark.parametrize("build", [
        SQLTable,
        lambda bad: AttributeToSQLColumn(MagicMock(), False, bad),
        lambda bad: ChildRelationshipToColumn(MagicMock(), bad),
        lambda bad: ForeignKeysConstraints(MagicMock(), bad),
    ], ids=["SQLTable", "AttributeToSQLColumn", "ChildRelationshipToColumn", "ForeignKeysConstraints"])
    def test_unknown_server_type_raises_the_shared_message(self, build):
        with pytest.raises(ValueError, match="Provided SQL server MySQL is not supported"):
            build("MySQL")
