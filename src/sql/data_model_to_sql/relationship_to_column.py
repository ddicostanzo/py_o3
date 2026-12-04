"""Mapping of O3 relationships to SQL foreign key column definitions."""
from __future__ import annotations

from typing import TYPE_CHECKING

from helpers.enums import SupportedSQLServers
from helpers.string_helpers import leave_only_letters_numbers_or_underscore
from helpers.validate_sql_server_type import check_sql_server_type
from sql.column_spec import ColumnSpec, render_column
from sql.dialects import get_dialect

if TYPE_CHECKING:
    from base.o3_relationship import O3Relationship


class ChildRelationshipToColumn:
    """
    The Child Relationship column adds the primary key from the predicate element to the subject element's table.

    The column is ``<PredicateElement>Id``, an integer, NOT NULL.
    """

    def __init__(self, relationship: O3Relationship, sql_server_type: SupportedSQLServers):
        """
        Instantiates a child relationship column using the relationship and SQL server type.

        Parameters
        ----------
        relationship : O3Relationship
            the relationship to create the column from
        sql_server_type : SupportedSQLServers
            the SQL server type
        """
        check_sql_server_type(sql_server_type)

        self.relationship = relationship
        self.sql_server_type = sql_server_type
        self.dialect = get_dialect(sql_server_type)

    @property
    def column_spec(self) -> ColumnSpec:
        """
        The column as structured data.

        Returns
        -------
        ColumnSpec
            Name ``<predicate element>Id`` with special characters removed, type ``INT`` (MSSQL) or ``INTEGER``
            (PSQL), NOT NULL, no default.
        """
        name = f"{leave_only_letters_numbers_or_underscore(self.relationship.predicate_element)}Id"
        return ColumnSpec(name, self.dialect.integer_type.upper(), nullable=False)

    @property
    def column_creation_text(self) -> str:
        """
        The SQL column definition, rendered from ``column_spec``.

        Returns
        -------
        str
            e.g. ``PatientId INT NOT NULL``
        """
        return render_column(self.column_spec, self.dialect)


if __name__ == "__main__":
    pass
