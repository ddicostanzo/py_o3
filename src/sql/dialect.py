"""Protocol definitions for SQL dialect and column generator interfaces."""
from __future__ import annotations

from typing import TYPE_CHECKING, Protocol, runtime_checkable

if TYPE_CHECKING:
    from sql.column_spec import ColumnSpec


@runtime_checkable
class SQLDialect(Protocol):
    """
    Protocol defining the interface for SQL dialect implementations.

    Each dialect provides type mappings, column definitions, and SQL syntax
    specific to a particular SQL server type (e.g., MSSQL, PostgreSQL).
    """

    @property
    def name(self) -> str:
        """The name of the SQL dialect (e.g., 'MSSQL', 'PSQL')."""
        ...

    type_map: dict[str, str]
    """Mapping of O3 data types to SQL column types for this dialect."""

    @property
    def string_type(self) -> str:
        """The SQL string type for this dialect (e.g., 'varchar(max)', 'text')."""
        ...

    @property
    def integer_type(self) -> str:
        """The SQL integer type for this dialect (e.g., 'int', 'integer')."""
        ...

    @property
    def boolean_type(self) -> str:
        """The SQL boolean type for this dialect (e.g., 'bit', 'boolean')."""
        ...

    def quote_identifier(self, name: str) -> str:
        """
        Quote an identifier only when it is a reserved word of this dialect.

        Matching is case-insensitive against a pinned reserved-keyword set. MSSQL quotes as ``[name]``, PSQL as
        ``"name"``. Any other identifier is returned unchanged.

        Parameters
        ----------
        name : str
            the whole identifier (table, column or constraint name)

        Returns
        -------
        str
            the quoted identifier if reserved, otherwise ``name``
        """
        ...

    def identifier(self, name: str) -> str:
        """
        The identifier as emitted for a logical name; every table, column, index and constraint name in the DDL
        goes through this, so all references to one name agree.

        PSQL shortens a name over 63 bytes to its first bytes, ``_`` and 8 hex digits of its SHA-256 (PostgreSQL
        would otherwise silently truncate it, #80), then quotes reserved words. MSSQL only quotes reserved words.

        Parameters
        ----------
        name : str
            the logical (unquoted) name

        Returns
        -------
        str
            the identifier to write into the DDL
        """
        ...

    def string_literal(self, value: str) -> str:
        """
        A SQL string literal for ``value``, escaped for this dialect.

        Single quotes are doubled. MSSQL output is pure ASCII: anything outside printable ASCII is spliced in with
        ``NCHAR`` (an expression in parentheses in that case). PSQL emits a standard SQL literal (backslashes are
        literal under ``standard_conforming_strings``, the default) and passes non-ASCII through, since the DDL file
        is UTF-8.

        Parameters
        ----------
        value : str
            the text to render, verbatim

        Returns
        -------
        str
            the literal, ready to place in a VALUES list
        """
        ...

    def identity_column(self, table_name: str) -> str:
        """
        Generate the identity/primary key column definition for a table.

        Parameters
        ----------
        table_name : str
            the name of the table

        Returns
        -------
        str
            the identity column definition
        """
        ...

    def history_timestamp_columns(self) -> str:
        """
        Generate the history timestamp column(s) definition.

        Returns
        -------
        str
            the history timestamp column(s) definition
        """
        ...

    def history_user_column(self) -> str:
        """
        Generate the history user column definition.

        Returns
        -------
        str
            the history user column definition
        """
        ...

    def utc_now_column(self, name: str) -> str:
        """
        Generate a NOT NULL column that defaults to the current UTC instant when a row is inserted.

        Parameters
        ----------
        name : str
            the column name

        Returns
        -------
        str
            the column definition, e.g. ``AppliedAt datetime2 NOT NULL DEFAULT SYSUTCDATETIME()`` for MSSQL
        """
        ...

    def history_preamble(self) -> str:
        """
        Generate the shared objects the history mechanism needs, emitted once before the first table.

        Returns
        -------
        str
            for PSQL, the history trigger functions (#44); for MSSQL, an empty string
        """
        ...

    def table_suffix(self, table_name: str) -> str:
        """
        Generate the table creation suffix.

        Parameters
        ----------
        table_name : str
            the name of the table

        Returns
        -------
        str
            the table creation suffix: for MSSQL the SYSTEM_VERSIONING clause; for PSQL ";" followed by the
            <T>History table and the history triggers
        """
        ...

    def string_type_short(self, max_length: int = 256) -> str:
        """
        A bounded string type for columns with known maximum lengths.

        For MSSQL this returns varchar(max_length), for PSQL this returns text
        (PostgreSQL does not benefit from bounded varchar).

        Parameters
        ----------
        max_length : int
            the maximum character length (used by MSSQL, ignored by PSQL)

        Returns
        -------
        str
            the bounded string type
        """
        ...

    def unicode_string_type_short(self, max_length: int = 256) -> str:
        """
        A bounded string type that keeps every Unicode character (#255).

        For MSSQL this returns nvarchar(max_length): a ``string_literal`` with ``NCHAR`` parts outside the database
        code page would become ``?`` in varchar. For PSQL this returns text (the database encoding is UTF-8).

        Parameters
        ----------
        max_length : int
            the maximum character length (used by MSSQL, ignored by PSQL)

        Returns
        -------
        str
            the bounded Unicode string type
        """
        ...

    def unique_constraint(self, constraint_name: str, column: str) -> str:
        """
        Generate a UNIQUE constraint clause for a CREATE TABLE statement.

        Parameters
        ----------
        constraint_name : str
            the constraint name (used by MSSQL, ignored by PSQL)
        column : str
            the column to constrain

        Returns
        -------
        str
            the unique constraint clause
        """
        ...

    def create_index(self, index_name: str, table_name: str, column: str,
                     include_columns: list[str]) -> str:
        """
        Generate a CREATE INDEX statement.

        Parameters
        ----------
        index_name : str
            the index name
        table_name : str
            the table to index
        column : str
            the indexed column
        include_columns : list[str]
            columns to include in the index; an empty list adds no INCLUDE clause

        Returns
        -------
        str
            the CREATE INDEX statement
        """
        ...

    @property
    def boolean_default_true(self) -> str:
        """
        The SQL literal for a boolean TRUE default value.

        MSSQL uses ``DEFAULT 1`` (bit type), PostgreSQL uses ``DEFAULT TRUE``.

        Returns
        -------
        str
            the DEFAULT clause for a boolean true value
        """
        ...

    @property
    def on_delete_restrict(self) -> str:
        """
        The ON DELETE action equivalent to RESTRICT for this dialect.

        MSSQL does not support RESTRICT; use NO ACTION instead (semantically equivalent).
        PostgreSQL supports RESTRICT directly.

        Returns
        -------
        str
            the ON DELETE clause
        """
        ...

    @property
    def on_update(self) -> str:
        """
        The ON UPDATE action for generated foreign keys.

        MSSQL rejects CASCADE where a table has more than one cascade path (Msg 1785), so it uses NO ACTION.
        PostgreSQL uses CASCADE.

        Returns
        -------
        str
            the ON UPDATE clause
        """
        ...


@runtime_checkable
class ColumnGenerator(Protocol):
    """
    Protocol for objects that generate an O3 table column.

    Satisfied by AttributeToSQLColumn and ChildRelationshipToColumn. ``column_spec``
    is the structured column (read by the migration snapshot); ``column_creation_text``
    is rendered from it.
    """

    @property
    def column_spec(self) -> ColumnSpec:
        """The column as structured data (name, type text, nullability, default)."""
        ...

    @property
    def column_creation_text(self) -> str:
        """The SQL column definition text, rendered from ``column_spec``."""
        ...


if __name__ == "__main__":
    pass
