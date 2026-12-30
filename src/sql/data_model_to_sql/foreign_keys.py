"""Foreign key constraint generation from O3 relationships."""
from __future__ import annotations

from typing import TYPE_CHECKING

from helpers.enums import SupportedSQLServers
from helpers.string_helpers import leave_only_letters_numbers_or_underscore
from helpers.validate_sql_server_type import check_sql_server_type
from sql.data_model_to_sql.attribute_to_column import AttributeToSQLColumn
from sql.data_model_to_sql.table_generator import KeyElementTableCreator
from sql.dialects import get_dialect

if TYPE_CHECKING:
    from api.data_model import O3DataModel
    from base.o3_relationship import O3Relationship

LOOKUP_TABLE_NAME = "StandardValuesLookup"
LOOKUP_KEY_COLUMN = "NumericCode"
# SQL Server cannot MERGE into a table that more than 253 foreign keys reference (Msg 10927); --refresh-lookup MERGEs.
MSSQL_MAX_LOOKUP_FOREIGN_KEYS = 253


class ForeignKeysConstraints:
    """
    The class to instantiate foreign keys constraints.
    """

    def __init__(self, relationship: O3Relationship, sql_server_type: SupportedSQLServers,
                 on_delete: str | None = None):
        """
        Instantiate foreign keys constraints from an O3 relationship.

        Parameters
        ----------
        relationship: O3Relationship
            the relationship to create the foriegn keys constraints
        sql_server_type: SupportedSQLServers
            the SQL server type to generate the commands
        on_delete: str | None
            the ON DELETE action to use; defaults to the dialect's restrict equivalent
        """
        check_sql_server_type(sql_server_type)

        dialect = get_dialect(sql_server_type)
        self._relationship = relationship
        self.sql_server_type = sql_server_type
        self._on_delete = on_delete if on_delete is not None else dialect.on_delete_restrict
        self._on_update = dialect.on_update
        self._quote = dialect.identifier  # shortens (PSQL, #80) and quotes reserved words
        self.subject_element = relationship.subject_element
        self.subject_table_name = leave_only_letters_numbers_or_underscore(relationship.subject_element)
        self.predicate_element = relationship.predicate_element
        self.predicate_table_name = leave_only_letters_numbers_or_underscore(self.predicate_element)
        self.relationship_category = relationship.relationship_category
        self.cardinality = relationship.cardinality
        self.fk_name = f'fk_{self.subject_table_name}_{self.predicate_table_name}'

    def __command_prefix(self) -> str:
        """
        The prefix of the command including the alter table with appropriate table name and adding the constraint

        Returns
        -------
            str
                the command prefix
        """
        return f"ALTER TABLE {self._quote(self.subject_table_name)} ADD CONSTRAINT {self._quote(self.fk_name)}"

    def __command_body(self) -> str:
        """
        The body of the command including the predicate element table name and primary key to be included in this
        table.

        Returns
        -------
            str
                the command body
        """
        _pk = self._quote(f"{self.predicate_table_name}Id")
        return (f"FOREIGN KEY ({_pk}) "
                f"REFERENCES {self._quote(self.predicate_table_name)} ({_pk})")

    def __command_suffix(self) -> str:
        """
        The SQL command suffix including the update and delete action commands.

        Returns
        -------
            str
                the SQL command suffix
        """
        return f"ON DELETE {self._on_delete} ON UPDATE {self._on_update}"

    @property
    def column_creation_text(self) -> str:
        """
        The full SQL command that has compiled the prefix, body, and suffix into a single statement.

        Returns
        -------
            str
                the SQL command
        """
        return f"{self.__command_prefix()} {self.__command_body()} {self.__command_suffix()};\n"


def foreign_key_columns(model: O3DataModel) -> list[tuple[str, str]]:
    """
    The (table, column) pair of every relationship foreign key, in key element then relationship order.

    Parameters
    ----------
    model: O3DataModel
        the data model

    Returns
    -------
    list[tuple[str, str]]
        unquoted names; the column is ``<parent table>Id``
    """
    return [(leave_only_letters_numbers_or_underscore(rel.subject_element),
             f"{leave_only_letters_numbers_or_underscore(rel.predicate_element)}Id")
            for ke in model.key_elements.values() for rel in ke.child_of_relationships]


def foreign_key_index_name(table_name: str, column_name: str, sql_server_type: SupportedSQLServers) -> str:
    """
    The name of the index on a foreign key column, as emitted in the DDL: ``IX_<table>_<column>``.

    Neither server indexes a foreign key column by itself. On PostgreSQL a name over 63 bytes is shortened by the
    dialect (#80). The one place the name is built.

    Parameters
    ----------
    table_name: str
        the unquoted table name
    column_name: str
        the unquoted foreign key column name
    sql_server_type: SupportedSQLServers
        the SQL server type

    Returns
    -------
    str
        the unquoted index name as emitted
    """
    check_sql_server_type(sql_server_type)
    return get_dialect(sql_server_type).identifier(f"IX_{table_name}_{column_name}").strip('"[]')


def foreign_key_index_text(table_name: str, column_name: str, sql_server_type: SupportedSQLServers) -> str:
    """
    The CREATE INDEX statement for one foreign key column.

    Parameters
    ----------
    table_name: str
        the unquoted table name
    column_name: str
        the unquoted foreign key column name
    sql_server_type: SupportedSQLServers
        the SQL server type

    Returns
    -------
    str
        the SQL command
    """
    dialect = get_dialect(sql_server_type)
    return dialect.create_index(foreign_key_index_name(table_name, column_name, sql_server_type), table_name,
                                dialect.identifier(column_name), [])


def coded_columns(model: O3DataModel, sql_server_type: SupportedSQLServers,
                  phi_allowed: bool = False) -> list[tuple[str, str]]:
    """
    The (table, column) pair of every coded column, in key element then attribute order.

    A multi-coded attribute (``is_multi_coded``, #270) is stored in a value table, so its pair is (value table, value
    column), named by ``value_table_name``, in the attribute's own position. The 253-reference check, the PostgreSQL
    FK-name checks and the migration counts all read this one list.

    A column is coded when ``AttributeToSQLColumn.is_coded`` says so (``base.o3_standard_value.is_coded``): the same
    predicate that gives it the ``varchar(32)`` type, so the foreign keys and the column types cannot disagree. The
    ``Id`` name suffix is the broader naming predicate (``has_standard_values``): a column whose list holds only
    placeholders keeps the suffix but is not coded and has no foreign key (#258).

    Parameters
    ----------
    model: O3DataModel
        the data model to read
    sql_server_type: SupportedSQLServers
        the SQL server type (names are the same on both; the argument builds the column objects)
    phi_allowed: bool
        the PHI flag; it changes nullability only, never which columns are coded

    Returns
    -------
    list[tuple[str, str]]
        the unquoted table name and the unquoted column name of each coded column
    """
    pairs = []
    for key_element in model.key_elements.values():
        table_name = KeyElementTableCreator(sql_server_type, key_element, phi_allowed).table_name
        for attribute in key_element.list_attributes:
            column = AttributeToSQLColumn(attribute, phi_allowed, sql_server_type)
            if column.is_multi_coded:
                pairs.append((value_table_name(table_name, column.column_name), column.column_name))
            elif column.is_coded:
                pairs.append((table_name, column.column_name))
    return pairs


def coded_foreign_key_name(table_name: str, column_name: str, sql_server_type: SupportedSQLServers) -> str:
    """
    The name of the foreign key from a coded column to ``StandardValuesLookup (NumericCode)``, as emitted in the DDL.

    ``fk_<table>_<column>``; on PostgreSQL a name over 63 bytes is shortened by the dialect (#80), so the shortened form
    is the one in the DDL. PostgreSQL folds an unquoted name to lower case when it stores it, so compare catalog names
    case-insensitively. Everything that names one of these constraints (the DDL, the collision check, the migrations,
    the tests) must call this function and never rebuild the name from the table and column.

    Parameters
    ----------
    table_name: str
        the unquoted table name
    column_name: str
        the unquoted coded column name
    sql_server_type: SupportedSQLServers
        the SQL server type

    Returns
    -------
    str
        the unquoted constraint name as emitted, at most 63 bytes on PostgreSQL
    """
    check_sql_server_type(sql_server_type)
    return get_dialect(sql_server_type).identifier(f"fk_{table_name}_{column_name}").strip('"[]')


def value_table_name(parent_table: str, column: str) -> str:
    """
    The name of the value table of a multi-coded attribute: ``<ParentTable>_<column without the trailing Id>``.

    ``Patient``, ``RaceId`` gives ``Patient_Race``. This is the one place the name is built (#270 D3).

    Parameters
    ----------
    parent_table: str
        the unquoted parent table name
    column: str
        the unquoted coded column name of the attribute; it must end with ``Id`` (a coded attribute has standard
        values, which give the ``Id`` suffix)

    Returns
    -------
    str
        the unquoted value table name

    Raises
    ------
    ValueError
        if the column does not end with ``Id`` (the message names the column)
    """
    if not column.endswith("Id"):
        raise ValueError(f"The column '{column}' of table '{parent_table}' does not end with 'Id', so it has no "
                         f"value table name")
    return f"{parent_table}_{column[:-2]}"


def value_table_parent_column(parent_table: str) -> str:
    """
    The name of a value table's parent-id column: ``<ParentTable>Id``.

    The value table's foreign key references the parent's identity column, so the two names are equal by design
    (``SQLDialect.identity_column`` names the identity). They are still two concepts: callers that mean the value
    table's own column use this function, and callers that mean the parent's identity use the identity rule. This is
    the one place the parent-id column name is built (#272 W3).

    Parameters
    ----------
    parent_table: str
        the unquoted parent table name

    Returns
    -------
    str
        the unquoted parent-id column name
    """
    return f"{parent_table}Id"


def value_table_primary_key_name(table_name: str, sql_server_type: SupportedSQLServers) -> str:
    """
    The name of a value table's primary key: ``PK_<table>``, through the dialect's identifier rule.

    On PostgreSQL a name over 63 bytes is shortened by the dialect (#80); on SQL Server the name is as written. The
    one place the name is built; the DDL (``ValueTableCreator``) and the migration script both call it (#272 M3).

    Parameters
    ----------
    table_name: str
        the unquoted value table name (see ``value_table_name``)
    sql_server_type: SupportedSQLServers
        the SQL server type

    Returns
    -------
    str
        the unquoted constraint name as emitted
    """
    check_sql_server_type(sql_server_type)
    return get_dialect(sql_server_type).identifier(f"PK_{table_name}").strip('"[]')


def parent_foreign_key_name(value_table: str, parent_table: str, sql_server_type: SupportedSQLServers) -> str:
    """
    The name of the foreign key from a value table to its parent table, as emitted in the DDL.

    ``fk_<value table>_<parent table>``, following the relationship-FK convention above; on PostgreSQL a name over 63
    bytes is shortened by the dialect (#80). The one place the name is built (#270 D3).

    Parameters
    ----------
    value_table: str
        the unquoted value table name (see ``value_table_name``)
    parent_table: str
        the unquoted parent table name
    sql_server_type: SupportedSQLServers
        the SQL server type

    Returns
    -------
    str
        the unquoted constraint name as emitted
    """
    check_sql_server_type(sql_server_type)
    return get_dialect(sql_server_type).identifier(f"fk_{value_table}_{parent_table}").strip('"[]')


def _identity_column_name(table_name: str, sql_server_type: SupportedSQLServers) -> str:
    """The unquoted identity column of a key element table, read from the dialect's identity rule."""
    return get_dialect(sql_server_type).identity_column(table_name).split()[0].strip('"[]')


def parent_foreign_key_text(value_table: str, parent_table: str, sql_server_type: SupportedSQLServers) -> str:
    """
    The ALTER TABLE statement that adds a value table's foreign key to its parent table's identity column.

    ON DELETE and ON UPDATE are literally NO ACTION on both dialects, unlike the relationship foreign keys' PostgreSQL
    RESTRICT and CASCADE: a cascade fails on SQL Server with Msg 1785, and identity keys never update (#270 D3).

    Parameters
    ----------
    value_table: str
        the unquoted value table name (see ``value_table_name``)
    parent_table: str
        the unquoted parent table name
    sql_server_type: SupportedSQLServers
        the SQL server type

    Returns
    -------
    str
        the statement, named by ``parent_foreign_key_name``, ending in ``; and a newline``
    """
    q = get_dialect(sql_server_type).identifier
    name = parent_foreign_key_name(value_table, parent_table, sql_server_type)
    # the FK column is the value table's own parent-id column; the referenced column is the parent's identity
    column = q(value_table_parent_column(parent_table))
    identity = q(_identity_column_name(parent_table, sql_server_type))
    return (f"ALTER TABLE {q(value_table)} ADD CONSTRAINT {q(name)} FOREIGN KEY ({column}) "
            f"REFERENCES {q(parent_table)} ({identity}) ON DELETE NO ACTION ON UPDATE NO ACTION;\n")


def check_lookup_foreign_key_limit(count: int, sql_server_type: SupportedSQLServers) -> None:
    """
    Refuse an SQL Server build in which more than 253 foreign keys would reference ``StandardValuesLookup``

    SQL Server does not support MERGE on a table that more than 253 foreign keys reference, and ``py-o3 migrate
    --refresh-lookup`` (and every migration step) MERGEs into the lookup. PostgreSQL has no such limit.

    Parameters
    ----------
    count: int
        the number of foreign keys that reference the lookup
    sql_server_type: SupportedSQLServers
        the SQL server type

    Raises
    ------
    ValueError
        on SQL Server when ``count`` is over the limit
    """
    check_sql_server_type(sql_server_type)
    if sql_server_type is SupportedSQLServers.MSSQL and count > MSSQL_MAX_LOOKUP_FOREIGN_KEYS:
        raise ValueError(f"{count} foreign keys would reference {LOOKUP_TABLE_NAME}, but SQL Server does not support "
                         f"MERGE on a table referenced by more than {MSSQL_MAX_LOOKUP_FOREIGN_KEYS} foreign keys and "
                         f"the lookup refresh uses MERGE; reduce the number of coded columns")


class CodedForeignKey:
    """
    The foreign key from one coded column to ``StandardValuesLookup (NumericCode)``.
    """

    def __init__(self, table_name: str, column_name: str, sql_server_type: SupportedSQLServers):
        """
        Parameters
        ----------
        table_name: str
            the unquoted table name
        column_name: str
            the unquoted coded column name
        sql_server_type: SupportedSQLServers
            the SQL server type to generate the command for
        """
        check_sql_server_type(sql_server_type)
        self.sql_server_type = sql_server_type
        self.table_name = table_name
        self.column_name = column_name
        self.fk_name = coded_foreign_key_name(table_name, column_name, sql_server_type)

    @property
    def column_creation_text(self) -> str:
        """
        The full ALTER TABLE statement. ON DELETE and ON UPDATE are NO ACTION on both dialects: a lookup row is
        deactivated, never deleted or renumbered.

        Returns
        -------
            str
                the SQL command
        """
        q = get_dialect(self.sql_server_type).identifier
        return (f"ALTER TABLE {q(self.table_name)} ADD CONSTRAINT {q(self.fk_name)} "
                f"FOREIGN KEY ({q(self.column_name)}) "
                f"REFERENCES {q(LOOKUP_TABLE_NAME)} ({q(LOOKUP_KEY_COLUMN)}) "
                f"ON DELETE NO ACTION ON UPDATE NO ACTION;\n")


if __name__ == '__main__':
    pass
