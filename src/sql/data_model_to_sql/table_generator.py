"""SQL table generators for O3 key elements, standard value lists, and custom tables."""
from __future__ import annotations

from typing import TYPE_CHECKING

from helpers.enums import SupportedSQLServers
from helpers.string_helpers import leave_only_letters_numbers_or_underscore
from helpers.validate_sql_server_type import check_sql_server_type
from sql.column_spec import ColumnSpec, render_column
from sql.data_model_to_sql.attribute_to_column import AttributeToSQLColumn
from sql.data_model_to_sql.relationship_to_column import ChildRelationshipToColumn
from sql.dialect import SQLDialect
from sql.dialects import get_dialect

if TYPE_CHECKING:
    from base.o3_key_element import O3KeyElement
    from base.o3_standard_value import O3StandardValue


class SQLTable:
    """
    The base SQL table class that contains the base properties
    and attributes to use to create the SQL command.
    """

    def __init__(self, sql_server_type: SupportedSQLServers | SQLDialect):
        """
        Instantiates a new instance of the SQLTable class.

        Parameters
        ----------
        sql_server_type: SupportedSQLServers | SQLDialect
            the SQL server type to use, or a pre-built SQLDialect instance
        """

        if isinstance(sql_server_type, SQLDialect):
            self.dialect = sql_server_type
            if self.dialect.name == "MSSQL":
                self.sql_server_type = SupportedSQLServers.MSSQL
            elif self.dialect.name == "PSQL":
                self.sql_server_type = SupportedSQLServers.PSQL
            else:
                raise ValueError(
                    f"Unknown dialect name: {self.dialect.name!r}. "
                    f"Expected 'MSSQL' or 'PSQL'."
                )
        else:
            check_sql_server_type(sql_server_type)
            self.sql_server_type = sql_server_type
            self.dialect = get_dialect(sql_server_type)

        self.table_name = None
        self.columns = []

    @property
    def table_prefix(self) -> str:
        """
        The table creation prefix which includes the command to create table
        with its table name

        Returns
        -------
            str
                the table creation prefix
        """
        return f'CREATE TABLE {self.dialect.identifier(self.table_name)}'

    @property
    def table_suffix(self) -> str:
        """
        The table creation suffix. For MSSQL this will add the "WITH (SYSTEM VERSIONING ...);" command. For
        PSQL, a semicolon followed by the <T>History table and its history triggers (#44).

        Returns
        -------
            str
                the table creation suffix
        """
        return self.dialect.table_suffix(self.table_name)

    @property
    def identity_column(self) -> str:
        """
        Generates the identity column for the table using the table name and SQL type

        Returns
        -------
            str
                the identity column of the table as "{self.table_name}Id
        """
        return self.dialect.identity_column(self.table_name)

    @property
    def history_timestamp_column(self) -> str:
        """
        Generates the history timestamp column for the table using the SQL type

        Returns
        -------
            str
                for MSSQL, the columns ValidFrom, ValidTo, and PERIOD FOR SYSTEM_TIME are generated. For PSQL,
                a single column of "HistoryDateTime" is generated.
        """
        return self.dialect.history_timestamp_columns()

    @property
    def history_user_column(self) -> str:
        """
        The history user column creation text to store the user who last modified the row.

        Returns
        -------
            str
                the column to store the last user who modified the data
        """
        return self.dialect.history_user_column()


class KeyElementTableCreator(SQLTable):
    """
    The class that creates a SQL table for an O3 Key Element.
    """

    def __init__(self, sql_server_type: SupportedSQLServers, key_element: O3KeyElement,
                 phi_allowed: bool = False):
        """
        The instantiation of the Key Element Table Creator class that takes the Key Element and SQL type to use
        as the basis.

        Parameters
        ----------
        sql_server_type: SupportedSQLServers
            the SQL server type to use
        key_element: O3KeyElement
            the O3 Key Element to use
        phi_allowed: bool
            the flag to identify if the system is allowed to store PHI or not
        """
        super().__init__(sql_server_type)

        self.key_element = key_element
        self.phi_allowed = phi_allowed
        self.table_name = leave_only_letters_numbers_or_underscore(self.key_element.string_code)

    def _create_attribute_columns(self) -> None:
        """
        Creates instances of the Attribute to SQL Column class for each attribute in the
        key element.

        Returns
        -------
            None
        """
        for column in self._attribute_columns():
            if not column.is_multi_coded:  # a multi-coded attribute lives in its value table (#270)
                self.columns.append(column)

    def _attribute_columns(self) -> list[AttributeToSQLColumn]:
        """
        One ``AttributeToSQLColumn`` per attribute of the key element, in attribute order, multi-coded included.
        """
        return [AttributeToSQLColumn(attribute, self.phi_allowed, self.sql_server_type)
                for attribute in self.key_element.list_attributes]

    @property
    def multi_coded_attributes(self) -> list[AttributeToSQLColumn]:
        """
        The key element's multi-coded attributes (``is_multi_coded``), in attribute order, as the column objects the
        table leaves out. Each has the column name, ``column_spec`` and ``required`` the value table and the writers
        use. Computed per call, never cached.

        Returns
        -------
        list[AttributeToSQLColumn]
            the attributes stored in value tables
        """
        return [column for column in self._attribute_columns() if column.is_multi_coded]

    def value_table_creators(self) -> list[ValueTableCreator]:
        """
        One ``ValueTableCreator`` per multi-coded attribute, in attribute order.

        Returns
        -------
        list[ValueTableCreator]
            the value tables of this key element
        """
        return [ValueTableCreator(self.sql_server_type, self.table_name, column)
                for column in self.multi_coded_attributes]

    def _create_foreign_key_columns(self) -> None:
        """
        Create instances of the Foreign Key Column class for each relationship in the
        key element.

        Returns
        -------
            None
        """
        for this_rel in self.key_element.child_of_relationships:
            _col_sql = ChildRelationshipToColumn(this_rel, self.sql_server_type)
            self.columns.append(_col_sql)

    def _create_columns(self) -> None:
        """
        Create the columns for the given Key Element

        Returns
        -------
            None
        """
        self._create_foreign_key_columns()
        self._create_attribute_columns()

    def sql_table(self) -> str:
        """
        Using the data provided by the Key Element, Attributes, and Relationships,
        generates the text to allow the creation of the SQL table

        Returns
        -------
            str
                the table creation text that contains all columns that should be stored
        """
        if len(self.columns) == 0:
            self._create_columns()

        _column_sql_text = [x.column_creation_text for x in self.columns]
        _column_sql_text.insert(0, self.identity_column)
        _column_sql_text.append(self.history_user_column)
        _column_sql_text.append(self.history_timestamp_column)
        _joined_field_list = ",\n".join(_column_sql_text)
        _text = f'{self.table_prefix} (\n{_joined_field_list}\n)\n{self.table_suffix}\n'
        return _text


class CustomTable(SQLTable):
    """
    A SQL table defined by static column definitions rather than O3 key elements.

    Serves as the base class for tables with manually specified columns,
    such as standard value lookup tables and patient identifier mapping tables.
    """

    def __init__(self, sql_server_type: SupportedSQLServers, title: str, static_columns: dict[str, str]):
        super().__init__(sql_server_type)
        self.table_name = leave_only_letters_numbers_or_underscore(title)
        self.static_columns = static_columns

    def sql_table(self) -> str:
        """
        The SQL command text to generate the table on a server.

        Returns
        -------
            str
                the full SQL command text to generate the table for the standard value lists including inserting
                the appropriate values
        """
        _field_list = self.columns
        _joined_field_list = ", \n".join(_field_list)
        _text = f'{self.table_prefix} (\n{_joined_field_list}\n)\n{self.table_suffix}\n'

        return _text


class ValueTableCreator(CustomTable):
    """
    The value table of one multi-coded attribute (#270 D3): one row per (parent row, code).

    The table is named by ``foreign_keys.value_table_name`` and holds ``<Parent>Id INT NOT NULL`` (``INTEGER`` on
    PostgreSQL: the dialect's integer type, as for relationship columns; the name comes from
    ``foreign_keys.value_table_parent_column``), the attribute's own column (``varchar(32)`` / ``text``, NOT NULL, the
    same name the column had in the parent), ``HistoryUser`` and the dialect's history columns, with a primary key
    ``PK_<table>`` (``foreign_keys.value_table_primary_key_name``) on the two id columns. It has no identity
    column. History comes from ``table_suffix`` (MSSQL system versioning, the PostgreSQL ``<T>History`` block), as for
    every generated table. Its two foreign keys (to the parent and to ``StandardValuesLookup``) are separate
    statements: ``foreign_keys.parent_foreign_key_text`` and ``CodedForeignKey``.
    """

    def __init__(self, sql_server_type: SupportedSQLServers, parent_table_name: str, column: AttributeToSQLColumn):
        """
        Parameters
        ----------
        sql_server_type: SupportedSQLServers
            the SQL server type to use
        parent_table_name: str
            the unquoted table name of the attribute's key element (``KeyElementTableCreator.table_name``)
        column: AttributeToSQLColumn
            the attribute's column object; it must be coded (``is_coded``)

        Raises
        ------
        ValueError
            if the attribute is not coded, or its column has the name of the parent id column
        """
        # imported here: foreign_keys imports this module (KeyElementTableCreator)
        from sql.data_model_to_sql.foreign_keys import (
            value_table_name,
            value_table_parent_column,
            value_table_primary_key_name,
        )

        if not column.is_coded:
            raise ValueError(f"Attribute '{column.attribute.string_code}' is not coded and has no value table")
        parent_id = value_table_parent_column(parent_table_name)
        value_column = column.column_name
        if value_column.lower() == parent_id.lower():
            raise ValueError(f"The value table of attribute '{column.attribute.string_code}' would have two columns "
                             f"named {parent_id}")
        dialect = get_dialect(sql_server_type)
        static_columns = {
            "parent_id": render_column(ColumnSpec(parent_id, dialect.integer_type.upper(), nullable=False), dialect),
            "value": render_column(ColumnSpec(value_column, column.column_spec.sql_type, nullable=False), dialect),
        }
        super().__init__(sql_server_type, value_table_name(parent_table_name, value_column), static_columns)

        self.parent_table_name = parent_table_name
        self.column = column
        self.column_name = value_column
        self.parent_id_column = parent_id
        self.primary_key_name = value_table_primary_key_name(self.table_name, sql_server_type)
        _id = dialect.identifier
        self.static_columns["primary_key"] = (f"CONSTRAINT {_id(self.primary_key_name)} "
                                              f"PRIMARY KEY ({_id(parent_id)}, {_id(value_column)})")
        self.columns = [self.static_columns["parent_id"],
                        self.static_columns["value"],
                        self.history_user_column,
                        self.history_timestamp_column,
                        self.static_columns["primary_key"]]


def distinct_standard_values(items: list[O3StandardValue]) -> list[O3StandardValue]:
    """
    One standard value per NumericCode (#20): the rows of a standard value list table or of the lookup.

    A value repeated in (attribute string code, value name, numeric code) is the same row listed twice (O3_20250128 lists
    one value of DiagStaging_Histology twice) and is kept once, at its first position. A NumericCode shared by values
    that differ in attribute or value name cannot be one row and raises. Codes compare as the table stores them, after
    ``leave_only_letters_numbers_or_underscore``.

    Parameters
    ----------
    items: list[O3StandardValue]
        the standard values, in output order

    Returns
    -------
        list[O3StandardValue]
            the values with repeated rows dropped, order otherwise unchanged

    Raises
    ------
    ValueError
        if one NumericCode is used by values that differ in attribute string code or value name; the message names
        the code and the two attribute string codes (one, when only the value name differs), never a value name
    """
    seen: dict[str, tuple[str, str]] = {}
    distinct: list[O3StandardValue] = []
    for item in items:
        code = leave_only_letters_numbers_or_underscore(str(item.numeric_code))
        identity = (item.attribute.string_code, item.value_name)
        if code not in seen:
            seen[code] = identity
            distinct.append(item)
            continue
        first = seen[code]
        if first == identity:
            continue
        where = (f"two value names under attribute {first[0]}" if first[0] == identity[0]
                 else f"attributes {first[0]} and {identity[0]}")
        raise ValueError(f"NumericCode {code} is used by more than one standard value ({where}); a code must name one "
                         f"(attribute, value name) pair, because the table keeps one row per NumericCode")
    return distinct


class StandardListTableCreator(CustomTable):
    """
    Base class to create Standard List tables
    """

    def __init__(self, sql_server_type: SupportedSQLServers, title: str, items: list[O3StandardValue],
                 unique_constraint_name: str | None = None, index_name: str | None = None):
        """
        Instantiates a new Standard List Table Creator class used for generating a table for the standard value lists

        Parameters
        ----------
        sql_server_type: SupportedSQLServers
            the SQL server type to use
        title: str
            the table name
        items: list[O3StandardValue]
            the items to include in the table; a row repeated in (attribute string code, value name, numeric code)
            is kept once, and a NumericCode used by different values raises ValueError (``distinct_standard_values``)
        unique_constraint_name: str | None
            name of the unique constraint on NumericCode; defaults to ``AK_<table>_NumericCode`` so that
            constraint names stay unique when one table is built per standard value list
        index_name: str | None
            name of the NumericCode index emitted by ``insert_commands``; defaults to
            ``IX_<table>_NumericCode``
        """

        table_name = leave_only_letters_numbers_or_underscore(title)
        dialect = get_dialect(sql_server_type)
        if unique_constraint_name is None:
            unique_constraint_name = f"AK_{table_name}_NumericCode"
        if index_name is None:
            index_name = f"IX_{table_name}_NumericCode"

        static_columns = {
            "key_element": f"KeyElement {dialect.string_type_short(256)} NOT NULL",
            "attribute": f"Attribute {dialect.string_type_short(256)} NOT NULL",
            # the raw O3 value name (#19), Unicode so no label is narrowed to the database code page (#255)
            "standard_value_item": f"StandardValueItemName {dialect.unicode_string_type_short(1024)} NOT NULL",
            "numeric_code": f"NumericCode {dialect.string_type_short(32)} NOT NULL",
            "active_flag": f"ActiveFlag {dialect.boolean_type} NOT NULL {dialect.boolean_default_true}",
            "unique_constraint": dialect.unique_constraint(unique_constraint_name, "NumericCode"),
            "index": dialect.create_index(
                index_name, table_name,
                "NumericCode", ["KeyElement", "Attribute"],
            ),
        }

        super().__init__(sql_server_type, title, static_columns)

        self.items = distinct_standard_values(items)  # one row per NumericCode, or the build fails here (#20)
        self.index_name = index_name
        self.columns = [self.identity_column,
                        self.static_columns["key_element"],
                        self.static_columns["attribute"],
                        self.static_columns["standard_value_item"],
                        self.static_columns["numeric_code"],
                        self.static_columns["active_flag"],
                        self.history_user_column,
                        self.history_timestamp_column,
                        self.static_columns["unique_constraint"]
                        ]

    def insert_commands(self, batch_size: int = 100) -> list[str]:
        """
        Generates multi-row insert commands for the standard value list items,
        batched into groups for efficiency.

        Parameters
        ----------
        batch_size: int
            the number of rows per INSERT statement (default 100)

        Returns
        -------
            list[str]
                the commands used to insert values into the table
        """
        _commands = [self.static_columns["index"]]

        _rows = []
        for x in self.items:
            _ke_code = leave_only_letters_numbers_or_underscore(x.key_element.string_code)
            _attr_code = leave_only_letters_numbers_or_underscore(x.attribute.string_code)
            _value_name = self.dialect.string_literal(x.value_name)
            _numeric_code = leave_only_letters_numbers_or_underscore(str(x.numeric_code))
            _rows.append(f"('{_ke_code}', '{_attr_code}', {_value_name}, "
                         f"'{_numeric_code}', 'db_creation')")

        _insert_prefix = (f"INSERT INTO {self.dialect.identifier(self.table_name)} (KeyElement, Attribute, "
                          f"StandardValueItemName, NumericCode, HistoryUser) VALUES\n")

        for i in range(0, len(_rows), batch_size):
            _batch = _rows[i:i + batch_size]
            _commands.append(_insert_prefix + ",\n".join(_batch) + ";\n")

        _commands.append("\n")
        return _commands


class LookupTableCreator(StandardListTableCreator):
    """
    An inherited class that generates a single lookup table for all standard value lists.
    """

    def __init__(self, sql_server_type: SupportedSQLServers, items: list[O3StandardValue]):
        """
        Instantiates a new Lookup Table class used for generating a table for the standard value lists

        Parameters
        ----------
        sql_server_type: SupportedSQLServers
            the SQL server type to use
        items: list[O3StandardValue]
            the items to include in the table
        """
        # legacy names, kept so existing databases and the DDL goldens are unchanged (#45)
        super().__init__(sql_server_type, "StandardValuesLookup", items,
                         unique_constraint_name="AK_NumericCode",
                         index_name="IX_StandardValueLookup_NumericCode")


class PatientIdentifierHash(CustomTable):
    """
    Table for mapping patient identifiers to anonymized values.

    The MRNHash column stores a hashed representation of the MRN.
    The MRN must be hashed at the application layer before insertion
    into this table — plaintext MRNs must never be stored.
    """

    def __init__(self, sql_server_type: SupportedSQLServers, table_name: str):
        """
        Instantiates a new Patient Identifier Hash Table Creator class used for generating
        a table for the mapping MRN hashes to different anonymized values

        Parameters
        ----------
        sql_server_type: SupportedSQLServers
            the SQL server type to use
        table_name: str
            the table name
        """

        dialect = get_dialect(sql_server_type)

        static_columns = {
            "PatientId": f"PatientId {dialect.integer_type} NOT NULL",
            "MRNHash": f"MRNHash {dialect.string_type} NOT NULL",
            "AnonPatID": f"AnonPatID {dialect.string_type} NOT NULL",
            "SetName": f"SetName {dialect.string_type} NOT NULL",
        }

        super().__init__(sql_server_type, table_name, static_columns)

        self.columns = [self.identity_column,
                        self.static_columns["PatientId"],
                        self.static_columns["MRNHash"],
                        self.static_columns["AnonPatID"],
                        self.static_columns["SetName"],
                        self.history_user_column,
                        self.history_timestamp_column,
                        ]
        _id = self.dialect.identifier
        self.foreign_key_name = f"fk_{self.table_name}_Patient"
        self.foreign_key = (f'ALTER TABLE {_id(self.table_name)} '
                            f'ADD CONSTRAINT {_id(self.foreign_key_name)} '
                            f'FOREIGN KEY (PatientId) REFERENCES Patient (PatientId) '
                            f'ON DELETE {self.dialect.on_delete_restrict} ON UPDATE {self.dialect.on_update};')


if __name__ == "__main__":
    pass
