"""Mapping of O3 attributes to SQL column definitions with data type resolution."""
from __future__ import annotations

from typing import TYPE_CHECKING

from base.o3_standard_value import has_standard_values, is_coded, is_multi_coded
from helpers.enums import SupportedSQLServers
from helpers.string_helpers import leave_only_letters_numbers_or_underscore
from helpers.validate_sql_server_type import check_sql_server_type
from sql.column_spec import ColumnSpec, render_column
from sql.dialects import get_dialect

if TYPE_CHECKING:
    from base.o3_attribute import O3Attribute

_ALWAYS_NULLABLE = {'Yes', 'True', True, 'Yes, if diagnosis is for secondary cancer',
                    'Yes, except when intervention is TURP'}
_ALWAYS_NOT_NULL = {'No'}
_NOT_NULL_DEFAULT_EQUALS = {'No, Default to EqualTo'}
# Coded columns hold an O3 NumericCode (O3_#######_#####, 16 characters); varchar(32) matches the lookup's NumericCode
# column and, unlike varchar(max), can be a foreign key to it on SQL Server.
CODED_COLUMN_LENGTH = 32
# Value names that mean "equal to" in the comparison-type lists of the O3 releases (2026: '=', 2025: 'EqualTo').
_EQUAL_TO_NAMES = {'=', 'equalto'}
# Note: "alloing" is a known typo in the upstream O3 schema; both the typo and
# the corrected spelling are included to handle either version.
_PHI_DEPENDENT = {
    # value -> (nullable when PHI allowed, nullable when PHI not allowed)
    'No for systems alloing PHI. Yes for systems not allowing PHI': (False, True),
    'No for systems allowing PHI. Yes for systems not allowing PHI': (False, True),
    'Yes for systems allowing PHI. No for systems not allowing PHI': (True, False),
}


def column_name_for(string_code: str, has_values: bool) -> str:
    """
    The DDL column name of an attribute.

    The key element prefix of the string code (everything up to the first underscore) is dropped,
    ``Id`` is appended when the attribute has standard values, and characters other than letters,
    numbers and underscores are removed. The name is never quoted; dialects quote at emission.

    The suffix is the naming predicate (``base.o3_standard_value.has_standard_values``), not the coding predicate: an
    attribute whose list holds only placeholders keeps the ``Id`` name but is not coded (``is_coded``, #258).

    Parameters
    ----------
    string_code: str
        The attribute's string code, e.g. ``Patient_MRN``.
    has_values: bool
        Whether the attribute has a non-empty standard values list (``has_standard_values``), placeholders included.

    Returns
    -------
    str
        The unquoted column name, e.g. ``MRN`` or ``SexAtBirthId``.
    """
    name = ''.join(string_code.split('_')[1:]) + ('Id' if has_values else '')
    return leave_only_letters_numbers_or_underscore(name)


class AttributeToSQLColumn:
    """
    The class that handles conversion of O3 attributes to SQL columns.
    """

    def __init__(self, attribute: O3Attribute, phi_allowed: bool, sql_server_type: SupportedSQLServers):
        """
        Instantiates the object that will convert the Attribute to a SQL column.

        Parameters
        ----------
        attribute: O3Attribute
            The Attribute to convert.
        phi_allowed: bool
            the flag for allowing PHI in the database
        sql_server_type: SupportedSQLServers
            the SQL server type
        """
        check_sql_server_type(sql_server_type)

        self.attribute = attribute
        self.allow_phi = phi_allowed
        self.sql_server = sql_server_type
        self.dialect = get_dialect(sql_server_type)
        self.column_data_type = None
        self._nullable: bool | None = None
        self._default: str | None = None
        # Priority-ordered list of data type resolution methods. Each method checks
        # a specific condition and sets self.column_data_type if matched. The first
        # method to set a non-None value wins (see __set_data_types).
        self.__set_data_type_methods = [self.__set_date_for_iso8601,
                                        self.__set_standard_values_data_type,
                                        self.__set_empty_value_types,
                                        self.__set_string_data_type,
                                        self.__set_guid_data_type,
                                        self.__set_int_data_type,
                                        self.__set_decimal_data_type,
                                        self.__set_bool_data_type,
                                        self.__set_binary_data_type,
                                        self.__set_date_data_type]
        self.__set_data_types()
        self.__set_nullable()

    @property
    def column_name(self) -> str:
        """
        The column name of this attribute
        """
        return column_name_for(self.attribute.string_code, has_standard_values(self.attribute))

    @property
    def is_coded(self) -> bool:
        """
        Whether the column stores an O3 NumericCode: ``base.o3_standard_value.is_coded`` of the attribute.

        This is the coding predicate (``varchar(32)``, the lookup FK, the ``EqualTo`` DEFAULT code). It is not the
        naming predicate: a list that holds only placeholders keeps the ``Id`` suffix and the String type but is not
        coded (#258).

        Returns
        -------
        bool
            True when at least one entry of the standard values list is not a placeholder
        """
        return is_coded(self.attribute)

    @property
    def is_multi_coded(self) -> bool:
        """
        Whether the attribute is stored in a value table instead of a column: ``base.o3_standard_value.is_multi_coded``
        of the attribute (#270). Evaluated per call, never cached.

        Returns
        -------
        bool
            True when the attribute is coded and allows more than one value
        """
        return is_multi_coded(self.attribute)

    @property
    def column_spec(self) -> ColumnSpec:
        """
        The column as structured data: unquoted name, the dialect's type text, nullability and DEFAULT.

        A coded column has the dialect's short string type (``varchar(32)`` on SQL Server) instead of the type of
        ``column_data_type``.

        Returns
        -------
        ColumnSpec
            The spec the DDL text is rendered from and the migration snapshot reads.
        """
        sql_type = (self.dialect.string_type_short(CODED_COLUMN_LENGTH) if self.is_coded
                    else self.dialect.type_map[self.column_data_type])
        return ColumnSpec(self.column_name, sql_type, self._nullable, self._default)

    @property
    def required(self) -> bool:
        """
        Whether the attribute is required: True exactly when the current nullability rule makes its column NOT NULL.

        Defined for every attribute, including a multi-coded one whose column is left out of the parent table (#270
        D4): a value table cannot enforce "at least one", so the writers and the snapshot read this instead of
        re-deriving the rule. It follows ``phi_allowed`` for the PHI-dependent wordings, as the column does.

        Returns
        -------
        bool
            ``not nullable``, the same answer as ``column_spec.nullable`` negated
        """
        return not self._nullable

    @property
    def column_nullable(self) -> str:
        """
        The nullability clause as SQL text, derived from ``column_spec``.

        Returns
        -------
        str
            ``NULL``, ``NOT NULL``, or ``NOT NULL DEFAULT '='`` (the clause plus any DEFAULT).
        """
        clause = 'NULL' if self._nullable else 'NOT NULL'
        return clause if self._default is None else f'{clause} DEFAULT {self._default}'

    @property
    def column_creation_text(self) -> str:
        """
        The SQL command to create the column, rendered from ``column_spec``.
        """
        return render_column(self.column_spec, self.dialect)

    def __set_nullable(self) -> None:
        """
        Sets the column's nullability (and DEFAULT) based on different logic associated with PHI and the attribute
        setting.

        Uses module-level mappings ``_ALWAYS_NULLABLE``, ``_ALWAYS_NOT_NULL``,
        ``_NOT_NULL_DEFAULT_EQUALS`` and ``_PHI_DEPENDENT`` for the main lookup,
        with explicit post-map overrides for Patient_MRN and Patient_AnonPatID.

        Raises
        ------
        ValueError
            If the AllowNullValues wording matches no mapping and no string-code
            override applies. The build fails rather than defaulting to NULL, so a
            reworded upstream sentence cannot silently flip a PHI-dependent column.
            Also raised for ``No, Default to EqualTo`` on a coded attribute without exactly one
            equal-to code (see ``__equal_to_default``).
        """
        allow_val = self.attribute.allow_null_values

        if allow_val in _ALWAYS_NULLABLE:
            self._nullable = True
        elif allow_val in _ALWAYS_NOT_NULL:
            self._nullable = False
        elif allow_val in _NOT_NULL_DEFAULT_EQUALS:
            self._nullable, self._default = False, self.__equal_to_default()
        elif allow_val in _PHI_DEPENDENT:
            phi_result, non_phi_result = _PHI_DEPENDENT[allow_val]
            self._nullable = phi_result if self.allow_phi else non_phi_result

        # Patient_MRN / Patient_AnonPatID overrides: nullable flips based on PHI
        if self.attribute.string_code == 'Patient_MRN':
            self._nullable, self._default = not self.allow_phi, None
        if self.attribute.string_code == 'Patient_AnonPatID':
            self._nullable, self._default = self.allow_phi, None

        if self._nullable is None:
            raise ValueError(
                f"Unrecognised AllowNullValues wording {allow_val!r} for attribute "
                f"'{self.attribute.string_code}'; add it to the nullability sets in attribute_to_column.py"
            )

    def __equal_to_default(self) -> str:
        """
        The DEFAULT of a ``No, Default to EqualTo`` column, as a SQL literal.

        A coded attribute defaults to the NumericCode of its own member named ``=`` or ``EqualTo`` (case-insensitive),
        sanitised as the lookup table stores it; any other attribute keeps the literal ``'='``.

        Returns
        -------
        str
            The quoted DEFAULT, e.g. ``'O3_0560040_00011'``.

        Raises
        ------
        ValueError
            If the attribute is coded and lists no equal-to member, or lists it under two different codes. The message
            names the attribute.
        """
        if not self.is_coded:
            return "'='"
        codes = {leave_only_letters_numbers_or_underscore(str(member.numeric_code))
                 for member in self.attribute.standard_values_list
                 if str(member.value_name).lower() in _EQUAL_TO_NAMES}
        if len(codes) != 1:
            raise ValueError(
                f"Attribute '{self.attribute.string_code}' defaults to EqualTo but lists "
                f"{'no' if not codes else 'more than one'} equal-to standard value ('=' or 'EqualTo')"
            )
        return f"'{codes.pop()}'"

    def __set_date_for_iso8601(self) -> None:
        """
        Sets the column data type to Date when the reference system includes ISO 8601
        """
        if self.attribute.reference_system_for_values is None:
            return
        if 'ISO 8601' in self.attribute.reference_system_for_values:
            self.column_data_type = 'Date'

    def __set_standard_values_data_type(self) -> None:
        """
        Sets the column data type to String if the standard value list has values
        """
        if has_standard_values(self.attribute):
            self.column_data_type = "String"

    def __set_empty_value_types(self) -> None:
        """
        Sets the column data type to String if value data type is blank
        """
        if self.attribute.value_data_type == "":
            self.column_data_type = "String"

    def __set_date_data_type(self) -> None:
        """
        If the attribute value name includes the word date, change the column_data_type to Date. If the
        attribute value data type is Date, set the column_data_type to Date.
        """
        if "date" in self.attribute.value_name.lower():
            self.column_data_type = "Date"
        if self.attribute.value_data_type == "Date":
            self.column_data_type = "Date"

    def __set_string_data_type(self) -> None:
        """
        If the value data type of the attribute is of type "String" set the column_data_type to String
        """
        if self.attribute.value_data_type.lower() == "string":
            self.column_data_type = "String"

    def __set_guid_data_type(self) -> None:
        """
        If the value data type of the attribute is uniqueidentifier, set the column_data_type to Guid
        """
        if self.attribute.value_data_type.lower() == "uniqueidentifier":
            self.column_data_type = "Guid"

    def __set_binary_data_type(self) -> None:
        """
        If the value data type of the attribute is set to DICOM or Binary, set the column_data_type to Binary
        """
        if "dicom" in self.attribute.value_data_type.lower() or self.attribute.value_data_type == "Binary":
            self.column_data_type = "Binary"

    def __set_int_data_type(self) -> None:
        """
        If the attribute value data type is Int or Integer, set the column_data_type to Integer
        """
        if "Integer" in self.attribute.value_data_type or "Int" in self.attribute.value_data_type:
            self.column_data_type = "Integer"

    def __set_bool_data_type(self) -> None:
        """
        If the attribute value data type is set to Boolean, set the column_data_type to Boolean
        """
        if self.attribute.value_data_type.lower() == "boolean":
            self.column_data_type = "Boolean"

    def __set_decimal_data_type(self) -> None:
        """
        If the attribute value data type is set to Decimal or Numeric, set the column_data_type to Decimal
        """
        if "decimal" in self.attribute.value_data_type.lower() or "numeric" in self.attribute.value_data_type.lower():
            self.column_data_type = "Decimal"

    def __set_data_types(self) -> None:
        """
        Using the list of methods to set the column data type, loop through them all to set the appropriate column
        data type.
        """
        for _method in self.__set_data_type_methods:
            _method()
            if self.column_data_type is not None:
                break

        if self.column_data_type is None:
            raise ValueError(
                f"Could not determine SQL data type for attribute "
                f"'{self.attribute.value_name}' with O3 data type "
                f"'{self.attribute.value_data_type}'"
            )


if __name__ == "__main__":
    pass
