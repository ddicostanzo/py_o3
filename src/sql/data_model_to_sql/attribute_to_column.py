"""Mapping of O3 attributes to SQL column definitions with data type resolution."""
from __future__ import annotations

from typing import TYPE_CHECKING

from helpers.enums import SupportedSQLServers
from helpers.string_helpers import leave_only_letters_numbers_or_underscore
from sql.dialects import get_dialect

if TYPE_CHECKING:
    from base.o3_attribute import O3Attribute

_ALWAYS_NULLABLE = {'Yes', 'True', True, 'Yes, if diagnosis is for secondary cancer',
                    'Yes, except when intervention is TURP'}
_ALWAYS_NOT_NULL = {'No'}
_NOT_NULL_DEFAULT_EQUALS = {'No, Default to EqualTo'}
# Note: "alloing" is a known typo in the upstream O3 schema; both the typo and
# the corrected spelling are included to handle either version.
_PHI_DEPENDENT = {
    # value -> (phi_allowed_result, phi_not_allowed_result)
    'No for systems alloing PHI. Yes for systems not allowing PHI': ('NOT NULL', 'NULL'),
    'No for systems allowing PHI. Yes for systems not allowing PHI': ('NOT NULL', 'NULL'),
    'Yes for systems allowing PHI. No for systems not allowing PHI': ('NULL', 'NOT NULL'),
}


def column_name_for(string_code: str, has_standard_values: bool) -> str:
    """
    The DDL column name of an attribute.

    The key element prefix of the string code (everything up to the first underscore) is dropped,
    ``Id`` is appended when the attribute has standard values, and characters other than letters,
    numbers and underscores are removed. The name is never quoted; dialects quote at emission.

    Parameters
    ----------
    string_code: str
        The attribute's string code, e.g. ``Patient_MRN``.
    has_standard_values: bool
        Whether the attribute has a non-empty standard values list.

    Returns
    -------
    str
        The unquoted column name, e.g. ``MRN`` or ``SexAtBirthId``.
    """
    name = ''.join(string_code.split('_')[1:]) + ('Id' if has_standard_values else '')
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
        if not isinstance(sql_server_type, SupportedSQLServers):
            raise ValueError(f"Provided SQL server {sql_server_type} is not supported. "
                           f"Only MSSQL and PSQL are supported.")

        self.attribute = attribute
        self.allow_phi = phi_allowed
        self.sql_server = sql_server_type
        self.dialect = get_dialect(sql_server_type)
        self.column_data_type = None
        self.column_nullable = None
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
        return column_name_for(self.attribute.string_code, len(self.attribute.standard_values_list) > 0)

    @property
    def column_creation_text(self) -> str:
        """
        The SQL command to create the column.
        """
        return f'{self.dialect.quote_identifier(self.column_name)} {self.__sql_field_type} {self.column_nullable}'

    @property
    def __sql_field_type(self) -> str:
        """
        The SQL column data type of this attribute
        """
        data_types = self.dialect.type_map
        return data_types[self.column_data_type]

    def __set_nullable(self) -> None:
        """
        Sets the column's nullable flag based on different logic associated with PHI and the attribute setting.

        Uses module-level mappings ``_ALWAYS_NULLABLE``, ``_ALWAYS_NOT_NULL``,
        ``_NOT_NULL_DEFAULT_EQUALS`` and ``_PHI_DEPENDENT`` for the main lookup,
        with explicit post-map overrides for Patient_MRN and Patient_AnonPatID.

        Raises
        ------
        ValueError
            If the AllowNullValues wording matches no mapping and no string-code
            override applies. The build fails rather than defaulting to NULL, so a
            reworded upstream sentence cannot silently flip a PHI-dependent column.
        """
        allow_val = self.attribute.allow_null_values

        if allow_val in _ALWAYS_NULLABLE:
            self.column_nullable = 'NULL'
        elif allow_val in _ALWAYS_NOT_NULL:
            self.column_nullable = 'NOT NULL'
        elif allow_val in _NOT_NULL_DEFAULT_EQUALS:
            self.column_nullable = "NOT NULL DEFAULT '='"
        elif allow_val in _PHI_DEPENDENT:
            phi_result, non_phi_result = _PHI_DEPENDENT[allow_val]
            self.column_nullable = phi_result if self.allow_phi else non_phi_result

        # Patient_MRN / Patient_AnonPatID overrides: nullable flips based on PHI
        if self.attribute.string_code == 'Patient_MRN':
            self.column_nullable = 'NOT NULL' if self.allow_phi else 'NULL'
        if self.attribute.string_code == 'Patient_AnonPatID':
            self.column_nullable = 'NULL' if self.allow_phi else 'NOT NULL'

        if self.column_nullable is None:
            raise ValueError(
                f"Unrecognised AllowNullValues wording {allow_val!r} for attribute "
                f"'{self.attribute.string_code}'; add it to the nullability sets in attribute_to_column.py"
            )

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
        if len(self.attribute.standard_values_list) > 0:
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
