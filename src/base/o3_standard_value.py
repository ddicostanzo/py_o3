"""O3 standard value representing an enumerated allowed value for an attribute."""
from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from base.o3_attribute import O3Attribute
    from base.o3_key_element import O3KeyElement

# Wordings of the list entries that name a reference system or an ICD standard instead of a value. The ``--clean``
# filter removes them, and a list that holds only these is not coded (#258).
REFERENCE_SYSTEM_MARKER = 'Reference System'
_PLACEHOLDER_MARKERS = (REFERENCE_SYSTEM_MARKER, 'Current ICD standard')


class O3StandardValue:
    """
    The O3 standard value class.
    """

    def __init__(self, key_element: O3KeyElement, attrib: O3Attribute, item: str):
        self.key_element = key_element
        self.attribute = attrib
        parts = item.split('{')
        self.numeric_code = parts[-1].replace('{', '').replace('}', '')
        if ';' in self.numeric_code:
            self.numeric_code = self.numeric_code.split(';')[0].strip()
        self.value_name = ' '.join([x.strip() for x in parts[:-1]])

    def __str__(self):
        return self.value_name

    def __repr__(self):
        return f"Value Name: {self.value_name}, Numeric Code: {self.numeric_code}"


def is_placeholder_value(name: str) -> bool:
    """
    Whether a standard value name is a placeholder rather than a value.

    A placeholder names the reference system or the ICD standard of an attribute (for example
    ``Reference System(s) for Values: ICD-10``). This is the one definition: the ``--clean`` filter and
    ``is_coded`` both use it. The test is a case-sensitive substring match.

    Parameters
    ----------
    name: str
        the value name of a standard value list entry

    Returns
    -------
    bool
        True when ``name`` contains ``Reference System`` or ``Current ICD standard``
    """
    return any(marker in name for marker in _PLACEHOLDER_MARKERS)


def has_standard_values(attribute: O3Attribute) -> bool:
    """
    Whether the attribute's standard values list is not empty (the naming predicate).

    This decides the ``Id`` suffix of the column name and the String data type. It does not decide whether the column
    stores a code: a list that holds only placeholders has standard values but is not coded (see ``is_coded``).

    Parameters
    ----------
    attribute: O3Attribute
        the attribute; only its ``standard_values_list`` is read

    Returns
    -------
    bool
        True when the list has at least one entry, placeholder or not
    """
    return len(attribute.standard_values_list) > 0


def is_coded(attribute: O3Attribute) -> bool:
    """
    Whether the attribute's column stores an O3 NumericCode (the coding predicate).

    An attribute is coded when at least one entry of its standard values list is not a placeholder. This decides the
    ``varchar(32)`` column type, the foreign key to ``StandardValuesLookup``, the ``EqualTo`` DEFAULT code,
    ``StandardValueCodes`` and the migration snapshot's ``coded``. Entries are read with ``str(value)``, which is
    ``O3StandardValue.value_name`` for a real entry and also works for a plain string. A mixed list (a placeholder next
    to real values) is coded.

    Parameters
    ----------
    attribute: O3Attribute
        the attribute; only its ``standard_values_list`` is read

    Returns
    -------
    bool
        False for an empty list and for a list of placeholders only; True otherwise
    """
    return any(not is_placeholder_value(str(value)) for value in attribute.standard_values_list)


if __name__ == "__main__":
    pass
