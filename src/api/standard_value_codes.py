"""Resolve an O3 standard value name to the NumericCode stored in StandardValuesLookup (#253)."""
from __future__ import annotations

from collections import Counter
from typing import TYPE_CHECKING

from base.o3_standard_value import is_coded
from helpers.string_helpers import leave_only_letters_numbers_or_underscore

if TYPE_CHECKING:
    from api.data_model import O3DataModel


class UnknownStandardValue(ValueError):
    """
    A standard value name that cannot be turned into one O3 NumericCode.

    Raised for an attribute without standard values, a value name the attribute does not list, and a value name that
    the attribute lists under two different codes. The message names only the attribute and the value, never a code
    or any other data.
    """


class StandardValueCodes:
    """
    The O3 NumericCode of each standard value, keyed by (attribute string code, value name).

    The coded ``...Id`` columns hold the NumericCode of the value; this class turns the name a writer holds into that
    code, and tells the DDL and the migrations which attributes are coded and which codes each may hold. A code is
    returned as the lookup table stores it, after ``leave_only_letters_numbers_or_underscore`` (the identity for every
    O3 code); no format is enforced on it.

    Attributes are identified by ``O3Attribute.string_code`` (for example ``Patient_SexAtBirth``). A coded attribute's
    string code must be unique in the model, whether the other attribute using it is coded or plain, or the
    constructor refuses the model (see Raises). Two plain attributes may share a code: only coded ones are keyed here.
    An attribute is coded when ``base.o3_standard_value.is_coded`` says so: its standard values list holds at least
    one entry that is not a placeholder. The ``Id`` suffix of the column name follows the broader naming predicate
    (``has_standard_values``), so a list of placeholders only keeps the suffix but is absent here (#258).

    Parameters
    ----------
    model: O3DataModel
        the data model whose key elements and attributes are read; build it with ``clean=True`` when the release lists
        a value name under two codes and the name must resolve

    Raises
    ------
    ValueError
        if the string code of a coded attribute is used by any other attribute, coded or plain; the message names only
        the string code. The packaged schemas have no such code; an older release (``O3_20240918``) does
    """

    def __init__(self, model: O3DataModel):
        self._codes: dict[str, tuple[str, ...]] = {}
        self._by_name: dict[str, dict[str, set[str]]] = {}
        uses: Counter[str] = Counter(
            attribute.string_code for key_element in model.key_elements.values()
            for attribute in key_element.list_attributes)
        for key_element in model.key_elements.values():
            for attribute in key_element.list_attributes:
                if not is_coded(attribute):
                    continue
                string_code = attribute.string_code
                if uses[string_code] > 1:
                    raise ValueError(f"Attribute string code {string_code} is not unique in the model")
                by_name: dict[str, set[str]] = {}
                codes: dict[str, None] = {}
                for standard_value in attribute.standard_values_list:
                    code = leave_only_letters_numbers_or_underscore(str(standard_value.numeric_code))
                    codes[code] = None
                    by_name.setdefault(standard_value.value_name, set()).add(code)
                self._by_name[string_code] = by_name
                self._codes[string_code] = tuple(codes)

    def is_coded(self, attribute_string_code: str) -> bool:
        """
        Whether the attribute is coded (``base.o3_standard_value.is_coded``), so its column stores a code.

        Parameters
        ----------
        attribute_string_code: str
            the attribute's string code, e.g. ``Patient_SexAtBirth``

        Returns
        -------
        bool
            True when the attribute's standard values list holds at least one entry that is not a placeholder; False
            for any other attribute (empty or placeholder-only list) and for an unknown one
        """
        return attribute_string_code in self._codes

    def codes_for(self, attribute_string_code: str) -> tuple[str, ...]:
        """
        The codes the attribute's column may hold, one per distinct NumericCode, in the order the schema lists them.

        The codes come from each value's ``numeric_code``; value names are not resolved, so a name that is ambiguous
        in a raw release does not affect the result.

        Parameters
        ----------
        attribute_string_code: str
            the attribute's string code, e.g. ``Patient_SexAtBirth``

        Returns
        -------
        tuple[str, ...]
            the attribute's codes, as the lookup table stores them

        Raises
        ------
        UnknownStandardValue
            if the attribute is unknown or has no standard values; the message names only the attribute
        """
        try:
            return self._codes[attribute_string_code]
        except KeyError:
            raise UnknownStandardValue(
                f"Attribute {attribute_string_code} is unknown or has no standard values") from None

    def code_for(self, attribute_string_code: str, value_name: str | None) -> str | None:
        """
        The NumericCode of a standard value, as the lookup table stores it.

        Parameters
        ----------
        attribute_string_code: str
            the attribute's string code, e.g. ``Patient_SexAtBirth``
        value_name: str | None
            the raw O3 value name, matched exactly; None for no value

        Returns
        -------
        str | None
            the NumericCode, or None when ``value_name`` is None

        Raises
        ------
        UnknownStandardValue
            if the attribute is unknown or has no standard values, the attribute does not list the name, or the
            attribute lists the name under two different codes (the same code listed twice is not ambiguous); the
            message names only the attribute and the value
        """
        if value_name is None:
            return None
        codes = self._by_name.get(attribute_string_code, {}).get(value_name)
        if codes is None:
            raise UnknownStandardValue(
                f"Attribute {attribute_string_code} has no standard value {value_name!r}")
        if len(codes) != 1:
            raise UnknownStandardValue(
                f"Attribute {attribute_string_code} lists standard value {value_name!r} under more than one code")
        return next(iter(codes))


if __name__ == "__main__":
    pass
