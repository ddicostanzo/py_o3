"""O3 data model parser that reads the O3 JSON schema into Python objects."""
from __future__ import annotations

import json
import pathlib
from collections.abc import Iterator
from typing import TYPE_CHECKING

from base.o3_key_element import O3KeyElement
from base.o3_standard_value import allows_multiple_values, has_standard_values

if TYPE_CHECKING:
    from pathlib import Path

    from base.o3_key_element import O3KeyElement
    from base.o3_standard_value import O3StandardValue


class O3DataModel:
    """
    The O3 data model that is instantiated by a JSON schema
    that can be downloaded from: https://aapmbdsc.azurewebsites.net/
    """

    def __init__(self, json_file: str, **kwargs):
        """
        The constructor of this class that takes the JSON file.

        Parameters
        ----------
        json_file: str
            The JSON schema downloaded from https://aapmbdsc.azurewebsites.net/
        kwargs
            clean: bool
                attempts to clean common errors in the typed data of the key element and
                its attributes
        """
        super().__init__()

        json_path = pathlib.Path(json_file)
        if json_path.is_absolute():
            path: Path = json_path
        else:
            path: Path = pathlib.Path.cwd() / json_file

        if not path.exists():
            raise FileNotFoundError(f"Path not found: {path}")

        if not path.is_file():
            raise TypeError(f"Is not a file: {path}")

        self.json_file: Path = path
        self.json_obj: dict = {}
        self._init_caches()

        self.__json_to_dictionary()
        self._create_key_elements(**kwargs)

    def _init_caches(self) -> None:
        """
        Initialize the lazy property caches and key_elements dict.
        Shared by __init__ and from_dict to avoid duplicating
        name-mangled attribute names.
        """
        self.key_elements: dict[str, O3KeyElement] = {}
        self.key_elements_by_string_code: dict[str, O3KeyElement] = {}
        self.__standard_value_lists: dict[tuple[str, str], list[O3StandardValue]] | None = None

    @classmethod
    def from_dict(cls, data: list[dict], **kwargs) -> O3DataModel:
        """
        Create an O3DataModel from an in-memory list of dictionaries,
        bypassing the filesystem.

        Parameters
        ----------
        data : list[dict]
            the JSON-parsed list of key element dictionaries
        kwargs
            clean: bool
                attempts to clean common errors in the typed data of the key element and
                its attributes

        Returns
        -------
        O3DataModel
            the instantiated data model
        """
        instance = object.__new__(cls)
        instance.json_file = None
        instance.json_obj = data
        instance._init_caches()
        instance._create_key_elements(**kwargs)
        return instance

    def __json_to_dictionary(self) -> None:
        """
        Creates the json_obj dictionary from the json file.

        Returns
        -------
        None
        """
        with open(self.json_file, encoding="utf-8") as file:
            _json_text = file.read()
            # The O3 JSON contains escape characters with the Unicode encoded +.
            # This removes those and provides "Other" as a category.
            _json_text = _json_text.replace('(\\u002B Other)', "Other")
            _json_text = _json_text.replace('(\\u002BOther)', "Other")
            self.json_obj = json.loads(_json_text)

    def _create_key_elements(self, **kwargs) -> None:
        """
        Reads and creates the O3 elements contained in the JSON dictionary

        Parameters
        ----------
        kwargs
            clean: bool
                passes the clean kwarg to the O3KeyElement constructor

        Returns
        -------
        None
        """
        for obj in self.json_obj:
            _element = O3KeyElement(obj, **kwargs)
            for _attribute in _element.list_attributes:
                allows_multiple_values(_attribute)  # fail loud on an unknown flag, coded or plain (#270 D2)
            self.key_elements[_element.key_element_name] = _element
            self.key_elements_by_string_code[_element.string_code] = _element

    def __key_element_generator(self) -> Iterator[O3KeyElement]:
        """
        A generator object used for passing the O3KeyElement objects

        Yields
        -------
        O3KeyElement
            Key elements from the instantiated model
        """
        yield from self.key_elements.values()

    def __read_standard_values(self) -> None:
        """
        Reads the standard value lists from the attributes of each key element and adds to a dictionary.

        Keyed by (key element string code, attribute string code): ValueName is a display label that repeats
        across key elements, so keying by it dropped lists (#40).

        Returns
        -------
            None
        """
        self.__standard_value_lists = {}
        for ke in self.__key_element_generator():
            for ele_attr in ke.list_attributes:
                if has_standard_values(ele_attr):
                    self.__standard_value_lists[(ke.string_code, ele_attr.string_code)] = ele_attr.standard_values_list

    @property
    def standard_value_lists(self) -> dict[tuple[str, str], list[O3StandardValue]]:
        """
        Retrieves all standard value lists for the model in a dictionary, one entry per coded attribute

        Returns
        -------
            dict[tuple[str, str], list[O3StandardValue]]
                A dictionary keyed by (key element string code, attribute string code) with the attribute's
                standard values as the value
        """
        if self.__standard_value_lists is None:
            self.__read_standard_values()

        return self.__standard_value_lists


if __name__ == "__main__":
    pass
