"""Maps extracted DWH columns onto O3 key-element tables (offline-only; no load SQL, #43)."""

from __future__ import annotations

from dataclasses import dataclass, field

from api.data_model import O3DataModel
from base.o3_standard_value import has_standard_values, is_multi_coded
from etl.pipeline.extractor import ExtractQuery
from helpers.string_helpers import leave_only_letters_numbers_or_underscore
from sql.data_model_to_sql.attribute_to_column import column_name_for
from sql.data_model_to_sql.foreign_keys import value_table_name


@dataclass
class TargetMapping:
    """Where the mapped columns of one extract land in one O3 table of one key element.

    A key element has one table for its single attributes and, since #270, one value table per multi-coded
    attribute (for example ``Patient_Race``); each of those is its own mapping with the same ``key_element``.

    Parameters
    ----------
    key_element : str
        The O3 key element name (for example ``"Patient Encounter"``).
    table : str
        The O3 table the columns land in: the key element's table, or the value table of a multi-coded attribute.
    column_map : dict[str, str]
        ``{o3_column: source_alias}``; the source alias is the column name the extract SELECT returns.
    """

    key_element: str
    table: str
    column_map: dict[str, str] = field(default_factory=dict)


class Loader:
    """Maps an extract's crosswalk columns onto O3 key-element tables.

    The ETL is offline-only (#43): the loader describes the target of every extracted column and
    generates no INSERT, MERGE or other load SQL.

    Parameters
    ----------
    o3_model : O3DataModel
        The O3 data model whose key elements and attributes the crosswalk refers to.
    """

    def __init__(
        self,
        o3_model: O3DataModel,
    ):
        self.__o3_model = o3_model

    def target_map(self, extract: ExtractQuery) -> list[TargetMapping]:
        """Group the extract's active crosswalk entries by O3 table.

        An entry for a multi-coded attribute (``is_multi_coded``, evaluated per entry) targets its value table and
        value column (``Patient_Race.RaceId``); every other entry targets its key element's table.

        Parameters
        ----------
        extract : ExtractQuery
            The extract whose ``columns_mapped`` entries are mapped.

        Returns
        -------
        list[TargetMapping]
            One mapping per O3 table, sorted by key element name, then table name.

        Raises
        ------
        ValueError
            If no entry is active, an entry names an unknown key element or attribute, or two
            entries target the same O3 column. The message carries only schema names and aliases.
        """
        mappings: dict[tuple[str, str], TargetMapping] = {}

        for entry in extract.columns_mapped:
            if not entry.is_active:
                continue
            attr = self.__resolve_attribute(entry.o3_key_element, entry.o3_attribute)
            o3_col = column_name_for(attr.string_code, has_standard_values(attr))
            source_alias = entry.model_alias or entry.dwh_column

            ke = self.__key_element(entry.o3_key_element)
            table = leave_only_letters_numbers_or_underscore(ke.string_code)
            if is_multi_coded(attr):
                table = value_table_name(table, o3_col)

            mapping = mappings.get((entry.o3_key_element, table))
            if mapping is None:
                mapping = mappings[(entry.o3_key_element, table)] = TargetMapping(entry.o3_key_element, table)

            existing = mapping.column_map.get(o3_col)
            if existing is not None and existing != source_alias:
                raise ValueError(
                    f"{mapping.table}.[{o3_col}] is already mapped from [{existing}]; "
                    f"[{source_alias}] cannot map to it too. Keep one crosswalk entry per O3 attribute."
                )
            mapping.column_map[o3_col] = source_alias

        if not mappings:
            raise ValueError(
                "No O3 key elements found in the extract query's mapped columns."
            )

        return [mappings[key] for key in sorted(mappings)]

    def __key_element(self, element_name: str):
        """Return the key element, or raise ValueError if the model does not have it."""
        ke = self.__o3_model.key_elements.get(element_name)
        if ke is None:
            raise ValueError(
                f"Crosswalk references O3 key element '{element_name}' "
                f"which does not exist in the data model. "
                f"Available: {list(self.__o3_model.key_elements.keys())}"
            )
        return ke

    def __resolve_attribute(self, element_name: str, value_name: str):
        """Return the attribute of a key element with the given ValueName."""
        ke = self.__key_element(element_name)
        matches = [a for a in ke.list_attributes if a.value_name == value_name]
        if len(matches) > 1:
            raise ValueError(
                f"ValueName '{value_name}' is not unique in O3 key element '{element_name}'."
            )
        if not matches:
            raise ValueError(
                f"Crosswalk references attribute '{value_name}' of O3 key element "
                f"'{element_name}' which does not exist in the data model."
            )
        return matches[0]


if __name__ == "__main__":
    pass
