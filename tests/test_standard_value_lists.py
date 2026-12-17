"""#40: every standard value reaches standard_value_lists and StandardValuesLookup."""
import json
import warnings
from pathlib import Path

import pytest

from api.data_model import O3DataModel
from api.workflow import create_individual_standard_value_tables, create_standard_value_lookup_table
from helpers.enums import SupportedSQLServers
from helpers.string_helpers import leave_only_letters_numbers_or_underscore

_ROOT = Path(__file__).resolve().parent.parent
_RESOURCES = _ROOT / "src" / "Resources"
_SYNTHETIC_A = _ROOT / "tests" / "fixtures" / "migrations" / "synthetic" / "SYNTHETIC_O3_A.json"
# every schema that builds (#35: O3_20220908, OORO_20220908 and O3_20240221 do not)
_BUILDABLE = ["O3_20240918.json", "O3_20250119.json", "O3_20250128.json", "O3_20250128_Fixed.json",
              "O3_20250709.json", "O3_20261106.json", "O3_20261106_Fixed.json"]

# schemas that list one value twice verbatim (same attribute, name and code); the lookup keeps one row (#20)
_VERBATIM_REPEATS = {"O3_20240918.json": 1, "O3_20250119.json": 1, "O3_20250128_Fixed.json": 1}


def _all_values(model):
    return [sv for ke in model.key_elements.values() for a in ke.list_attributes for sv in a.standard_values_list]


def _synthetic_with_shared_value_name():
    """SYNTHETIC_O3_A with its coded attributes renamed to one ValueName, as 2026 repeats 'Value Type' x5."""
    data = json.loads(_SYNTHETIC_A.read_text(encoding="utf-8"))
    coded = [a for ke in data for a in ke["list_attributes"] if a.get("StandardValuesList")]
    assert len(coded) >= 2  # SYNTHETIC_Plan_Kind and SYNTHETIC_Plan_Status
    for a in coded:
        a["ValueName"] = "SYNTHETIC Value Type"
    return data


class TestSharedValueNames:
    def test_attributes_sharing_a_value_name_keep_their_own_lists(self):
        model = O3DataModel.from_dict(_synthetic_with_shared_value_name())
        coded = [(ke.string_code, a.string_code) for ke in model.key_elements.values()
                 for a in ke.list_attributes if a.standard_values_list]
        assert sorted(model.standard_value_lists) == sorted(coded)

    def test_lookup_carries_every_value_once(self):
        model = O3DataModel.from_dict(_synthetic_with_shared_value_name())
        items = create_standard_value_lookup_table(model, SupportedSQLServers.MSSQL).items
        assert sorted(str(x.numeric_code) for x in items) == sorted(str(x.numeric_code) for x in _all_values(model))

    def test_attributes_sharing_a_value_name_get_their_own_table(self):
        model = O3DataModel.from_dict(_synthetic_with_shared_value_name())
        tables = create_individual_standard_value_tables(model, SupportedSQLServers.MSSQL)
        assert sorted(tables) == ["SYNTHETIC_Plan_Kind", "SYNTHETIC_Plan_Status"]
        assert all(f"CREATE TABLE {name}" in sql for name, sql in tables.items())


@pytest.mark.parametrize("clean", [False, True], ids=["raw", "clean"])
@pytest.mark.parametrize("schema", _BUILDABLE)
def test_lookup_row_count_equals_distinct_value_count(schema, clean):
    """One lookup row per NumericCode (#20): a value some schemas list twice verbatim is one row, never a missing one."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        model = O3DataModel(str(_RESOURCES / schema), clean=clean)
    items = create_standard_value_lookup_table(model, SupportedSQLServers.MSSQL).items
    values = _all_values(model)
    wanted = {leave_only_letters_numbers_or_underscore(str(v.numeric_code)): (v.attribute.string_code, v.value_name)
              for v in values}
    assert len(items) == len(wanted)
    assert len(values) - len(items) == _VERBATIM_REPEATS.get(schema, 0)  # exact: a new repeat is a parse change
    assert {leave_only_letters_numbers_or_underscore(str(x.numeric_code)): (x.attribute.string_code, x.value_name)
            for x in items} == wanted
