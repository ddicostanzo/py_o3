"""AC8: the 2025 _Fixed DDL equals the goldens captured from master, plus only the allowed delta.

The allowed delta is (1) the trailing AriaSourceKey and O3SchemaVersion statements (the latter with their
BuildFlags column) and (2) the widened, nvarchar
StandardValueItemName column and (3) Image.DICOMIMAGE as varbinary(max) (both MSSQL only; PostgreSQL emits ``text``
and ``bytea`` either way) and (4) the StandardValuesLookup INSERT rows (#40): the goldens were captured while
attributes sharing a ValueName overwrote each other's lists, so every golden row must still be present, and the row
count must equal the number of distinct NumericCodes (one row per code, #20: 1055 raw, 1053 clean; the model's total is
one more because one value is listed twice), and (5) the lookup labels are the raw O3 value names escaped through
``dialect.string_literal`` (#19) where the goldens hold them sanitized: rows are matched by NumericCode, and for each
golden row the generated row is the model's row rendered through ``string_literal`` while
``leave_letters_numbers_spaces_underscores_dashes`` of the raw value name is the golden label (golden rows compared as a
set), and (6) the coded columns (#253) are ``varchar(32)`` where the MSSQL goldens hold ``varchar(max)``: for the
model's coded (table, column) set only, each one line (PostgreSQL already has ``text``), and (6a) the coded foreign
keys (#253): one ALTER TABLE per coded column to StandardValuesLookup (NumericCode), stripped before the comparison and
counted against the model's coded columns (the goldens already have the lookup, and the 2025 goldens were built with
it, so the lookup block itself needs no allowance), and (7) PostgreSQL
trigger-based history (#44): the trigger
functions before the first table and, after each table's ";", its <T>History table and three triggers, each block
exactly the dialect's text for that table and exactly 56 of them (every golden table). The goldens stay unedited, so
any other change fails.
Regeneration follows tests/fixtures/ddl/README.md.
"""
import os
import re
import warnings

import pytest

from api.data_model import O3DataModel
from api.workflow import o3_schema_version_table
from base.o3_standard_value import is_coded
from cli import main
from helpers.enums import SupportedSQLServers
from helpers.string_helpers import (
    leave_letters_numbers_spaces_underscores_dashes,
    leave_only_letters_numbers_or_underscore,
)
from sql.data_model_to_sql.attribute_to_column import column_name_for
from sql.dialects import get_dialect
from sql.dialects.psql_dialect import PSQLDialect
from sql.owned_tables import aria_source_key_create

_ROOT = os.path.join(os.path.dirname(__file__), "..")
_SCHEMA = os.path.join(_ROOT, "src", "Resources", "O3_20250128_Fixed.json")
_GOLDEN_DIR = os.path.join(os.path.dirname(__file__), "fixtures", "ddl")

_OLD_LOOKUP_COLUMN = "StandardValueItemName varchar(256) NOT NULL, \n"
_NEW_LOOKUP_COLUMN = "StandardValueItemName nvarchar(1024) NOT NULL, \n"  # widened (#40), Unicode (#255)
_OLD_DICOM_COLUMN = "DICOMIMAGE varbinary NULL,"
_NEW_DICOM_COLUMN = "DICOMIMAGE varbinary(max) NULL,"
# one INSERT batch: the header line, then one row per line, the last ending in ");" (#40)
_LOOKUP_INSERT = re.compile(
    r"^INSERT INTO StandardValuesLookup \([^\n]*\) VALUES\n(.*?'db_creation'\));\n", re.S | re.M)


# one PostgreSQL history block (#44): what PSQLDialect.table_suffix adds after a table's ";"
# It ends at the base table's TRUNCATE trigger: the history table's own one (#92) comes first.
_HISTORY_BLOCK = re.compile(r"(?<=\n;)\nCREATE TABLE (\w+)History \(LIKE \w+\);\n.*?"
                            r"ON \1 FOR EACH STATEMENT EXECUTE FUNCTION o3_history_no_truncate\(\);", re.S)
_GOLDEN_ROW = re.compile(r"^\('([^']*)', '([^']*)', '([^']*)', '([^']*)', 'db_creation'\)$")
_ROW_CODE = re.compile(r", '([^']*)', 'db_creation'\)$")
_GOLDEN_TABLES = 56  # CREATE TABLE statements in each PostgreSQL golden, all carrying HistoryDateTime


def _strip_psql_history(ddl: str) -> tuple[str, list[str]]:
    """The DDL without the history preamble and per-table history blocks, and the tables whose blocks were removed."""
    dialect = PSQLDialect()
    assert ddl.startswith(dialect.history_preamble())
    tables: list[str] = []

    def _remove(match: re.Match) -> str:
        assert ";" + match.group(0) == dialect.table_suffix(match.group(1))  # exactly the dialect's block
        tables.append(match.group(1))
        return ""

    return _HISTORY_BLOCK.sub(_remove, ddl.removeprefix(dialect.history_preamble())), tables


def _split_lookup_rows(ddl: str) -> tuple[str, list[str]]:
    """The DDL without its StandardValuesLookup INSERT batches, and their rows (in file order)."""
    rows: list[str] = []
    for batch in _LOOKUP_INSERT.findall(ddl):
        for line in batch.split("\n"):
            row = line.removesuffix(",")
            assert row.startswith("(") and row.endswith(", 'db_creation')"), line
            rows.append(row)
    return _LOOKUP_INSERT.sub("", ddl), rows


def _check_lookup_labels(golden_rows: set[str], actual_rows: list[str], model: O3DataModel,
                         server: SupportedSQLServers) -> None:
    """#19: match each golden row to the generated row with its NumericCode (see the module docstring)."""
    dialect = get_dialect(server)
    by_code: dict[str, str] = {}
    for row in actual_rows:
        code = _ROW_CODE.search(row).group(1)
        assert code not in by_code, code  # one row per NumericCode (#20)
        by_code[code] = row
    items = {}
    for values in model.standard_value_lists.values():
        for item in values:
            items.setdefault(leave_only_letters_numbers_or_underscore(str(item.numeric_code)), item)
    for golden in golden_rows:
        ke, attr, label, code = _GOLDEN_ROW.match(golden).groups()
        item = items[code]
        assert leave_letters_numbers_spaces_underscores_dashes(item.value_name) == label
        assert (leave_only_letters_numbers_or_underscore(item.key_element.string_code),
                leave_only_letters_numbers_or_underscore(item.attribute.string_code)) == (ke, attr)
        assert by_code[code] == f"('{ke}', '{attr}', {dialect.string_literal(item.value_name)}, '{code}', 'db_creation')"


def _coded_pairs(model: O3DataModel) -> set[tuple[str, str]]:
    """The (table, column) pairs of the model's coded attributes, from the shared predicate (#258): a placeholder-only
    list keeps its ``Id`` name and its String type, so it is neither narrowed nor given a foreign key."""
    return {(leave_only_letters_numbers_or_underscore(ke.string_code), column_name_for(attr.string_code, True))
            for ke in model.key_elements.values() for attr in ke.list_attributes if is_coded(attr)}


def _narrow_coded_columns(golden: str, model: O3DataModel) -> str:
    """#253: the MSSQL golden with ``varchar(max)`` replaced by ``varchar(32)`` on exactly the model's coded columns."""
    coded = _coded_pairs(model)
    lines, table, narrowed = [], None, set()
    for line in golden.split("\n"):
        if m := re.fullmatch(r"CREATE TABLE (\w+) \(", line):
            table = m.group(1)
        elif table is not None and line.startswith(")"):
            table = None
        elif table is not None:
            name, _, rest = line.partition(" ")
            if (table, name) in coded:
                assert rest.startswith("varchar(max) "), line
                line = f"{name} varchar(32){rest.removeprefix('varchar(max)')}"
                narrowed.add((table, name))
        lines.append(line)
    assert narrowed == coded  # each coded column appears once in the golden, as varchar(max)
    return "\n".join(lines)


# one coded foreign key (#253): every coded column references the lookup; it is the only statement of this shape
_CODED_FK = re.compile(r"^ALTER TABLE (\w+) ADD CONSTRAINT (\w+) FOREIGN KEY \((\w+)\) REFERENCES "
                       r"StandardValuesLookup \(NumericCode\) ON DELETE NO ACTION ON UPDATE NO ACTION;\n", re.M)


def _strip_coded_foreign_keys(actual: str, model: O3DataModel) -> str:
    """#253: the DDL without its coded foreign key block, which must be one contiguous block of exactly one statement
    per coded (table, column) of the model."""
    coded = _coded_pairs(model)
    matches = list(_CODED_FK.finditer(actual))
    assert len(matches) == len(coded) > 0
    assert {(m.group(1), m.group(3)) for m in matches} == coded
    start, end = matches[0].start(), matches[-1].end()
    assert "".join(m.group(0) for m in matches) == actual[start:end]  # contiguous, nothing between them
    return actual[:start] + actual[end:]


# (golden file, CLI flags, server, occurrences of the widened lookup column line, literal BuildFlags value)
_CASES = [
    ("o3_20250128_fixed_mssql.sql", ["-s", "mssql"], SupportedSQLServers.MSSQL, 1, "include_lookup"),
    ("o3_20250128_fixed_mssql_clean.sql", ["-s", "mssql", "--clean"], SupportedSQLServers.MSSQL, 1, "clean,include_lookup"),
    ("o3_20250128_fixed_psql.sql", ["-s", "psql"], SupportedSQLServers.PSQL, 0, "include_lookup"),
    ("o3_20250128_fixed_psql_clean.sql", ["-s", "psql", "--clean"], SupportedSQLServers.PSQL, 0, "clean,include_lookup"),
]


@pytest.mark.parametrize("golden, flags, server, type_text", [
    ("o3_20250128_fixed_mssql.sql", ["-s", "mssql"], SupportedSQLServers.MSSQL, "varchar(max)"),
    ("o3_20250128_fixed_psql.sql", ["-s", "psql"], SupportedSQLServers.PSQL, "text")])
def test_a_placeholder_only_column_needs_no_allowance(tmp_path, golden, flags, server, type_text):
    """#258: the one placeholder-only list of the 2025 _Fixed schema keeps its golden line byte for byte (type text and
    NULL), has no coded foreign key, and is not in the set the narrowing allowance and the FK strip work from."""
    out = tmp_path / "out.sql"
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        assert main(["-i", _SCHEMA, "-o", str(out), *flags]) == 0
        model = O3DataModel(_SCHEMA, clean=False)
    with open(out, newline="", encoding="utf-8") as f:
        actual = f.read()
    with open(os.path.join(_GOLDEN_DIR, golden), newline="", encoding="utf-8") as f:
        expected = f.read()
    line = f"PrimaryICDCodesWhenTreatingSecondaryId {type_text} NULL,"
    assert line in expected.split("\n")  # the golden line, unedited
    assert line in actual.split("\n")  # the generated line, with no allowance applied
    assert "FOREIGN KEY (PrimaryICDCodesWhenTreatingSecondaryId)" not in actual
    assert ("DiagStaging", "PrimaryICDCodesWhenTreatingSecondaryId") not in _coded_pairs(model)


@pytest.mark.parametrize("golden, flags, server, widened, build_flags", _CASES, ids=[c[0] for c in _CASES])
def test_2025_fixed_ddl_matches_golden(tmp_path, golden, flags, server, widened, build_flags):
    out = tmp_path / "out.sql"
    with warnings.catch_warnings():  # --clean warns about an HPV status data type; expected
        warnings.simplefilter("ignore")
        assert main(["-i", _SCHEMA, "-o", str(out), *flags]) == 0  # the lookup is always built (#253)
        model = O3DataModel(_SCHEMA, clean="--clean" in flags)
    with open(out, newline="", encoding="utf-8") as f:  # PostgreSQL labels may carry non-ASCII
        actual = f.read()
    with open(os.path.join(_GOLDEN_DIR, golden), newline="", encoding="utf-8") as f:
        expected = f.read()

    assert expected.count(_OLD_LOOKUP_COLUMN) == widened
    expected = expected.replace(_OLD_LOOKUP_COLUMN, _NEW_LOOKUP_COLUMN)
    assert expected.count(_OLD_DICOM_COLUMN) == widened  # one Image.DICOMIMAGE per MSSQL golden (#32)
    expected = expected.replace(_OLD_DICOM_COLUMN, _NEW_DICOM_COLUMN)
    create, insert = o3_schema_version_table(_SCHEMA, server, build_flags)

    assert f", '{build_flags}');\n" in insert  # the literal flags, not a value computed by canonical_build_flags
    if server == SupportedSQLServers.PSQL:
        assert "o3_history" not in expected and expected.count("HistoryDateTime") == _GOLDEN_TABLES
        actual, history_tables = _strip_psql_history(actual)
        assert len(history_tables) == len(set(history_tables)) == _GOLDEN_TABLES
    if server == SupportedSQLServers.MSSQL:
        expected = _narrow_coded_columns(expected, model)
    actual = _strip_coded_foreign_keys(actual, model)
    expected, golden_list = _split_lookup_rows(expected)
    actual, actual_rows = _split_lookup_rows(actual)
    golden_rows = set(golden_list)  # a set: the golden repeats one identical row (#20)
    assert golden_rows
    # #40: every golden lookup row survives (labels per #19), and the lookup now carries every distinct NumericCode
    # once (#20): the model lists O3_0030070_00015 twice
    codes = [leave_only_letters_numbers_or_underscore(str(a_value.numeric_code))
             for ke in model.key_elements.values() for a in ke.list_attributes for a_value in a.standard_values_list]
    assert len(codes) == len(set(codes)) + 1
    _check_lookup_labels(golden_rows, actual_rows, model, server)
    assert len(actual_rows) == len(set(codes)) == (1053 if "--clean" in flags else 1055) > len(golden_rows)
    # the golden ends at the DVHIngestSource FK (no trailing newline); the CLI adds "\n", then the AriaSourceKey
    # table, then the version table
    assert actual == expected + "\n" + aria_source_key_create(server) + create + insert


def test_module_docstring_lists_item_6_before_6a():
    doc = __doc__
    assert doc.index("(6)") < doc.index("(6a)")
