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
the raw value name without ``_NOT_IN_GOLDEN_LABEL`` is the golden label (golden rows compared as a
set), and (6) the coded columns (#253) are ``varchar(32)`` where the MSSQL goldens hold ``varchar(max)``: for the
model's coded (table, column) set only, each one line (PostgreSQL already has ``text``), and (6a) the coded foreign
keys (#253): one ALTER TABLE per coded column to StandardValuesLookup (NumericCode), stripped before the comparison and
counted against the model's coded columns (the goldens already have the lookup, and the 2025 goldens were built with
it, so the lookup block itself needs no allowance), and (7) PostgreSQL
trigger-based history (#44): the trigger
functions before the first table and, after each table's ";", its <T>History table and three triggers, each block
exactly the dialect's text for that table and exactly 56 of them (every golden table), and (8) value tables (#270): a
multi-coded attribute is stored in its own table ``<Parent>_<Column without Id>``, not in a parent column. The
allowance strips the value tables from the generated DDL (on PostgreSQL with their history blocks) and checks, by
name, that the parent columns missing against the golden are exactly the model's multi-coded set; it then drops those
columns from the golden. The value tables' coded foreign keys are checked as moved (6a, to the value tables), and their
parent foreign keys are stripped as one contiguous block whose name set equals the value tables' parent-FK names, and
(9) the foreign key indexes: one CREATE INDEX per relationship foreign key, as one block right after those foreign keys,
and one on DVHIngestSource.DVHCurveId, each stripped by its exact text. The
goldens stay unedited, so any other change fails (``test_a_change_outside_the_value_tables_still_fails``).
Regeneration follows tests/fixtures/ddl/README.md.
"""
import functools
import os
import re
import tempfile
import warnings

import pytest

from api.data_model import O3DataModel
from api.workflow import o3_schema_version_table, value_table_creators
from base.o3_standard_value import is_coded, is_multi_coded
from cli import main
from helpers.enums import SupportedSQLServers
from helpers.string_helpers import leave_only_letters_numbers_or_underscore
from sql.data_model_to_sql.attribute_to_column import AttributeToSQLColumn, column_name_for
from sql.data_model_to_sql.foreign_keys import (
    foreign_key_columns,
    foreign_key_index_text,
    parent_foreign_key_name,
    parent_foreign_key_text,
    value_table_name,
)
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
# how the goldens' lookup labels were sanitized before #19: letters, digits, whitespace, underscore and dash are kept
_NOT_IN_GOLDEN_LABEL = re.compile(r"[^a-zA-Z0-9_\s-]")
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
        assert _NOT_IN_GOLDEN_LABEL.sub("", item.value_name) == label
        assert (leave_only_letters_numbers_or_underscore(item.key_element.string_code),
                leave_only_letters_numbers_or_underscore(item.attribute.string_code)) == (ke, attr)
        assert by_code[code] == f"('{ke}', '{attr}', {dialect.string_literal(item.value_name)}, '{code}', 'db_creation')"


def _table_of(ke) -> str:
    return leave_only_letters_numbers_or_underscore(ke.string_code)


def _coded_pairs(model: O3DataModel) -> set[tuple[str, str]]:
    """The (table, column) pairs of the model's coded attributes, from the shared predicate (#258): a placeholder-only
    list keeps its ``Id`` name and its String type, so it is neither narrowed nor given a foreign key."""
    return {(_table_of(ke), column_name_for(attr.string_code, True))
            for ke in model.key_elements.values() for attr in ke.list_attributes if is_coded(attr)}


def _multi_pairs(model: O3DataModel) -> set[tuple[str, str]]:
    """The (parent table, column) pairs of the model's multi-coded attributes (#270): the columns that left their
    parent tables for a value table."""
    return {(_table_of(ke), column_name_for(attr.string_code, True))
            for ke in model.key_elements.values() for attr in ke.list_attributes if is_multi_coded(attr)}


def _value_tables(model: O3DataModel) -> dict[str, tuple[str, str]]:
    """{value table name: (parent table, column)} for every multi-coded attribute, named by ``value_table_name``."""
    return {value_table_name(table, column): (table, column) for table, column in sorted(_multi_pairs(model))}


def _create_table_columns(ddl: str) -> dict[str, list[str]]:
    """{table: [first word of each line between ``CREATE TABLE t (`` and the closing ``)``]} of a DDL text."""
    tables: dict[str, list[str]] = {}
    current = None
    for line in ddl.split("\n"):
        if m := re.fullmatch(r"CREATE TABLE (\w+) \(", line):
            current = tables.setdefault(m.group(1), [])
        elif current is not None and line.startswith(")"):
            current = None
        elif current is not None:
            current.append(line.partition(" ")[0])
    return tables


def _strip_value_tables(actual: str, model: O3DataModel, server: SupportedSQLServers) -> str:
    """#270: the DDL without the value tables, each found exactly once by name; on PostgreSQL the block includes the
    table's history block (the ``<T>History`` table and its triggers), on MSSQL the SYSTEM_VERSIONING tail."""
    dialect = get_dialect(server)
    # the CLI default (no PHI); the value tables' text does not depend on it
    creators = {c.table_name: c.sql_table() for c in value_table_creators(model, server, False)}
    assert set(creators) == set(_value_tables(model))
    for table in _value_tables(model):
        name = dialect.identifier(table).strip('"[]')
        if server == SupportedSQLServers.MSSQL:
            block = re.compile(rf"CREATE TABLE {name} \(\n.*?HISTORY_TABLE = dbo\.{name}History\)\);\n\n", re.S)
        else:
            block = re.compile(rf"CREATE TABLE {name} \(\n.*?\)\n;\nCREATE TABLE {name}History \(LIKE {name}\);\n"
                               rf".*?ON {name} FOR EACH STATEMENT EXECUTE FUNCTION o3_history_no_truncate\(\);\n", re.S)
        found = list(block.finditer(actual))
        assert len(found) == 1, name
        # the block is exactly what the value table's creator writes (as every PostgreSQL history block is the
        # dialect's text): a changed value table is not accepted just because it is a value table
        assert found[0].group(0).rstrip("\n") == creators[table].rstrip("\n"), name
        actual = block.sub("", actual)
        assert f"CREATE TABLE {name} " not in actual and f"CREATE TABLE {name}History " not in actual, name
    return actual


def _drop_multi_columns(golden: str, actual: str, model: O3DataModel, phi_allowed: bool,
                        server: SupportedSQLServers) -> str:
    """#270: the golden without its multi-coded parent columns, after checking by name that they are exactly the
    columns the generated parent tables lack. The generated tables have no column the golden lacks. A dropped line is
    the unnarrowed column (``varchar(max)`` on MSSQL, ``text`` on PostgreSQL), and its old NOT NULL equals the
    attribute's ``required`` (D4)."""
    attributes = {(_table_of(ke), column_name_for(attr.string_code, True)): attr
                  for ke in model.key_elements.values() for attr in ke.list_attributes if is_multi_coded(attr)}
    golden_columns, actual_columns = _create_table_columns(golden), _create_table_columns(actual)
    assert set(golden_columns) == set(actual_columns)  # the same tables once the value tables are stripped
    missing = {(t, c) for t, columns in golden_columns.items() for c in set(columns) - set(actual_columns[t])}
    extra = {(t, c) for t, columns in actual_columns.items() for c in set(columns) - set(golden_columns[t])}
    assert not extra
    assert missing == _multi_pairs(model) and missing  # by name, not by count
    lines, table, dropped = [], None, set()
    for line in golden.split("\n"):
        if m := re.fullmatch(r"CREATE TABLE (\w+) \(", line):
            table = m.group(1)
        elif table is not None and line.startswith(")"):
            table = None
        elif table is not None and (table, line.partition(" ")[0]) in missing:
            name, _, rest = line.partition(" ")
            assert rest.startswith(("varchar(max) ", "text ")), line
            required = AttributeToSQLColumn(attributes[(table, name)], phi_allowed, server).required
            assert ("NOT NULL" in rest) is required, line
            dropped.add((table, name))
            continue
        lines.append(line)
    assert dropped == missing  # each multi column appears once in the golden
    return "\n".join(lines)


def _narrow_coded_columns(golden: str, model: O3DataModel) -> str:
    """#253: the MSSQL golden with ``varchar(max)`` replaced by ``varchar(32)`` on exactly the model's single-coded
    columns. A multi-coded column is no parent column any more (#270): ``_drop_multi_columns`` removed it before."""
    coded = _coded_pairs(model) - _multi_pairs(model)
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
    assert narrowed == coded  # each single-coded column appears once in the golden, as varchar(max)
    return "\n".join(lines)


# one coded foreign key (#253): every coded column references the lookup; it is the only statement of this shape
_CODED_FK = re.compile(r"^ALTER TABLE (\w+) ADD CONSTRAINT (\w+) FOREIGN KEY \((\w+)\) REFERENCES "
                       r"StandardValuesLookup \(NumericCode\) ON DELETE NO ACTION ON UPDATE NO ACTION;\n", re.M)


def _strip_coded_foreign_keys(actual: str, model: O3DataModel) -> str:
    """#253: the DDL without its coded foreign key block, which must be one contiguous block of exactly one statement
    per coded column of the model. A multi-coded column's foreign key moved with it (#270): it is on the value table,
    on the same column name, and no foreign key is left on the parent column."""
    multi = _multi_pairs(model)
    expected = (_coded_pairs(model) - multi) | {(value_table_name(t, c), c) for t, c in multi}
    matches = list(_CODED_FK.finditer(actual))
    assert len(matches) == len(expected) > 0
    assert {(m.group(1), m.group(3)) for m in matches} == expected
    assert not {(m.group(1), m.group(3)) for m in matches} & multi  # none left on a parent column
    start, end = matches[0].start(), matches[-1].end()
    assert "".join(m.group(0) for m in matches) == actual[start:end]  # contiguous, nothing between them
    return actual[:start] + actual[end:]


def _strip_parent_foreign_keys(actual: str, model: O3DataModel, server: SupportedSQLServers) -> str:
    """#270: the DDL without the value tables' parent foreign keys: one contiguous block whose set of names equals the
    parent-FK names of the value tables, each statement the one ``parent_foreign_key_text`` writes."""
    tables = _value_tables(model)
    expected = {parent_foreign_key_name(vt, parent, server) for vt, (parent, _) in tables.items()}
    # a foreign key of a value table to a table other than the lookup (the lookup ones are the coded foreign keys)
    names = "|".join(map(re.escape, tables))
    parent_fk = re.compile(rf"^ALTER TABLE ({names}) ADD CONSTRAINT (\w+) FOREIGN KEY \((\w+)\) "
                           r"REFERENCES (?!StandardValuesLookup )(\w+) \((\w+)\) "
                           r"ON DELETE NO ACTION ON UPDATE NO ACTION;\n", re.M)
    matches = list(parent_fk.finditer(actual))
    assert {m.group(2) for m in matches} == expected and len(matches) == len(tables) > 0
    for m in matches:
        assert tables[m.group(1)][0] == m.group(4)
        assert m.group(0) == parent_foreign_key_text(m.group(1), m.group(4), server)
    start, end = matches[0].start(), matches[-1].end()
    assert "".join(m.group(0) for m in matches) == actual[start:end]  # contiguous, nothing between them
    return actual[:start] + actual[end:]


def _strip_foreign_key_indexes(actual: str, model: O3DataModel, server: SupportedSQLServers) -> str:
    """(9): the DDL without its foreign key indexes: one block with one per relationship foreign key, and the sidecar's."""
    columns = foreign_key_columns(model)
    fks = re.findall(r"^ALTER TABLE \S+ ADD CONSTRAINT \S+ FOREIGN KEY \(\S+\) REFERENCES (?!StandardValuesLookup )", actual, re.M)
    assert len(columns) == len(fks) - len(_value_tables(model)) - 1 > 0  # 1: DVHIngestSource
    block = "".join(foreign_key_index_text(table, column, server) for table, column in columns)
    for text in (block, foreign_key_index_text("DVHIngestSource", "DVHCurveId", server)):
        assert actual.count(text) == 1
        actual = actual.replace(text, "")
    return actual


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


@functools.cache
def _generated(flags: tuple[str, ...]) -> tuple[str, O3DataModel]:
    """The CLI's DDL for the 2025 _Fixed schema, and the model it was built from (cached: the text is immutable)."""
    with warnings.catch_warnings():  # --clean warns about an HPV status data type; expected
        warnings.simplefilter("ignore")
        with tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, "out.sql")
            assert main(["-i", _SCHEMA, "-o", out, *flags]) == 0  # the lookup is always built (#253)
            with open(out, newline="", encoding="utf-8") as f:  # PostgreSQL labels may carry non-ASCII
                actual = f.read()
        return actual, O3DataModel(_SCHEMA, clean="--clean" in flags)


def _check_against_golden(actual: str, golden: str, flags: list[str], server: SupportedSQLServers, widened: int,
                          build_flags: str) -> None:
    """Every assertion of the golden comparison: ``actual`` equals the golden plus exactly the allowed delta."""
    model = O3DataModel(_SCHEMA, clean="--clean" in flags)
    with open(os.path.join(_GOLDEN_DIR, golden), newline="", encoding="utf-8") as f:
        expected = f.read()

    assert expected.count(_OLD_LOOKUP_COLUMN) == widened
    expected = expected.replace(_OLD_LOOKUP_COLUMN, _NEW_LOOKUP_COLUMN)
    assert expected.count(_OLD_DICOM_COLUMN) == widened  # one Image.DICOMIMAGE per MSSQL golden (#32)
    expected = expected.replace(_OLD_DICOM_COLUMN, _NEW_DICOM_COLUMN)
    create, insert = o3_schema_version_table(_SCHEMA, server, build_flags)

    assert f", '{build_flags}');\n" in insert  # the literal flags, not a value computed by canonical_build_flags
    actual = _strip_foreign_key_indexes(actual, model, server)  # (9)
    actual = _strip_value_tables(actual, model, server)  # (8): before the history blocks, which hold theirs
    if server == SupportedSQLServers.PSQL:
        assert "o3_history" not in expected and expected.count("HistoryDateTime") == _GOLDEN_TABLES
        actual, history_tables = _strip_psql_history(actual)
        assert len(history_tables) == len(set(history_tables)) == _GOLDEN_TABLES
    expected = _drop_multi_columns(expected, actual, model, "--phi-allowed" in flags, server)
    if server == SupportedSQLServers.MSSQL:
        expected = _narrow_coded_columns(expected, model)
    actual = _strip_coded_foreign_keys(actual, model)
    actual = _strip_parent_foreign_keys(actual, model, server)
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


@pytest.mark.parametrize("golden, flags, server, widened, build_flags", _CASES, ids=[c[0] for c in _CASES])
def test_2025_fixed_ddl_matches_golden(golden, flags, server, widened, build_flags):
    actual, _ = _generated(tuple(flags))
    _check_against_golden(actual, golden, flags, server, widened, build_flags)


def _add_column_to_parent(actual: str) -> str:
    """One extra column on the Patient table (a parent of value tables)."""
    return actual.replace("CREATE TABLE Patient (\n", "CREATE TABLE Patient (\nSYNTHETIC_ExtraColumn int NULL,\n", 1)


def _drop_a_single_parent_column(actual: str) -> str:
    """A single-valued column removed from Patient: the missing set is then no longer exactly the multi-coded set."""
    return re.sub(r"^DateOfBirth [^\n]*\n", "", actual, count=1, flags=re.M)


def _add_a_statement_between_the_foreign_keys(actual: str) -> str:
    """A line inside the parent foreign key block (between two of its statements): it stops being contiguous."""
    marker = "ALTER TABLE PatientInformation_Insurance ADD CONSTRAINT "
    assert marker in actual
    return actual.replace(marker, "-- SYNTHETIC_comment\n" + marker, 1)


def _move_a_coded_foreign_key_back_to_the_parent(actual: str) -> str:
    """The coded FK of Patient_Race put back on Patient.RaceId (where it was before the value tables)."""
    old = "ALTER TABLE Patient_Race ADD CONSTRAINT "
    assert old in actual
    return re.sub(r"ALTER TABLE Patient_Race (ADD CONSTRAINT \w+ FOREIGN KEY \()RaceId"
                  r"(\) REFERENCES StandardValuesLookup)", r"ALTER TABLE Patient \1RaceId\2", actual, count=1)


def _extra_table(actual: str) -> str:
    """A table the golden does not have, right before the lookup."""
    lookup = "CREATE TABLE StandardValuesLookup ("
    return actual.replace(lookup, "CREATE TABLE SYNTHETIC_Extra (SYNTHETIC_ExtraId int NULL);\n" + lookup, 1)


def _add_column_to_a_value_table(actual: str) -> str:
    """One extra column on a value table: the stripped block must be exactly what the value table's creator writes."""
    head = "CREATE TABLE Patient_Race (\n"
    return actual.replace(head, head + "SYNTHETIC_ExtraColumn int NULL,\n", 1)


_MUTATIONS = [_add_column_to_parent, _drop_a_single_parent_column, _add_a_statement_between_the_foreign_keys,
              _move_a_coded_foreign_key_back_to_the_parent, _extra_table, _add_column_to_a_value_table]


@pytest.mark.parametrize("mutate", _MUTATIONS, ids=[m.__name__.lstrip("_") for m in _MUTATIONS])
@pytest.mark.parametrize("golden, flags, server, widened, build_flags", [_CASES[0], _CASES[2]],
                         ids=["mssql", "psql"])
def test_a_change_outside_the_value_tables_still_fails(golden, flags, server, widened, build_flags, mutate):
    """AC7: the allowance accepts the value tables and the columns that moved, and nothing else. The unmutated text
    passes; the same text with one change outside the value tables fails the comparison."""
    actual, _ = _generated(tuple(flags))
    _check_against_golden(actual, golden, flags, server, widened, build_flags)
    mutated = mutate(actual)
    assert mutated != actual
    with pytest.raises(AssertionError):
        _check_against_golden(mutated, golden, flags, server, widened, build_flags)


def test_module_docstring_lists_item_6_before_6a():
    doc = __doc__
    assert doc.index("(6)") < doc.index("(6a)")
