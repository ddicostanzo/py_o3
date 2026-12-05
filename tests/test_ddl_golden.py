"""AC8: the 2025 _Fixed DDL equals the goldens captured from master, plus only the allowed delta.

The allowed delta is (1) the trailing AriaSourceKey and O3SchemaVersion statements (the latter with their
BuildFlags column) and (2) the widened
StandardValueItemName column and (3) Image.DICOMIMAGE as varbinary(max) (both MSSQL only; PostgreSQL emits ``text``
and ``bytea`` either way) and (4) the StandardValuesLookup INSERT rows (#40): the goldens were captured while
attributes sharing a ValueName overwrote each other's lists, so every golden row must still be present, and the row
count must equal the model's total standard values, and (5) PostgreSQL trigger-based history (#44): the trigger
functions before the first table and, after each table's ";", its <T>History table and three triggers, each block
exactly the dialect's text for that table and exactly 56 of them (every golden table). The goldens stay unedited, so
any other change fails.
Regeneration follows tests/fixtures/ddl/README.md.
"""
import os
import re
import warnings
from collections import Counter

import pytest

from api.data_model import O3DataModel
from api.workflow import o3_schema_version_table
from cli import main
from helpers.enums import SupportedSQLServers
from sql.dialects.psql_dialect import PSQLDialect
from sql.owned_tables import aria_source_key_create

_ROOT = os.path.join(os.path.dirname(__file__), "..")
_SCHEMA = os.path.join(_ROOT, "src", "Resources", "O3_20250128_Fixed.json")
_GOLDEN_DIR = os.path.join(os.path.dirname(__file__), "fixtures", "ddl")

_OLD_LOOKUP_COLUMN = "StandardValueItemName varchar(256) NOT NULL, \n"
_NEW_LOOKUP_COLUMN = "StandardValueItemName varchar(1024) NOT NULL, \n"
_OLD_DICOM_COLUMN = "DICOMIMAGE varbinary NULL,"
_NEW_DICOM_COLUMN = "DICOMIMAGE varbinary(max) NULL,"
# one INSERT batch: the header line, then one row per line, the last ending in ");" (#40)
_LOOKUP_INSERT = re.compile(
    r"^INSERT INTO StandardValuesLookup \([^\n]*\) VALUES\n(.*?'db_creation'\));\n", re.S | re.M)


# one PostgreSQL history block (#44): what PSQLDialect.table_suffix adds after a table's ";"
# It ends at the base table's TRUNCATE trigger: the history table's own one (#92) comes first.
_HISTORY_BLOCK = re.compile(r"(?<=\n;)\nCREATE TABLE (\w+)History \(LIKE \w+\);\n.*?"
                            r"ON \1 FOR EACH STATEMENT EXECUTE FUNCTION o3_history_no_truncate\(\);", re.S)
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


def _split_lookup_rows(ddl: str) -> tuple[str, Counter]:
    """The DDL without its StandardValuesLookup INSERT batches, and the multiset of their rows.

    A Counter, not a set, so a duplicate NumericCode row (#20) does not collapse.
    """
    rows: Counter = Counter()
    for batch in _LOOKUP_INSERT.findall(ddl):
        for line in batch.split("\n"):
            row = line.removesuffix(",")
            assert row.startswith("(") and row.endswith(", 'db_creation')"), line
            rows[row] += 1
    return _LOOKUP_INSERT.sub("", ddl), rows


# (golden file, CLI flags, server, occurrences of the widened lookup column line, literal BuildFlags value)
_CASES = [
    ("o3_20250128_fixed_mssql.sql", ["-s", "mssql"], SupportedSQLServers.MSSQL, 1, "include_lookup"),
    ("o3_20250128_fixed_mssql_clean.sql", ["-s", "mssql", "--clean"], SupportedSQLServers.MSSQL, 1, "clean,include_lookup"),
    ("o3_20250128_fixed_psql.sql", ["-s", "psql"], SupportedSQLServers.PSQL, 0, "include_lookup"),
    ("o3_20250128_fixed_psql_clean.sql", ["-s", "psql", "--clean"], SupportedSQLServers.PSQL, 0, "clean,include_lookup"),
]


@pytest.mark.parametrize("golden, flags, server, widened, build_flags", _CASES, ids=[c[0] for c in _CASES])
def test_2025_fixed_ddl_matches_golden(tmp_path, golden, flags, server, widened, build_flags):
    out = tmp_path / "out.sql"
    with warnings.catch_warnings():  # --clean warns about an HPV status data type; expected
        warnings.simplefilter("ignore")
        assert main(["-i", _SCHEMA, "-o", str(out), *flags, "--include-lookup"]) == 0
        model = O3DataModel(_SCHEMA, clean="--clean" in flags)
    with open(out, newline="") as f:
        actual = f.read()
    with open(os.path.join(_GOLDEN_DIR, golden), newline="") as f:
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
    expected, golden_rows = _split_lookup_rows(expected)
    actual, actual_rows = _split_lookup_rows(actual)
    # #40: every golden lookup row survives, and the lookup now carries every standard value in the model
    total = sum(len(a.standard_values_list) for ke in model.key_elements.values() for a in ke.list_attributes)
    assert golden_rows <= actual_rows
    assert actual_rows.total() == total > golden_rows.total()
    # the golden ends at the DVHIngestSource FK (no trailing newline); the CLI adds "\n", then the AriaSourceKey
    # table, then the version table
    assert actual == expected + "\n" + aria_source_key_create(server) + create + insert
