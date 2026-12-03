"""AC8: the 2025 _Fixed DDL equals the goldens captured from master, plus only the allowed delta.

The allowed delta is (1) the trailing O3SchemaVersion statements (with their BuildFlags column) and (2) the widened
StandardValueItemName column and (3) Image.DICOMIMAGE as varbinary(max) (both MSSQL only; PostgreSQL emits ``text``
and ``bytea`` either way). The goldens stay
unedited, so any other change fails. Regeneration follows tests/fixtures/ddl/README.md.
"""
import os
import warnings

import pytest

from api.workflow import o3_schema_version_table
from cli import main
from helpers.enums import SupportedSQLServers

_ROOT = os.path.join(os.path.dirname(__file__), "..")
_SCHEMA = os.path.join(_ROOT, "src", "Resources", "O3_20250128_Fixed.json")
_GOLDEN_DIR = os.path.join(os.path.dirname(__file__), "fixtures", "ddl")

_OLD_LOOKUP_COLUMN = "StandardValueItemName varchar(256) NOT NULL, \n"
_NEW_LOOKUP_COLUMN = "StandardValueItemName varchar(1024) NOT NULL, \n"
_OLD_DICOM_COLUMN = "DICOMIMAGE varbinary NULL,"
_NEW_DICOM_COLUMN = "DICOMIMAGE varbinary(max) NULL,"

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
    # the golden ends at the DVHIngestSource FK (no trailing newline); the CLI adds "\n" before the version table
    assert actual == expected + "\n" + create + insert
