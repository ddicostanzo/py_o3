"""Tests for tools/gen_dwh_fixture_ddl.py: the synthetic Aria DWH schema of the load-aria integration test.

The committed ``tests/fixtures/aria_dwh/dwh_schema.sql`` must be what the generator builds from the committed schema
export and ``aria_load.queries.DWH_COLUMNS``. The rules are tested on synthetic export rows (``SYNTHETIC_`` tables).
"""
import csv
import io
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "tools" / "gen_dwh_fixture_ddl.py"
FIXTURE = ROOT / "tests" / "fixtures" / "aria_dwh" / "dwh_schema.sql"

sys.path.insert(0, str(ROOT / "tools"))
import gen_dwh_fixture_ddl as gen  # noqa: E402

from aria_load.queries import DWH_COLUMNS  # noqa: E402

HEADER = ["SchemaName", "TableName", "OrdinalPos", "ColumnName", "DataType", "Length_Precision", "IsNullable",
          "IsIdentity", "IsPrimaryKey", "IsForeignKey", "DefaultValue", "ColumnDescription"]


def _export(*rows, schema="DWH") -> str:
    """A schema export as CSV text; a row is (table, ordinal, name, type, length, nullable, identity, pk, default)."""
    out = io.StringIO(newline="")
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(HEADER)
    for table, ordinal, name, data_type, length, nullable, identity, pk, default in rows:
        writer.writerow([schema, table, ordinal, name, data_type, length, nullable, identity, pk, 0, default, "NULL"])
    return out.getvalue()


def _columns(tmp_path, *rows, schema="DWH"):
    path = tmp_path / "columns.csv"
    path.write_text(_export(*rows, schema=schema), encoding="utf-8", newline="")
    return gen.read_columns(path)


# ------------------------------------------------------------------------------------------------- committed file

def test_committed_fixture_is_what_the_generator_builds():
    assert FIXTURE.read_bytes() == gen.build().encode("utf-8")


def test_committed_fixture_is_lf_with_trailing_newline():
    raw = FIXTURE.read_bytes()
    assert b"\r" not in raw
    assert raw.endswith(b"\n") and not raw.endswith(b"\n\n")


def test_check_mode_passes_on_the_committed_file_and_fails_on_a_changed_one(tmp_path):
    ok = subprocess.run([sys.executable, str(SCRIPT), "--check"], capture_output=True, text=True, check=False)
    assert ok.returncode == 0, ok.stderr
    stale = tmp_path / "dwh_schema.sql"
    stale.write_bytes(FIXTURE.read_bytes() + b"-- edited\n")
    bad = subprocess.run([sys.executable, str(SCRIPT), "--check", "--out", str(stale)], capture_output=True,
                         text=True, check=False)
    assert bad.returncode == 1 and "out of date" in bad.stderr
    assert stale.read_bytes().endswith(b"-- edited\n")  # --check never writes


def test_script_writes_the_same_bytes(tmp_path):
    out = tmp_path / "out" / "dwh_schema.sql"
    done = subprocess.run([sys.executable, str(SCRIPT), "--out", str(out)], capture_output=True, text=True,
                          check=False)
    assert done.returncode == 0, done.stderr
    assert out.read_bytes() == FIXTURE.read_bytes()


def test_every_value_type_the_loader_reads_has_a_mapping():
    columns = gen.read_columns()
    aliases = {columns[t][c].data_type for t, names in DWH_COLUMNS.items() for c in names
               if columns[t][c].data_type.startswith("VDT_")}
    assert aliases and aliases <= set(gen.VDT_TYPES)
    assert set(gen.VDT_TYPES) == aliases  # no stale entry


def test_the_prescription_tables_are_in_the_fixture_with_the_enum_role_as_int():
    text = FIXTURE.read_text(encoding="utf-8")
    for table in ("DimPrescription", "DimPrescriptionAnatomy", "FactPatientPrescription"):
        assert f"CREATE TABLE DWH.{table} (" in text, table
        assert table in DWH_COLUMNS
    assert "AnatomyRole int NOT NULL" in text
    assert "ctrPrescriptionSer int NOT NULL" in text  # DimPrescription and DimPrescriptionAnatomy (not nullable)
    assert "ItemValueUnit nvarchar(16) NULL" in text


# ------------------------------------------------------------------------------------------------ type mapping

@pytest.mark.parametrize(("data_type", "length", "expected"), [
    ("VDT_SERIALNUMBER", "", "int"),
    ("VDT_STRING16", "", "nvarchar(16)"),
    ("VDT_FLOAT", "", "float"),
    ("VDT_DATETIME", "", "datetime"),
    ("VDT_ENUM", "", "int"),
    ("VDT_USERNAME", "", "nvarchar(64)"),
    ("int", "", "int"),
    ("bit", "", "bit"),
    ("nvarchar", "25", "nvarchar(25)"),
    ("nvarchar", "MAX", "nvarchar(max)"),
    ("varchar", "10", "varchar(10)"),
    ("decimal", "11,4", "decimal(11,4)"),
    ("numeric", "6,2", "numeric(6,2)"),
])
def test_sql_type(data_type, length, expected):
    assert gen.sql_type(data_type, length) == expected


def test_unknown_value_type_fails_and_names_the_type():
    with pytest.raises(gen.FixtureDdlError, match="VDT_SYNTHETIC_UNKNOWN"):
        gen.sql_type("VDT_SYNTHETIC_UNKNOWN")


def test_unsupported_base_type_fails_and_names_the_type():
    with pytest.raises(gen.FixtureDdlError, match="sysname"):
        gen.sql_type("sysname")


@pytest.mark.parametrize(("data_type", "length"), [("nvarchar", ""), ("nvarchar", "0"), ("decimal", "11"),
                                                    ("decimal", "a,b")])
def test_malformed_length_or_precision_fails(data_type, length):
    with pytest.raises(gen.FixtureDdlError):
        gen.sql_type(data_type, length)


def test_generator_fails_on_an_unknown_value_type_in_a_wanted_column(tmp_path):
    columns = _columns(tmp_path, ("SYNTHETIC_T", 1, "Col", "VDT_SYNTHETIC_UNKNOWN", "", 0, 0, 0, "NULL"))
    with pytest.raises(gen.FixtureDdlError, match="VDT_SYNTHETIC_UNKNOWN"):
        gen.generate_ddl(columns, {"SYNTHETIC_T": ["Col"]})


# ------------------------------------------------------------------------------------------------- DDL rendering

def test_only_the_wanted_tables_and_columns_are_emitted_in_ordinal_order(tmp_path):
    columns = _columns(
        tmp_path,
        ("SYNTHETIC_A", 3, "Third", "VDT_INT", "", 1, 0, 0, "NULL"),
        ("SYNTHETIC_A", 1, "First", "VDT_STRING16", "", 0, 0, 0, "NULL"),
        ("SYNTHETIC_A", 2, "Unwanted", "VDT_INT", "", 1, 0, 0, "NULL"),
        ("SYNTHETIC_B", 1, "Other", "VDT_INT", "", 1, 0, 0, "NULL"))
    ddl = gen.generate_ddl(columns, {"SYNTHETIC_A": ["Third", "First"]})
    assert "SYNTHETIC_B" not in ddl and "Unwanted" not in ddl
    assert ddl.index("First nvarchar(16) NOT NULL") < ddl.index("Third int NULL")


def test_identity_primary_key_default_and_nullability(tmp_path):
    columns = _columns(
        tmp_path,
        ("SYNTHETIC_A", 1, "SyntheticId", "VDT_SERIALNUMBER", "", 0, 1, 1, "NULL"),
        ("SYNTHETIC_A", 2, "Flag", "VDT_STRING10", "", 0, 0, 0, "('RO')"),
        ("SYNTHETIC_A", 3, "Num", "VDT_INT", "", 0, 0, 0, "((0))"),
        ("SYNTHETIC_A", 4, "Free", "VDT_INT", "", 1, 0, 0, "NULL"))
    ddl = gen.generate_ddl(columns, {"SYNTHETIC_A": ["SyntheticId", "Flag", "Num", "Free"]})
    assert "SyntheticId int IDENTITY(1,1) NOT NULL," in ddl
    assert "Flag nvarchar(10) NOT NULL CONSTRAINT DF_SYNTHETIC_A_Flag DEFAULT ('RO')" in ddl
    assert "Num int NOT NULL CONSTRAINT DF_SYNTHETIC_A_Num DEFAULT ((0))" in ddl
    assert "    Free int NULL,\n" in ddl
    assert "CONSTRAINT PK_SYNTHETIC_A PRIMARY KEY (SyntheticId)" in ddl


def test_primary_key_is_left_out_when_a_key_column_is_not_wanted(tmp_path):
    columns = _columns(
        tmp_path,
        ("SYNTHETIC_A", 1, "KeyOne", "VDT_INT", "", 0, 0, 1, "NULL"),
        ("SYNTHETIC_A", 2, "KeyTwo", "VDT_INT", "", 0, 0, 1, "NULL"),
        ("SYNTHETIC_A", 3, "Other", "VDT_INT", "", 1, 0, 0, "NULL"))
    assert "PRIMARY KEY" not in gen.generate_ddl(columns, {"SYNTHETIC_A": ["KeyOne", "Other"]})
    assert "PRIMARY KEY (KeyOne, KeyTwo)" in gen.generate_ddl(columns, {"SYNTHETIC_A": ["KeyOne", "KeyTwo"]})


def test_schema_is_created_first_and_every_table_is_in_it(tmp_path):
    columns = _columns(tmp_path, ("SYNTHETIC_A", 1, "Col", "VDT_INT", "", 1, 0, 0, "NULL"))
    ddl = gen.generate_ddl(columns, {"SYNTHETIC_A": ["Col"]})
    code = [line for line in ddl.splitlines() if not line.startswith("--")]
    assert code[0].startswith("IF SCHEMA_ID(N'DWH') IS NULL") and "CREATE SCHEMA DWH" in code[0]
    assert "CREATE TABLE DWH.SYNTHETIC_A (" in ddl
    assert "\nGO" not in ddl  # one batch, so pyodbc and sqlcmd run it the same way


def test_missing_table_or_column_fails_and_names_it(tmp_path):
    columns = _columns(tmp_path, ("SYNTHETIC_A", 1, "Col", "VDT_INT", "", 1, 0, 0, "NULL"))
    with pytest.raises(gen.FixtureDdlError, match="SYNTHETIC_MISSING"):
        gen.generate_ddl(columns, {"SYNTHETIC_MISSING": ["Col"]})
    with pytest.raises(gen.FixtureDdlError, match=r"SYNTHETIC_A\.NoSuchColumn"):
        gen.generate_ddl(columns, {"SYNTHETIC_A": ["NoSuchColumn"]})


def test_only_the_dwh_schema_is_read(tmp_path):
    columns = _columns(tmp_path, ("SYNTHETIC_A", 1, "Col", "VDT_INT", "", 1, 0, 0, "NULL"), schema="dbo")
    assert columns == {}


@pytest.mark.parametrize("default", ["(getdate())", "('x'); DROP TABLE t", "((0)", "(1+1)"])
def test_an_unsafe_default_is_refused(tmp_path, default):
    columns = _columns(tmp_path, ("SYNTHETIC_A", 1, "Col", "VDT_INT", "", 0, 0, 0, default))
    with pytest.raises(gen.FixtureDdlError, match="default"):
        gen.generate_ddl(columns, {"SYNTHETIC_A": ["Col"]})


def test_an_unsafe_identifier_is_refused(tmp_path):
    columns = _columns(tmp_path, ("SYNTHETIC_A", 1, "Col]; DROP", "VDT_INT", "", 1, 0, 0, "NULL"))
    with pytest.raises(gen.FixtureDdlError, match="unsafe"):
        gen.generate_ddl(columns, {"SYNTHETIC_A": ["Col]; DROP"]})
