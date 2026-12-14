"""Generate the synthetic Aria DWH fixture DDL for the load-aria integration test.

Usage::

    python tools/gen_dwh_fixture_ddl.py            # rewrite tests/fixtures/aria_dwh/dwh_schema.sql
    python tools/gen_dwh_fixture_ddl.py --check    # exit 1 when the committed file differs from a fresh build

The DDL holds only the ``DWH`` tables and columns that ``aria_load.queries.DWH_COLUMNS`` lists, taken from the committed
Aria schema export ``docs/resources/schema_columns.csv`` (no SQL is parsed). The export names most column types by the
Aria value-type alias (``VDT_*``); ``VDT_TYPES`` maps each alias the subset uses to a base SQL Server type by name. An
alias that is not in the table fails the build and names the alias, so a new column can never silently get a guessed
type. Spec: docs/specs/2026-12-04-aria-load.md section 9 (Integration).
"""
from __future__ import annotations

import argparse
import csv
import re
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
COLUMNS_CSV = ROOT / "docs" / "resources" / "schema_columns.csv"
FIXTURE = ROOT / "tests" / "fixtures" / "aria_dwh" / "dwh_schema.sql"
SCHEMA = "DWH"

# Aria value-type alias -> base SQL Server type. Strings are nvarchar (the Aria DWH holds Unicode text); the number in a
# VDT_STRING<n> name is its length. Serial numbers are int. Only the aliases the loader's columns use are listed.
VDT_TYPES: dict[str, str] = {
    "VDT_SERIALNUMBER": "int",
    "VDT_INT": "int",
    "VDT_COUNT": "int",
    "VDT_FLOAT": "float",
    "VDT_ENERGY": "float",
    "VDT_DATETIME": "datetime",
    "VDT_DATETIMESTAMP": "datetime",
    "VDT_STRING10": "nvarchar(10)",
    "VDT_STRING16": "nvarchar(16)",
    "VDT_STRING64": "nvarchar(64)",
    "VDT_STRING254": "nvarchar(254)",
    "VDT_STRING256": "nvarchar(256)",
    "VDT_STRING1024": "nvarchar(1024)",
    "VDT_ID": "nvarchar(64)",
    "VDT_UID": "nvarchar(64)",
    "VDT_NAME": "nvarchar(256)",
    "VDT_COMMENT": "nvarchar(max)",
    "VDT_POSTALCODE": "nvarchar(25)",
    "VDT_TREATMENTTYPE": "nvarchar(16)",
    "VDT_ENERGYMODE": "nvarchar(16)",
    "VDT_OBJECTSTATUS": "nvarchar(16)",
    "VDT_ACTIVITYCODE": "nvarchar(64)",
    # The export gives no length for the alias (DimPatient.HstryUserName, the DWH's last modifier). A user name is an
    # Aria login (acIntf, txIntf, short ids), the same family as VDT_ID / VDT_UID / VDT_ACTIVITYCODE; 64 matches them.
    "VDT_USERNAME": "nvarchar(64)",
    "VDT_TABLENAME": "nvarchar(64)",  # the export gives no length; 64 holds the add-on types ('PrimaryFluenceMode')
    # Aria enumerations (DimPrescriptionAnatomy.AnatomyRole) are integer codes; the export gives no length or
    # labels. The loader compares the role with 2 and reads it as an int whether the driver returns a number or text
    # (dwh_reader._role), so an int fixture column behaves like the real one either way.
    "VDT_ENUM": "int",
}

_SIMPLE_TYPES = frozenset({"int", "bigint", "bit", "tinyint", "datetime", "float", "uniqueidentifier"})
_LENGTH_TYPES = frozenset({"nvarchar", "varchar", "nchar"})
_SCALE_TYPES = frozenset({"decimal", "numeric"})
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_DEFAULT = re.compile(r"^\(+(?:'[^']*'|-?\d+(?:\.\d+)?)\)+$")  # ('RO'), ((0)): a literal in parentheses, nothing else


class FixtureDdlError(ValueError):
    """The fixture DDL cannot be built from the schema export (unknown type, missing column, unsafe value)."""


@dataclass(frozen=True)
class Column:
    """One ``DWH`` column as the schema export describes it.

    Attributes
    ----------
    table, name : str
        Table and column name.
    ordinal : int
        Position in the table (``OrdinalPos``).
    data_type, length_precision : str
        ``DataType`` and ``Length_Precision`` cells, unchanged (``VDT_*`` alias or base type; ``25``, ``11,4``, ``MAX``).
    nullable, identity, primary_key : bool
        ``IsNullable``, ``IsIdentity``, ``IsPrimaryKey``.
    default : str or None
        ``DefaultValue`` cell (``('RO')``, ``((0))``), None when the export holds ``NULL`` or nothing.
    """

    table: str
    name: str
    ordinal: int
    data_type: str
    length_precision: str
    nullable: bool
    identity: bool
    primary_key: bool
    default: str | None


def sql_type(data_type: str, length_precision: str = "") -> str:
    """The base SQL Server type of a schema-export type.

    Parameters
    ----------
    data_type : str
        The ``DataType`` cell: a ``VDT_*`` alias in ``VDT_TYPES`` or a base type (``int``, ``bigint``, ``bit``,
        ``tinyint``, ``datetime``, ``float``, ``uniqueidentifier``, ``nvarchar``, ``varchar``, ``nchar``, ``decimal``,
        ``numeric``).
    length_precision : str, default ""
        The ``Length_Precision`` cell: a length (or ``MAX``) for the string types, ``p,s`` for ``decimal`` and
        ``numeric``. Ignored for the other types.

    Returns
    -------
    str
        e.g. ``int``, ``nvarchar(16)``, ``nvarchar(max)``, ``decimal(11,4)``.

    Raises
    ------
    FixtureDdlError
        If the type is an alias not in ``VDT_TYPES`` or a base type this generator does not render (the message names
        the type), or a length / precision cell is malformed.
    """
    if data_type.startswith("VDT_"):
        if data_type not in VDT_TYPES:
            raise FixtureDdlError(f"unknown Aria value type {data_type}: add it to VDT_TYPES")
        return VDT_TYPES[data_type]
    if data_type in _SIMPLE_TYPES:
        return data_type
    if data_type in _LENGTH_TYPES:
        if length_precision.upper() == "MAX":
            return f"{data_type}(max)"
        if length_precision.isdigit() and int(length_precision) > 0:
            return f"{data_type}({int(length_precision)})"
        raise FixtureDdlError(f"column type {data_type} needs a length, got {length_precision!r}")
    if data_type in _SCALE_TYPES:
        match = re.fullmatch(r"(\d+),(\d+)", length_precision)
        if match is None:
            raise FixtureDdlError(f"column type {data_type} needs precision and scale, got {length_precision!r}")
        return f"{data_type}({match.group(1)},{match.group(2)})"
    raise FixtureDdlError(f"unsupported column type {data_type}")


def read_columns(csv_path: Path | str = COLUMNS_CSV, schema: str = SCHEMA) -> dict[str, dict[str, Column]]:
    """Read the columns of one schema from the schema export.

    Parameters
    ----------
    csv_path : Path or str, default the committed ``docs/resources/schema_columns.csv``
        The export with the header ``SchemaName,TableName,OrdinalPos,ColumnName,DataType,Length_Precision,IsNullable,
        IsIdentity,IsPrimaryKey,...,DefaultValue,...``.
    schema : str, default "DWH"
        Only rows of this ``SchemaName`` are read.

    Returns
    -------
    dict[str, dict[str, Column]]
        Table name to column name to ``Column``.
    """
    tables: dict[str, dict[str, Column]] = {}
    with open(csv_path, newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            if row["SchemaName"] != schema:
                continue
            default = row["DefaultValue"].strip()
            column = Column(
                table=row["TableName"], name=row["ColumnName"], ordinal=int(row["OrdinalPos"]),
                data_type=row["DataType"].strip(), length_precision=row["Length_Precision"].strip(),
                nullable=row["IsNullable"] == "1", identity=row["IsIdentity"] == "1",
                primary_key=row["IsPrimaryKey"] == "1", default=None if default in ("", "NULL") else default)
            tables.setdefault(column.table, {})[column.name] = column
    return tables


def _identifier(name: str, kind: str) -> str:
    if not _IDENTIFIER.match(name):
        raise FixtureDdlError(f"unsafe {kind} name {name!r}")
    return name


def _column_line(column: Column) -> str:
    parts = [_identifier(column.name, "column"), sql_type(column.data_type, column.length_precision)]
    if column.identity:
        parts.append("IDENTITY(1,1)")
    parts.append("NULL" if column.nullable else "NOT NULL")
    if column.default is not None:
        if not _DEFAULT.match(column.default) or column.default.count("(") != column.default.count(")"):
            raise FixtureDdlError(f"unsupported default on {column.table}.{column.name}")
        parts.append(f"CONSTRAINT DF_{column.table}_{column.name} DEFAULT {column.default}")
    return "    " + " ".join(parts)


def generate_ddl(columns: Mapping[str, Mapping[str, Column]], wanted: Mapping[str, Sequence[str]]) -> str:
    """Build the fixture DDL for exactly the wanted tables and columns.

    Tables come in the order of ``wanted``, columns in their ``OrdinalPos`` order. An identity column gets
    ``IDENTITY(1,1)`` (the seed inserts explicit ids with ``SET IDENTITY_INSERT``). The primary key is emitted only
    when every key column of the table is wanted. No foreign keys are created: the subset has no parent rows for
    the tables it leaves out, and the seed controls every id.

    Parameters
    ----------
    columns : Mapping[str, Mapping[str, Column]]
        The schema export as ``read_columns`` returns it.
    wanted : Mapping[str, Sequence[str]]
        Table to the columns to create, normally ``aria_load.queries.DWH_COLUMNS``.

    Returns
    -------
    str
        The DDL with LF line endings and a trailing newline. It is one batch (no ``GO``): ``IF SCHEMA_ID`` creates the
        ``DWH`` schema, then one ``CREATE TABLE`` per table.

    Raises
    ------
    FixtureDdlError
        If a wanted table or column is missing from the export, or a column type cannot be mapped.
    """
    out = [
        "-- Generated by tools/gen_dwh_fixture_ddl.py from docs/resources/schema_columns.csv. Do not edit.",
        "-- Synthetic Aria DWH subset: only the tables and columns aria_load.queries reads.",
        f"IF SCHEMA_ID(N'{SCHEMA}') IS NULL EXEC(N'CREATE SCHEMA {SCHEMA}');",
    ]
    for table, names in wanted.items():
        if table not in columns:
            raise FixtureDdlError(f"table {SCHEMA}.{table} is not in the schema export")
        missing = [n for n in names if n not in columns[table]]
        if missing:
            raise FixtureDdlError(f"column {SCHEMA}.{table}.{missing[0]} is not in the schema export")
        selected = sorted((columns[table][n] for n in dict.fromkeys(names)), key=lambda c: c.ordinal)
        lines = [_column_line(c) for c in selected]
        key_columns = [c.name for c in sorted(columns[table].values(), key=lambda c: c.ordinal) if c.primary_key]
        if key_columns and all(k in {c.name for c in selected} for k in key_columns):
            lines.append(f"    CONSTRAINT PK_{_identifier(table, 'table')} PRIMARY KEY ({', '.join(key_columns)})")
        body = ",\n".join(lines)
        out.append(f"\nCREATE TABLE {SCHEMA}.{_identifier(table, 'table')} (\n{body}\n);")
    return "\n".join(out) + "\n"


def build(csv_path: Path | str = COLUMNS_CSV) -> str:
    """The fixture DDL for ``aria_load.queries.DWH_COLUMNS`` from the committed schema export.

    Parameters
    ----------
    csv_path : Path or str, default the committed ``docs/resources/schema_columns.csv``
        The schema export.

    Returns
    -------
    str
        The DDL text, byte for byte what the committed fixture must hold.
    """
    sys.path.insert(0, str(ROOT / "src"))
    from aria_load.queries import DWH_COLUMNS

    return generate_ddl(read_columns(csv_path), DWH_COLUMNS)


def main(argv: list[str] | None = None) -> int:
    """Write the fixture DDL, or with ``--check`` compare it with the committed file.

    Parameters
    ----------
    argv : list[str], optional
        Arguments; ``sys.argv[1:]`` when None. ``--check`` compares, ``--csv`` and ``--out`` override the paths.

    Returns
    -------
    int
        0 on success, 1 when ``--check`` finds a difference or the DDL cannot be built.
    """
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--check", action="store_true", help="compare with the committed file, write nothing")
    parser.add_argument("--csv", type=Path, default=COLUMNS_CSV, help="schema export (default: committed CSV)")
    parser.add_argument("--out", type=Path, default=FIXTURE, help="fixture file (default: committed fixture)")
    args = parser.parse_args(argv)
    try:
        ddl = build(args.csv)
    except FixtureDdlError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    if args.check:
        if not args.out.is_file() or args.out.read_bytes() != ddl.encode("utf-8"):
            print(f"error: {args.out} is out of date; run tools/gen_dwh_fixture_ddl.py", file=sys.stderr)
            return 1
        return 0
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_bytes(ddl.encode("utf-8"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
