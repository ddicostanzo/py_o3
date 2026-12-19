"""Probes of an O3 database that both writers (``load-aria`` and ``ingest-dicom``) run before they write.

This module needs no ODBC driver: it takes an open DB-API cursor, and nothing it imports (``foreign_keys`` pulls in the
driver-free DDL generator) loads ``pyodbc``. ``ingest-dicom`` imports it, and an ingest dry run must not import
``pyodbc``.

Each step runs on a cursor the caller opened and returns its fixed failure message, or None when it passes. A SQL
error in a step is that step's failure; the driver message is never kept, because it can quote a bound value or a
connection string. The caller composes the steps (``load-aria``: version with ``require_phi``, ``AriaSourceKey``,
visible, coded FK, clock; ``ingest-dicom``: version, visible, coded FK) and ends the read transaction itself.

* ``check_version``: the newest ``O3SchemaVersion`` row has the ``SchemaSha256`` of the packaged schema file and,
  when ``require_phi``, ``phi_allowed`` among its ``BuildFlags``.
* ``check_visible``: ``Patient`` and ``StandardValuesLookup`` exist and the login can see them. For a login with no
  permission on a table ``OBJECT_ID`` is NULL, exactly as for a table that does not exist, so this step names the
  table and the missing permission instead of calling the database old.
* ``check_coded_fk``: ``sys.foreign_keys`` has a foreign key from the coded column of ``Patient`` to
  ``StandardValuesLookup.NumericCode`` (#253, #258). A database built by the older generator has the same schema SHA
  and ``BuildFlags`` but holds value names, so this is what tells the two apart.

Every name is bound as a parameter, and resolves like any unqualified name (the login's default schema).
"""
from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Any

from sql.data_model_to_sql.foreign_keys import LOOKUP_KEY_COLUMN, LOOKUP_TABLE_NAME

PACKAGED_SCHEMA_FILE = Path(__file__).resolve().parent.parent / "Resources" / "O3_20261106_Fixed.json"
PHI_FLAG = "phi_allowed"
CODED_FK_PARENT_TABLE = "Patient"

MSG_O3 = "cannot open the O3 connection ({error_class})"
MSG_VERSION_READ = "O3SchemaVersion cannot be read or has no row"
MSG_VERSION = "the O3 database was not built from the packaged O3_20261106_Fixed.json"
MSG_PHI = "the O3 database was not built with --phi-allowed"
MSG_NOT_VISIBLE = ("{table} does not exist or the O3 login cannot see it; grant the login SELECT on {table}, "
                   "or rebuild the database from the current DDL")
MSG_CODED_FK = ("the O3 database was built before coded columns stored O3 codes "
                "(Patient.SexAtBirthId is not a foreign key to StandardValuesLookup); rebuild it from the current DDL")

VERSION_SQL = "SELECT TOP (1) SchemaSha256, BuildFlags FROM O3SchemaVersion ORDER BY O3SchemaVersionId DESC"
VISIBLE_SQL = "SELECT CASE WHEN OBJECT_ID(?, N'U') IS NULL THEN 0 ELSE 1 END"
# 1 when a foreign key from <parent>.<column> to <lookup>.<key column> exists. The placeholders bind in text order:
# parent table, lookup table, column, referenced key column.
CODED_FK_SQL = (
    "SELECT CASE WHEN EXISTS (SELECT 1 FROM sys.foreign_keys fk "
    "JOIN sys.foreign_key_columns fkc ON fkc.constraint_object_id = fk.object_id "
    "JOIN sys.columns c ON c.object_id = fkc.parent_object_id AND c.column_id = fkc.parent_column_id "
    "JOIN sys.columns rc ON rc.object_id = fkc.referenced_object_id AND rc.column_id = fkc.referenced_column_id "
    "WHERE fk.parent_object_id = OBJECT_ID(?, N'U') AND fk.referenced_object_id = OBJECT_ID(?, N'U') "
    "AND c.name = ? AND rc.name = ?) THEN 1 ELSE 0 END")


def expected_schema_sha256(schema_file: str | Path = PACKAGED_SCHEMA_FILE) -> str:
    """The lowercase hex SHA-256 of the schema file's bytes, computed now.

    Parameters
    ----------
    schema_file : str or Path, default the packaged ``O3_20261106_Fixed.json``
        The O3 schema file the target database must have been built from.

    Returns
    -------
    str
        The 64-character digest, the same value ``O3SchemaVersion.SchemaSha256`` holds for that file.
    """
    return hashlib.sha256(Path(schema_file).read_bytes()).hexdigest()


def check_version(cursor: Any, expected_sha: str, require_phi: bool) -> str | None:
    """Check the newest ``O3SchemaVersion`` row.

    Parameters
    ----------
    cursor : Any
        An open DB-API cursor on the O3 database.
    expected_sha : str
        The lowercase hex SHA-256 the row's ``SchemaSha256`` must equal (compared without case).
    require_phi : bool
        Also require ``phi_allowed`` among the row's comma-separated ``BuildFlags``.

    Returns
    -------
    str or None
        ``MSG_VERSION_READ`` (the table cannot be read, or has no row), ``MSG_VERSION`` (another schema file) or
        ``MSG_PHI``; None when the row passes.
    """
    try:
        cursor.execute(VERSION_SQL)
        row = cursor.fetchone()
        if row is None:
            return MSG_VERSION_READ
        if str(row[0]).strip().lower() != expected_sha:
            return MSG_VERSION
        if require_phi and PHI_FLAG not in [flag.strip() for flag in str(row[1] or "").split(",")]:
            return MSG_PHI
    except Exception:  # noqa: BLE001 - the table is missing or unreadable; the driver message is not kept
        return MSG_VERSION_READ
    return None


def check_visible(cursor: Any) -> str | None:
    """Check that ``Patient`` and then ``StandardValuesLookup`` exist and are visible to the login.

    Parameters
    ----------
    cursor : Any
        An open DB-API cursor on the O3 database.

    Returns
    -------
    str or None
        ``MSG_NOT_VISIBLE`` formatted with the first table whose query returns 0, no row or an error; None when
        both are visible.
    """
    for table in (CODED_FK_PARENT_TABLE, LOOKUP_TABLE_NAME):
        try:
            cursor.execute(VISIBLE_SQL, table)
            row = cursor.fetchone()
            visible = row is not None and bool(row[0])
        except Exception:  # noqa: BLE001 - the driver message is not kept
            visible = False
        if not visible:
            return MSG_NOT_VISIBLE.format(table=table)
    return None


def check_coded_fk(cursor: Any, column: str) -> str | None:
    """Check that ``Patient.<column>`` is a foreign key to ``StandardValuesLookup.NumericCode``.

    Parameters
    ----------
    cursor : Any
        An open DB-API cursor on the O3 database.
    column : str
        The DDL name of the coded column of ``Patient`` (``SexAtBirthId``).

    Returns
    -------
    str or None
        ``MSG_CODED_FK`` when there is no such foreign key, it references another column, or the query fails; None
        when it exists.
    """
    try:
        cursor.execute(CODED_FK_SQL, CODED_FK_PARENT_TABLE, LOOKUP_TABLE_NAME, column, LOOKUP_KEY_COLUMN)
        row = cursor.fetchone()
        if row is None or not row[0]:
            return MSG_CODED_FK
    except Exception:  # noqa: BLE001 - the driver message is not kept
        return MSG_CODED_FK
    return None


if __name__ == "__main__":
    pass
