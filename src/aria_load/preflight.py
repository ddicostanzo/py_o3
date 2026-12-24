"""Preflight of ``py-o3 load-aria`` (spec 2026-12-04-aria-load.md 7.1): checks everything before the first write.

``run_preflight`` fails with a ``PreflightError`` (CLI exit 2) when any of these does not hold:

* the map files validate;
* the patient class rules file (``patient_class_rules.json``) validates (spec 2026-12-11-aria-load-test-patients.md
  decision 9);
* the DWH (Aura) and O3 connections open;
* the DWH has every table and column of ``queries.DWH_COLUMNS`` (one ``INFORMATION_SCHEMA.COLUMNS`` query for schema
  ``DWH``, the name bound as a parameter, run once the Aura connection is open, also in a dry run);
* the newest ``O3SchemaVersion`` row has the ``SchemaSha256`` of the packaged ``O3_20261106_Fixed.json``, computed
  here from the file's bytes at run time (no hash is written into the code);
* its ``BuildFlags`` contain ``phi_allowed``;
* ``AriaSourceKey`` exists;
* ``Patient`` and ``StandardValuesLookup`` exist and the O3 login can see them (``OBJECT_ID`` is NULL for a table the
  login has no permission on, so a missing permission is reported as such and not as an old database, #258);
* a coded column is a foreign key to ``StandardValuesLookup(NumericCode)``: ``sys.foreign_keys`` has a foreign key from
  ``Patient.SexAtBirthId`` to that column (#253). The coded columns hold the O3 ``NumericCode``; a database built by
  the older generator has the same schema SHA and ``BuildFlags`` but holds value names, so this check is what tells
  the two apart. The names are bound as parameters and resolve like the ``AriaSourceKey`` check (the login's default
  schema);
* ``Patient`` Race is multi-coded and lives in the value table ``Patient_Race`` (#270): ``Patient`` has no ``RaceId``
  column (``COL_LENGTH`` is NULL), ``Patient_Race`` is visible to the login, and ``Patient_Race.RaceId`` is a foreign
  key to ``StandardValuesLookup.NumericCode``. A database built before #270 is rebuilt; a missing grant on
  ``Patient_Race`` is named as such.

The version, visibility, coded foreign key and race value table steps are ``sql.o3_probes`` (no ODBC driver;
``ingest-dicom`` runs the same steps). The order is version, ``AriaSourceKey``, visibility, coded foreign key, race
value table, clock.

It also reads the run start, ``SELECT SYSUTCDATETIME()`` on the O3 server (naive UTC), which the orphan count uses.
``--dry-run`` skips every O3 step and never asks for the O3 connection.

Limits of the DWH column check: a synonym is not resolved (``INFORMATION_SCHEMA.COLUMNS`` lists tables and views, not
synonyms); table and column names are compared case-insensitively, so a case mismatch on a case-sensitive DWH is not
caught; and ``INFORMATION_SCHEMA`` lists only the columns the DWH login may read, so a column the login cannot read is
reported as missing.

Every message is fixed text. It may name a file, a table or the exception *class* of a failed connection, never a
value: a driver message can quote a bound value or a connection string. The one exception is a ``ConfigError`` from
``MSSQLConnection.create_connection``: its text names the missing or invalid key and the source, never a value, and
the preflight prints it in place of the class name.
"""
from __future__ import annotations

import contextlib
import warnings
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from api.data_model import O3DataModel
from aria_load.maps import AriaMaps, MapError, load_maps
from aria_load.patient_class import DEFAULT_RULES_PATH, PatientClassRules, load_patient_class_rules
from aria_load.queries import DWH_COLUMNS
from aria_load.rows import RowSchema
from helpers.enums import ServerToConnect
from sql import o3_probes
from sql.connection.mssql import ConfigError, MSSQLConnection

SCHEMA_FILE = o3_probes.PACKAGED_SCHEMA_FILE
PHI_FLAG = o3_probes.PHI_FLAG
expected_schema_sha256 = o3_probes.expected_schema_sha256

MSG_MAPS = "the Aria map files do not validate: {detail}"
MSG_PATIENT_CLASS = "the patient class rules file does not validate: {detail}"
MSG_SCHEMA = "the packaged O3 schema file cannot be read or parsed ({error_class})"
MSG_AURA = "cannot open the DWH (Aura) connection ({error_class})"
MSG_DWH = "the DWH lacks {table}.{column}, which load-aria reads"
MSG_DWH_READ = "the DWH schema cannot be read ({error_class})"
# the messages of the shared steps (sql/o3_probes.py), named here so the README table check finds them
MSG_O3 = o3_probes.MSG_O3
MSG_VERSION_READ = o3_probes.MSG_VERSION_READ
MSG_VERSION = o3_probes.MSG_VERSION
MSG_PHI = o3_probes.MSG_PHI
MSG_NOT_VISIBLE = o3_probes.MSG_NOT_VISIBLE
MSG_CODED_FK = o3_probes.MSG_CODED_FK
MSG_PRE_270 = o3_probes.MSG_PRE_270
MSG_SIDECAR = "the AriaSourceKey table does not exist in the O3 database"
MSG_CLOCK = "cannot read the O3 server time"

DWH_SCHEMA = "DWH"
_DWH_COLUMNS_SQL = "SELECT TABLE_NAME, COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = ?"
_SIDECAR_SQL = "SELECT CASE WHEN OBJECT_ID(N'AriaSourceKey', N'U') IS NULL THEN 0 ELSE 1 END"
CODED_FK_PARENT_TABLE = o3_probes.CODED_FK_PARENT_TABLE
CODED_FK_ATTRIBUTE = "Patient_SexAtBirth"
_CLOCK_SQL = "SELECT SYSUTCDATETIME()"


class PreflightError(Exception):
    """A preflight check failed. The message is fixed text without any value."""


@dataclass
class Preflight:
    """What a passed preflight hands to the run.

    Attributes
    ----------
    maps : AriaMaps
        The validated coded maps.
    schema : RowSchema
        The O3 column schema built from the packaged Fixed schema with ``clean=True`` (as the DDL is).
    aura_connection : Any
        The open DWH connection.
    o3_connection : Any | None
        The open O3 connection (autocommit off), or None in a dry run.
    o3_server, o3_database : str | None
        The target server and database names from the connection config (not PHI), or None in a dry run.
    run_start : datetime
        ``SYSUTCDATETIME()`` of the O3 server (naive UTC); the local UTC clock in a dry run, where it is unused.
    patient_class_rules : PatientClassRules | None
        The validated rules of the patient classifier (``patient_class_rules.json``); ``run_preflight`` always sets it.
        The default None keeps a positional construction without it working.
    aura_settings_source, o3_settings_source : str | None
        Where each connection's settings came from, ``environment`` or ``.env`` (the config's ``settings_source``);
        ``o3_settings_source`` is None in a dry run. The ``load-aria`` header prints them.
    """

    maps: AriaMaps
    schema: RowSchema
    aura_connection: Any
    o3_connection: Any | None
    o3_server: str | None
    o3_database: str | None
    run_start: datetime
    patient_class_rules: PatientClassRules | None = None
    aura_settings_source: str | None = None
    o3_settings_source: str | None = None

    def close(self) -> None:
        """Close both connections, ignoring errors."""
        for connection in (self.o3_connection, self.aura_connection):
            if connection is not None:
                with contextlib.suppress(Exception):
                    connection.close()


def _open(create_connection: Callable[[ServerToConnect], Any], server: ServerToConnect, message: str) -> tuple[Any, Any]:
    """Create the config object and open the connection; any failure becomes ``message``.

    A ``ConfigError`` (missing or invalid setting) fills ``{error_class}`` with its text: it names keys and fixed
    wording, never a value. Any other exception fills it with the class name only, because a driver message can quote
    the connection string.
    """
    label = None
    try:
        config = create_connection(server)
        return config, config.connection()
    except ConfigError as exc:  # fixed text that names keys, never a value
        label = str(exc)
    except Exception as exc:  # noqa: BLE001 - the driver message can quote the connection string
        label = type(exc).__name__
    # raised outside the except block: neither __cause__ nor __context__ holds the driver error
    raise PreflightError(message.format(error_class=label))


def _dwh_checks(connection: Any) -> None:
    """Check that every table and column in ``DWH_COLUMNS`` exists in the DWH; raises ``PreflightError``.

    Names are compared case-insensitively. The first missing column in ``DWH_COLUMNS`` order is named, and
    `` (and N more)`` counts the other missing columns (a missing table counts all its columns).
    """
    label = None
    present: set[tuple[str, str]] = set()
    cursor = None
    try:
        cursor = connection.cursor()
        cursor.execute(_DWH_COLUMNS_SQL, DWH_SCHEMA)
        present = {(str(row[0]).lower(), str(row[1]).lower()) for row in cursor.fetchall()}
    except Exception as exc:  # noqa: BLE001 - class name only; the driver message is not printed
        label = type(exc).__name__
    finally:
        if cursor is not None:
            with contextlib.suppress(Exception):
                cursor.close()
        with contextlib.suppress(Exception):
            connection.rollback()  # ends the read transaction (autocommit is off), as in _o3_checks
    # raised outside the except block: neither __cause__ nor __context__ holds the driver error
    if label is not None:
        raise PreflightError(MSG_DWH_READ.format(error_class=label))
    missing = [(table, column) for table, columns in DWH_COLUMNS.items() for column in columns
               if (table.lower(), column.lower()) not in present]
    if missing:
        table, column = missing[0]
        more = f" (and {len(missing) - 1} more)" if len(missing) > 1 else ""
        raise PreflightError(MSG_DWH.format(table=table, column=column) + more)


def _o3_checks(connection: Any, expected_sha: str, coded_fk_column: str) -> datetime:
    """Run the O3 checks (read-only) and return the server's UTC time; raises ``PreflightError``.

    ``coded_fk_column`` is the DDL name of the coded column whose foreign key to ``StandardValuesLookup`` must exist.
    The order is version (``phi_allowed`` required), ``AriaSourceKey``, visibility of ``Patient`` and the lookup,
    coded foreign key, the ``Patient_Race`` value table (#270), clock; the first failure is raised.
    """
    failure: str | None = None
    run_start = None
    cursor = connection.cursor()
    try:
        failure = o3_probes.check_version(cursor, expected_sha, require_phi=True)
        if failure is None:
            try:
                cursor.execute(_SIDECAR_SQL)
                present = cursor.fetchone()
                if present is None or not present[0]:
                    failure = MSG_SIDECAR
            except Exception:  # noqa: BLE001 - the driver message is not printed
                failure = MSG_SIDECAR
        if failure is None:
            failure = o3_probes.check_visible(cursor)
        if failure is None:
            failure = o3_probes.check_coded_fk(cursor, coded_fk_column)
        if failure is None:
            failure = o3_probes.check_race_value_table(cursor)
        if failure is None:
            try:
                cursor.execute(_CLOCK_SQL)
                clock = cursor.fetchone()
                if clock is None or not isinstance(clock[0], datetime):
                    failure = MSG_CLOCK
                else:
                    run_start = clock[0].replace(tzinfo=None)
            except Exception:  # noqa: BLE001
                failure = MSG_CLOCK
    finally:
        with contextlib.suppress(Exception):
            cursor.close()
        with contextlib.suppress(Exception):
            connection.rollback()  # ends the read transaction; the first patient starts a clean one
    if failure is not None:
        raise PreflightError(failure)
    return run_start


def run_preflight(
    *,
    dry_run: bool,
    create_connection: Callable[[ServerToConnect], Any] | None = None,
    schema_file: str | Path = SCHEMA_FILE,
    maps_dir: str | Path | None = None,
    patient_class_rules_path: str | Path = DEFAULT_RULES_PATH,
) -> Preflight:
    """Run every preflight check; nothing is written.

    Parameters
    ----------
    dry_run : bool
        Skip the O3 checks and never ask for the O3 connection.
    create_connection : Callable[[ServerToConnect], Any], optional
        Returns a config object with ``host``, ``database`` and ``connection()`` (``MSSQLConnection`` by default;
        looked up at call time so a test can replace ``MSSQLConnection.create_connection``).
    schema_file : str or Path, optional
        The O3 schema file the database must have been built from (tests only; the packaged Fixed file).
    maps_dir : str or Path, optional
        The map folder (tests only).
    patient_class_rules_path : str or Path, optional
        The patient class rules file (tests only; the packaged ``patient_class_rules.json``).

    Returns
    -------
    Preflight
        The maps, the column schema, the open connections and the run start. The caller closes it.

    Raises
    ------
    PreflightError
        A check failed (CLI exit 2). Connections opened so far are closed first.
    """
    create = create_connection or MSSQLConnection.create_connection
    detail = None
    try:
        maps = load_maps(maps_dir)
    except MapError as exc:
        detail = str(exc)  # names the file only, never a value from it
    if detail is not None:
        raise PreflightError(MSG_MAPS.format(detail=detail))
    try:
        patient_class_rules = load_patient_class_rules(patient_class_rules_path)
    except MapError as exc:
        detail = str(exc)  # names the file and a fixed key only, never a value from it
    if detail is not None:
        raise PreflightError(MSG_PATIENT_CLASS.format(detail=detail))
    label = None
    try:
        expected = expected_schema_sha256(schema_file)
        with warnings.catch_warnings():  # clean=True warns once per normalised attribute (names only); keep stderr quiet
            warnings.simplefilter("ignore", UserWarning)
            schema = RowSchema(O3DataModel(str(schema_file), clean=True), phi_allowed=True)
    except Exception as exc:  # noqa: BLE001 - class name only
        label = type(exc).__name__
    if label is not None:
        raise PreflightError(MSG_SCHEMA.format(error_class=label))

    opened: list[Any] = []
    try:
        aura_config, aura = _open(create, ServerToConnect.Aura, MSG_AURA)
        opened.append(aura)
        _dwh_checks(aura)
        if dry_run:
            return Preflight(maps, schema, aura, None, None, None,
                             datetime.now(UTC).replace(tzinfo=None), patient_class_rules,
                             getattr(aura_config, "settings_source", None))
        o3_config, o3 = _open(create, ServerToConnect.O3, MSG_O3)
        opened.append(o3)
        run_start = _o3_checks(o3, expected, schema.column(CODED_FK_PARENT_TABLE, CODED_FK_ATTRIBUTE))
        return Preflight(maps, schema, aura, o3, str(o3_config.host), str(o3_config.database), run_start,
                         patient_class_rules, getattr(aura_config, "settings_source", None),
                         getattr(o3_config, "settings_source", None))
    except BaseException:
        for connection in opened:
            with contextlib.suppress(Exception):
                connection.close()
        raise


if __name__ == "__main__":
    pass
