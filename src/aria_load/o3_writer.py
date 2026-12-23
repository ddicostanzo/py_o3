"""The O3 writer of the Aria -> O3 loader (spec 2026-12-04-aria-load.md 6.2, 7.3-7.5, 8).

``O3Writer.write_patient`` takes one patient's ``O3Row`` tuple (parents first, from ``aria_load.rows``) and writes it
on a DB-API connection in one transaction. For each row, in order:

1. **Resolve** the O3 row: the ``AriaSourceKey`` sidecar row first; otherwise adopt by natural key when exactly one
   candidate matches (more than one refuses the patient). A plan adopted by ``DicomPlanUID`` whose course belongs
   to another patient refuses the patient. A resolved ``Patient`` whose stored ``PatIDS`` is not exactly this run's
   value refuses the patient (``REFUSAL_PATIDS``) before anything is written.
2. **INSERT ... OUTPUT** the new id when nothing resolved.
3. **Compare** the current values with the loader-owned columns (``Decimal`` at the column scale, dates as dates,
   strings exactly) and **UPDATE** only the columns that differ, plus ``HistoryUser``. An unchanged row is not
   touched, so it gets no history row.
4. **Replace the value sets** (#270): a multi-coded column (``O3Row.sets``) is stored in its value table, not in the
   parent row. For a row with sets, in the same transaction, the writer locks the parent row
   (``SELECT ... WITH (UPDLOCK, HOLDLOCK)``, so a second writer of the same sets waits), reads the stored codes of each
   set, stamps ``HistoryUser`` on each stored code the loader no longer has and DELETEs it (the stamp is what history
   keeps as the remover), then INSERTs the codes the loader has and the table lacks. Removing first matters: Python
   compares codes byte for byte but the database collation usually ignores case, so a stored ``abc`` the loader
   wants as ``ABC`` would make the INSERT hit the primary key. An unchanged set emits no statement. A set-only
   change counts the parent row as ``updated``. ``O3Row.shared_sets`` (the XRT Delivery Device, shared with
   ingest-dicom, D8) is read under the same lock and replaced only by the shared rule below.
5. **Upsert the sidecar row** (``LastSeenAt`` = the run start, ``SharedValues``, ``PatientSourceKey``,
   ``HistoryUser``).

A skip row (``O3Row.skip_reason``, a builder decision) is only counted: nothing is read or written for it, and its
children are skipped with the same reason. A row with several parents fills and checks every parent column. Natural
scope ``none`` never adopts: the sidecar row or an INSERT.

Before the commit, when the caller passes the patient's unapproved prescriptions (``unapproved``, Prescription and
Phase spec 6), the writer reads ``AriaSourceKey`` for the ones it loaded earlier (an ``RTPrescription`` sidecar row
with source table ``DimPrescription``) and returns them in ``PatientResult.no_longer_approved``. That is one
parameterized read-only SELECT per chunk of ``_LOOKUP_CHUNK`` serials, on the patient's own cursor and transaction.
It writes nothing and counts nothing: a hit is no skip.

The transaction is committed when every row is written or entity-skipped. A refusal, a database error or an
exception rolls it back.

Decisions the spec leaves open
------------------------------
* Counts: ``inserted``, ``updated`` and ``unchanged`` are exclusive outcomes of a written row; ``adopted`` is an
  additional tally of the rows that were resolved by natural key (each is then also ``updated`` or ``unchanged``).
  ``skipped`` and ``refused`` are separate. Counts of a rolled-back patient are discarded, except ``refused`` for
  the table that caused the refusal.
* A candidate of the natural-key adoption that another sidecar row already claims is not adoptable. For ``Patient``
  and ``RTTreatedPlan`` (the root and patient-checked scopes, whose key must be unique) that is an
  ``ambiguous existing row`` refusal; for the parent scope (a course name used twice) the claimed row is ignored
  and a new row is inserted.
* ``Patient.PatIDS`` is set on insert only and never overwritten. The check runs once, in ``_write_row``, after the
  Patient's current values are read and before compare-and-update or insert, so it covers the sidecar, adopt and
  stale-sidecar paths. The comparison is exact in Python (case and trailing spaces count). A new Patient is inserted
  with the run's value and not checked.
* An empty set is a value too: a stored code of a set the loader owns and has no value for is removed. Only the sets
  in ``O3Row.sets`` are touched, never another value table of the parent. A required set that is empty refuses the
  patient with ``required value missing`` before anything is written. Messages name tables and columns only.
* A sidecar row whose O3 row no longer exists is stale: the row is re-resolved (adopt or insert) and the sidecar
  row is re-pointed at the new id.
* The details type conflict is checked only when no row of the details table exists for the plan yet (the row would
  be adopted or inserted). A details row the loader already owns is still updated.
* The shared columns follow spec 7.4 with one extra rule: a shared column is never written with None (an unmapped
  value must not overwrite ingest-dicom's), and ``SharedValues`` keeps the last value the loader actually wrote.
  Coded columns hold O3 codes (``NumericCode``, #253): ``row.shared`` already carries codes (``RowSchema`` converts
  when the row is built), ``SharedValues`` stores them, and the comparison with what ingest-dicom wrote is a
  comparison of codes. The writer itself is generic over values and never sees a value name.
* A shared set (``O3Row.shared_sets``) follows the same rule per column: the loader writes it only when its own set is
  not empty and the stored set is empty or equals the sorted list ``SharedValues`` last recorded for the column; a set
  ingest-dicom changed is left alone and its ``SharedValues`` entry is kept. ``SharedValues`` holds
  ``{"DeliveryDeviceId": [sorted codes]}``. A write of the shared set alone counts the row ``updated``.

Safety
------
Every value travels as a ``?`` parameter. Identifiers come from the ``RowSchema`` (the DDL's own column names),
the ``O3Row`` and the constants for the py_o3-owned ``AriaSourceKey`` table, and are quoted through the dialect.
Nothing here logs. A driver error message, a value, an MRN or a UID never leaves this module: refusals and the
connection-lost exception carry the exception class name only.

Unicode: ``pyodbc`` binds a Python ``str`` as ``nvarchar`` (``SQL_WVARCHAR``), so free text such as
``CauseOfDeath`` reaches SQL Server as Unicode. The O3 string columns are ``varchar(max)``, so characters outside
the database collation's code page are still converted lossily on storage (spec 8, a documented limitation).
"""
from __future__ import annotations

import contextlib
import json
import re
from collections.abc import Iterable
from dataclasses import dataclass, fields
from datetime import datetime
from decimal import ROUND_HALF_UP, Context, Decimal
from typing import Any

import pyodbc

from aria_load.rows import (
    BRACHY_DETAILS,
    PATIENT,
    PLAN,
    PRESCRIPTION,
    WRITTEN_TABLES,
    XRT_DETAILS,
    O3Row,
    RowRef,
    RowSchema,
    missing_required_values,
)
from helpers.enums import SupportedSQLServers
from sql.dialects import get_dialect

# The py_o3-owned sidecar table (spec 6.2, ``sql.owned_tables.aria_source_key_create``).
SIDECAR_TABLE = "AriaSourceKey"
SIDECAR_IDENTITY = "AriaSourceKeyId"
SIDECAR_COLUMNS = ("SourceTable", "SourceKey", "O3Table", "O3RowId", "PatientSourceKey", "SharedValues",
                   "FirstLoadedAt", "LastSeenAt", "HistoryUser")

# The Aria source table of an RTPrescription row (Prescription and Phase spec 5), for the spec 6 lookup.
PRESCRIPTION_SOURCE_TABLE = "DimPrescription"
# Serials per lookup SELECT: two more parameters (table, source table) stay far below the 2100 of the ODBC driver.
_LOOKUP_CHUNK = 500

SKIP_DETAILS_CONFLICT = "details type conflict"
REFUSAL_OTHER_PATIENT = "plan belongs to another patient"
REFUSAL_OTHER_COURSE = "plan belongs to another course"
REFUSAL_AMBIGUOUS = "ambiguous existing row: {table}"
REFUSAL_MOVED = "source row moved to another parent: {table}"
REFUSAL_REQUIRED = "required value missing: {table}.{column}"
REFUSAL_PATIDS = "PatIDS differs from this run"
REFUSAL_DATABASE = "database error: {error_class}"

# pyodbc binds str as nvarchar; the sidecar key columns are varchar(64), so cast the parameter or SQL Server converts
# the column instead and cannot seek the unique index.
_VARCHAR64 = "CAST(? AS varchar(64))"

_OTHER_DETAILS = {XRT_DETAILS: BRACHY_DETAILS, BRACHY_DETAILS: XRT_DETAILS}
_DECIMAL = re.compile(r"^decimal\(\s*\d+\s*,\s*(\d+)\s*\)$", re.IGNORECASE)
_WIDE = Context(prec=60)


class O3ConnectionLost(Exception):
    """The O3 connection failed (or was closed); the run must stop. The message is the exception class name only.

    Attributes
    ----------
    error_class : str
        The class name of the driver exception.
    """

    def __init__(self, error_class: str) -> None:
        super().__init__(error_class)
        self.error_class = error_class


@dataclass
class TableCounts:
    """Per-table outcome counts (see the module docstring for what each one means)."""

    inserted: int = 0
    adopted: int = 0
    updated: int = 0
    unchanged: int = 0
    skipped: int = 0
    refused: int = 0

    def add(self, other: TableCounts) -> None:
        """Add ``other``'s counts to this one."""
        for f in fields(self):
            setattr(self, f.name, getattr(self, f.name) + getattr(other, f.name))


@dataclass(frozen=True)
class PatientResult:
    """What happened to one patient.

    Attributes
    ----------
    committed : bool
        True when the transaction was committed (possibly with entity skips), False when it was rolled back.
    reason : str | None
        The fixed refusal reason when ``committed`` is False.
    refused_table : str | None
        The table of the row that caused the refusal.
    skips : tuple[tuple[str, str], ...]
        ``(table, reason)`` of every entity-level skip of a committed patient.
    skipped_keys : tuple[tuple[str, str, str], ...]
        ``(O3Table, SourceTable, SourceKey)`` of every skipped row, in the same order as ``skips``: the orphan count
        excludes exactly these sidecar rows (a skipped row keeps its old ``LastSeenAt``).
    no_longer_approved : tuple[tuple[str, str], ...]
        ``(status label, ctrPrescriptionSer as text)`` of each unapproved prescription of a committed patient that the
        loader loaded earlier (spec 6). Not a skip: nothing was written, and the rows still count as orphans. Empty
        for a refused patient and for a writer that does not read O3.
    """

    committed: bool
    reason: str | None
    refused_table: str | None
    skips: tuple[tuple[str, str], ...]
    skipped_keys: tuple[tuple[str, str, str], ...] = ()
    no_longer_approved: tuple[tuple[str, str], ...] = ()


class _Refusal(Exception):
    """Internal: the patient is refused for a fixed, PHI-free reason."""

    def __init__(self, reason: str, table: str) -> None:
        super().__init__(reason)
        self.reason = reason
        self.table = table


class _State:
    """One patient's working state."""

    def __init__(self) -> None:
        self.ids: dict[RowRef, int] = {}
        self.skipped: dict[RowRef, str] = {}
        self.skips: list[tuple[str, str]] = []
        self.skipped_keys: list[tuple[str, str, str]] = []
        self.counts: dict[str, TableCounts] = {}
        self.patient_id: int | None = None

    def count(self, table: str) -> TableCounts:
        return self.counts.setdefault(table, TableCounts())


@dataclass(frozen=True)
class _Sidecar:
    sidecar_id: int
    o3_id: int
    shared: dict[str, Any]


def _load_shared(text: str | None) -> dict[str, Any]:
    """The ``SharedValues`` JSON as a dict; empty when absent or malformed."""
    if not text:
        return {}
    try:
        loaded = json.loads(text)
    except ValueError:
        return {}
    return loaded if isinstance(loaded, dict) else {}


def _normalise(value: Any, sql_type: str) -> Any:
    """``value`` in the form the compare step uses for a column of ``sql_type`` (both sides go through this)."""
    if value is None:
        return None
    kind = sql_type.lower()
    match = _DECIMAL.match(kind)
    if match:
        number = Decimal(repr(value)) if isinstance(value, float) else Decimal(value)
        return number.quantize(Decimal(1).scaleb(-int(match.group(1))), rounding=ROUND_HALF_UP, context=_WIDE)  # SQL Server rounds half away from 0
    if kind.startswith("date"):
        return value.date() if isinstance(value, datetime) else value
    if kind == "bit" or kind == "int":
        return int(value)
    return value


def _is_connection_error(exc: BaseException, connection: Any) -> bool:
    """Whether ``exc`` means the connection is unusable. Messages are read only to classify, never kept."""
    if isinstance(exc, (pyodbc.OperationalError, pyodbc.InterfaceError)):
        return True
    if getattr(connection, "closed", False) is True:
        return True
    if isinstance(exc, pyodbc.Error):
        state = exc.args[0] if exc.args else None
        if isinstance(state, str) and state.startswith("08"):  # SQLSTATE class 08: connection exception
            return True
        return "closed connection" in " ".join(str(a) for a in exc.args).lower()
    return False


class O3Writer:
    """Writes one patient's rows at a time into O3 (MSSQL), one transaction per patient.

    Parameters
    ----------
    connection : Any
        A DB-API connection to the O3 database with autocommit off (pyodbc). The writer commits and rolls back;
        it never opens or closes the connection.
    schema : RowSchema
        The column names and ``ColumnSpec`` types of the written tables.
    run_start : datetime
        The run start as a naive UTC datetime; every sidecar row gets it as ``LastSeenAt`` (and as
        ``FirstLoadedAt`` on insert).
    dialect : Any, optional
        The SQL dialect that quotes identifiers (``identifier(name)``) and names the history user column
        (``history_user_column()``); defaults to the MSSQL dialect. The statements use T-SQL (``OUTPUT INSERTED``).

    Attributes
    ----------
    counts : dict[str, TableCounts]
        Run totals per written table, merged in for each committed patient (``refused`` for each refused one).

    Raises
    ------
    ValueError
        ``run_start`` is timezone-aware or ``connection.autocommit`` is on.
    """

    def __init__(self, connection: Any, schema: RowSchema, run_start: datetime, *, dialect: Any = None) -> None:
        if run_start.tzinfo is not None:
            raise ValueError("run_start must be a naive UTC datetime")
        if getattr(connection, "autocommit", False) is True:
            raise ValueError("the O3 connection must have autocommit off")
        self._conn = connection
        self._schema = schema
        self._run_start = run_start
        self._dialect = dialect or get_dialect(SupportedSQLServers.MSSQL)
        self._types = {t: {s.name: s.sql_type for s in schema.specs(t)} for t in WRITTEN_TABLES}
        # HistoryUser is not a ColumnSpec (the table generator appends it as text), so the DDL's own text is the source
        self.history_user_column = self._dialect.history_user_column().split()[0]
        self.counts: dict[str, TableCounts] = {t: TableCounts() for t in WRITTEN_TABLES}
        self._lost: str | None = None  # set once the connection is unusable; nothing further is attempted
        self._stored_text_cache: dict[str, str] = {}

    # ------------------------------------------------------------------ public

    def write_patient(self, rows: Iterable[O3Row], unapproved: Iterable[tuple[str, int]] = ()) -> PatientResult:
        """Write one patient's rows in one transaction.

        Parameters
        ----------
        rows : Iterable[O3Row]
            The patient's rows, parents before children (``build_bundle``).
        unapproved : Iterable[tuple[str, int]], optional
            ``(status label, ctrPrescriptionSer)`` of the patient's reached prescriptions that are not Approved
            (``BuiltBundle.unapproved``). Those with an ``RTPrescription`` sidecar row are returned in
            ``PatientResult.no_longer_approved`` (spec 6), read inside the patient's transaction before the commit.

        Returns
        -------
        PatientResult
            Committed (with any entity skips) or refused (rolled back, with the fixed reason).

        Raises
        ------
        O3ConnectionLost
            A connection-level error (``OperationalError``, ``InterfaceError``, SQLSTATE class 08, a closed
            connection); the patient is rolled back and the run must stop. Carries the class name only.
        ValueError
            A row's parent is not an earlier row of the bundle (a programming error); the patient is rolled back.
        Exception
            Any other non-database exception is rolled back and re-raised unchanged.
        """
        if self._lost is not None:
            raise O3ConnectionLost(self._lost)
        rows = tuple(rows)
        if not rows:
            return PatientResult(True, None, None, ())
        unapproved = tuple(unapproved)
        no_longer_approved: tuple[tuple[str, str], ...] = ()
        state = _State()
        try:
            for row in rows:
                missing = missing_required_values(row, self._schema)
                if missing:
                    raise _Refusal(REFUSAL_REQUIRED.format(table=row.table, column=missing[0]), row.table)
            cursor = None
            table = rows[0].table
            try:
                cursor = self._conn.cursor()
                for row in rows:
                    table = row.table
                    self._write_row(cursor, row, state)
                if unapproved:
                    table = PRESCRIPTION  # a database error here is counted against the prescription table
                    no_longer_approved = self._no_longer_approved(cursor, rows[0].patient_source_key, unapproved)
                self._conn.commit()
            except pyodbc.Error as exc:
                if _is_connection_error(exc, self._conn):
                    raise
                raise _Refusal(REFUSAL_DATABASE.format(error_class=type(exc).__name__), table) from None
            finally:
                if cursor is not None:
                    with contextlib.suppress(Exception):
                        cursor.close()
        except _Refusal as refusal:
            self._rollback()
            self.counts[refusal.table].refused += 1
            return PatientResult(False, refusal.reason, refusal.table, ())
        except BaseException as exc:
            self._rollback()
            if _is_connection_error(exc, self._conn):
                self._lost = type(exc).__name__
                raise O3ConnectionLost(self._lost) from None
            raise
        for table, counts in state.counts.items():
            self.counts[table].add(counts)
        return PatientResult(True, None, None, tuple(state.skips), tuple(state.skipped_keys), no_longer_approved)

    # ------------------------------------------------------------------ one row

    def _rollback(self) -> None:
        # A failed rollback leaves the transaction open: the next patient's commit would commit this patient's
        # partial writes. Treat it as a lost connection, so the run stops (class name only).
        try:
            self._conn.rollback()
        except Exception as exc:  # noqa: BLE001 - any failure here makes the connection unusable for us
            self._lost = type(exc).__name__
            raise O3ConnectionLost(self._lost) from None

    def _q(self, name: str) -> str:
        return self._dialect.identifier(name)

    def _write_row(self, cursor: Any, row: O3Row, state: _State) -> None:
        counts = state.count(row.table)
        if row.skip_reason is not None:  # the builder decided: nothing is read or written for this entity
            self._skip(row, row.skip_reason, state)
            return
        for _, parent in row.parents:
            if parent in state.skipped:
                self._skip(row, state.skipped[parent], state)
                return
        if any(parent not in state.ids for _, parent in row.parents):
            raise ValueError("a row's parent is not an earlier row of the bundle")
        parent_ids = tuple(state.ids[parent] for _, parent in row.parents)
        parent_id = parent_ids[0] if parent_ids else None  # the first parent: the plan of a details row

        # The ``SharedValues`` read below (the sidecar row, which ``previous`` comes from) runs before the parent-row
        # lock that ``_write_sets`` takes. Two cases, both documented won't-fix (#272 W2):
        # - A scalar pre-#270 ``SharedValues["DeliveryDeviceId"]`` cannot occur: a pre-#270 database is refused by the
        #   probe and rebuilt (D14, no data migration).
        # - The unlocked read is a separate race. The stored set itself is read under the lock, and only load-aria
        #   writes ``SharedValues``; but two concurrent runs on one patient can leave a stale entry. The loader then
        #   leaves that set alone (the stored set neither is empty nor equals the stale list): fail-safe, as on the
        #   single-column shared path.
        sidecar = self._find_sidecar(cursor, row)
        o3_id = None
        current = None
        previous: dict[str, Any] = {}
        if sidecar is not None:
            current = self._read_current(cursor, row, sidecar.o3_id)
            if current is not None:
                o3_id, previous = sidecar.o3_id, sidecar.shared
                self._check_parent(cursor, row, o3_id, parent_ids)
        adopted = False
        if o3_id is None:
            o3_id = self._adopt(cursor, row, parent_ids, state)
            adopted = o3_id is not None
            if o3_id is None and self._details_conflict(cursor, row, parent_id):
                self._skip(row, SKIP_DETAILS_CONFLICT, state)
                return
            if adopted:
                current = self._read_current(cursor, row, o3_id)

        if row.table == PATIENT and current is not None:
            self._check_patids(cursor, row, current)  # one place for the sidecar, adopt and stale paths

        if o3_id is None or current is None:
            o3_id, stored = self._insert(cursor, row, parent_ids)
            counts.inserted += 1
            stored.update(self._write_sets(cursor, row, o3_id, {})[1])
        else:
            stored, row_changed = self._compare_and_update(cursor, row, o3_id, current, previous)
            counts.adopted += adopted
            sets_changed, shared_sets = self._write_sets(cursor, row, o3_id, previous)
            stored.update(shared_sets)
            if sets_changed or row_changed:  # a set-only change is an update too
                counts.updated += 1
            else:
                counts.unchanged += 1
        state.ids[row.ref] = o3_id
        if row.table == PATIENT:
            state.patient_id = o3_id
        self._upsert_sidecar(cursor, row, o3_id, stored, sidecar)

    @staticmethod
    def _skip(row: O3Row, reason: str, state: _State) -> None:
        """Record ``row`` as skipped (nothing written); its children are skipped with the same ``reason``."""
        state.skipped[row.ref] = reason
        state.skips.append((row.table, reason))
        state.skipped_keys.append((row.table, row.source_table, row.source_key))
        state.count(row.table).skipped += 1

    def _no_longer_approved(
        self, cursor: Any, patient_source_key: str, unapproved: tuple[tuple[str, int], ...],
    ) -> tuple[tuple[str, str], ...]:
        """The unapproved prescriptions that already have an ``RTPrescription`` sidecar row of this patient (spec 6),
        in input order.

        One read-only SELECT per chunk of serials; the table, the source table, the patient source key and every
        serial are parameters. The patient scope keeps a sidecar row of another O3 patient (for example after an Aria
        patient merge) off this patient's list (#232).
        """
        q = self._q
        labels = {str(serial): label for label, serial in unapproved}
        keys = list(labels)
        found: set[str] = set()
        for start in range(0, len(keys), _LOOKUP_CHUNK):
            chunk = keys[start:start + _LOOKUP_CHUNK]
            cursor.execute(
                f"SELECT {q('SourceKey')} FROM {q(SIDECAR_TABLE)} WHERE {q('O3Table')} = {_VARCHAR64} "
                f"AND {q('SourceTable')} = {_VARCHAR64} AND {q('PatientSourceKey')} = {_VARCHAR64} "
                f"AND {q('SourceKey')} IN ({', '.join([_VARCHAR64] * len(chunk))})",
                PRESCRIPTION, PRESCRIPTION_SOURCE_TABLE, patient_source_key, *chunk)
            found.update(str(row[0]) for row in cursor.fetchall())
        return tuple((labels[key], key) for key in keys if key in found)

    # ------------------------------------------------------------------ resolve

    def _find_sidecar(self, cursor: Any, row: O3Row) -> _Sidecar | None:
        q = self._q
        cursor.execute(
            f"SELECT {q(SIDECAR_IDENTITY)}, {q('O3RowId')}, {q('SharedValues')} FROM {q(SIDECAR_TABLE)} "
            f"WHERE {q('SourceTable')} = {_VARCHAR64} AND {q('SourceKey')} = {_VARCHAR64} "
            f"AND {q('O3Table')} = {_VARCHAR64}",
            row.source_table, row.source_key, row.table)
        found = cursor.fetchone()
        if found is None:
            return None
        return _Sidecar(found[0], found[1], _load_shared(found[2]))

    def _check_parent(self, cursor: Any, row: O3Row, o3_id: int, parent_ids: tuple[int, ...]) -> None:
        """Refuse when the row the sidecar points at sits under another parent than the bundle's (spec 7.5).

        Every parent column of the row is compared (a row with several parents moves when any one differs).

        The parent foreign key is written only on INSERT. When Aria moves a course to another patient (a merge) or a
        plan to another course, updating the existing row in place would leave it, and everything under it, linked to
        the old parent. The loader does not re-parent rows, so the patient is refused instead.
        """
        if not row.parents:
            return
        q = self._q
        cursor.execute(f"SELECT {', '.join('p.' + q(column) for column, _ in row.parents)} FROM {q(row.table)} p "
                       f"WHERE p.{q(self._schema.identity_column(row.table))} = ?", o3_id)
        found = cursor.fetchone()
        if found is not None and tuple(found[:len(parent_ids)]) != parent_ids:
            raise _Refusal(REFUSAL_MOVED.format(table=row.table), row.table)

    def _check_patids(self, cursor: Any, row: O3Row, current: dict[str, Any]) -> None:
        """Refuse when the resolved ``Patient`` holds a ``PatIDS`` that is not exactly this run's value.

        ``PatIDS`` is a group label set on INSERT only and never overwritten. The comparison is exact in Python (case
        and trailing spaces count; no SQL collation), with the run's value passed through ``_stored_text`` so a
        non-ASCII value compares as the ``varchar`` column stores it. It runs before any UPDATE or sidecar write.
        """
        column = self._schema.column(PATIENT, "Patient_PatIDS")
        if current.get(column) != self._stored_text(cursor, row.owned[column]):
            raise _Refusal(REFUSAL_PATIDS, row.table)

    def _adopt(self, cursor: Any, row: O3Row, parent_ids: tuple[int, ...], state: _State) -> int | None:
        """The id of the one existing row ``row`` adopts, or None (insert). Raises ``_Refusal``.

        Scope ``none`` never adopts. Scope ``parent`` matches every parent column; ``patient_checked`` reads the
        first parent (the course) for the patient check.
        """
        if row.natural_scope == "none" or any(value is None for value in row.natural_key.values()):
            return None
        q, table, identity = self._q, row.table, self._schema.identity_column(row.table)
        join = (f"LEFT JOIN {q(SIDECAR_TABLE)} s ON s.{q('O3Table')} = {_VARCHAR64} "
                f"AND s.{q('O3RowId')} = t.{q(identity)}")
        conditions: list[str] = []
        params: list[Any] = [table]
        patient_column = None
        if row.natural_scope == "parent":
            for (column, _), parent_id in zip(row.parents, parent_ids, strict=True):
                conditions.append(f"t.{q(column)} = ?")
                params.append(parent_id)
        conditions.extend(f"t.{q(column)} = ?" for column in row.natural_key)
        params.extend(self._stored_text(cursor, v) for v in row.natural_key.values())
        select = f"SELECT t.{q(identity)}, s.{q(SIDECAR_IDENTITY)}"
        if row.natural_scope == "patient_checked":
            parent = row.parent.table
            patient_column = self._schema.parent_column(parent, PATIENT)
            select += f", c.{q(patient_column)}, t.{q(row.parent_column)}"
            join = (f"JOIN {q(parent)} c ON c.{q(self._schema.identity_column(parent))} = t.{q(row.parent_column)} "
                    + join)
        cursor.execute(f"{select} FROM {q(table)} t {join} WHERE {' AND '.join(conditions)}", *params)
        found = cursor.fetchall()
        if row.natural_scope == "parent":
            found = [f for f in found if f[1] is None]  # a row another source already owns is not adoptable
        if not found:
            return None
        if len(found) > 1:
            raise _Refusal(REFUSAL_AMBIGUOUS.format(table=table), table)
        if patient_column is not None and found[0][2] != state.patient_id:
            raise _Refusal(REFUSAL_OTHER_PATIENT, table)
        if patient_column is not None and found[0][3] != parent_ids[0]:
            # the plan sits under another course of this patient; the loader does not re-parent a row it did not
            # create (spec 7.5)
            raise _Refusal(REFUSAL_OTHER_COURSE, table)
        if found[0][1] is not None:  # claimed by another sidecar row: the natural key is not unique
            raise _Refusal(REFUSAL_AMBIGUOUS.format(table=table), table)
        return found[0][0]

    def _details_conflict(self, cursor: Any, row: O3Row, parent_id: int | None) -> bool:
        other = _OTHER_DETAILS.get(row.table)
        if other is None:
            return False
        q = self._q
        column = self._schema.parent_column(other, PLAN)
        cursor.execute(f"SELECT 1 FROM {q(other)} WHERE {q(column)} = ?", parent_id)
        return cursor.fetchone() is not None

    # ------------------------------------------------------------------ write

    def _insert(self, cursor: Any, row: O3Row, parent_ids: tuple[int, ...]) -> tuple[int, dict[str, Any]]:
        q = self._q
        columns: list[str] = [column for column, _ in row.parents]
        params: list[Any] = list(parent_ids)
        for column, value in {**row.owned, **row.shared}.items():
            if value is not None:  # NULL is the column default; a shared column is never written with None
                columns.append(column)
                params.append(value)
        columns.append(self.history_user_column)
        params.append(row.history_user)
        identity = self._schema.identity_column(row.table)
        cursor.execute(
            f"INSERT INTO {q(row.table)} ({', '.join(q(c) for c in columns)}) OUTPUT INSERTED.{q(identity)} "
            f"VALUES ({', '.join('?' * len(columns))})", *params)
        new_id = cursor.fetchone()[0]
        return new_id, {c: v for c, v in row.shared.items() if v is not None}

    def _read_current(self, cursor: Any, row: O3Row, o3_id: int) -> dict[str, Any] | None:
        q = self._q
        columns = [*row.owned, *row.shared]
        cursor.execute(f"SELECT {', '.join(q(c) for c in columns)} FROM {q(row.table)} "
                       f"WHERE {q(self._schema.identity_column(row.table))} = ?", o3_id)
        found = cursor.fetchone()
        return None if found is None else dict(zip(columns, found, strict=True))

    def _compare_and_update(self, cursor: Any, row: O3Row, o3_id: int, current: dict[str, Any],
                            previous: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        """UPDATE the differing owned columns and the shared columns 7.4 allows.

        Returns the new ``SharedValues`` and whether an UPDATE was issued (the caller counts the row, because a
        change of a value set also makes it ``updated``).
        """
        types = self._types[row.table]
        changes = {column: value for column, value in row.owned.items()
                   if _normalise(self._stored_text(cursor, value), types[column])
                   != _normalise(current.get(column), types[column])}
        stored = dict(previous)
        for column, value in row.shared.items():
            held = current.get(column)
            if value is None or not (held is None or held == previous.get(column)):
                continue  # never write None; a value ingest-dicom or a person set is left alone
            stored[column] = value
            if held != value:
                changes[column] = value
        if changes:
            q = self._q
            assignments = [f"{q(c)} = ?" for c in changes] + [f"{q(self.history_user_column)} = ?"]
            cursor.execute(
                f"UPDATE {q(row.table)} SET {', '.join(assignments)} "
                f"WHERE {q(self._schema.identity_column(row.table))} = ?",
                *changes.values(), row.history_user, o3_id)
        return stored, bool(changes)

    def _write_sets(self, cursor: Any, row: O3Row, o3_id: int,
                    previous: dict[str, Any]) -> tuple[bool, dict[str, list[str]]]:
        """Write the row's value sets; return whether a statement changed one and the shared sets to record.

        The parent row is locked first (``UPDLOCK, HOLDLOCK``, once per row, before the first set is read), so two
        writers of the same sets run one after the other instead of merging. Nothing is locked or read for a row with
        no owned set and no non-empty shared set.

        Owned sets (``row.sets``): read the stored codes, for each stored code the loader no longer has stamp
        ``HistoryUser`` and DELETE it (the stamp is what temporal history records as the remover), then INSERT the
        missing ones (the loader's order). An unchanged set emits no INSERT, UPDATE or DELETE.

        Shared sets (``row.shared_sets``, D8): the single-column rule applied to the set. An empty loader set never
        changes the stored set. Otherwise the loader replaces the stored set only when that is empty or equals the
        sorted list ``previous`` (the row's ``SharedValues``) holds for the column, that is, the set the loader last
        wrote; a set ingest-dicom changed is left alone. The second item returned is ``{column: sorted codes}`` for
        each column the loader was allowed to write (including an equal one), to merge into ``SharedValues``; a
        column left alone keeps the entry in ``previous``. Only the columns in ``row.sets`` and ``row.shared_sets``
        are touched.
        """
        shared_wanted = {column: tuple(dict.fromkeys(codes)) for column, codes in row.shared_sets.items() if codes}
        if not row.sets and not shared_wanted:
            return False, {}
        q = self._q
        identity = self._schema.identity_column(row.table)
        cursor.execute(f"SELECT 1 FROM {q(row.table)} WITH (UPDLOCK, HOLDLOCK) WHERE {q(identity)} = ?", o3_id)
        changed = False
        for column, codes in row.sets.items():
            stored = self._read_set(cursor, row, column, o3_id)
            changed |= self._replace_set(cursor, row, column, o3_id, stored, tuple(dict.fromkeys(codes)))
        recorded: dict[str, list[str]] = {}
        for column, wanted in shared_wanted.items():
            stored = self._read_set(cursor, row, column, o3_id)
            last_written = previous.get(column)  # a list of codes; anything else is no record (never iterate a str)
            if stored and not (isinstance(last_written, list) and set(stored) == set(last_written)):
                continue  # ingest-dicom (or a person) set it: left alone, and SharedValues keeps its last entry
            recorded[column] = sorted(wanted)
            changed |= self._replace_set(cursor, row, column, o3_id, stored, wanted)
        return changed, recorded

    def _read_set(self, cursor: Any, row: O3Row, column: str, o3_id: int) -> list[str]:
        """The stored codes of the value table of ``row.table``.``column`` for the parent row ``o3_id``."""
        value_table = self._schema.value_table(row.table, column)
        q = self._q
        cursor.execute(f"SELECT {q(value_table.column)} FROM {q(value_table.name)} "
                       f"WHERE {q(value_table.parent_column)} = ?", o3_id)
        return [found[0] for found in cursor.fetchall()]

    def _replace_set(self, cursor: Any, row: O3Row, column: str, o3_id: int, stored: list[str],
                     wanted: tuple[str, ...]) -> bool:
        """Stamp and DELETE each stored code not in ``wanted`` (sorted), then INSERT the codes of ``wanted`` the table
        lacks (the loader's order).

        The removals run first, every one before the first INSERT: the database collation usually ignores case (and
        ``varchar`` ``=`` ignores trailing spaces) while ``stored`` and ``wanted`` are compared byte for byte, so a
        stored ``abc`` the loader wants as ``ABC`` would otherwise make the INSERT hit the primary key.

        Returns True when a statement ran.
        """
        value_table = self._schema.value_table(row.table, column)
        q = self._q
        table, parent, value = q(value_table.name), q(value_table.parent_column), q(value_table.column)
        changed = False
        for code in sorted(set(stored) - set(wanted)):
            cursor.execute(f"UPDATE {table} SET {q(self.history_user_column)} = ? "
                           f"WHERE {parent} = ? AND {value} = ?", row.history_user, o3_id, code)
            cursor.execute(f"DELETE FROM {table} WHERE {parent} = ? AND {value} = ?", o3_id, code)
            changed = True
        for code in wanted:
            if code not in stored:
                cursor.execute(f"INSERT INTO {table} ({parent}, {value}, {q(self.history_user_column)}) "
                               f"VALUES (?, ?, ?)", o3_id, code, row.history_user)
                changed = True
        return changed

    def _stored_text(self, cursor: Any, value: Any) -> Any:
        """``value`` as a ``varchar`` column stores it, for comparing with what was read back.

        O3 text columns are ``varchar(max)``: characters outside the database code page are stored lossily. Comparing
        the loader's text with the stored text would then always differ, and every run would UPDATE the row (a new
        temporal history row each time). Non-ASCII strings are converted once by the server and cached.
        """
        if not isinstance(value, str) or value.isascii():
            return value
        if value not in self._stored_text_cache:
            cursor.execute("SELECT CONVERT(varchar(max), ?)", value)
            self._stored_text_cache[value] = cursor.fetchone()[0]
        return self._stored_text_cache[value]

    def _upsert_sidecar(self, cursor: Any, row: O3Row, o3_id: int, stored: dict[str, Any],
                        sidecar: _Sidecar | None) -> None:
        q = self._q
        shared = json.dumps(stored, sort_keys=True) if stored else None
        if sidecar is not None:
            cursor.execute(
                f"UPDATE {q(SIDECAR_TABLE)} SET {q('O3RowId')} = ?, {q('PatientSourceKey')} = ?, "
                f"{q('SharedValues')} = ?, {q('LastSeenAt')} = ?, {q(self.history_user_column)} = ? "
                f"WHERE {q(SIDECAR_IDENTITY)} = ?",
                o3_id, row.patient_source_key, shared, self._run_start, row.history_user, sidecar.sidecar_id)
            return
        cursor.execute(
            f"INSERT INTO {q(SIDECAR_TABLE)} ({', '.join(q(c) for c in SIDECAR_COLUMNS)}) "
            f"VALUES ({', '.join('?' * len(SIDECAR_COLUMNS))})",
            row.source_table, row.source_key, row.table, o3_id, row.patient_source_key, shared,
            self._run_start, self._run_start, row.history_user)


if __name__ == "__main__":
    pass
