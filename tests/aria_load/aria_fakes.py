"""Mocked connections, reader and writer shared by the load-aria preflight, runner and CLI tests.

Only SYNTHETIC_ / FAKE_ values. A fake never opens a database: statements are answered from the SQL text.
"""
from __future__ import annotations

import hashlib
from collections.abc import Iterable
from datetime import datetime
from pathlib import Path
from typing import Any

import pyodbc

from aria_load.dwh_reader import Cohort
from aria_load.o3_writer import PatientResult, TableCounts
from aria_load.queries import DWH_COLUMNS
from aria_load.rows import WRITTEN_TABLES, O3Row, RowRef

ROOT = Path(__file__).resolve().parent.parent.parent
FIXED_SCHEMA = ROOT / "src" / "Resources" / "O3_20261106_Fixed.json"
RUN_START = datetime(2026, 12, 4, 6, 30, 0)


def schema_sha() -> str:
    """The SHA-256 of the packaged schema file, computed here independently of the loader."""
    return hashlib.sha256(FIXED_SCHEMA.read_bytes()).hexdigest()


class FakeCursor:
    def __init__(self, conn: FakeConnection) -> None:
        self._conn = conn
        self._rows: list[tuple] = []

    def execute(self, sql: str, *params: Any) -> FakeCursor:
        self._conn.statements.append((sql, params))
        for needle, answer in self._conn.answers:
            if needle in sql:
                if isinstance(answer, BaseException):
                    raise answer
                self._rows = list(answer)
                return self
        self._rows = []
        return self

    def fetchone(self):
        return self._rows.pop(0) if self._rows else None

    def fetchall(self):
        rows, self._rows = self._rows, []
        return rows

    def fetchmany(self, size: int = 1):
        rows, self._rows = self._rows[:size], self._rows[size:]
        return rows

    def close(self) -> None:
        pass


class FakeConnection:
    """A DB-API-ish connection. ``answers`` is ``[(sql substring, rows or exception)]``, first match wins."""

    def __init__(self, answers: list[tuple[str, Any]] | None = None) -> None:
        self.answers = answers or []
        self.statements: list[tuple[str, tuple]] = []
        self.autocommit = False
        self.closed = False
        self.rollbacks = 0

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)

    def commit(self) -> None:
        pass

    def rollback(self) -> None:
        self.rollbacks += 1

    def close(self) -> None:
        self.closed = True


class FakeConfig:
    """Stands in for ``MSSQLConnection``: host, database and ``connection()``."""

    def __init__(self, host: str, database: str, connection: FakeConnection | Exception) -> None:
        self.host = host
        self.database = database
        self._connection = connection
        self.opened = 0

    def connection(self) -> FakeConnection:
        self.opened += 1
        if isinstance(self._connection, Exception):
            raise self._connection
        return self._connection


def o3_answers(*, sha: str | None = None, flags: str = "clean,include_lookup,phi_allowed",
               sidecar: bool = True, now: datetime = RUN_START, version_rows: list | None = None,
               orphan_rows: Iterable[tuple] = ()) -> list[tuple[str, Any]]:
    """The answers of a healthy O3 database to the preflight and orphan statements."""
    rows = version_rows if version_rows is not None else [(sha or schema_sha(), flags)]
    return [
        ("O3SchemaVersion", rows),
        ("OBJECT_ID", [(1 if sidecar else 0,)]),
        ("SYSUTCDATETIME", [(now,)]),
        ("FROM AriaSourceKey", list(orphan_rows)),
    ]


def dwh_answers(*, drop_tables: Iterable[str] = (), drop_columns: Iterable[tuple[str, str]] = (),
                lowercase: bool = False) -> list[tuple[str, Any]]:
    """The answer of a healthy DWH to the preflight ``INFORMATION_SCHEMA.COLUMNS`` probe, built from ``DWH_COLUMNS``.

    ``drop_tables`` removes whole tables, ``drop_columns`` removes ``(table, column)`` pairs, ``lowercase`` folds the
    names the way a case-insensitive catalog may report them.
    """
    dropped_tables = set(drop_tables)
    dropped_columns = set(drop_columns)
    rows = [
        (table.lower() if lowercase else table, column.lower() if lowercase else column)
        for table, columns in DWH_COLUMNS.items() if table not in dropped_tables
        for column in columns if (table, column) not in dropped_columns
    ]
    return [("INFORMATION_SCHEMA.COLUMNS", rows)]


class FakeReader:
    """A ``DwhReader`` stand-in: ``bundles`` are yielded in order; ``fail_after`` raises mid-stream."""

    instances: list[FakeReader] = []

    def __init__(self, connection: Any = None, *, bundles=(), cohort: Cohort | None = None,
                 fail_after: int | None = None, error: BaseException | None = None) -> None:
        self.connection = connection
        self.bundles = list(bundles)
        self.cohort = cohort if cohort is not None else Cohort(tuple(range(1, len(self.bundles) + 1)))
        self.fail_after = fail_after
        self.error = error
        self.cohort_args: dict[str, Any] | None = None
        self.read_ids: tuple[int, ...] | None = None

    def select_cohort(self, **kwargs: Any) -> Cohort:
        self.cohort_args = kwargs
        return self.cohort

    def read_bundles(self, ids: Iterable[int]):
        self.read_ids = tuple(ids)
        for n, bundle in enumerate(self.bundles):
            if self.fail_after is not None and n >= self.fail_after:
                raise self.error
            yield bundle


class FakeWriter:
    """An ``O3Writer`` stand-in: ``results`` maps the patient's MRN to a ``PatientResult`` or an exception.

    A committed patient adds one ``inserted`` per row, like the real writer's merge.
    """

    instances: list[FakeWriter] = []

    def __init__(self, connection: Any = None, schema: Any = None, run_start: datetime | None = None, *,
                 results: dict[str, Any] | None = None, **_: Any) -> None:
        self.connection = connection
        self.run_start = run_start
        self.results = results or {}
        self.counts = {t: TableCounts() for t in WRITTEN_TABLES}
        self.written: list[tuple] = []
        FakeWriter.instances.append(self)

    def write_patient(self, rows: Iterable) -> PatientResult:
        rows = tuple(rows)
        mrn = rows[0].owned["MRN"]
        self.written.append(rows)
        outcome = self.results.get(mrn, PatientResult(True, None, None, ()))
        if isinstance(outcome, BaseException):
            raise outcome
        if outcome.committed:
            for row in rows:
                if row.skip_reason is None:  # a skip row is never written
                    self.counts[row.table].inserted += 1
        else:
            table = outcome.refused_table or rows[0].table
            self.counts[table].refused += 1
        return outcome


# ------------------------------------------------------------------ hand-built rows for the several-parents and skip-row tests

SKIP_REASON = "SYNTHETIC fixed skip reason"


def skip_row(table: str, source_key: str, *, parents: Iterable[tuple[str, RowRef]] = (),
             source_table: str = "DimPlan", patient_source_key: str = "5001",
             reason: str = SKIP_REASON) -> O3Row:
    """A builder skip row: identity and parents only, no values, no facts (the shape ``rows._make_row`` returns)."""
    return O3Row(table=table, natural_key={}, natural_scope="none", source_table=source_table,
                 source_key=source_key, patient_source_key=patient_source_key, owned={}, shared={},
                 parents=tuple(parents), skip_reason=reason)


# ------------------------------------------------------------------ the O3 writer's scripted DB-API objects
# Used by test_o3_writer.py and by runner tests that drive a real O3Writer. Named apart from FakeCursor /
# FakeConnection above, which answer the preflight and CLI tests from SQL substrings.

SIDECAR_SELECT = "FROM AriaSourceKey WHERE SourceTable"
ADOPT_MARK = "LEFT JOIN AriaSourceKey"
PATIENT_ADOPT = "FROM Patient t "


class WriterFakeDb:
    """Records statements; answers SELECTs from rules (first match wins), INSERT ... OUTPUT with a new id."""

    def __init__(self) -> None:
        self.statements: list[tuple[str, tuple[Any, ...]]] = []
        self.events: list[str] = []
        self.rules: list[tuple[str, Any]] = []
        self.failures: list[tuple[str, BaseException]] = []
        self.next_id = 100

    def when(self, fragment: str, result: Any) -> None:
        """Answer statements whose SQL contains ``fragment`` with ``result`` (rows, or a callable of params)."""
        self.rules.append((fragment, result))

    def fail(self, fragment: str, error: BaseException) -> None:
        self.failures.append((fragment, error))

    def respond(self, sql: str, params: tuple[Any, ...]) -> list[tuple[Any, ...]]:
        for fragment, error in self.failures:
            if fragment in sql:
                raise error
        for fragment, result in self.rules:
            if fragment in sql:
                return list(result(params) if callable(result) else result)
        if sql.startswith("INSERT") and "OUTPUT INSERTED" in sql:
            self.next_id += 1
            return [(self.next_id,)]
        return []

    def sql(self, prefix: str, contains: str = "") -> list[tuple[str, tuple[Any, ...]]]:
        return [(s, p) for s, p in self.statements if s.startswith(prefix) and contains in s]


class WriterFakeCursor:
    def __init__(self, db: WriterFakeDb) -> None:
        self.db = db
        self.rows: list[tuple[Any, ...]] = []

    def execute(self, sql: str, *params: Any) -> None:
        self.db.statements.append((sql, params))
        self.db.events.append(sql.split(" ", 3)[0])
        self.rows = self.db.respond(sql, params)

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return list(self.rows)

    def close(self) -> None:
        pass


class WriterFakeConnection:
    def __init__(self, db: WriterFakeDb) -> None:
        self.db = db
        self.autocommit = False
        self.closed = False
        self.commits = 0
        self.rollbacks = 0

    def cursor(self) -> WriterFakeCursor:
        if self.closed:
            raise pyodbc.ProgrammingError("Attempt to use a closed connection.")
        return WriterFakeCursor(self.db)

    def commit(self) -> None:
        self.commits += 1
        self.db.events.append("COMMIT")

    def rollback(self) -> None:
        self.rollbacks += 1
        self.db.events.append("ROLLBACK")
