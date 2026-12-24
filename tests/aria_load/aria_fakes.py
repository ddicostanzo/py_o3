"""Mocked connections, reader and writer shared by the load-aria preflight, runner and CLI tests.

Only SYNTHETIC_ / FAKE_ values. A fake never opens a database: statements are answered from the SQL text.
"""
from __future__ import annotations

import hashlib
import json
import re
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
                self._rows = list(answer(*params) if callable(answer) else answer)  # a callable sees the bound params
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
    """A DB-API-ish connection. ``answers`` is ``[(sql substring, rows, exception or callable)]``, first match wins.

    A callable answer is called with the statement's bound parameters and returns the rows.
    """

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
    """Stands in for ``MSSQLConnection``: host, database, ``settings_source`` and ``connection()``."""

    def __init__(self, host: str, database: str, connection: FakeConnection | Exception, *,
                 settings_source: str = ".env") -> None:
        self.host = host
        self.database = database
        self.settings_source = settings_source
        self._connection = connection
        self.opened = 0

    def connection(self) -> FakeConnection:
        self.opened += 1
        if isinstance(self._connection, Exception):
            raise self._connection
        return self._connection


def o3_answers(*, sha: str | None = None, flags: str = "clean,include_lookup,phi_allowed",
               sidecar: bool = True, coded_fk: bool = True, invisible: str | None = None,
               race_column: bool = False, race_fk: bool = True,
               now: datetime = RUN_START, version_rows: list | None = None, orphan_rows: Iterable[tuple] = ()) -> list[tuple[str, Any]]:
    """The answers of a healthy O3 database to the preflight and orphan statements.

    ``coded_fk=False`` answers the coded-column foreign key probe as a database built by the older generator would
    (no foreign key from ``Patient.SexAtBirthId`` to ``StandardValuesLookup``). ``invisible="Patient"`` answers 0 to
    the visibility statement (``OBJECT_ID(?, N'U')``) bound to that table name only, as a login with no permission on
    the table gets it (``invisible="Patient_Race"`` is the #270 grant case); the ``AriaSourceKey`` statement (its name
    is a literal, no parameter) is not affected.

    The #270 race probe is answered healthy by default: ``COL_LENGTH`` of ``Patient.RaceId`` is NULL and
    ``Patient_Race.RaceId`` is a foreign key to the lookup. ``race_column=True`` answers a length (a database built
    before #270, whose ``Patient`` still has the column); ``race_fk=False`` answers 0 to the foreign key statement
    bound to ``Patient_Race`` only. ``coded_fk`` answers only the statement bound to the other tables.
    """
    rows = version_rows if version_rows is not None else [(sha or schema_sha(), flags)]
    return [
        ("O3SchemaVersion", rows),
        ("COL_LENGTH", [(8 if race_column else None,)]),  # the #270 race probe: NULL when Patient has no RaceId
        # before OBJECT_ID: that probe names OBJECT_ID too; the statement is bound to the parent table first
        ("sys.foreign_keys", lambda parent, *_: [(1 if (race_fk if parent == "Patient_Race" else coded_fk) else 0,)]),
        ("OBJECT_ID(?", lambda table: [(0 if table == invisible else 1,)]),  # the visibility step, name bound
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
        self.unapproved: list[tuple] = []  # the spec 6 lookup input of each patient, as passed
        FakeWriter.instances.append(self)

    def write_patient(self, rows: Iterable, unapproved: Iterable = ()) -> PatientResult:
        rows = tuple(rows)
        mrn = rows[0].owned["MRN"]
        self.written.append(rows)
        self.unapproved.append(tuple(unapproved))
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

    def fetchmany(self, size: int = 1):
        batch, self.rows = self.rows[:size], self.rows[size:]
        return batch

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


class MemoryO3(WriterFakeDb):
    """A small stateful O3 for runs that must see the previous run's writes (a revision rerun).

    It answers exactly the statements ``O3Writer`` and ``count_orphans`` issue, from in-memory tables, so a second
    run finds the sidecar rows and current values the first run left. Statements it does not know are answered with
    no rows (an adopt SELECT finds nothing).

    Value tables (#270) are stored apart from ``tables``: ``values[value table][(parent id, code)]`` is the
    row (``HistoryUser``). It answers the set SELECT by parent id, the value-table INSERT (no OUTPUT; a repeated
    (parent id, code) raises an ``IntegrityError`` like the primary key), the ``HistoryUser`` stamp UPDATE and the
    DELETE, which appends ``(value table, parent id, code, HistoryUser at the DELETE)`` to ``removed`` (what history
    keeps as the remover). The parent-row ``UPDLOCK, HOLDLOCK`` SELECT returns no rows. ``seed_value`` stores a code
    as an earlier run or a person left it; ``codes`` reads a set.
    """

    def __init__(self, schema: Any) -> None:
        super().__init__()
        self.schema = schema
        self.tables: dict[str, dict[int, dict[str, Any]]] = {}
        self.sidecar: dict[int, dict[str, Any]] = {}
        self.values: dict[str, dict[tuple[Any, str], dict[str, Any]]] = {}
        self.removed: list[tuple[str, Any, str, Any]] = []
        self._value_tables = {v.name for table in WRITTEN_TABLES for v in schema.value_tables(table)}

    def seed_value(self, value_table: str, parent_id: Any, code: str, history_user: str = "SYNTHETIC seed") -> None:
        """Store ``code`` in the set of the parent row ``parent_id`` of ``value_table``."""
        self.values.setdefault(value_table, {})[(parent_id, code)] = {"HistoryUser": history_user}

    def codes(self, value_table: str, parent_id: Any) -> set[str]:
        """The stored set of the parent row ``parent_id`` of ``value_table``."""
        return {code for (parent, code) in self.values.get(value_table, {}) if parent == parent_id}

    def replace_set(self, value_table: str, parent_id: Any, codes: Iterable[str],
                    history_user: str = "SYNTHETIC ingest") -> None:
        """Make the stored set of ``parent_id`` equal ``codes``, as another writer (ingest-dicom) would between runs."""
        for code in self.codes(value_table, parent_id):
            self.values[value_table].pop((parent_id, code))
        for code in codes:
            self.seed_value(value_table, parent_id, code, history_user)

    def shared_values(self, o3_table: str, o3_id: Any) -> Any:
        """The parsed ``SharedValues`` of the sidecar row of ``o3_table`` row ``o3_id`` (None when it holds NULL)."""
        (found,) = [r for r in self.sidecar.values() if r["O3Table"] == o3_table and r["O3RowId"] == o3_id]
        return None if found["SharedValues"] is None else json.loads(found["SharedValues"])

    def _value_statement(self, sql: str, params: tuple[Any, ...]) -> list[tuple[Any, ...]] | None:
        """The answer to a statement on a value table, or None when ``sql`` is not one."""
        found = (re.match(r"INSERT INTO (\S+) \((.*?)\) VALUES", sql) if "OUTPUT" not in sql else None) \
            or re.match(r"UPDATE (\S+) SET", sql) or re.match(r"DELETE FROM (\S+) WHERE", sql) \
            or re.match(r"SELECT .* FROM (\S+) WHERE", sql)
        if found is None or found.group(1).strip('[]"') not in self._value_tables:
            return None
        table = found.group(1).strip('[]"')
        rows = self.values.setdefault(table, {})
        if sql.startswith("INSERT"):
            names = self._names(found.group(2))
            parent, code = params[0], params[1]
            if (parent, code) in rows:
                raise pyodbc.IntegrityError("23000", "primary key violation")
            rows[(parent, code)] = {"HistoryUser": params[names.index("HistoryUser")]}
            return []
        if sql.startswith("UPDATE"):
            user, parent, code = params
            rows[(parent, code)]["HistoryUser"] = user
            return []
        if sql.startswith("DELETE"):
            parent, code = params
            self.removed.append((table, parent, code, rows.pop((parent, code))["HistoryUser"]))
            return []
        return [(code,) for (parent, code) in rows if parent == params[0]]

    @staticmethod
    def _names(text: str) -> list[str]:
        return [part.strip().strip('[]"') for part in text.split(",")]

    def respond(self, sql: str, params: tuple[Any, ...]) -> list[tuple[Any, ...]]:
        for fragment, error in self.failures:
            if fragment in sql:
                raise error
        if "UPDLOCK" in sql:
            return []  # the parent-row lock SELECT (D9) reads nothing the writer uses
        answer = self._value_statement(sql, params)
        if answer is not None:
            return answer
        if sql.startswith("INSERT INTO AriaSourceKey"):
            names = self._names(sql[sql.index("(") + 1:sql.index(")")])
            self.next_id += 1
            self.sidecar[self.next_id] = dict(zip(names, params, strict=True))
            return []
        if sql.startswith("INSERT INTO"):
            found = re.match(r"INSERT INTO (\S+) \((.*?)\) OUTPUT INSERTED\.(\S+) VALUES", sql)
            table, names = found.group(1).strip('[]"'), self._names(found.group(2))
            self.next_id += 1
            self.tables.setdefault(table, {})[self.next_id] = dict(zip(names, params, strict=True))
            return [(self.next_id,)]
        if sql.startswith("UPDATE"):
            found = re.match(r"UPDATE (\S+) SET (.*) WHERE", sql)
            table = found.group(1).strip('[]"')
            names = [part.split(" = ")[0].strip().strip('[]"') for part in found.group(2).split(", ")]
            target = self.sidecar if table == "AriaSourceKey" else self.tables[table]
            target[params[-1]].update(dict(zip(names, params[:-1], strict=True)))
            return []
        if sql.startswith("SELECT SourceKey FROM AriaSourceKey WHERE O3Table"):
            o3_table, source_table, patient_key, *keys = params
            return [(row["SourceKey"],) for row in self.sidecar.values()
                    if row["O3Table"] == o3_table and row["SourceTable"] == source_table
                    and row["PatientSourceKey"] == patient_key and row["SourceKey"] in keys]
        if sql.startswith("SELECT O3Table, PatientSourceKey"):
            return [(r["O3Table"], r["PatientSourceKey"], r["SourceTable"], r["SourceKey"])
                    for r in self.sidecar.values() if r["LastSeenAt"] < params[0]]
        if "FROM AriaSourceKey WHERE SourceTable" in sql:
            for key, row in self.sidecar.items():
                if (row["SourceTable"], row["SourceKey"], row["O3Table"]) == tuple(params):
                    return [(key, row["O3RowId"], row.get("SharedValues"))]
            return []
        found = re.match(r"SELECT (.*) FROM (\S+) (?:p )?WHERE (?:p\.)?\S+ = \?$", sql)
        if found and not sql.startswith("SELECT 1 ") and found.group(2).strip('[]"') in self.tables:
            row = self.tables[found.group(2).strip('[]"')].get(params[0])
            names = [n.strip().removeprefix("p.").strip('[]"') for n in found.group(1).split(",")]
            return [] if row is None else [tuple(row.get(n) for n in names)]
        return []
