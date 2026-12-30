"""Container acceptance tests for the O3 schema migrations (spec AC6-AC11 and AC13), against SQL Server 2022.

Skipped unless PY_O3_IT_MSSQL_HOST / PY_O3_IT_MSSQL_PASSWORD are set; ``scripts/mssql_integration.sh`` sets them for an
ephemeral SQL Server container and runs this file in a client container made from the same image (pyodbc, ODBC 18 and
sqlcmd are all there). Every database here is built from the CLI DDL, every migration script comes from
``python src/cli.py migrate``, and every script is run with the image's sqlcmd. Seed values are synthetic and carry the
``SYNTHETIC_`` prefix where the column is text. Seeding never writes to a history table: history comes from UPDATE and
DELETE on the current table.

A coded attribute that allows several values lives in a value table ``<Parent>_<Column without Id>`` (#270), with its
own
history table, ``PK_<table>`` and two foreign keys. The real pair seeds rows into four value tables (one of them kept by
a ``keep`` removal); the starred synthetic cases of spec AC18 (a multi column dropped, kept on a touched parent, a
parent
table renamed, a multi column renamed, a multi -> single flip set aside) and a drift case build their own schemas and
decisions files in ``tmp_path`` at test time (``migration-draft`` plus curated decisions), run the generated script and
compare the catalog with a fresh build of the target schema.
"""
import datetime as dt
import functools
import json
import os
import re
import subprocess
import sys
import uuid
from contextlib import closing, suppress
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path

import pytest

pyodbc = pytest.importorskip("pyodbc", exc_type=ImportError)  # no libodbc on the host: skip, not error

from api.standard_value_codes import StandardValueCodes  # noqa: E402
from api.workflow import canonical_build_flags, create_model, create_standard_value_lookup_table  # noqa: E402
from helpers.enums import SupportedSQLServers  # noqa: E402
from helpers.string_helpers import leave_only_letters_numbers_or_underscore  # noqa: E402
from migrations.diff import snapshot_schema, value_codes  # noqa: E402
from sql.connection.mssql import odbc_connection_string  # noqa: E402
from sql.data_model_to_sql.attribute_to_column import AttributeToSQLColumn  # noqa: E402
from sql.data_model_to_sql.foreign_keys import (  # noqa: E402
    LOOKUP_TABLE_NAME,
    MSSQL_MAX_LOOKUP_FOREIGN_KEYS,
    coded_columns,
    coded_foreign_key_name,
    parent_foreign_key_name,
    value_table_name,
)
from sql.data_model_to_sql.table_generator import KeyElementTableCreator  # noqa: E402
from tests.test_migration_value_tables_script import LIST as VT_LIST  # noqa: E402
from tests.test_migration_value_tables_script import PLACEHOLDER, P, Q, R, _attribute, _table, _write  # noqa: E402

HOST = os.environ.get("PY_O3_IT_MSSQL_HOST")
PASSWORD = os.environ.get("PY_O3_IT_MSSQL_PASSWORD", "")
pytestmark = pytest.mark.skipif(not HOST, reason="needs PY_O3_IT_MSSQL_HOST (scripts/mssql_integration.sh)")

REPO = Path(__file__).resolve().parents[1]
SQLCMD = "/opt/mssql-tools18/bin/sqlcmd"
REAL_DIR = "tests/fixtures/migrations/real"
SYN_DIR = "tests/fixtures/migrations/synthetic"
REAL_FROM, REAL_TO = "O3_20250128_Fixed.json", "O3_20261106_Fixed.json"
SYN_FROM, SYN_TO = "SYNTHETIC_O3_A.json", "SYNTHETIC_O3_B.json"
# every build includes StandardValuesLookup (the coded columns reference it, #253): the lookup flag is a deprecated
# no-op, so no command here passes it, and BuildFlags always names include_lookup
REAL_FLAGS = ["--phi-allowed", "--include-patient-hash"]
REAL_CANON = canonical_build_flags(include_patient_hash=True, phi_allowed=True)
SYN_FLAGS = ["--phi-allowed", "--include-patient-hash"]
SYN_CANON = canonical_build_flags(include_patient_hash=True, phi_allowed=True)
MSSQL = SupportedSQLServers.MSSQL

GUARD_VERSION = "guard: the newest O3SchemaVersion row is not the schema this script migrates from"
GUARD_NO_TABLE = "guard: table O3SchemaVersion not found"
GUARD_FLAGS = "guard: the database build flags differ from the flags this script was generated with"
GUARD_COLUMN = "guard: column missing or its type, length or nullability differs from the from schema"
GUARD_ADOPTED = "guard: O3SchemaVersion already has a BuildFlags column; nothing to adopt"
# the two 253 checks (mssql_script._lookup_fk_guard 50001, _lookup_fk_recheck 50002). Both texts hold "more than 253
# foreign keys reference StandardValuesLookup", so each is written in full: a short expect would match the wrong one.
# tests/test_migration_coverage_local.py pins them against the generator.
GUARD_LOOKUP_FKS = "guard: more than 253 foreign keys reference StandardValuesLookup; SQL Server cannot MERGE into it"
CHECK_LOOKUP_FKS = ("guard: after this step more than 253 foreign keys reference StandardValuesLookup; "
                    "the step is rolled back")

_DATABASES: list[str] = []


# --- plumbing -------------------------------------------------------------------------------------------------------

def _connect(database="master"):
    conn = odbc_connection_string({"DRIVER": "ODBC Driver 18 for SQL Server", "SERVER": HOST, "DATABASE": database,
                                   "UID": "sa", "PWD": PASSWORD, "Encrypt": "yes",
                                   "TrustServerCertificate": "yes"})  # self-signed cert in the throwaway container
    return pyodbc.connect(conn, autocommit=True)


def _new_database(prefix):
    name = f"mig_{prefix}_{uuid.uuid4().hex[:8]}"
    with closing(_connect()) as conn:
        conn.cursor().execute(f"CREATE DATABASE [{name}]")
    _DATABASES.append(name)
    return name


@pytest.fixture(scope="module", autouse=True)
def _drop_databases():
    yield
    with closing(_connect()) as conn:
        cur = conn.cursor()
        for name in _DATABASES:  # DROP DATABASE removes the history tables with their tables
            with suppress(pyodbc.Error):
                cur.execute(f"ALTER DATABASE [{name}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE")
                cur.execute(f"DROP DATABASE [{name}]")


@pytest.fixture(scope="module")
def work(tmp_path_factory):
    return tmp_path_factory.mktemp("migrations")


def _cli(*args):
    done = subprocess.run([sys.executable, "src/cli.py", *args], cwd=REPO, capture_output=True, text=True)
    assert done.returncode == 0, f"cli {args[0]} failed: {(done.stdout + done.stderr)[-1500:]}"


def _sqlcmd(database, path, *, batch_abort=True):
    """Run a script file with the image's sqlcmd. Returns (exit code, stdout + stderr)."""
    cmd = [SQLCMD, "-C", "-S", HOST, "-U", "sa", "-d", database, "-i", str(path)]
    if batch_abort:
        cmd.append("-b")
    done = subprocess.run(cmd, capture_output=True, text=True, errors="replace", timeout=900,
                          env={**os.environ, "SQLCMDPASSWORD": PASSWORD})
    return done.returncode, done.stdout + done.stderr


def _without_on_error_exit(script: Path, work: Path) -> Path:
    lines = script.read_text(encoding="ascii").split("\n")
    assert lines.count(":on error exit") == 1
    stripped = work / f"noexit_{uuid.uuid4().hex[:8]}.sql"
    stripped.write_text("\n".join(line for line in lines if line != ":on error exit"), encoding="ascii", newline="\n")
    return stripped


_DDL: dict = {}


def _ddl(work, schema, flags):
    key = (schema, tuple(flags))
    if key not in _DDL:
        out = work / f"ddl_{len(_DDL)}.sql"
        _cli("-i", schema, "-o", str(out), *flags)
        _DDL[key] = out
    return _DDL[key]


def _build(work, prefix, schema, flags):
    database = _new_database(prefix)
    code, out = _sqlcmd(database, _ddl(work, schema, flags))
    assert code == 0, f"DDL load of {schema} failed: {out[-1500:]}"
    return database


def _migration_script(work, from_schema, migrations_dir, flags, *extra):
    out = work / f"migrate_{uuid.uuid4().hex[:8]}"
    _cli("migrate", "--from", from_schema, "-o", str(out), "--migrations-dir", migrations_dir, *extra, *flags)
    (script,) = out.glob("*.sql")
    return script


# --- catalog and data snapshots -------------------------------------------------------------------------------------

def _catalog(database):
    """The schema as sets: tables with their history pairing, columns, FKs and indexes.

    Case-sensitive names; column order and every constraint and index name are masked (not selected).
    """
    with closing(_connect(database)) as conn:
        cur = conn.cursor()
        cur.execute("SELECT t.name, t.temporal_type, h.name FROM sys.tables t "
                    "LEFT JOIN sys.tables h ON h.object_id = t.history_table_id")
        tables = {tuple(r) for r in cur.fetchall()}
        cur.execute("SELECT t.name, c.name, ty.name, c.max_length, c.precision, c.scale, c.is_nullable, c.is_identity, "
                    "c.generated_always_type, OBJECT_DEFINITION(c.default_object_id) FROM sys.columns c "
                    "JOIN sys.tables t ON t.object_id = c.object_id JOIN sys.types ty ON ty.user_type_id = c.user_type_id")
        columns = {tuple(r) for r in cur.fetchall()}
        cur.execute("SELECT fk.object_id, pt.name, rt.name, fk.delete_referential_action, fk.update_referential_action, "
                    "pc.name, rc.name FROM sys.foreign_keys fk JOIN sys.tables pt ON pt.object_id = fk.parent_object_id "
                    "JOIN sys.tables rt ON rt.object_id = fk.referenced_object_id "
                    "JOIN sys.foreign_key_columns k ON k.constraint_object_id = fk.object_id "
                    "JOIN sys.columns pc ON pc.object_id = k.parent_object_id AND pc.column_id = k.parent_column_id "
                    "JOIN sys.columns rc ON rc.object_id = k.referenced_object_id AND rc.column_id = k.referenced_column_id "
                    "ORDER BY fk.object_id, k.constraint_column_id")
        grouped: dict = {}
        for fk_id, parent, ref, on_delete, on_update, pcol, rcol in cur.fetchall():
            entry = grouped.setdefault(fk_id, [parent, ref, on_delete, on_update, [], []])
            entry[4].append(pcol)
            entry[5].append(rcol)
        fks = {(p, r, d, u, tuple(pc), tuple(rc)) for p, r, d, u, pc, rc in grouped.values()}
        cur.execute("SELECT i.object_id, i.index_id, t.name, i.is_primary_key, i.is_unique, i.has_filter, i.type, "
                    "c.name, ic.is_included_column FROM sys.indexes i JOIN sys.tables t ON t.object_id = i.object_id "
                    "JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id "
                    "JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id "
                    "WHERE i.type > 0 ORDER BY i.object_id, i.index_id, ic.is_included_column, ic.key_ordinal")
        grouped = {}
        for oid, iid, name, pk, unique, filtered, kind, col, included in cur.fetchall():
            grouped.setdefault((oid, iid), [name, pk, unique, filtered, kind, []])[5].append((col, included))
        indexes = {(n, pk, u, f, k, tuple(cols)) for n, pk, u, f, k, cols in grouped.values()}
    return {"tables": tables, "columns": columns, "fks": fks, "indexes": indexes}


def _tables(database):
    with closing(_connect(database)) as conn:
        cur = conn.cursor()
        cur.execute("SELECT name FROM sys.tables ORDER BY name")
        return [r[0] for r in cur.fetchall()]


def _data(database):
    """Every row of every table (current and history), as sorted reprs per table."""
    snapshot = {}
    with closing(_connect(database)) as conn:
        cur = conn.cursor()
        for name in _tables(database):
            cur.execute(f"SELECT * FROM [{name}]")
            snapshot[name] = sorted(repr(tuple(r)) for r in cur.fetchall())
    return snapshot


def _periods(database):
    """Per surviving temporal table (not StandardValuesLookup): sorted (id, ValidFrom, ValidTo) of current and history."""
    result = {}
    with closing(_connect(database)) as conn:
        cur = conn.cursor()
        cur.execute("SELECT t.name, h.name, (SELECT c.name FROM sys.columns c WHERE c.object_id = t.object_id "
                    "AND c.column_id = 1) FROM sys.tables t JOIN sys.tables h ON h.object_id = t.history_table_id "
                    "WHERE t.name <> 'StandardValuesLookup'")
        for name, history, key in cur.fetchall():
            rows = []
            for table in (name, history):
                cur.execute(f"SELECT [{key}], CONVERT(varchar(40), ValidFrom, 121), CONVERT(varchar(40), ValidTo, 121) "
                            f"FROM [{table}]")
                rows.append(sorted(tuple(r) for r in cur.fetchall()))
            result[name] = tuple(rows)
    return result


def _order(value):
    return (value is None, str(value))


def _values(database, table, column, *, history=False):
    with closing(_connect(database)) as conn:
        cur = conn.cursor()
        cur.execute(f"SELECT [{column}] FROM [{table}History]" if history else f"SELECT [{column}] FROM [{table}]")
        return sorted((r[0] for r in cur.fetchall()), key=_order)


def _assert_periods(before, after, renamed=None, dropped=()):
    """Every surviving table keeps its current and history rows and each row's ValidFrom/ValidTo (new tables are empty)."""
    renamed = renamed or {}
    survivors = {renamed.get(k, k): v for k, v in before.items() if k not in dropped}
    assert set(survivors) <= set(after), f"tables lost: {sorted(set(survivors) - set(after))}"
    changed = sorted(k for k, v in survivors.items() if after[k] != v)
    assert not changed, f"rows or periods changed in: {changed}"
    assert all(not c and not h for k, (c, h) in after.items() if k not in survivors)


def _diff(left, right, limit=25):
    return (f"only in migrated: {sorted(map(str, left - right))[:limit]}; "
            f"only in fresh: {sorted(map(str, right - left))[:limit]}")


def _assert_value_table_whole(catalog, name, parent, column):
    """A kept or set-aside value table is whole in the migrated catalog and has lost its lookup foreign key: the table
    is
    system-versioned with its history table; it and its history have the parent id (int NOT NULL), the code
    (varchar(32) NOT NULL), HistoryUser and the two period columns; its one foreign key goes to the parent's identity
    column (NO ACTION); and its primary key index covers the parent id and the code."""
    history, parent_id = f"{name}History", f"{parent}Id"
    assert (name, 2, history) in catalog["tables"] and (history, 1, None) in catalog["tables"], name
    for table in (name, history):
        columns = {row[1]: row for row in catalog["columns"] if row[0] == table}
        assert set(columns) == {parent_id, column, "HistoryUser", "ValidFrom", "ValidTo"}, (table, sorted(columns))
        assert (columns[parent_id][2], columns[parent_id][6]) == ("int", 0), table
        assert (columns[column][2], columns[column][3], columns[column][6]) == ("varchar", 32, 0), table
    fks = {row for row in catalog["fks"] if row[0] == name}
    assert fks == {(name, parent, 0, 0, (parent_id,), (parent_id,))}, f"{name}: {sorted(map(str, fks))}"
    indexes = {row for row in catalog["indexes"] if row[0] == name}
    assert indexes == {(name, True, True, False, 1, ((parent_id, False), (column, False)))}, f"{name}: {indexes}"


def _assert_same_catalog(migrated, fresh, kept, nullable_backfills=frozenset(), value_tables=None):
    """Catalogs equal as sets, except the kept columns (and their history copies), which must all be nullable.

    A nullable-backfill column (and its history copy) is also allowed to differ, but only in nullability: nullable in
    the migrated catalog, NOT NULL in the fresh build.

    ``value_tables`` maps each value table the migration kept or set aside (#270) to ``(parent table, value column)``.
    Each is an extra of the migrated catalog (its table, its history table, their columns, its parent foreign key and
    its primary key index), and ``_assert_value_table_whole`` says what must be there.
    """
    history_of = {name: hist for name, _, hist in migrated["tables"] if hist}
    soft = {(t, c) for t, c in nullable_backfills} | {(history_of[t], c) for t, c in nullable_backfills}
    soft_mig = {row for row in migrated["columns"] if (row[0], row[1]) in soft}
    soft_fresh = {row for row in fresh["columns"] if (row[0], row[1]) in soft}
    assert len(soft_mig) == len(soft) == len(soft_fresh), f"nullable-backfill columns not all present: {sorted(soft)}"
    assert all(row[6] == 1 for row in soft_mig), "a nullable-backfill column is NOT NULL after migrating"
    assert all(row[6] == 0 for row in soft_fresh), "a nullable-backfill column is nullable in the fresh build"
    assert {row[:6] + (1,) + row[7:] for row in soft_fresh} == soft_mig, "a nullable-backfill column differs beyond nullability"
    kept_names = {(t, c) for t, c in kept} | {(history_of[t], c) for t, c in kept}
    extra = {row for row in migrated["columns"] if (row[0], row[1]) in kept_names}
    assert len(extra) == len(kept_names), f"kept columns not all present: {sorted(kept_names)}"
    assert all(row[6] == 1 for row in extra), "a kept column is NOT NULL"
    value_tables = value_tables or {}
    for name, (parent, column) in value_tables.items():
        _assert_value_table_whole(migrated, name, parent, column)
    vt_names = set(value_tables) | {f"{name}History" for name in value_tables}
    for part in ("tables", "columns", "fks", "indexes"):
        mine = migrated[part] - (extra | soft_mig if part == "columns" else set())
        # the value tables' own rows: every part has the table first
        mine = {row for row in mine if row[0] not in vt_names}
        theirs = fresh[part] - (soft_fresh if part == "columns" else set())
        assert mine == theirs, f"{part} differ: {_diff(mine, theirs)}"


def _kept_columns(decisions_path, target_stem, from_schema):
    """What the decisions leave behind, as ``(columns, value_tables)``.

    ``columns`` holds the ``(table, column)`` of each `keep` removal of a single column, the ``_pre_`` side column of
    each ``new_empty`` type change and of each single -> multi flip. ``value_tables`` maps the name of each value table
    left behind to its ``(parent table, value column)``: a `keep` removal of a multi column (#270) keeps its value table
    under ``from_schema`` (the removal names the new table, so a renamed parent gives the renamed value table), and a
    multi -> single flip with ``new_empty`` sets the table aside as ``<table>_pre_<target stem>``, as does a same-name
    multi -> plain toggle (#287; a plain -> multi toggle's set-aside column is not covered: no case has one).
    """
    decisions = json.loads(Path(decisions_path).read_text(encoding="utf-8"))
    old = snapshot_schema(REPO / from_schema, phi_allowed=True)
    old_name = {r["to"]: r["from"] for r in (decisions["renames"].get("tables") or [])}
    columns, value_tables = set(), {}
    for r in decisions["removals"]:
        if r["decision"] != "keep" or not r["column"]:
            continue
        was = next(c for c in old.tables[old_name.get(r["table"], r["table"])].columns if c.name == r["column"])
        if was.multi:
            value_tables[value_table_name(r["table"], r["column"])] = (r["table"], r["column"])
        else:
            columns.add((r["table"], r["column"]))
    columns |= {(c["table"], f"{c['column']}_pre_{target_stem}") for c in decisions["type_changes"]
                if c["decision"] == "new_empty"}
    for flip in decisions.get("flips") or []:
        if flip["decision"] != "new_empty":
            continue
        if flip["direction"] == "single_to_multi":
            columns.add((flip["table"], f"{flip['column']}_pre_{target_stem}"))
        else:
            aside = f"{value_table_name(flip['table'], flip['column'])}_pre_{target_stem}"
            value_tables[aside] = (flip["table"], flip["column"])
    for t in decisions["toggles"]:
        was = next((c for c in old.tables[old_name.get(t["table"], t["table"])].columns if c.name == t["from"]), None)
        if t["decision"] == "new_empty" and t["from"] == t["to"] and was is not None and was.multi:
            value_tables[f"{value_table_name(t['table'], t['from'])}_pre_{target_stem}"] = (t["table"], t["from"])
    return columns, value_tables


def _nullable_backfills(decisions_path):
    """(table, column) of the decisions' nullable backfills."""
    decisions = json.loads(Path(decisions_path).read_text(encoding="utf-8"))
    return {(b["table"], b["column"]) for b in decisions["backfills"] if b.get("nullable") is True}


# --- coded columns: the codes a seed may store, and what a database must hold afterwards --------------------------------

class CodeBook:
    """The lookup codes a seed may store in a coded column of the ``from`` schema.

    A coded column holds a NumericCode that ``StandardValuesLookup`` lists (the foreign key refuses anything else), so
    a seeded value is a code, never a value name. The codes come from the schema snapshots (the same
    ``snapshot_schema`` the migration is generated from, ``--phi-allowed`` and no ``--clean`` like every build here),
    mapped through the decisions' renames to the column the migrated database holds it in:

    * ``shared``: codes the target column's list also holds, which a migrated database joins to the column's own
      attribute (the MERGE moves a code to its new attribute);
    * ``stale``: codes the target list no longer holds, which the migration reports as drift and keeps as stored.
    """

    def __init__(self, from_schema, to_schema, decisions_path):
        self.old = snapshot_schema(REPO / from_schema, phi_allowed=True)
        self.new = snapshot_schema(REPO / to_schema, phi_allowed=True)
        renames = json.loads(Path(decisions_path).read_text(encoding="utf-8")).get("renames") or {}
        self._tables = {r["from"]: r["to"] for r in renames.get("tables") or []}
        self._columns = {(r["table"], r["from"]): r["to"] for r in renames.get("columns") or []}

    def _pair(self, table, column):
        old = next(c for c in self.old.tables[table].columns if c.name == column)
        assert old.coded, f"{table}.{column} is not a coded column of the from schema"
        new_table = self._tables.get(table, table)
        new_name = self._columns.get((new_table, column), column)
        target = self.new.tables.get(new_table)
        new = next((c for c in target.columns if c.name == new_name), None) if target is not None else None
        return old, new if new is not None and new.coded else None

    def codes(self, table, column, n=1, *, stale=False):
        """``n`` codes of the column's own list that the target column keeps (or, ``stale``, drops), distinct while it lasts."""
        old, new = self._pair(table, column)
        pool = list(dict.fromkeys(old.codes))
        if new is not None:  # no coded target column (dropped, or no longer coded): any code of the list will do
            kept = set(new.codes)
            pool = [c for c in pool if (c in kept) != stale]
        assert pool, f"{table}.{column} has no usable code"
        return (pool * n)[:n]  # a list with fewer than n codes repeats them: the seed values then look alike

    def fill(self, table, column):
        """The code a NOT NULL coded column gets when no seed names one."""
        return self.codes(table, column)[0]


@functools.cache
def _book(from_schema, to_schema, decisions_dir):
    return CodeBook(from_schema, to_schema, next(Path(REPO, decisions_dir).glob("0001_*.json")))


def _real_book():
    return _book(f"src/Resources/{REAL_FROM}", f"src/Resources/{REAL_TO}", REAL_DIR)


def _syn_book():
    return _book(f"{SYN_DIR}/{SYN_FROM}", f"{SYN_DIR}/{SYN_TO}", SYN_DIR)


@functools.cache
def _coded_attributes(schema):
    """(table, column) -> the attribute string code ``StandardValuesLookup.Attribute`` holds, for every coded column
    of a schema built the way the tests here build it (``--phi-allowed``, no ``--clean``). A multi-coded attribute's
    column is on its value table (#270), so its key is (value table, column)."""
    model = create_model(str(REPO / schema), clean=False)
    attributes = {}
    for element in model.key_elements.values():
        table = KeyElementTableCreator(MSSQL, element, phi_allowed=True).table_name
        for attribute in element.list_attributes:
            column = AttributeToSQLColumn(attribute, True, MSSQL)
            if column.is_coded:
                stored_in = value_table_name(table, column.column_name) if column.is_multi_coded else table
                attributes[(stored_in, column.column_name)] = leave_only_letters_numbers_or_underscore(
                    attribute.string_code)
    assert set(attributes) == set(coded_columns(model, MSSQL, True)), "the coded columns of the schema differ"
    return attributes


def _lookup_foreign_keys(database):
    """Sorted (table, column, constraint name) of every foreign key that references StandardValuesLookup."""
    with closing(_connect(database)) as conn:
        rows = conn.cursor().execute(
            "SELECT pt.name, pc.name, fk.name FROM sys.foreign_keys fk "
            "JOIN sys.tables pt ON pt.object_id = fk.parent_object_id "
            "JOIN sys.foreign_key_columns k ON k.constraint_object_id = fk.object_id "
            "JOIN sys.columns pc ON pc.object_id = k.parent_object_id AND pc.column_id = k.parent_column_id "
            "WHERE fk.referenced_object_id = OBJECT_ID(?)", f"dbo.{LOOKUP_TABLE_NAME}").fetchall()
    return sorted(tuple(r) for r in rows)  # sorted here, not by the server: its collation orders names differently


def _assert_coded_foreign_keys(database, schema):
    """Exactly one FK to the lookup per coded column of ``schema``, named as a fresh build names it, and no other."""
    expected = sorted((table, column, coded_foreign_key_name(table, column, MSSQL))
                      for table, column in _coded_attributes(schema))
    found = _lookup_foreign_keys(database)
    assert found == expected, (f"only in the database: {sorted(set(found) - set(expected))[:10]}; "
                               f"only expected: {sorted(set(expected) - set(found))[:10]}")
    assert len({(t, c) for t, c, _ in found}) == len(found)  # one per column, not two
    return len(found)


def _assert_codes_join_their_attribute(database, schema, per_table=None):
    """Every stored coded value, in the current and the history table, is a lookup code of the column's own attribute.

    Returns the number of values checked (the caller asserts it is not zero, so the check cannot pass on empty tables).
    When ``per_table`` is a dict, it gets the number checked per table (a history table counts under its own name).
    """
    checked = 0
    with closing(_connect(database)) as conn:
        cur = conn.cursor()
        for (table, column), attribute in _coded_attributes(schema).items():
            for name in (table, f"{table}History"):
                stored = cur.execute(f"SELECT COUNT(*) FROM [{name}] WHERE [{column}] IS NOT NULL").fetchone()[0]
                joined = cur.execute(
                    f"SELECT COUNT(*) FROM [{name}] t JOIN [{LOOKUP_TABLE_NAME}] l ON l.NumericCode = t.[{column}] "
                    f"AND l.Attribute = ? WHERE t.[{column}] IS NOT NULL", attribute).fetchone()[0]
                assert joined == stored, f"{name}.{column}: {stored - joined} of {stored} stored value(s) are not " \
                                         f"lookup codes of attribute {attribute}"
                checked += stored
                if per_table is not None and stored:
                    per_table[name] = per_table.get(name, 0) + stored
    return checked


def _join_total_detail(total, per_table):
    """The text after ``JOIN_TOTAL: `` in the integration log: the total, then ``table=count`` per table (names and
    counts only, sorted by table name)."""
    return f"{total} ({', '.join(f'{name}={count}' for name, count in sorted(per_table.items()))})"


def _lookup_rows(database, *, active_only=True):
    with closing(_connect(database)) as conn:
        sql = "SELECT NumericCode, KeyElement, Attribute, StandardValueItemName FROM StandardValuesLookup"
        return {tuple(r) for r in conn.cursor().execute(sql + (" WHERE ActiveFlag = 1" if active_only else "")).fetchall()}


def _expected_lookup_rows(schema):
    """The lookup rows a build of ``schema`` holds: one per NumericCode, the raw value name as the label."""
    items = create_standard_value_lookup_table(create_model(str(REPO / schema), clean=False), MSSQL).items
    return {(leave_only_letters_numbers_or_underscore(str(x.numeric_code)),
             leave_only_letters_numbers_or_underscore(x.key_element.string_code),
             leave_only_letters_numbers_or_underscore(x.attribute.string_code), x.value_name) for x in items}


CURLY_QUOTE_CODE = "O3_0030070_00026"  # DiagStaging_Histology: the one value name with non-ASCII (curly quotes)


def _curly_label_rows(database, schema):
    """Rows of the curly-quote code whose stored label equals ``schema``'s raw value name.

    The comparison runs on the server with the name bound as a parameter (nvarchar), so no client encoding can hide a
    mangled label: a label stored as '?' or with the quotes stripped does not match. Both sides are collated
    explicitly (Latin1_General_BIN2, a binary comparison), so the column's and the parameter's collations never meet.
    """
    model = create_model(str(REPO / schema), clean=False)
    (label,) = {x.value_name for values in model.standard_value_lists.values() for x in values
                if str(x.numeric_code) == CURLY_QUOTE_CODE}
    assert not label.isascii()
    with closing(_connect(database)) as conn:
        return conn.cursor().execute("SELECT COUNT(*) FROM StandardValuesLookup WHERE NumericCode = ? "
                                     "AND StandardValueItemName COLLATE Latin1_General_BIN2 = ? "
                                     "COLLATE Latin1_General_BIN2", CURLY_QUOTE_CODE, label).fetchone()[0]


# --- seeding --------------------------------------------------------------------------------------------------------

def _filler(col, type_name, length):
    if type_name in ("varchar", "nvarchar", "char", "nchar"):
        text = f"SYNTHETIC_{col}"
        return text if length < 0 or len(text) <= length else text[:length]
    if type_name in ("int", "bigint", "smallint", "tinyint"):
        return 1
    if type_name in ("decimal", "numeric", "float", "real", "money"):
        return Decimal(1)
    if type_name == "bit":
        return False
    if type_name in ("datetime2", "datetime", "date", "smalldatetime"):
        return dt.datetime(1900, 1, 1)  # sentinel filler, not shaped like a date of birth
    if type_name == "uniqueidentifier":
        return str(uuid.uuid4())
    if type_name in ("varbinary", "binary"):
        return b"\x00"
    raise AssertionError(f"no filler for type {type_name}")


class Seeder:
    """Inserts rows with synthetic fillers for every NOT NULL column and parent rows for NOT NULL FKs.

    Parents are reused (the newest current row of the parent table), so explicit seeds go in parent-first order.
    A NOT NULL coded column (a foreign key to StandardValuesLookup) gets a lookup code from ``book``, never a filler
    text: the foreign key refuses a value the lookup does not list.
    """

    def __init__(self, database, overrides=None, book=None):
        self.conn = _connect(database)
        self.cur = self.conn.cursor()
        self.overrides = overrides or {}
        self.book = book
        self._meta: dict = {}

    def close(self):
        self.conn.close()

    def meta(self, table):
        if table not in self._meta:
            self.cur.execute("SELECT c.name, ty.name, c.max_length, c.is_nullable, c.is_identity, c.generated_always_type "
                             "FROM sys.columns c JOIN sys.types ty ON ty.user_type_id = c.user_type_id "
                             "WHERE c.object_id = OBJECT_ID(?) ORDER BY c.column_id", f"dbo.{table}")
            columns = [tuple(r) for r in self.cur.fetchall()]
            self.cur.execute("SELECT pc.name, rt.name FROM sys.foreign_key_columns k "
                             "JOIN sys.columns pc ON pc.object_id = k.parent_object_id AND pc.column_id = k.parent_column_id "
                             "JOIN sys.tables rt ON rt.object_id = k.referenced_object_id "
                             "WHERE k.parent_object_id = OBJECT_ID(?)", f"dbo.{table}")
            refs = {c: ref for c, ref in self.cur.fetchall()}
            coded = {c for c, ref in refs.items() if ref == LOOKUP_TABLE_NAME}  # not parents: they hold a code
            fks = {c: ref for c, ref in refs.items() if c not in coded}
            pk = next(c[0] for c in columns if c[4])
            self._meta[table] = (columns, fks, pk, coded)
        return self._meta[table]

    def parent(self, table):
        pk = self.meta(table)[2]
        row = self.cur.execute(f"SELECT MAX([{pk}]) FROM [{table}]").fetchone()
        return row[0] if row[0] is not None else self.insert(table)

    def insert(self, table, **values):
        columns, fks, pk, coded = self.meta(table)
        row = dict(values)
        for name, type_name, length, nullable, identity, generated in columns:
            if identity or generated or nullable or name in row:
                continue
            if name in fks:
                row[name] = self.parent(fks[name])
            elif name in coded:
                assert self.book is not None, f"{table}.{name} is coded and the seeder has no code book"
                row[name] = self.book.fill(table, name)
            elif (table, name) in self.overrides:
                row[name] = self.overrides[(table, name)]
            else:
                row[name] = _filler(name, type_name, length)
        names = ", ".join(f"[{n}]" for n in row)
        marks = ", ".join("?" for _ in row)
        fetched = self.cur.execute(f"INSERT INTO [{table}] ({names}) OUTPUT INSERTED.[{pk}] VALUES ({marks})",
                                   *row.values()).fetchone()
        return fetched[0]

    def update(self, table, pk_value, **values):
        pk = self.meta(table)[2]
        sets = ", ".join(f"[{n}] = ?" for n in values)
        self.cur.execute(f"UPDATE [{table}] SET {sets} WHERE [{pk}] = ?", *values.values(), pk_value)

    def delete(self, table, pk_value):
        self.cur.execute(f"DELETE FROM [{table}] WHERE [{self.meta(table)[2]}] = ?", pk_value)


@dataclass
class Seed:
    """One row inserted with ``v1`` and updated to ``v2``, and a second row inserted with ``gone`` and deleted.

    History therefore holds the ``v1`` row and the deleted row; the current table holds the ``v2`` row. A table with no
    value to vary is touched through HistoryUser, which every O3 table has.
    """
    table: str
    v1: dict = field(default_factory=dict)
    v2: dict = field(default_factory=lambda: {"HistoryUser": "SYNTHETIC_touched"})
    gone: dict = field(default_factory=dict)


def _apply(seeder, seeds):
    for seed in seeds:
        pk = seeder.insert(seed.table, **seed.v1)
        gone_pk = seeder.insert(seed.table, **seed.gone)
        seeder.delete(seed.table, gone_pk)
        seeder.update(seed.table, pk, **seed.v2)


VT_SEED_USER, VT_TOUCHED_USER, VT_REMOVER_USER = "SYNTHETIC_vt_seed", "SYNTHETIC_vt_touched", "SYNTHETIC_vt_remover"


def _seed_value_set(database, table, column, parent_id, kept, removed):
    """Give one parent row a value set with history (#270): ``kept`` stays (touched once, so history holds its first
    version), ``removed`` is inserted, stamped with the remover and deleted (history holds both of its versions).

    Every statement commits on its own (autocommit), so each version has its own period. A value table has no identity
    column, so ``Seeder`` cannot fill it: the rows are written here, parent id first.
    """
    name, parent_id_column = value_table_name(table, column), f"{table}Id"
    with closing(_connect(database)) as conn:
        cur = conn.cursor()
        for code in (kept, removed):
            cur.execute(f"INSERT INTO [{name}] ([{parent_id_column}], [{column}], HistoryUser) VALUES (?, ?, ?)",
                        parent_id, code, VT_SEED_USER)
        for code, user in ((kept, VT_TOUCHED_USER), (removed, VT_REMOVER_USER)):
            cur.execute(f"UPDATE [{name}] SET HistoryUser = ? WHERE [{parent_id_column}] = ? AND [{column}] = ?",
                        user, parent_id, code)
        cur.execute(f"DELETE FROM [{name}] WHERE [{parent_id_column}] = ? AND [{column}] = ?", parent_id, removed)


def _value_rows(database, name, parent_id_column, column, parent_id):
    """``(current codes, history rows)`` of one parent row's value table: the codes sorted, and the history as
    ``(code, HistoryUser)`` oldest period end first (then oldest start)."""
    with closing(_connect(database)) as conn:
        cur = conn.cursor()
        current = sorted(r[0] for r in cur.execute(
            f"SELECT [{column}] FROM [{name}] WHERE [{parent_id_column}] = ?", parent_id).fetchall())
        history = [tuple(r) for r in cur.execute(
            f"SELECT [{column}], HistoryUser FROM [{name}History] WHERE [{parent_id_column}] = ? "
            "ORDER BY ValidTo, ValidFrom", parent_id).fetchall()]
    return current, history


def _assert_value_set(database, name, parent_id_column, column, parent_id, kept, removed):
    """What ``_seed_value_set`` left, read after a migration (the names may be the new ones): the kept code is the whole
    set; the history holds its first version and the removed code's two, the last of them stamped by the remover."""
    current, history = _value_rows(database, name, parent_id_column, column, parent_id)
    assert current == [kept], f"{name} current"
    assert sorted(code for code, _ in history) == sorted([kept, removed, removed]), f"{name} history"
    assert [user for code, user in history if code == removed][-1] == VT_REMOVER_USER, f"{name} remover"
    assert [user for code, user in history if code == kept] == [VT_SEED_USER], f"{name} kept version"
    assert _scalar_in(database, f"SELECT HistoryUser FROM [{name}] WHERE [{parent_id_column}] = ? AND [{column}] = ?",
                      parent_id, kept) == VT_TOUCHED_USER


def _scalar_in(database, sql, *params):
    with closing(_connect(database)) as conn:
        return conn.cursor().execute(sql, *params).fetchone()[0]


def _same(value):
    return value


@dataclass
class Check:
    """Column ``new`` of ``table`` holds ``convert`` of the seed's ``old`` values, in current and history rows."""
    seed: Seed
    new: str
    old: str
    convert: object = _same
    table: str = ""  # the table's name after the migration, when it was renamed

    def expected(self):
        convert, v1, v2, gone = self.convert, self.seed.v1, self.seed.v2, self.seed.gone
        current = [convert(v2.get(self.old, v1[self.old]))]
        history = [convert(v1[self.old])] if self.old in v2 else []
        history.append(convert(gone[self.old]))
        return sorted(current, key=_order), sorted(history, key=_order)


def _assert_checks(database, checks):
    for check in checks:
        table = check.table or check.seed.table
        current, history = check.expected()
        assert _values(database, table, check.new) == current, f"{table}.{check.new} current"
        assert _values(database, table, check.new, history=True) == history, f"{table}.{check.new} history"


def _assert_filled(database, table, column, value, before):
    """Every current and history row holds ``value`` (a backfill); the row counts are those before the migration."""
    current, history = before[table]
    assert _values(database, table, column) == [value] * len(current), f"{table}.{column} current"
    assert _values(database, table, column, history=True) == [value] * len(history), f"{table}.{column} history"


def _guid(n):
    return str(uuid.UUID(int=n))


# Real pair. GUID text for O3Relationship (review-group-3 seed constraints). The 10 coded <-> plain copy columns are never
# seeded: a copy aborts on any stored value, current or history (#253, task-08), and all 10 are NOT NULL, so their
# tables (the HCO_* ones) stay empty in the migrated database. DiagStaging.PrimaryICDCodesWhenTreatingSecondary is no
# copy since #258 (a placeholder-only list is plain text on both sides): it is an ordinary rename and is seeded.
REAL_OVERRIDES = {("O3Relationship", "KeyElementGUID1"): _guid(1), ("O3Relationship", "KeyElementGUID2"): _guid(2)}
# The real pair's multi-coded columns that get value table rows (#270; the parent rows are the seeds' surviving rows,
# and Patient's row the one the seeds' foreign keys created). PatientTreatmentOutcome.DiseaseStatusId and
# RTTreatedPlan.AdaptationOrRevisionId were NOT NULL columns of the 2025 parents that the seeds had to fill; they are
# value tables now, so these rows are what keeps the kept value tables' data and periods under test. The fourth is the
# one `keep` removal of a multi column: its value table is left behind, with its history and its parent foreign key.
REAL_VALUE_SEEDS = (("PatientTreatmentOutcome", "DiseaseStatusId"), ("RTTreatedPlan", "AdaptationOrRevisionId"),
                    ("Patient", "RaceId"), ("DiagStaging", "PathologyMolecularTestNameId"))
KEPT_REAL_VALUE_TABLE = value_table_name("DiagStaging", "PathologyMolecularTestNameId")


def _real_value_codes(table, column):
    """The two codes ``_seed_value_set`` stores for a real-pair value table: the one that stays, the one removed."""
    kept, removed = _real_book().codes(table, column, 2)
    assert kept != removed, f"{table}.{column} has fewer than two codes"
    return kept, removed


def _seed_real_value_sets(seeder, database):
    for table, column in REAL_VALUE_SEEDS:
        kept, removed = _real_value_codes(table, column)
        _seed_value_set(database, table, column, seeder.parent(table), kept, removed)


def _assert_real_value_sets(database):
    """Every seeded value table of the real pair still holds what was seeded, current and history."""
    for table, column in REAL_VALUE_SEEDS:
        kept, removed = _real_value_codes(table, column)
        parent_id = _scalar_in(database, f"SELECT MAX([{table}Id]) FROM [{table}]")
        _assert_value_set(database, value_table_name(table, column), f"{table}Id", column, parent_id, kept, removed)


def _real_seeds():
    """Seeds and checks of the real pair: (seeds in parent-first order, checks, backfills).

    Coded columns hold lookup codes (the foreign key refuses names): the renamed coded columns store codes their target
    list keeps, so the migrated database joins them to the column's own attribute, and DiagStaging.HistologyId stores
    three codes the 2026 list dropped (same attribute, so they still join) to give the drift warning something to count.
    """
    seeds, checks = [], []
    book = _real_book()

    def add(table, old, new, v1, v2, gone, convert=_same, **kw):
        seed = next((s for s in seeds if s.table == table), None)
        if seed is None:
            seed = Seed(table)
            seed.v2 = {}
            seeds.append(seed)
        seed.v1[old], seed.v2[old], seed.gone[old] = v1, v2, gone
        checks.append(Check(seed, new, old, convert, **kw))

    add("RTCourse", "InvolvesReirradiation", "InvolvesReIrradiation", False, True, True)
    add("RTCourse", "ReirradiationDosesEvaluated", "ReIrradiationDosesEvaluated", False, True, False)
    add("RTTreatedPlan", "AdaptationOrRevisionOPlanName", "AdaptationOrRevisionOfPlanName",
        "SYNTHETIC_plan_v1", "SYNTHETIC_plan_v2", "SYNTHETIC_plan_gone")
    add("DVHCurve", "CummulativeDVH", "CumulativeDVH", "SYNTHETIC_dvh_v1", "SYNTHETIC_dvh_v2", "SYNTHETIC_dvh_gone")
    add("DVHMetric", "Name", "Name", "SYNTHETIC_metric_v1", "SYNTHETIC_metric_v2", "SYNTHETIC_metric_gone")
    seeds.append(Seed("DVHIngestSource"))  # FK to DVHCurve is dropped and re-added over a row
    # a placeholder-only list (#258): varchar(max) with no foreign key, so it takes ICD-like text and the rename carries
    # it over, in the current table and in history
    add("DiagStaging", "PrimaryICDCodesWhenTreatingSecondaryId", "PrimaryICDCodesWhenTreatingSecondary",
        "SYNTHETIC_icd_v1", "SYNTHETIC_icd_v2", "SYNTHETIC_icd_gone")
    add("DiagStaging", "HistologyId", "HistologyId", *book.codes("DiagStaging", "HistologyId", 3, stale=True))
    add("DiagStagingHN", "HPVStatus", "HPVStatus", Decimal(1), Decimal(2), Decimal(3), lambda d: f"{d:.9f}")
    add("DiagStagingHN", "LocationOfBiopsyAtDiagnosis", "LocationOfBiopsyAtDiagnosis", 7, 8, 9, str)
    add("PatientInformation", "AlchoholDrinksPerWeekId", "HistoryOfTobaccoUseId",
        *book.codes("PatientInformation", "AlchoholDrinksPerWeekId", 3))
    # The list has one code, so the three seeds share it: this rename is checked by row count and history periods,
    # not by telling current from history rows apart by value.
    add("ProviderReportedToxicity", "ToxictyCodingSystemId", "ToxicityCodingSystemId",
        *book.codes("ProviderReportedToxicity", "ToxictyCodingSystemId", 3))
    seeds.append(Seed("PatientTreatmentOutcome"))
    seeds.append(Seed("RTPlanningStructure"))
    add("PerformanceScore", "Value", "Value", 1, 2, 3, str)
    for col in ("KeyElementGUID1", "KeyElementGUID2"):
        n = 10 if col.endswith("1") else 20
        add("O3Relationship", col, col, _guid(n + 1), _guid(n + 2), _guid(n + 3), str.upper)  # pyodbc returns upper case
    # a None value is a nullable backfill: the column stays NULL
    backfills = [("DVHMetric", "ComparisonTypeId", "="), ("DiagStaging", "IsBaselineId", "Unknown"),
                 ("DiagStaging", "HistologyICDOSystem", "Unknown"), ("DiagStaging", "HistologyICDOCode", "Unknown"),
                 ("DiagStaging", "HistologyICDODescription", "Unknown"), ("DiagStaging", "MarginStatusId", None),
                 ("PatientTreatmentOutcome", "IsBaselineId", "Unknown"), ("RTPlanningStructure", "LocInstName", "Unknown"),
                 ("HCO_SiteImgTrtUnitInfo", "SiteImgTrtUnitInfoMLCModel", "Unknown")]
    for seed in seeds:  # a table with no varying column is touched through HistoryUser
        seed.v2 = seed.v2 or {"HistoryUser": "SYNTHETIC_touched"}
    return seeds, checks, backfills


# --- database-free helpers: the HCO_* coverage map and the FAKE_ lookup references ----------------------------------------
# Everything here runs without a database; tests/test_migration_coverage_local.py exercises it in every CI run.

@dataclass(frozen=True)
class _Step:
    """One migration step as the tests see it: its decisions file and the two schema snapshots."""
    decisions: dict
    old: object
    new: object


def _step(directory, book):
    decisions = json.loads(next(Path(REPO, directory).glob("0001_*.json")).read_text(encoding="utf-8"))
    return _Step(decisions, book.old, book.new)


def _real_step():
    return _step(REAL_DIR, _real_book())


def _syn_step():
    return _step(SYN_DIR, _syn_book())


def _column_of(snapshot, table, column):
    target = snapshot.tables.get(table)
    return next((c for c in target.columns if c.name == column), None) if target is not None else None


def _convert_pair(step, table, column):
    """(from type, to type) of a ``convert`` in the step's decisions, read with the snapshots; None when it has none.

    The decisions file and both snapshots must agree on the pair (a disagreement is a stale decisions file, not a gap
    in coverage, so it fails here).
    """
    found = [t for t in step.decisions["type_changes"]
             if (t["table"], t["column"]) == (table, column) and t["decision"] == "convert"]
    if len(found) != 1:
        return None
    pair = (found[0]["from_type"], found[0]["to_type"])
    old, new = _column_of(step.old, table, column), _column_of(step.new, table, column)
    assert old is not None and new is not None, f"{table}.{column}: a convert whose column is not in both snapshots"
    assert (old.sql_type.lower(), new.sql_type.lower()) == (pair[0].lower(), pair[1].lower()), \
        f"{table}.{column}: the decisions' type pair differs from the snapshots'"
    return pair


def _backfill_kind(step, table, column):
    """("coded" | "plain", "NOT NULL" | "nullable") of the step's backfill of a column; None when it has none."""
    found = [b for b in step.decisions["backfills"] if (b["table"], b["column"]) == (table, column)]
    if len(found) != 1:
        return None
    target = _column_of(step.new, table, column)
    assert target is not None, f"{table}.{column}: a backfill whose column is not in the target snapshot"
    return "coded" if target.coded else "plain", "nullable" if found[0].get("nullable") is True else "NOT NULL"


def _unseeded_hco_keys(decisions, empty_tables):
    """The decisions' converts in a table nothing is seeded into, plus every HCO_* backfill: what has no value check of
    its own in the real pair."""
    converts = {(t["table"], t["column"]) for t in decisions["type_changes"]
                if t["decision"] == "convert" and t["table"] in empty_tables}
    backfills = {(b["table"], b["column"]) for b in decisions["backfills"] if b["table"].startswith("HCO_")}
    return converts | backfills


# A coded <-> plain copy aborts on any stored value, so the HCO_* tables that hold a copy stay empty in the real pair and
# their converts and backfills cannot be seeded. Each shape is value-checked on current and history rows in a seeded
# table instead; this maps the unseeded (table, column) to the (table, column) that covers it.
# * HCO_SiteImgTrtUnitInfo.SiteImgTrtUnitInfoYearOfInstallation: varchar(max) -> int, the synthetic pair's PlanFractions
# * HCO_SiteStaff.SiteStaffCountID: int -> varchar(max), the real PerformanceScore.Value
#   (DiagStagingHN.LocationOfBiopsyAtDiagnosis is the same shape)
# * HCO_SiteImgTrtUnitInfo.SiteImgTrtUnitInfoMLCModel: a plain NOT NULL backfill (the column is plain in 2026), the
#   real DiagStaging.HistologyICDOSystem (the coded NOT NULL kind, DiagStaging.IsBaselineId, is seeded in the real pair
#   too, but no HCO_* table has one)
COVERED_ELSEWHERE = {
    ("HCO_SiteImgTrtUnitInfo", "SiteImgTrtUnitInfoYearOfInstallation"): ("SYNTHETIC_Plan", "PlanFractions"),
    ("HCO_SiteStaff", "SiteStaffCountID"): ("PerformanceScore", "Value"),
    ("HCO_SiteImgTrtUnitInfo", "SiteImgTrtUnitInfoMLCModel"): ("DiagStaging", "HistologyICDOSystem"),
}


def _covered_elsewhere_problems(covered, keys, real, syn, checks, backfills, seeds, syn_checks):
    """What is wrong with ``covered`` (a list of lines; empty when it holds).

    ``keys`` are the unseeded converts and backfills, ``real`` and ``syn`` the two steps, ``checks`` / ``backfills`` /
    ``seeds`` the real pair's (``_real_seeds()``), ``syn_checks`` the synthetic pair's. A covering column must be
    value-checked (a check of the real or the synthetic pair, or a backfill of a seeded real table with a value) and
    have the same shape as the column it covers: the same type pair, or the same backfill kind.
    """
    problems = []
    if set(covered) != set(keys):
        problems.append(f"keys differ: missing {sorted(set(keys) - set(covered))}, "
                        f"extra {sorted(set(covered) - set(keys))}")
    checked = [(real, {(c.table or c.seed.table, c.new) for c in checks}),
               (syn, {(c.table or c.seed.table, c.new) for c in syn_checks})]
    seeded = {seed.table for seed in seeds}
    filled = {(t, c) for t, c, value in backfills if value is not None and t in seeded}
    for key, cover in sorted(covered.items()):
        pair = _convert_pair(real, *key)
        if pair is not None:
            if not any(cover in names and _convert_pair(step, *cover) == pair for step, names in checked):
                problems.append(f"{key[0]}.{key[1]} ({pair[0]} -> {pair[1]}): {cover[0]}.{cover[1]} is not a "
                                f"value-checked convert of the same type pair")
            continue
        kind = _backfill_kind(real, *key)
        if kind is None:
            problems.append(f"{key[0]}.{key[1]} is neither a convert nor a backfill of the decisions")
        elif cover not in filled or _backfill_kind(real, *cover) != kind:
            problems.append(f"{key[0]}.{key[1]} (backfill, {kind[0]} {kind[1]}): {cover[0]}.{cover[1]} is not a "
                            f"seeded, value-checked backfill of the same kind")
    return problems


# FAKE_LookupRefs: one plain (not temporal) table of FAKE_c<i> columns, each with an FK FAKE_fk_<i> to
# StandardValuesLookup(NumericCode), to push the number of FKs that reference the lookup to a chosen count.
FAKE_REFS_TABLE = "FAKE_LookupRefs"
_CHAR_BYTES = {"char": 1, "varchar": 1, "nchar": 2, "nvarchar": 2}  # sys.columns.max_length counts bytes


def _fake_fks_to_reach(current, limit=MSSQL_MAX_LOOKUP_FOREIGN_KEYS):
    """How many FAKE_ FKs to add so that exactly ``limit`` FKs reference the lookup, from ``current``."""
    if current > limit:
        raise AssertionError(f"{current} foreign keys reference the lookup already, above the limit of {limit}")
    return limit - current


def _fake_fks_before_overflowing_step(before, after, limit=MSSQL_MAX_LOOKUP_FOREIGN_KEYS):
    """F, the number of FAKE_ FKs to add before a step, with ``before + F <= limit < after + F``.

    ``before`` is the count of FKs to the lookup in the database now, ``after`` the count the step leaves (its coded
    columns). The run-time guard passes (``before + F`` is the limit at most, the largest F that does) and the check
    before COMMIT stops the step (``after + F`` is above the limit). Raises when the step does not add FKs.
    """
    added = limit - before
    if added < 0 or after + added <= limit:
        raise AssertionError(f"no number of FAKE_ FKs passes the guard at {before} and overflows after the step at {after}")
    return added


def _fake_lookup_refs_ddl(type_name, max_length, first, last):
    """The statements that give FAKE_LookupRefs the columns FAKE_c<first>..FAKE_c<last> and an FK for each.

    ``first == 1`` creates the table, a later ``first`` alters it. The column type is the lookup's NumericCode as
    ``sys.columns`` reports it (``type_name``, ``max_length`` in bytes), so only a character type of a known length is
    accepted and nothing else read from the catalog reaches the SQL text. The columns are nullable and carry no
    collation: both sides take the database default.
    """
    if type_name not in _CHAR_BYTES or not isinstance(max_length, int) or max_length == 0:
        raise AssertionError("the lookup's NumericCode is not a character column of a known length")
    if not 1 <= first <= last:
        raise AssertionError("first and last must satisfy 1 <= first <= last")
    length = "max" if max_length == -1 else str(max_length // _CHAR_BYTES[type_name])
    columns = ", ".join(f"[FAKE_c{i}] {type_name}({length}) NULL" for i in range(first, last + 1))
    table = f"[dbo].[{FAKE_REFS_TABLE}]"
    statements = [f"CREATE TABLE {table} ({columns})" if first == 1 else f"ALTER TABLE {table} ADD {columns}"]
    statements += [f"ALTER TABLE {table} ADD CONSTRAINT [FAKE_fk_{i}] FOREIGN KEY ([FAKE_c{i}]) "
                   f"REFERENCES [dbo].[{LOOKUP_TABLE_NAME}] ([NumericCode])" for i in range(first, last + 1)]
    return statements


def _lookup_fk_count(database):
    """The number of FKs that reference StandardValuesLookup, from sys.foreign_keys."""
    with closing(_connect(database)) as conn:
        return conn.cursor().execute("SELECT COUNT(*) FROM sys.foreign_keys WHERE referenced_object_id = OBJECT_ID(?)",
                                     f"dbo.{LOOKUP_TABLE_NAME}").fetchone()[0]

def _set_lookup_row_active(database, code, *, active):
    """Set one StandardValuesLookup row's ActiveFlag (the refresh MERGE reactivates a deactivated row it lists)."""
    with closing(_connect(database)) as conn:
        conn.cursor().execute(f"UPDATE {LOOKUP_TABLE_NAME} SET ActiveFlag = ? WHERE NumericCode = ?", int(active), code)


def _lookup_row_active(database, code):
    """Whether the StandardValuesLookup row of ``code`` is active."""
    with closing(_connect(database)) as conn:
        return bool(conn.cursor().execute(f"SELECT ActiveFlag FROM {LOOKUP_TABLE_NAME} WHERE NumericCode = ?",
                                          code).fetchone()[0])


def _add_fake_lookup_fks(database, first, last):
    """FAKE_c<first>..FAKE_c<last> and their FKs (see ``_fake_lookup_refs_ddl``), typed as the lookup's NumericCode."""
    if last < first:  # nothing to add (a build already at the target count)
        return
    with closing(_connect(database)) as conn:
        cur = conn.cursor()
        type_name, max_length = cur.execute(
            "SELECT ty.name, c.max_length FROM sys.columns c JOIN sys.types ty ON ty.user_type_id = c.user_type_id "
            "WHERE c.object_id = OBJECT_ID(?) AND c.name = 'NumericCode'", f"dbo.{LOOKUP_TABLE_NAME}").fetchone()
        for statement in _fake_lookup_refs_ddl(type_name, max_length, first, last):
            cur.execute(statement)


# --- fixtures: the real pair, migrated once -------------------------------------------------------------------------

@dataclass
class Migrated:
    database: str
    fresh: str
    script: Path
    output: str
    before_catalog: dict
    before_periods: dict
    seeds: list
    checks: list
    backfills: list
    lookup_before: frozenset = frozenset()  # every StandardValuesLookup row of the from database, active or not
    flags_before: tuple = ()  # its O3SchemaVersion rows: (SchemaFile, BuildFlags)
    curly_before: int = 0  # rows of the curly-quote label code whose label is the from schema's raw value name


def _schema_versions(database):
    with closing(_connect(database)) as conn:
        rows = conn.cursor().execute("SELECT SchemaFile, BuildFlags FROM O3SchemaVersion ORDER BY O3SchemaVersionId")
        return tuple(tuple(r) for r in rows.fetchall())


@pytest.fixture(scope="module")
def real(work):
    seeds, checks, backfills = _real_seeds()
    source = _build(work, "r25", f"src/Resources/{REAL_FROM}", REAL_FLAGS)
    seeder = Seeder(source, REAL_OVERRIDES, _real_book())
    _apply(seeder, seeds)
    _seed_real_value_sets(seeder, source)
    seeder.close()
    before_catalog, before_periods = _catalog(source), _periods(source)
    lookup_before, flags_before = frozenset(_lookup_rows(source, active_only=False)), _schema_versions(source)
    curly_before = _curly_label_rows(source, f"src/Resources/{REAL_FROM}")
    script = _migration_script(work, REAL_FROM, REAL_DIR, REAL_FLAGS)
    code, output = _sqlcmd(source, script)
    assert code == 0, f"real migration failed: {output[-2500:]}"
    fresh = _build(work, "r26", f"src/Resources/{REAL_TO}", REAL_FLAGS)
    return Migrated(source, fresh, script, output, before_catalog, before_periods, seeds, checks, backfills,
                    lookup_before, flags_before, curly_before)


def test_ac6_real_catalog_equals_fresh_build(real):
    decisions = next(Path(REPO, REAL_DIR).glob("0001_*.json"))
    kept, value_tables = _kept_columns(decisions, Path(REAL_TO).stem, f"src/Resources/{REAL_FROM}")
    assert len(kept) == 14  # 15 `keep` removals; the 15th is a multi column, so what it keeps is a value table
    assert value_tables == {KEPT_REAL_VALUE_TABLE: ("DiagStaging", "PathologyMolecularTestNameId")}
    nullable = _nullable_backfills(decisions)
    assert nullable == {("DiagStaging", "MarginStatusId")}
    _assert_same_catalog(_catalog(real.database), _catalog(real.fresh), kept, nullable, value_tables)
    assert _schema_versions(real.database) == ((REAL_FROM, REAL_CANON), (REAL_TO, REAL_CANON))


def _backfill_stored(table, column, value):
    """What a decisions backfill ``value`` is stored as: its lookup code in a coded column, else the value itself."""
    target = next(c for c in _real_book().new.tables[table].columns if c.name == column)
    if not target.coded or value is None:
        return value
    (code,) = value_codes(target, value)
    return code


def test_ac7_real_values_and_periods(real):
    decisions = json.loads(next(Path(REPO, REAL_DIR).glob("0001_*.json")).read_text(encoding="utf-8"))
    checked = {(c.table or c.seed.table, c.new) for c in real.checks}
    seeded = {seed.table for seed in real.seeds}
    copies = {(t["table"], t["to"]) for t in decisions["toggles"] if t["decision"] == "copy"}
    converts = {(t["table"], t["column"]) for t in decisions["type_changes"] if t["decision"] == "convert"}
    assert len(copies) == 10
    # A coded <-> plain copy aborts on any stored value, current or history, so the pass case has them all NULL: all
    # ten are NOT NULL and their tables hold no row at all (no copy is seeded).
    # A convert or a backfill in such a table cannot be seeded either (two converts, YearOfInstallation and
    # SiteStaffCountID, and the MLCModel backfill). Each of those shapes is value-checked, current and history, in a
    # seeded table instead: COVERED_ELSEWHERE maps it to that column, and the assertion below proves the shape is the same.
    empty_tables = {table for table, _ in copies} - seeded
    assert empty_tables == {"HCO_SiteCapabilities", "HCO_SiteCount", "HCO_SiteImgTrtUnitInfo", "HCO_SiteStaff",
                            "HCO_SiteUnitCount", "HCO_SiteUnitUtilizationCount"}
    unseeded_converts = {key for key in converts if key[0] in empty_tables}
    assert unseeded_converts == {("HCO_SiteImgTrtUnitInfo", "SiteImgTrtUnitInfoYearOfInstallation"),
                                 ("HCO_SiteStaff", "SiteStaffCountID")}
    problems = _covered_elsewhere_problems(COVERED_ELSEWHERE, _unseeded_hco_keys(decisions, empty_tables), _real_step(),
                                           _syn_step(), real.checks, real.backfills, real.seeds, _syn_checks())
    assert not problems, f"unseeded HCO_* decisions without a covering value check: {problems}"
    due = {(r["table"], r["to"]) for r in decisions["renames"]["columns"]}
    due |= {key for key in copies if key[0] in seeded}  # none: every copy's table is empty
    due |= converts - unseeded_converts
    assert len(due) == 12 and due <= checked, f"decisions without a value check: {sorted(due - checked)}"
    for table in sorted(empty_tables):  # nothing was seeded, and the migration adds no row
        assert _values(real.database, table, "HistoryUser") == [], table
        assert _values(real.database, table, "HistoryUser", history=True) == [], table
    assert set(real.backfills) == {(b["table"], b["column"], b.get("value")) for b in decisions["backfills"]}  # nullable: None
    _assert_checks(real.database, real.checks)
    _assert_real_value_sets(real.database)  # the value tables' rows and history survive: kept ones are not touched
    for table, column, value in real.backfills:  # an empty HCO_* table has no row to fill: COVERED_ELSEWHERE covers it
        _assert_filled(real.database, table, column, _backfill_stored(table, column, value), real.before_periods)
    _assert_periods(real.before_periods, _periods(real.database))
    assert sum(1 for c, h in real.before_periods.values() if c and h) >= len(real.seeds)
    # the warning names the column as it is before any rename: stale codes the 2026 list dropped are counted, never
    # printed; the renamed tobacco column holds codes its new list keeps, so it has no warning
    assert "warning drift: DiagStaging.HistologyId (current): 1 stored value(s)" in real.output
    assert "warning drift: DiagStaging.HistologyId (history): 2 stored value(s)" in real.output
    assert "warning drift: PatientInformation.AlchoholDrinksPerWeekId" not in real.output
    assert not re.search(r"O3_\d{7}_\d{5}", real.output)  # warnings never print a stored value


def test_real_migrated_database_has_one_coded_foreign_key_per_coded_column(real, capsys):
    """#253: every coded column of the 2026 schema has exactly one FK to the lookup, named as a fresh build names it
    (a coded column that a `keep` removal leaves behind keeps its codes but loses the FK); every stored code, current
    and
    history, is a lookup code of the column's own attribute.

    The join total is printed (JOIN_TOTAL: N and a per-table breakdown, at column 0 of the integration log) before the
    pinned equality, so a run that fails there still reports the value it found.
    """
    schema = f"src/Resources/{REAL_TO}"
    per_table = {}
    total = _assert_codes_join_their_attribute(real.database, schema, per_table)
    with capsys.disabled():  # pytest runs without -s: this is what puts the line in the log
        print("\nJOIN_TOTAL: " + _join_total_detail(total, per_table), flush=True)
    # Recomputed for #270 from the 58 pinned from the first integration run of PR #264 (spec AC16). It is derived from
    # the seeds, not yet read from an integration run: the first run of this PR prints the JOIN_TOTAL line above, so
    # compare.
    # What joins, current + history. The seeds still fill the NOT NULL single coded columns of the 2025 build, and the
    # backfills still give nullable and NOT NULL coded columns a value:
    #   DVHCurve 1+2, DVHMetric 1+2, DiagStaging 5+10, O3Relationship 1+2, Patient 1+0, PatientInformation 2+4,
    #   PatientTreatmentOutcome 1+2 (was 2+4), PerformanceScore 1+2, ProviderReportedToxicity 3+6,
    #   RTTreatedPlan 2+4 (was 3+6) = 52.
    # PatientTreatmentOutcome.DiseaseStatusId and RTTreatedPlan.AdaptationOrRevisionId were NOT NULL multi columns of
    # the 2025 parents that the seeds had to fill (1+2 each). They are value tables now, so the parents lost those values
    # (-6). The seeds write the value tables' rows themselves (_seed_value_set): three value tables of the 2026 schema,
    # Patient_Race, PatientTreatmentOutcome_DiseaseStatus and RTTreatedPlan_AdaptationOrRevision, hold 1 current and
    # 3 history rows each (the kept code, touched once, and the two versions of the removed code), +12 = 64.
    # The fourth seeded value table, DiagStaging_PathologyMolecularTestName, is the `keep` removal's: it is no table of
    # the 2026 schema, so this check does not count it (test_ac7 reads its rows).
    assert total == 64, _join_total_detail(total, per_table)
    assert _assert_coded_foreign_keys(real.database, schema) == _assert_coded_foreign_keys(real.fresh, schema) == 218
    assert _lookup_foreign_keys(real.database) == _lookup_foreign_keys(real.fresh)


def test_real_pair_2025_database_built_with_the_lookup_is_refreshed(real):
    """#255: the 2025 source was built with StandardValuesLookup (every build is now), so the migration's MERGE brings
    the lookup to the 2026 rows: one row per code before (labels are the raw value names), the fresh build's rows after."""
    assert real.flags_before == ((REAL_FROM, REAL_CANON),) and "include_lookup" in REAL_CANON
    expected_codes = {row[0] for row in _expected_lookup_rows(f"src/Resources/{REAL_FROM}")}
    assert {row[0] for row in real.lookup_before} == expected_codes and len(real.lookup_before) == len(expected_codes)
    assert _lookup_rows(real.database) == _lookup_rows(real.fresh)  # the 2026 rows, active
    inactive = _lookup_rows(real.database, active_only=False) - _lookup_rows(real.database)
    assert {row[0] for row in inactive} == expected_codes - {row[0] for row in _lookup_rows(real.fresh)}  # dropped codes


def test_curly_quote_label_round_trips_on_sql_server(real):
    """#255: the one non-ASCII label (O3_0030070_00026) is stored as the raw value name: 2025 build, migrated, 2026 build."""
    assert real.curly_before == 1, "the 2025 build does not hold the model's label"
    for database in (real.database, real.fresh):
        assert _curly_label_rows(database, f"src/Resources/{REAL_TO}") == 1, "the 2026 label differs from the model's"


# --- synthetic pair -------------------------------------------------------------------------------------------------

SYN_OVERRIDES = {("SYNTHETIC_Plan", "PlanFractions"): "1"}
# the synthetic lookup codes (SYNTHETIC_O3_A.json): Kind Primary / Boost, Status Planned / Treated / Retired
KIND_PRIMARY, KIND_BOOST = "O3_9000003_5_0", "O3_9000003_5_1"
STATUS_PLANNED, STATUS_RETIRED = "O3_9000003_9_0", "O3_9000003_9_2"  # Status Planned / Retired (B drops Retired)
_PLAN = Seed(
    "SYNTHETIC_Plan",
    v1=dict(PlanOldNote="SYNTHETIC_note_v1", PlanObsolete="SYNTHETIC_obsolete", PlanDose=Decimal(3), PlanFractions="5",
            PlanKindId=KIND_PRIMARY, PlanFlagged="SYNTHETIC_flag_v1", PlanStatusId=STATUS_PLANNED),
    v2=dict(PlanOldNote="SYNTHETIC_note_v2", PlanDose=Decimal(4), PlanFractions="6", PlanFlagged="SYNTHETIC_flag_v2"),
    gone=dict(PlanOldNote="SYNTHETIC_note_gone", PlanDose=Decimal(7), PlanFractions="9", PlanKindId=KIND_BOOST,
              PlanFlagged="SYNTHETIC_flag_gone", PlanStatusId=STATUS_PLANNED),
)
_COURSE = Seed("SYNTHETIC_Course", v1=dict(CourseIntent="SYNTHETIC_intent_v1"), v2=dict(CourseIntent="SYNTHETIC_intent_v2"),
               gone=dict(CourseIntent="SYNTHETIC_intent_gone"))
_LEGACY = Seed("SYNTHETIC_Legacy", v1=dict(LegacyCode="SYNTHETIC_legacy_v1"), v2=dict(LegacyCode="SYNTHETIC_legacy_v2"),
               gone=dict(LegacyCode="SYNTHETIC_legacy_gone"))
SYN_SEEDS = [_COURSE, _PLAN, _LEGACY]


def _syn_checks():
    return [Check(_COURSE, "RTCourseIntent", "CourseIntent", _same, "SYNTHETIC_RTCourse"),
            Check(_PLAN, "PlanOldNote", "PlanOldNote"), Check(_PLAN, "PlanDose", "PlanDose", int),
            Check(_PLAN, "PlanFractions", "PlanFractions", int),
            Check(_PLAN, "PlanFlagged_pre_SYNTHETIC_O3_B", "PlanFlagged")]


def _syn_source(work, seeds=SYN_SEEDS, touch_lookup=True):
    source = _build(work, "synA", f"{SYN_DIR}/{SYN_FROM}", SYN_FLAGS)
    seeder = Seeder(source, SYN_OVERRIDES, _syn_book())
    _apply(seeder, seeds)
    seeder.close()
    if touch_lookup:  # history for the lookup rows, so "unchanged codes gained no history" is a real statement
        with closing(_connect(source)) as conn:
            conn.cursor().execute("UPDATE StandardValuesLookup SET HistoryUser = 'SYNTHETIC_touched'")
    return source


def _syn_script(work):
    return _migration_script(work, SYN_FROM, SYN_DIR, SYN_FLAGS, "--schemas-dir", SYN_DIR)


@pytest.fixture(scope="module")
def syn_script(work):
    return _syn_script(work)


@pytest.fixture(scope="module")
def syn(work, syn_script):
    source = _syn_source(work)
    before = {"catalog": _catalog(source), "periods": _periods(source), "lookup": _lookup_history(source)}
    code, output = _sqlcmd(source, syn_script)
    assert code == 0, f"synthetic migration failed: {output[-2500:]}"
    fresh = _build(work, "synB", f"{SYN_DIR}/{SYN_TO}", SYN_FLAGS)
    return Migrated(source, fresh, syn_script, output, before["catalog"], before["periods"], [], [], []), before


def _lookup_history(database):
    with closing(_connect(database)) as conn:
        cur = conn.cursor()
        cur.execute("SELECT NumericCode, COUNT(*) FROM StandardValuesLookupHistory GROUP BY NumericCode")
        return dict(tuple(r) for r in cur.fetchall())


def test_ac11_synthetic_catalog_equals_fresh_build(syn):
    migrated, _ = syn
    decisions = next(Path(REPO, SYN_DIR).glob("0001_*.json"))
    kept, value_tables = _kept_columns(decisions, Path(SYN_TO).stem, f"{SYN_DIR}/{SYN_FROM}")
    assert kept == {("SYNTHETIC_Plan", "PlanOldNote"), ("SYNTHETIC_Plan", "PlanFlagged_pre_SYNTHETIC_O3_B")}
    assert value_tables == {}  # the synthetic step keeps no value table
    _assert_same_catalog(_catalog(migrated.database), _catalog(migrated.fresh), kept, value_tables=value_tables)


def test_ac11_synthetic_coded_foreign_keys_and_codes(syn):
    """#253: Kind (dropped with its FK) is gone, Status keeps its one FK under the fresh build's name, and the stored
    Status codes (current and history) join the lookup rows of the column's own attribute."""
    migrated, _ = syn
    schema = f"{SYN_DIR}/{SYN_TO}"
    assert _assert_coded_foreign_keys(migrated.database, schema) == _assert_coded_foreign_keys(migrated.fresh, schema) == 1
    assert _lookup_foreign_keys(migrated.database) == [
        ("SYNTHETIC_Plan", "PlanStatusId", coded_foreign_key_name("SYNTHETIC_Plan", "PlanStatusId", MSSQL))]
    assert _assert_codes_join_their_attribute(migrated.database, schema) == 3  # Planned: 1 current + 2 history rows


def test_ac11_synthetic_values_and_periods(syn):
    migrated, before = syn
    _assert_checks(migrated.database, _syn_checks())
    for column, value in (("PlanKindCount", 0), ("PlanSite", "Unknown")):  # backfills, including history rows
        _assert_filled(migrated.database, "SYNTHETIC_Plan", column, value, before["periods"])
    for hist in (False, True):  # the new_empty bit column starts empty
        assert set(_values(migrated.database, "SYNTHETIC_Plan", "PlanFlagged", history=hist)) == {None}
    _assert_periods(before["periods"], _periods(migrated.database), renamed={"SYNTHETIC_Course": "SYNTHETIC_RTCourse"},
                    dropped={"SYNTHETIC_Legacy"})
    assert "SYNTHETIC_Legacy" not in _tables(migrated.database)
    assert "SYNTHETIC_LegacyHistory" not in _tables(migrated.database)
    assert "SYNTHETIC_CourseHistory" not in _tables(migrated.database)


def test_ac11_insert_omitting_kept_column_succeeds(syn):
    migrated, _ = syn
    seeder = Seeder(migrated.database)
    try:  # rolled back, so the other tests see the database as migrated
        seeder.conn.autocommit = False
        pk = seeder.insert("SYNTHETIC_Plan")  # PlanOldNote (kept, now NULL) is not named
        assert pk
        assert seeder.cur.execute("SELECT PlanOldNote FROM SYNTHETIC_Plan WHERE SYNTHETIC_PlanId = ?", pk
                                  ).fetchone()[0] is None
    finally:
        seeder.conn.rollback()
        seeder.close()


def test_ac8_lookup_after_migration(syn):
    migrated, before = syn
    with closing(_connect(migrated.database)) as conn, closing(_connect(migrated.fresh)) as other:
        cur = conn.cursor()
        sql = "SELECT NumericCode, KeyElement, Attribute, StandardValueItemName FROM StandardValuesLookup"
        active = {tuple(r) for r in cur.execute(sql + " WHERE ActiveFlag = 1").fetchall()}
        target = {tuple(r) for r in other.cursor().execute(sql).fetchall()}
        assert active == target and len(target) == 3
        removed = {r[0] for r in cur.execute("SELECT NumericCode FROM StandardValuesLookup WHERE ActiveFlag = 0")}
        assert removed == {"O3_9000003_5_0", "O3_9000003_5_1", "O3_9000003_9_2"}  # the Kind codes and 'Retired'
        label = cur.execute("SELECT StandardValueItemName FROM StandardValuesLookup WHERE NumericCode = 'O3_9000003_9_1'")
        assert label.fetchone()[0] == "Delivered"  # relabeled from 'Treated'
    history = _lookup_history(migrated.database)
    assert before["lookup"] == {"O3_9000003_5_0": 1, "O3_9000003_5_1": 1, "O3_9000003_9_0": 1, "O3_9000003_9_1": 1,
                                "O3_9000003_9_2": 1}
    gained = {code for code in history if history[code] != before["lookup"].get(code, 0)}
    assert gained == {"O3_9000003_5_0", "O3_9000003_5_1", "O3_9000003_9_1", "O3_9000003_9_2"}
    assert history["O3_9000003_9_0"] == before["lookup"]["O3_9000003_9_0"]  # 'Planned' is unchanged: no new history row
    assert "O3_9000003_9_3" not in history  # a newly inserted code has no history


# --- AC9: the guard -------------------------------------------------------------------------------------------------

def _run_unchanged(database, script, work, expect, mode, *, forbidden=()):
    """Run ``script`` and require ``expect`` in the output and the database (catalog and data) unchanged."""
    catalog, data = _catalog(database), _data(database)
    if mode == "sqlcmd-b":
        code, output = _sqlcmd(database, script)
        assert code != 0, f"exit code 0; output: {output[-800:]}"
    else:  # the script's own `:on error exit` removed and no -b: the NOEXEC prefix must keep it from running
        _, output = _sqlcmd(database, _without_on_error_exit(script, work), batch_abort=False)
    assert expect in output, f"expected message missing; output: {output[-1200:]}"
    for value in forbidden:
        assert value not in output, "a seeded value appears in the sqlcmd output"
    assert _catalog(database) == catalog, "catalog changed"
    assert _data(database) == data, "data changed"
    return output


def _hand_alter(database):
    with closing(_connect(database)) as conn:
        conn.cursor().execute("ALTER TABLE SYNTHETIC_Plan ALTER COLUMN PlanDose decimal(10,2) NOT NULL")


def _other_version(database):
    with closing(_connect(database)) as conn:
        conn.cursor().execute("INSERT INTO O3SchemaVersion (SchemaFile, SchemaSha256, BuildFlags) VALUES "
                              f"('FAKE_other.json', REPLICATE('a', 64), '{SYN_CANON}')")


def _no_version_table(database):
    with closing(_connect(database)) as conn:
        conn.cursor().execute("DROP TABLE O3SchemaVersion")


def _wrong_flags(database):
    with closing(_connect(database)) as conn:
        conn.cursor().execute("UPDATE O3SchemaVersion SET BuildFlags = 'phi_allowed'")


GUARD_CASES = {  # id: (hand edit applied to the from-database, message the guard prints)
    "another-version": (_other_version, GUARD_VERSION),
    "no-version-table": (_no_version_table, GUARD_NO_TABLE),
    "wrong-build-flags": (_wrong_flags, GUARD_FLAGS),
    "hand-altered-column": (_hand_alter, f"{GUARD_COLUMN}: SYNTHETIC_Plan.PlanDose"),
}
MODES = ["sqlcmd-b", "no-b-no-on-error-exit"]


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("case", GUARD_CASES)
def test_ac9_guard_stops_script(work, syn_script, case, mode):
    edit, message = GUARD_CASES[case]
    database = _syn_source(work)
    edit(database)
    _run_unchanged(database, syn_script, work, message, mode)


@pytest.mark.parametrize("mode", MODES)
def test_ac9_rerun_of_applied_script_stops_at_guard(work, syn_script, mode):
    database = _syn_source(work)
    code, output = _sqlcmd(database, syn_script)
    assert code == 0, output[-1500:]
    _run_unchanged(database, syn_script, work, GUARD_VERSION, mode)


def test_ac9_rerun_on_the_real_pair_stops_at_guard(work, real):
    _run_unchanged(real.database, real.script, work, GUARD_VERSION, "sqlcmd-b")


@pytest.mark.parametrize("mode", MODES)
def test_a_rename_onto_an_existing_name_rolls_the_step_back(work, syn_script, mode):
    """A hand-made table holds the new name of a renamed table's history table. No later statement names that history
    table, so only the rename itself can stop the step before it records the new schema version."""
    database = _syn_source(work)
    with closing(_connect(database)) as conn:
        conn.cursor().execute("CREATE TABLE SYNTHETIC_RTCourseHistory (FAKE_Id int NOT NULL)")
    _run_unchanged(database, syn_script, work, "is already in use", mode)


def test_aria_source_key_rows_follow_a_renamed_table_and_go_with_a_dropped_one(work, syn_script):
    database = _syn_source(work)
    tables = ("SYNTHETIC_Course", "SYNTHETIC_Legacy", "SYNTHETIC_Plan")
    with closing(_connect(database)) as conn:
        for n, table in enumerate(tables, 1):
            conn.cursor().execute("INSERT INTO AriaSourceKey (SourceTable, SourceKey, O3Table, O3RowId, PatientSourceKey, "
                                  "FirstLoadedAt, LastSeenAt, HistoryUser) VALUES ('SYNTHETIC_Source', ?, ?, ?, "
                                  "'SYNTHETIC_1', SYSUTCDATETIME(), SYSUTCDATETIME(), 'SYNTHETIC_loader')",
                                  str(n), table, n)
    code, output = _sqlcmd(database, syn_script)
    assert code == 0, output[-1500:]
    with closing(_connect(database)) as conn:
        rows = conn.cursor().execute("SELECT SourceKey, O3Table, O3RowId FROM AriaSourceKey").fetchall()
    assert {tuple(r) for r in rows} == {("1", "SYNTHETIC_RTCourse", 1), ("3", "SYNTHETIC_Plan", 3)}


# --- AC10: pre-checks and the drift warning -------------------------------------------------------------------------

def _seeded(work, **plan_values):
    """Synthetic from-database whose single plan row carries ``plan_values`` (and history for the ``history`` case)."""
    database = _syn_source(work, seeds=[Seed("SYNTHETIC_Course"), Seed("SYNTHETIC_Plan", v1=plan_values)])
    return database


def _history_value(work, column, bad, good):
    """A bad value only in a history row: inserted, then updated to a good one."""
    database = _syn_source(work, seeds=[Seed("SYNTHETIC_Course")])
    seeder = Seeder(database, SYN_OVERRIDES, _syn_book())
    pk = seeder.insert("SYNTHETIC_Plan", **{column: bad})
    seeder.update("SYNTHETIC_Plan", pk, **{column: good})
    seeder.close()
    return database


PRECHECKS = {  # id: (seed builder, message the pre-check prints, seeded text that must not be echoed)
    "word-current": (lambda w: _seeded(w, PlanFractions="SYNTHETIC_word"),
                     "pre-check convert-text-to-number failed: SYNTHETIC_Plan.PlanFractions (current): 1 row(s)",
                     "SYNTHETIC_word"),
    "word-history": (lambda w: _history_value(w, "PlanFractions", "SYNTHETIC_hist", "7"),
                     "pre-check convert-text-to-number failed: SYNTHETIC_Plan.PlanFractions (history): 1 row(s)",
                     "SYNTHETIC_hist"),
    "whitespace-only": (lambda w: _seeded(w, PlanFractions="  \t "),
                        "pre-check convert-text-to-number failed: SYNTHETIC_Plan.PlanFractions (current): 1 row(s)", None),
    "fractional-number": (lambda w: _seeded(w, PlanDose=Decimal("1.5")),
                          "pre-check convert-round-trip failed: SYNTHETIC_Plan.PlanDose (current): 1 row(s)", "1.5"),
}


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("case", PRECHECKS)
def test_ac10_precheck_aborts_with_database_unchanged(work, syn_script, case, mode):
    build, message, seeded_value = PRECHECKS[case]
    database = build(work)
    _run_unchanged(database, syn_script, work, message, mode, forbidden=[seeded_value] if seeded_value else [])


def test_ac10_out_of_list_value_warns_and_migration_completes(work, syn_script):
    database = _syn_source(work, seeds=[Seed("SYNTHETIC_Course")])
    seeder = Seeder(database, SYN_OVERRIDES, _syn_book())
    # 'Retired' is the one Status code the B list drops; the foreign key keeps a stale name out, so the stale value is
    # a real code of the A list, stored in the history row (the touch changes HistoryUser) and in the current row
    pk = seeder.insert("SYNTHETIC_Plan", PlanStatusId=STATUS_RETIRED)
    seeder.update("SYNTHETIC_Plan", pk, HistoryUser="SYNTHETIC_stale_v2")
    seeder.close()
    code, output = _sqlcmd(database, syn_script)
    assert code == 0, output[-1500:]
    assert "warning drift: SYNTHETIC_Plan.PlanStatusId (current): 1 stored value(s) not in the target value list" in output
    assert "warning drift: SYNTHETIC_Plan.PlanStatusId (history): 1 stored value(s) not in the target value list" in output
    assert STATUS_RETIRED not in output  # warnings count, they never print a stored value
    assert _values(database, "SYNTHETIC_Plan", "PlanStatusId") == [STATUS_RETIRED]  # kept as stored
    with closing(_connect(database)) as conn:
        assert conn.cursor().execute("SELECT COUNT(*) FROM O3SchemaVersion").fetchone()[0] == 2


def test_ac10_real_pair_guid_text_that_would_be_truncated_aborts(work, real):
    """Beyond the synthetic criterion: SQL Server converts 40 characters to a GUID by cutting at 36; the pre-check aborts."""
    database = _build(work, "guid", f"src/Resources/{REAL_FROM}", REAL_FLAGS)
    bad = _guid(5) + "0123"
    seeder = Seeder(database, REAL_OVERRIDES, _real_book())
    seeder.insert("O3Relationship", KeyElementGUID1=bad)
    seeder.close()
    _run_unchanged(database, real.script, work,
                   "pre-check convert-text-to-guid failed: O3Relationship.KeyElementGUID1 (current): 1 row(s)",
                   "sqlcmd-b", forbidden=[bad, _guid(5)])


# --- #253: a coded <-> plain copy fails closed; a value name never enters a coded column ----------------------------

def _copy_abort(database, script, work, column, scope, *stored):
    """The real script aborts on the first stored value of a coded -> plain copy column and leaves the database as it
    was; the message names table, column and scope (current or history) and never a stored code."""
    message = f"pre-check coded-plain-copy failed: {column} ({scope}): 1 row(s)"
    _run_unchanged(database, script, work, message, "sqlcmd-b", forbidden=stored)


def _assert_value_name_rejected(database, table, column, name, code):
    """A value name in a coded column is refused by the foreign key; the lookup code is accepted."""
    seeder = Seeder(database, REAL_OVERRIDES, _real_book())
    try:
        with pytest.raises(pyodbc.IntegrityError):
            seeder.insert(table, **{column: name})
        seeder.insert(table, **{column: code})
    finally:
        seeder.close()


def test_real_copy_toggle_on_a_not_null_source_aborts_on_any_row(work, real):
    """HCO_SiteCount's two copy sources are NOT NULL, so one row aborts the migration; a deleted row still does."""
    database = _build(work, "cpnotnull", f"src/Resources/{REAL_FROM}", REAL_FLAGS)
    _assert_value_name_rejected(database, "Patient", "SexAtBirthId", "Male", _real_book().fill("Patient", "SexAtBirthId"))
    seeder = Seeder(database, REAL_OVERRIDES, _real_book())
    try:
        stored = _real_book().fill("HCO_SiteCount", "SiteCountTimePointValueId")
        pk = seeder.insert("HCO_SiteCount")  # every NOT NULL column filled: both copy sources hold a code
        _copy_abort(database, real.script, work, "HCO_SiteCount.SiteCountTimePointValueId", "current", stored)
        seeder.delete("HCO_SiteCount", pk)  # the table is empty again, the codes remain in history
        _copy_abort(database, real.script, work, "HCO_SiteCount.SiteCountTimePointValueId", "history", stored)
    finally:
        seeder.close()


def test_a_value_name_in_a_coded_column_is_rejected_on_the_2026_build(real):
    """The fresh 2026 build (nothing seeded) refuses 'Male' in Patient.SexAtBirthId by its foreign key, and accepts the
    code StandardValueCodes gives for it (the control: the refusal is about the value, not the column). The accepted
    insert is rolled back, so the build keeps no Patient row."""
    code = StandardValueCodes(create_model(str(REPO / "src" / "Resources" / REAL_TO), clean=False)).code_for(
        "Patient_SexAtBirth", "Male")
    seeder = Seeder(real.fresh, REAL_OVERRIDES)
    try:
        with pytest.raises(pyodbc.IntegrityError):
            seeder.insert("Patient", SexAtBirthId="Male")
        seeder.conn.autocommit = False
        assert seeder.insert("Patient", SexAtBirthId=code)
    finally:
        seeder.conn.rollback()
        seeder.close()
    with closing(_connect(real.fresh)) as conn:
        assert conn.cursor().execute("SELECT COUNT(*) FROM Patient").fetchone()[0] == 0


# --- AC13: the adopt-build-flags script -----------------------------------------------------------------------------

def test_ac13_adopt_build_flags(work, real):
    database = _build(work, "adopt", f"src/Resources/{REAL_TO}", REAL_FLAGS)
    with closing(_connect(database)) as conn:
        cur = conn.cursor()  # a second row, then the column goes: a pre-feature O3SchemaVersion
        cur.execute("INSERT INTO O3SchemaVersion (SchemaFile, SchemaSha256, BuildFlags) VALUES "
                    "('FAKE_older.json', REPLICATE('b', 64), 'x')")
        cur.execute("ALTER TABLE O3SchemaVersion DROP COLUMN BuildFlags")
    adopt = work / "adopt.sql"
    _cli("migrate", "--adopt-build-flags", "-o", str(adopt), *REAL_FLAGS)
    code, output = _sqlcmd(database, adopt)
    assert code == 0, output[-1500:]
    mine, fresh = _catalog(database), _catalog(real.fresh)
    for part in ("columns", "indexes"):
        ours = {row for row in mine[part] if row[0] == "O3SchemaVersion"}
        theirs = {row for row in fresh[part] if row[0] == "O3SchemaVersion"}
        assert ours == theirs, f"O3SchemaVersion {part} differ: {_diff(ours, theirs)}"
    with closing(_connect(database)) as conn:
        flags = [r[0] for r in conn.cursor().execute("SELECT BuildFlags FROM O3SchemaVersion")]
    assert flags == [REAL_CANON] * 2
    _run_unchanged(database, adopt, work, GUARD_ADOPTED, "sqlcmd-b")


# --- #56: refreshing StandardValuesLookup on a same-version database ------------------------------------------------

GUARD_REFRESH = "guard: the newest O3SchemaVersion row is not the schema this script refreshes"


def test_refresh_lookup_restores_missing_rows_and_is_idempotent(work):
    flags = REAL_FLAGS
    db = _build(work, "refresh", f"src/Resources/{REAL_TO}", flags)
    sql = ("SELECT NumericCode, KeyElement, Attribute, StandardValueItemName FROM StandardValuesLookup "
           "WHERE ActiveFlag = 1")
    with closing(_connect(db)) as conn:
        cur = conn.cursor()
        full = {tuple(r) for r in cur.execute(sql).fetchall()}
        assert len(full) == 1350
        versions = cur.execute("SELECT COUNT(*) FROM O3SchemaVersion").fetchone()[0]
        # a pre-#40 build lacks 229 rows. No coded column holds a value in this database, so no row is referenced and
        # the 218 foreign keys (NO ACTION) let the delete through; a referenced row could not be deleted
        cur.execute("DELETE FROM StandardValuesLookup WHERE NumericCode IN "
                    "(SELECT TOP (229) NumericCode FROM StandardValuesLookup ORDER BY NumericCode DESC)")
        assert len({tuple(r) for r in cur.execute(sql).fetchall()}) == 1350 - 229
    history = _lookup_history(db)
    script = work / "refresh.sql"
    _cli("migrate", "--refresh-lookup", "--from", REAL_TO, "-o", str(script), *flags)
    for _ in range(2):  # the second run has nothing to do
        code, out = _sqlcmd(db, script)
        assert code == 0, out[-1500:]
        with closing(_connect(db)) as conn:
            cur = conn.cursor()
            assert {tuple(r) for r in cur.execute(sql).fetchall()} == full
            assert cur.execute("SELECT COUNT(*) FROM O3SchemaVersion").fetchone()[0] == versions  # no version row
        assert _lookup_history(db) == history  # inserts add no history; untouched rows get none


def test_refresh_lookup_guard_refuses_another_schema(work):
    db = _build(work, "refreshg", f"{SYN_DIR}/{SYN_FROM}", SYN_FLAGS)
    script = work / "refresh_g.sql"
    _cli("migrate", "--refresh-lookup", "--from", REAL_TO, "-o", str(script), *REAL_FLAGS)
    for mode in MODES:  # without -b and :on error exit, the NOEXEC prefix keeps the MERGE from running
        _run_unchanged(db, script, work, GUARD_REFRESH, mode)


# --- foreign key indexes on a database built before the DDL had them -------------------------------------------------

def test_add_indexes_restores_a_fresh_builds_indexes_and_runs_twice(work, real):
    db = _build(work, "addix", f"src/Resources/{REAL_TO}", REAL_FLAGS)
    full = _catalog(real.fresh)
    assert _catalog(db) == full
    with closing(_connect(db)) as conn:
        cur = conn.cursor()
        names = cur.execute("SELECT t.name, i.name FROM sys.indexes i JOIN sys.tables t ON t.object_id = i.object_id "
                            "WHERE i.is_primary_key = 0 AND i.is_unique = 0 AND i.name LIKE 'IX[_]%Id'").fetchall()
        assert len(names) == 73
        for table, index in names:
            cur.execute(f"DROP INDEX [{index}] ON [{table}]")
    assert len(full["indexes"] - _catalog(db)["indexes"]) == 73
    script = work / "add_indexes.sql"
    _cli("migrate", "--add-indexes", "--from", REAL_TO, "-o", str(script), *REAL_FLAGS)
    for _ in range(2):  # the second run has nothing to do
        code, out = _sqlcmd(db, script)
        assert code == 0, out[-1500:]
        assert _catalog(db) == full


def test_add_indexes_guard_refuses_another_schema(work):
    db = _build(work, "addixg", f"{SYN_DIR}/{SYN_FROM}", SYN_FLAGS)
    script = work / "add_indexes_g.sql"
    _cli("migrate", "--add-indexes", "--from", REAL_TO, "-o", str(script), *REAL_FLAGS)
    for mode in MODES:
        _run_unchanged(db, script, work, "guard: the newest O3SchemaVersion row is not the schema this script adds "
                       "indexes for", mode)


# --- the 253 limit (spec D2): the guard before BEGIN TRANSACTION and the check before COMMIT ------------------------------

def test_refresh_lookup_passes_at_253_foreign_keys_and_stops_at_254(work):
    """A dedicated database (the module's real one stays at its own count): FAKE_ FKs bring the references to the lookup
    to exactly 253, the refresh script passes; one more and it stops at its guard, the database unchanged."""
    database = _build(work, "fk253", f"src/Resources/{REAL_TO}", REAL_FLAGS)
    added = _fake_fks_to_reach(_lookup_fk_count(database))
    _add_fake_lookup_fks(database, 1, added)
    assert _lookup_fk_count(database) == MSSQL_MAX_LOOKUP_FOREIGN_KEYS
    script = work / "refresh_253.sql"
    _cli("migrate", "--refresh-lookup", "--from", REAL_TO, "-o", str(script), *REAL_FLAGS)
    male = StandardValueCodes(create_model(str(REPO / "src" / "Resources" / REAL_TO), clean=False)).code_for(
        "Patient_SexAtBirth", "Male")
    # one deactivated lookup row the MERGE would reactivate: it proves the MERGE ran at 253, and that none ran at 254
    _set_lookup_row_active(database, male, active=False)
    code, output = _sqlcmd(database, script)
    assert code == 0, output[-1500:]
    assert _lookup_row_active(database, male), "the MERGE did not run at exactly 253 foreign keys"
    _set_lookup_row_active(database, male, active=False)
    _add_fake_lookup_fks(database, added + 1, added + 1)
    assert _lookup_fk_count(database) == MSSQL_MAX_LOOKUP_FOREIGN_KEYS + 1
    for mode in MODES:  # without -b and :on error exit, the NOEXEC prefix keeps the MERGE from running
        _run_unchanged(database, script, work, GUARD_LOOKUP_FKS, mode)  # a MERGE would reactivate the row
    assert not _lookup_row_active(database, male)


def test_migration_step_that_ends_above_253_foreign_keys_rolls_back_before_commit(work, real):
    """An empty 2025 build with FAKE_ FKs: the guard passes (the references are at 253 at most), but the 2026 step adds
    its 218 coded FKs on top of the FAKE_ ones, so the check before COMMIT stops it and the step rolls back."""
    database = _build(work, "fk253s", f"src/Resources/{REAL_FROM}", REAL_FLAGS)  # nothing is seeded
    after = len(_coded_attributes(f"src/Resources/{REAL_TO}"))
    added = _fake_fks_before_overflowing_step(_lookup_fk_count(database), after)
    _add_fake_lookup_fks(database, 1, added)
    assert _lookup_fk_count(database) <= MSSQL_MAX_LOOKUP_FOREIGN_KEYS < after + added
    for mode in MODES:
        _run_unchanged(database, real.script, work, CHECK_LOOKUP_FKS, mode)


# --- #270: the real pair's value tables (AC17) ------------------------------------------------------------------------

def _multi_columns(snapshot):
    """``(table, column)`` of every multi-coded column of a snapshot (each is stored in a value table)."""
    return {(t.name, c.name) for t in snapshot.tables.values() for c in t.columns if c.multi}


def _foreign_key_names(database, table):
    """Sorted names of the foreign keys whose parent table is ``table`` (a name that is not a table gives none)."""
    with closing(_connect(database)) as conn:
        rows = conn.cursor().execute(
            "SELECT fk.name FROM sys.foreign_keys fk WHERE fk.parent_object_id = OBJECT_ID(?)",
            f"dbo.{table}").fetchall()
    return sorted(r[0] for r in rows)


def _primary_key_names(database, table):
    with closing(_connect(database)) as conn:
        rows = conn.cursor().execute(
            "SELECT name FROM sys.key_constraints WHERE parent_object_id = OBJECT_ID(?) AND type = 'PK'",
            f"dbo.{table}").fetchall()
    return [r[0] for r in rows]


def _objects_named(database, *names):
    """Which of the names is the name of an object (table, constraint, ...) of the database."""
    with closing(_connect(database)) as conn:
        marks = ", ".join("?" for _ in names)
        rows = conn.cursor().execute(f"SELECT name FROM sys.objects WHERE name IN ({marks})", *names).fetchall()
    return sorted(r[0] for r in rows)


def _row_count(database, table):
    with closing(_connect(database)) as conn:
        return conn.cursor().execute(f"SELECT COUNT(*) FROM [{table}]").fetchone()[0]


def test_ac17_real_migration_creates_24_value_tables_and_keeps_the_55_that_stay(real):
    """Spec AC17 on SQL Server: the real 2025 -> 2026 script creates the 24 value tables (6 on existing tables, among
    them
    HCO_SiteStaff_SiteStaffSubspecialization, and 18 on added tables), leaves the 55 kept ones alone, keeps the one
    multi column the `keep` removal names with its history and parent foreign key and drops only its lookup foreign key,
    and adds both foreign keys of each created table. The run-time 253 recheck passed (the script exited 0 and the 2026
    build's 218 references to the lookup are all there). The catalog equality with a fresh build is test_ac6's; the data
    and periods of the kept tables are test_ac7's."""
    book = _real_book()
    old, new = _multi_columns(book.old), _multi_columns(book.new)
    created, kept, gone = new - old, new & old, old - new
    assert (len(created), len(kept), len(gone)) == (24, 55, 1)
    assert gone == {("DiagStaging", "PathologyMolecularTestNameId")}
    assert ("HCO_SiteStaff", "SiteStaffSubspecializationId") in created
    migrated, fresh = _catalog(real.database), _catalog(real.fresh)
    for catalog, wanted in ((migrated, created | kept | gone), (fresh, created | kept)):
        tables = {row[0] for row in catalog["tables"]}
        for table, column in wanted:
            name = value_table_name(table, column)
            assert name in tables and f"{name}History" in tables, name
    assert KEPT_REAL_VALUE_TABLE not in {row[0] for row in fresh["tables"]}
    for table, column in created:  # a created value table starts empty, current and history
        name = value_table_name(table, column)
        assert _row_count(real.database, name) == _row_count(real.database, f"{name}History") == 0, name
    # every value table of the 2026 schema, created or kept, has its two foreign keys by the shared name functions; the
    # one the `keep` removal left behind has its parent foreign key and no lookup foreign key
    for table, column in created | kept:
        name = value_table_name(table, column)
        assert _foreign_key_names(real.database, name) == sorted([
            parent_foreign_key_name(name, table, MSSQL), coded_foreign_key_name(name, column, MSSQL)]), name
    assert _foreign_key_names(real.database, KEPT_REAL_VALUE_TABLE) == [
        parent_foreign_key_name(KEPT_REAL_VALUE_TABLE, "DiagStaging", MSSQL)]
    assert _lookup_fk_count(real.database) == 218 <= MSSQL_MAX_LOOKUP_FOREIGN_KEYS


# --- #270: the starred synthetic cases of spec AC18 -------------------------------------------------------------------
# Each case writes two small schemas (SYNTHETICP, a table with a multi column and a single one) into its own directory
# under the module's work directory, drafts the decisions with ``py-o3 migration-draft``, fills in the decisions the
# draft leaves as TODO, generates the script with ``py-o3 migrate``, seeds the from-database (every value table gets a
# set with history), runs the script with sqlcmd and compares the migrated catalog with a fresh build of the to schema.
# Nothing is committed.

VT_FLAGS = ["--phi-allowed"]
PLAN, MODE, OTHER = "PlanId", "ModeId", "OtherId"
PLAN_CODES = ("O3_1_1_0", "O3_1_1_1")  # the codes of the Plan attribute (numeric code O3_1_1): kept, removed
MODE_CODES = ("O3_4_4_0", "O3_4_4_1")
OTHER_CODES = ("O3_9_9_0", "O3_9_9_1")


def _col(table, name, n, **kwargs):
    return _attribute(table, name, n, VT_LIST, **kwargs)


def _curate(path, choices):
    """Replace the TODO decisions of a drafted decisions file with the curated ones and write it back.

    ``choices`` maps ``(section, key)`` to the decision: ``removals`` by ``(table, column)``, ``tables`` by
    ``(from, to)``, ``columns`` by ``(table, from, to)``, ``flips`` by ``(table, column)`` and ``toggles`` by ``(table,
    from, to)``. Every key must name an entry of the draft, and no TODO may remain. A drafted ``backfills`` entry (#278:
    the NOT NULL target of a multi -> single flip or multi -> plain toggle) keeps its pre-filled value or nullable
    unless ``choices`` names a value for it by ``(table, column)``; its reason is filled in.
    """
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    entries = [("removals", e, (e["table"], e["column"])) for e in data["removals"]]
    entries += [("flips", e, (e["table"], e["column"])) for e in data.get("flips") or []]
    entries += [("toggles", e, (e["table"], e["from"], e["to"])) for e in data["toggles"]]
    entries += [("backfills", e, (e["table"], e["column"])) for e in data.get("backfills") or []]
    entries += [("tables", e, (e["from"], e["to"])) for e in data["renames"]["tables"]]
    entries += [("columns", e, (e["table"], e["from"], e["to"])) for e in data["renames"]["columns"]]
    used = set()
    for section, entry, key in entries:
        if section == "backfills":  # the draft's value (or nullable) unless a value is chosen; the reason is filled in
            if (section, key) in choices:
                entry["value"] = choices[(section, key)]
                used.add((section, key))
            assert "TODO" not in (entry.get("value"), entry.get("nullable")), f"TODO backfills entry {key}"
            entry["reason"] = "SYNTHETIC backfill curated for the container test"
            continue
        decision = choices.get((section, key))
        if decision is not None:
            entry["decision"], entry["reason"] = decision, "SYNTHETIC decision curated for the container test"
            used.add((section, key))
    assert used == set(choices), f"decisions the draft does not list: {sorted(set(choices) - used)}"
    assert not [e for _, e, _ in entries if "TODO" in (e.get("decision"), e["reason"])], "a TODO decision is left"
    Path(path).write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8", newline="\n")


@dataclass
class VTRun:
    """One synthetic case after the migration: both databases, the script's output and what the checks need."""
    database: str
    fresh: str
    output: str
    decisions: Path
    old_schema: Path
    stem: str  # the to schema's stem: set-aside names end with ``_pre_<stem>``
    parents: dict  # the parent id of the seeded row, by table
    before_periods: dict


def _seed_parent(database, table):
    """One parent row, touched once so the parent has history too; returns its id."""
    with closing(_connect(database)) as conn:
        cur = conn.cursor()
        parent_id = cur.execute(f"INSERT INTO [{table}] (HistoryUser) OUTPUT INSERTED.[{table}Id] VALUES (?)",
                                "SYNTHETIC_parent").fetchone()[0]
        cur.execute(f"UPDATE [{table}] SET HistoryUser = ? WHERE [{table}Id] = ?",
                    "SYNTHETIC_parent_touched", parent_id)
    return parent_id


def _vt_run(work, name, old, new, choices, seeds):
    """Draft, curate and generate the case ``name``, build and seed the from-database, migrate it, build the fresh one.

    ``seeds`` is a list of ``(table, [(column, kept, removed), ...])``: one parent row per table, with a value set with
    history in the value table of each column. The generated script must exit 0 under sqlcmd -b.
    """
    case = work / f"vt_{name}"
    case.mkdir()
    # every build adds the py_o3-owned DVHIngestSource with its FK to DVHCurve, so both schemas carry an unchanged one
    dvh_curve = _table("DVHCurve", 90, _attribute("DVHCurve", "Note", 91))
    old_schema = _write(case / f"SYNTHETIC_VT_{name}_A.json", *old, dvh_curve)
    new_schema = _write(case / f"SYNTHETIC_VT_{name}_B.json", *new, dvh_curve)
    decisions = case / f"0001_{old_schema.stem}_to_{new_schema.stem}.json"
    _cli("migration-draft", "--from", str(old_schema), "--to", str(new_schema), "-o", str(decisions), *VT_FLAGS)
    _curate(decisions, choices)
    scripts = case / "script"
    _cli("migrate", "--from", old_schema.name, "-o", str(scripts), "--migrations-dir", str(case),
         "--schemas-dir", str(case), *VT_FLAGS)
    (script,) = scripts.glob("*.sql")
    source = _build(work, f"vs{name}", str(old_schema), VT_FLAGS)
    parents = {}
    for table, columns in seeds:
        parents[table] = _seed_parent(source, table)
        for column, kept, removed in columns:
            _seed_value_set(source, table, column, parents[table], kept, removed)
    before = _periods(source)
    code, output = _sqlcmd(source, script)
    assert code == 0, f"the {name} migration failed: {output[-2500:]}"
    fresh = _build(work, f"vf{name}", str(new_schema), VT_FLAGS)
    return VTRun(source, fresh, output, decisions, old_schema, new_schema.stem, parents, before)


@pytest.fixture(scope="module")
def vt_drop(work):
    """A multi column removed with `drop`; a second multi column of the same table stays."""
    old = [_table(P, 1, _col(P, "Plan", 1, multi=True), _col(P, "Kind", 2), _col(P, "Mode", 4, multi=True))]
    new = [_table(P, 1, _col(P, "Kind", 2), _col(P, "Mode", 4, multi=True))]
    return _vt_run(work, "drop", old, new, {("removals", (P, PLAN)): "drop"},
                   [(P, [(PLAN, *PLAN_CODES), (MODE, *MODE_CODES)])])


@pytest.fixture(scope="module")
def vt_keep(work):
    """A multi column removed with `keep` on a parent the step touches (its plain column Note is dropped, Fresh
    added)."""
    old = [_table(P, 1, _col(P, "Plan", 1, multi=True), _col(P, "Kind", 2), _attribute(P, "Note", 3))]
    new = [_table(P, 1, _col(P, "Kind", 2), _attribute(P, "Fresh", 5))]
    return _vt_run(work, "keep", old, new, {("removals", (P, PLAN)): "keep", ("removals", (P, "Note")): "drop"},
                   [(P, [(PLAN, *PLAN_CODES)])])


@pytest.fixture(scope="module")
def vt_rename_parent(work):
    """The parent table P is renamed to R; a second table Q (with its own value table) is not."""
    old = [_table(P, 1, _col(P, "Plan", 1, multi=True), _col(P, "Kind", 2)),
           _table(Q, 2, _col(Q, "Other", 9, multi=True))]
    new = [_table(R, 1, _col(R, "Plan", 1, multi=True), _col(R, "Kind", 2)),
           _table(Q, 2, _col(Q, "Other", 9, multi=True))]
    return _vt_run(work, "ptab", old, new, {("tables", (P, R)): "rename"},
                   [(P, [(PLAN, *PLAN_CODES)]), (Q, [(OTHER, *OTHER_CODES)])])


@pytest.fixture(scope="module")
def vt_rename_column(work):
    """The multi column Plan is renamed to Sched."""
    old = [_table(P, 1, _col(P, "Plan", 1, multi=True), _col(P, "Kind", 2))]
    new = [_table(P, 1, _col(P, "Sched", 1, multi=True), _col(P, "Kind", 2))]
    return _vt_run(work, "col", old, new, {("columns", (P, PLAN, "SchedId")): "rename"}, [(P, [(PLAN, *PLAN_CODES)])])


@pytest.fixture(scope="module")
def vt_flip(work):
    """The column Plan goes from multi to single (nullable, so nothing needs a backfill) with the decision
    `new_empty`."""
    old = [_table(P, 1, _col(P, "Plan", 1, multi=True), _col(P, "Kind", 2))]
    new = [_table(P, 1, _col(P, "Plan", 1), _col(P, "Kind", 2))]
    return _vt_run(work, "flip", old, new, {("flips", (P, PLAN)): "new_empty"}, [(P, [(PLAN, *PLAN_CODES)])])


@pytest.fixture(scope="module")
def vt_flip_not_null(work):
    """The NOT NULL variant of ``vt_flip`` (#278): the required column Plan goes from multi to single with the decision
    `new_empty`, so the single column is NOT NULL under ``--phi-allowed`` and the draft lists a ``backfills`` entry for
    it (pre-filled with the list's ``Not Specified``, which `_curate` keeps)."""
    old = [_table(P, 1, _attribute(P, "Plan", 1, VT_LIST, multi=True, allow="No"), _col(P, "Kind", 2))]
    new = [_table(P, 1, _attribute(P, "Plan", 1, VT_LIST, allow="No"), _col(P, "Kind", 2))]
    return _vt_run(work, "flipnn", old, new, {("flips", (P, PLAN)): "new_empty"}, [(P, [(PLAN, *PLAN_CODES)])])


EQ_LIST = (*VT_LIST, "=")  # the "=" member (code O3_4_4_4 for Mode) is the fresh-build DEFAULT of an EqualTo column
EQUAL_TO = "No, Default to EqualTo"


@pytest.fixture(scope="module")
def vt_not_null_defaults(work):
    """#287 W2-N5 and #288: two NOT NULL targets with a fresh-build DEFAULT on one system-versioned parent. Plan is a
    same-name multi -> plain toggle (``new_empty``; the plain DEFAULT is ``'='``) backfilled with another value, so its
    temporary ``DF_mig_<n>`` is dropped and the DEFAULT re-added; Mode is a multi -> single flip backfilled with the
    DEFAULT's own value ``=``, so the column is added with an unnamed DEFAULT."""
    old = [_table(P, 1, _attribute(P, "Plan", 1, VT_LIST, multi=True, allow="No"),
                  _attribute(P, "Mode", 4, EQ_LIST, multi=True, allow="No"))]
    new = [_table(P, 1, _attribute(P, "Plan", 1, PLACEHOLDER, allow=EQUAL_TO),
                  _attribute(P, "Mode", 4, EQ_LIST, allow=EQUAL_TO))]
    choices = {("toggles", (P, PLAN, PLAN)): "new_empty", ("flips", (P, MODE)): "new_empty",
               ("backfills", (P, PLAN)): "SYNTHETIC_filler", ("backfills", (P, MODE)): "="}
    return _vt_run(work, "nndef", old, new, choices, [(P, [(PLAN, *PLAN_CODES), (MODE, *MODE_CODES)])])


@pytest.fixture(scope="module")
def vt_changed_defaults(work):
    """Three NOT NULL columns whose only change is the DEFAULT: Mode gets another code (the ``=`` member moves from
    O3_4_4_4 to O3_4_4_3), Kind loses its DEFAULT and Extra gains one. No row is seeded."""
    moved = (*EQ_LIST[:3], EQ_LIST[4], EQ_LIST[3])
    old = [_table(P, 1, _attribute(P, "Mode", 4, EQ_LIST, allow=EQUAL_TO), _attribute(P, "Kind", 2, EQ_LIST, allow=EQUAL_TO),
                  _attribute(P, "Extra", 5, EQ_LIST, allow="No"))]
    new = [_table(P, 1, _attribute(P, "Mode", 4, moved, allow=EQUAL_TO), _attribute(P, "Kind", 2, EQ_LIST, allow="No"),
                  _attribute(P, "Extra", 5, EQ_LIST, allow=EQUAL_TO))]
    return _vt_run(work, "chdef", old, new, {}, [])


@pytest.fixture(scope="module")
def vt_drift(work):
    """The multi column Plan loses the code ``Other`` (O3_1_1_3) from its list; a stored value is one of the old
    codes."""
    old = [_table(P, 1, _col(P, "Plan", 1, multi=True))]
    new = [_table(P, 1, _attribute(P, "Plan", 1, VT_LIST[:3], multi=True))]
    return _vt_run(work, "drift", old, new, {}, [(P, [(PLAN, "O3_1_1_3", PLAN_CODES[1])])])


def _assert_whole_migration(run, value_tables=None, kept=frozenset()):
    """The migrated catalog is the fresh build's, plus the value tables (and columns) the decisions leave behind."""
    left_columns, left_tables = _kept_columns(run.decisions, run.stem, str(run.old_schema))
    assert left_columns == set(kept)
    assert left_tables == (value_tables or {})
    _assert_same_catalog(_catalog(run.database), _catalog(run.fresh), left_columns, value_tables=left_tables)


def test_ac18_removal_drop_of_a_multi_column_drops_its_table_and_history_only(vt_drop):
    """The value table and its history table go (versioning off, then both dropped) with their constraints; the second
    multi column's table and the parent keep their rows, history and periods."""
    run = vt_drop
    gone, other = value_table_name(P, PLAN), value_table_name(P, MODE)
    _assert_whole_migration(run)  # no extra: the catalog is the fresh build's
    tables = _tables(run.database)
    assert gone not in tables and f"{gone}History" not in tables
    assert {other, f"{other}History", P, f"{P}History"} <= set(tables)
    assert _objects_named(run.database, f"PK_{gone}", parent_foreign_key_name(gone, P, MSSQL),
                          coded_foreign_key_name(gone, PLAN, MSSQL)) == []
    _assert_periods(run.before_periods, _periods(run.database), dropped={gone})
    _assert_value_set(run.database, other, f"{P}Id", MODE, run.parents[P], *MODE_CODES)


def test_ac18_removal_keep_of_a_multi_column_on_a_touched_parent_keeps_the_table_history_and_parent_fk(vt_keep):
    """The step drops the parent's column Note and adds Fresh, yet the kept value table stays whole: table, history,
    rows, periods, PK, and its parent foreign key under its own name; only its lookup foreign key is gone."""
    run = vt_keep
    name = value_table_name(P, PLAN)
    _assert_whole_migration(run, {name: (P, PLAN)})
    assert _foreign_key_names(run.database, name) == [parent_foreign_key_name(name, P, MSSQL)]
    assert _primary_key_names(run.database, name) == [f"PK_{name}"]
    assert _lookup_foreign_keys(run.database) == [(P, "KindId", coded_foreign_key_name(P, "KindId", MSSQL))]
    assert _scalar_in(run.database, "SELECT COL_LENGTH(?, ?)", f"dbo.{P}", "Note") is None  # the parent was touched
    _assert_periods(run.before_periods, _periods(run.database))
    _assert_value_set(run.database, name, f"{P}Id", PLAN, run.parents[P], *PLAN_CODES)


def test_ac18_parent_table_rename_renames_value_table_history_pk_and_parent_id_column(vt_rename_parent):
    """With versioning ON: the value table, its history table, its PK (``sp_rename ... N'OBJECT'``) and its parent id
    column
    get the new names, its foreign keys are re-created under the new names, and rows and periods survive; the other
    table's value table is untouched."""
    run = vt_rename_parent
    old, new = value_table_name(P, PLAN), value_table_name(R, PLAN)
    _assert_whole_migration(run)
    tables = _tables(run.database)
    assert old not in tables and f"{old}History" not in tables and P not in tables
    assert {new, f"{new}History", R} <= set(tables)
    assert _primary_key_names(run.database, new) == [f"PK_{new}"]
    assert _foreign_key_names(run.database, new) == sorted([
        parent_foreign_key_name(new, R, MSSQL), coded_foreign_key_name(new, PLAN, MSSQL)])
    assert _objects_named(run.database, f"PK_{old}", parent_foreign_key_name(old, P, MSSQL),
                          coded_foreign_key_name(old, PLAN, MSSQL)) == []
    # the history table pairs with the renamed table and has the renamed parent id column (the old name is gone)
    assert _scalar_in(run.database, "SELECT h.name FROM sys.tables t JOIN sys.tables h "
                      "ON h.object_id = t.history_table_id WHERE t.name = ?", new) == f"{new}History"
    assert _scalar_in(run.database, "SELECT COL_LENGTH(?, ?)", f"dbo.{new}History", f"{R}Id") == 4
    assert _scalar_in(run.database, "SELECT COL_LENGTH(?, ?)", f"dbo.{new}History", f"{P}Id") is None
    _assert_periods(run.before_periods, _periods(run.database), renamed={P: R, old: new})
    _assert_value_set(run.database, new, f"{R}Id", PLAN, run.parents[P], *PLAN_CODES)
    other = value_table_name(Q, OTHER)  # the table that was not renamed
    _assert_value_set(run.database, other, f"{Q}Id", OTHER, run.parents[Q], *OTHER_CODES)


def test_ac18_multi_column_rename_renames_value_table_history_pk_and_value_column(vt_rename_column):
    """With versioning ON: the value table, its history table, its PK and its value column (in the history table too)
    get
    the new names, both foreign keys are re-created under them, and rows and periods survive."""
    run = vt_rename_column
    old, new = value_table_name(P, PLAN), value_table_name(P, "SchedId")
    _assert_whole_migration(run)
    tables = _tables(run.database)
    assert old not in tables and f"{old}History" not in tables
    assert {new, f"{new}History"} <= set(tables)
    assert _primary_key_names(run.database, new) == [f"PK_{new}"]
    assert _foreign_key_names(run.database, new) == sorted([
        parent_foreign_key_name(new, P, MSSQL), coded_foreign_key_name(new, "SchedId", MSSQL)])
    assert _objects_named(run.database, f"PK_{old}", coded_foreign_key_name(old, PLAN, MSSQL)) == []
    for table in (new, f"{new}History"):
        assert _scalar_in(run.database, "SELECT COL_LENGTH(?, ?)", f"dbo.{table}", PLAN) is None
        assert _scalar_in(run.database, "SELECT COL_LENGTH(?, ?)", f"dbo.{table}", "SchedId") == 32
    _assert_periods(run.before_periods, _periods(run.database), renamed={old: new})
    _assert_value_set(run.database, new, f"{P}Id", "SchedId", run.parents[P], *PLAN_CODES)


def test_ac18_multi_to_single_flip_with_new_empty_sets_the_value_table_aside_and_adds_the_column(vt_flip):
    """The value table, its history table and its PK are renamed to ``<name>_pre_<stem>`` and keep their rows and
    periods;
    its parent foreign key is re-added under the set-aside name and its lookup foreign key is gone; the single column is
    added NULL (current and history) with its own lookup foreign key; the old table name is free again."""
    run = vt_flip
    name = value_table_name(P, PLAN)
    aside = f"{name}_pre_{run.stem}"
    _assert_whole_migration(run, {aside: (P, PLAN)})
    tables = _tables(run.database)
    assert name not in tables and f"{name}History" not in tables
    assert {aside, f"{aside}History"} <= set(tables)
    assert _primary_key_names(run.database, aside) == [f"PK_{aside}"]
    assert _foreign_key_names(run.database, aside) == [parent_foreign_key_name(aside, P, MSSQL)]
    assert _objects_named(run.database, f"PK_{name}", parent_foreign_key_name(name, P, MSSQL),
                          coded_foreign_key_name(name, PLAN, MSSQL)) == []
    assert _lookup_foreign_keys(run.database) == sorted([(P, "KindId", coded_foreign_key_name(P, "KindId", MSSQL)),
                                                         (P, PLAN, coded_foreign_key_name(P, PLAN, MSSQL))])
    history_rows = len(run.before_periods[P][1])
    assert _values(run.database, P, PLAN) == [None]
    assert _values(run.database, P, PLAN, history=True) == [None] * history_rows
    _assert_periods(run.before_periods, _periods(run.database), renamed={name: aside})
    _assert_value_set(run.database, aside, f"{P}Id", PLAN, run.parents[P], *PLAN_CODES)


def _drafted_backfill(run, table, column):
    """``(value, code)`` of the drafted ``backfills`` entry of a column: the value the draft named and the code the
    migrated column stores for it, derived from the to schema's value list (``value_codes``), never assumed."""
    decisions = json.loads(run.decisions.read_text(encoding="utf-8"))
    (entry,) = [b for b in decisions["backfills"] if (b["table"], b["column"]) == (table, column)]
    target_schema = run.old_schema.with_name(f"{run.stem}.json")
    target = next(c for c in snapshot_schema(target_schema, phi_allowed=True).tables[table].columns
                  if c.name == column)
    (code,) = value_codes(target, entry["value"])
    return entry["value"], code


def test_278_ac10_not_null_multi_to_single_flip_with_new_empty_backfills_every_parent_row_and_keeps_the_old_codes(
        vt_flip_not_null):
    """#278: the NOT NULL single column is added with ``ADD ... NOT NULL DEFAULT '<code>' WITH VALUES`` on a
    system-versioned parent: every parent row, current and history, holds the backfill code; the temporary default is
    dropped, so the column is NOT NULL with no default like the fresh build's (the catalog equals it); every period is
    byte-identical; and the set-aside value table keeps the seeded codes, with its history."""
    run = vt_flip_not_null
    name = value_table_name(P, PLAN)
    aside = f"{name}_pre_{run.stem}"
    value, code = _drafted_backfill(run, P, PLAN)
    assert value == "Not Specified"  # what the draft pre-filled and `_curate` kept
    assert code != value and code not in PLAN_CODES  # a code, and none of the seeded ones: the checks tell them apart
    for table in (P, f"{P}History"):  # the column is NOT NULL in the history table too, and no temporary default stays
        assert _scalar_in(run.database, "SELECT is_nullable FROM sys.columns WHERE object_id = OBJECT_ID(?) "
                          "AND name = ?", f"dbo.{table}", PLAN) == 0, table
    assert _scalar_in(run.database, "SELECT COUNT(*) FROM sys.default_constraints WHERE name LIKE 'DF[_]mig[_]%'") == 0
    _assert_whole_migration(run, {aside: (P, PLAN)})  # PlanId NOT NULL with no default, as in the fresh build
    tables = _tables(run.database)
    assert name not in tables and f"{name}History" not in tables
    assert {aside, f"{aside}History"} <= set(tables)
    assert _primary_key_names(run.database, aside) == [f"PK_{aside}"]
    assert _foreign_key_names(run.database, aside) == [parent_foreign_key_name(aside, P, MSSQL)]
    assert _objects_named(run.database, f"PK_{name}", parent_foreign_key_name(name, P, MSSQL),
                          coded_foreign_key_name(name, PLAN, MSSQL)) == []
    assert _lookup_foreign_keys(run.database) == sorted([(P, "KindId", coded_foreign_key_name(P, "KindId", MSSQL)),
                                                         (P, PLAN, coded_foreign_key_name(P, PLAN, MSSQL))])
    assert all(run.before_periods[P])  # the parent was seeded with a current and a history row
    _assert_filled(run.database, P, PLAN, code, run.before_periods)
    _assert_periods(run.before_periods, _periods(run.database), renamed={name: aside})
    _assert_value_set(run.database, aside, f"{P}Id", PLAN, run.parents[P], *PLAN_CODES)


def test_287_not_null_toggle_and_flip_targets_get_their_fresh_build_defaults_back(vt_not_null_defaults):
    """#287 W2-N5 and #288 on SQL Server: the multi -> plain toggle adds ``varchar(max) NOT NULL ... WITH VALUES`` on a
    system-versioned parent, drops its ``DF_mig_<n>`` and re-adds the ``'='`` DEFAULT with ``ADD DEFAULT ... FOR``; the
    flip whose backfill equals its DEFAULT adds the column with an unnamed DEFAULT. Both columns are NOT NULL, current
    and history, every row holds its backfill, no ``DF_mig_`` stays, and the catalog (defaults included) equals the
    fresh build's."""
    run = vt_not_null_defaults
    (script,) = (run.decisions.parent / "script").glob("*.sql")
    lines = script.read_text(encoding="utf-8").splitlines()
    eq_code = f"O3_4_4_{EQ_LIST.index('=')}"
    assert f"ALTER TABLE [dbo].[{P}] ADD [{MODE}] varchar(32) NOT NULL DEFAULT '{eq_code}' WITH VALUES;" in lines
    assert f"ALTER TABLE [dbo].[{P}] ADD DEFAULT '=' FOR [{PLAN}];" in lines
    assert [line for line in lines if f"ADD [{PLAN}] varchar(max) NOT NULL CONSTRAINT DF_mig_" in line]
    for table in (P, f"{P}History"):
        for column in (PLAN, MODE):
            assert _scalar_in(run.database, "SELECT is_nullable FROM sys.columns WHERE object_id = OBJECT_ID(?) "
                              "AND name = ?", f"dbo.{table}", column) == 0, (table, column)
    assert _scalar_in(run.database, "SELECT COUNT(*) FROM sys.default_constraints WHERE name LIKE 'DF[_]mig[_]%'") == 0
    asides = {f"{value_table_name(P, c)}_pre_{run.stem}": (P, c) for c in (PLAN, MODE)}
    _assert_whole_migration(run, asides)  # the catalog compares each column's DEFAULT definition too
    assert all(run.before_periods[P])
    _assert_filled(run.database, P, PLAN, "SYNTHETIC_filler", run.before_periods)
    _assert_filled(run.database, P, MODE, eq_code, run.before_periods)
    _assert_periods(run.before_periods, _periods(run.database), renamed={value_table_name(P, c): a
                                                                         for a, (_, c) in asides.items()})


def test_a_surviving_column_gets_the_target_schemas_default(vt_changed_defaults):
    """The migrated DEFAULTs equal a fresh build's (the catalog compares each definition), and an INSERT that leaves
    the column out stores the new code."""
    run = vt_changed_defaults
    _assert_whole_migration(run)
    with closing(_connect(run.database)) as conn:
        row = conn.cursor().execute(f"INSERT INTO [{P}] (HistoryUser, KindId) OUTPUT INSERTED.[{MODE}], "
                                    f"INSERTED.ExtraId VALUES ('SYNTHETIC_default', 'O3_2_2_1')").fetchone()
    assert tuple(row) == ("O3_4_4_3", "O3_5_5_4")


def test_ac17_a_multi_columns_drift_check_reads_the_value_table_and_its_history(vt_drift):
    """A stored code the target list dropped is counted in the value table and in its history, never printed, and the
    migration completes with the value kept as stored."""
    run = vt_drift
    name, stale = value_table_name(P, PLAN), "O3_1_1_3"
    for scope in ("current", "history"):
        assert f"warning drift: {name}.{PLAN} ({scope}): 1 stored value(s) not in the target value list" in run.output
    assert stale not in run.output
    _assert_whole_migration(run)
    assert _value_rows(run.database, name, f"{P}Id", PLAN, run.parents[P])[0] == [stale]  # kept as stored
    _assert_periods(run.before_periods, _periods(run.database))
