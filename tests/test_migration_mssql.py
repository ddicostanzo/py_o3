"""Container acceptance tests for the O3 schema migrations (spec AC6-AC11 and AC13), against SQL Server 2022.

Skipped unless PY_O3_IT_MSSQL_HOST / PY_O3_IT_MSSQL_PASSWORD are set; ``scripts/mssql_integration.sh`` sets them for an
ephemeral SQL Server container and runs this file in a client container made from the same image (pyodbc, ODBC 18 and
sqlcmd are all there). Every database here is built from the CLI DDL, every migration script comes from
``python src/cli.py migrate``, and every script is run with the image's sqlcmd. Seed values are synthetic and carry the
``SYNTHETIC_`` prefix where the column is text. Seeding never writes to a history table: history comes from UPDATE and
DELETE on the current table.
"""
import datetime as dt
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

from sql.connection.mssql import odbc_connection_string  # noqa: E402

HOST = os.environ.get("PY_O3_IT_MSSQL_HOST")
PASSWORD = os.environ.get("PY_O3_IT_MSSQL_PASSWORD", "")
pytestmark = pytest.mark.skipif(not HOST, reason="needs PY_O3_IT_MSSQL_HOST (scripts/mssql_integration.sh)")

REPO = Path(__file__).resolve().parents[1]
SQLCMD = "/opt/mssql-tools18/bin/sqlcmd"
REAL_DIR = "tests/fixtures/migrations/real"
SYN_DIR = "tests/fixtures/migrations/synthetic"
REAL_FROM, REAL_TO = "O3_20250128_Fixed.json", "O3_20261106_Fixed.json"
SYN_FROM, SYN_TO = "SYNTHETIC_O3_A.json", "SYNTHETIC_O3_B.json"
REAL_FLAGS = ["--phi-allowed", "--include-patient-hash"]
REAL_CANON = "include_patient_hash,phi_allowed"
SYN_FLAGS = ["--phi-allowed", "--include-lookup", "--include-patient-hash"]
SYN_CANON = "include_lookup,include_patient_hash,phi_allowed"

GUARD_VERSION = "guard: the newest O3SchemaVersion row is not the schema this script migrates from"
GUARD_NO_TABLE = "guard: table O3SchemaVersion not found"
GUARD_FLAGS = "guard: the database build flags differ from the flags this script was generated with"
GUARD_COLUMN = "guard: column missing or its type, length or nullability differs from the from schema"
GUARD_ADOPTED = "guard: O3SchemaVersion already has a BuildFlags column; nothing to adopt"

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


def _assert_same_catalog(migrated, fresh, kept, nullable_backfills=frozenset()):
    """Catalogs equal as sets, except the kept columns (and their history copies), which must all be nullable.

    A nullable-backfill column (and its history copy) is also allowed to differ, but only in nullability: nullable in
    the migrated catalog, NOT NULL in the fresh build.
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
    for part in ("tables", "columns", "fks", "indexes"):
        mine = migrated[part] - (extra | soft_mig if part == "columns" else set())
        theirs = fresh[part] - (soft_fresh if part == "columns" else set())
        assert mine == theirs, f"{part} differ: {_diff(mine, theirs)}"


def _kept_columns(decisions_path, target_stem):
    """(table, column) the decisions keep: `keep` removals plus the `_pre_` side column of each new_empty type change."""
    decisions = json.loads(Path(decisions_path).read_text(encoding="utf-8"))
    kept = {(r["table"], r["column"]) for r in decisions["removals"] if r["decision"] == "keep" and r["column"]}
    kept |= {(c["table"], f"{c['column']}_pre_{target_stem}") for c in decisions["type_changes"]
             if c["decision"] == "new_empty"}
    return kept


def _nullable_backfills(decisions_path):
    """(table, column) of the decisions' nullable backfills."""
    decisions = json.loads(Path(decisions_path).read_text(encoding="utf-8"))
    return {(b["table"], b["column"]) for b in decisions["backfills"] if b.get("nullable") is True}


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
    """

    def __init__(self, database, overrides=None):
        self.conn = _connect(database)
        self.cur = self.conn.cursor()
        self.overrides = overrides or {}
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
            fks = {c: ref for c, ref in self.cur.fetchall()}
            pk = next(c[0] for c in columns if c[4])
            self._meta[table] = (columns, fks, pk)
        return self._meta[table]

    def parent(self, table):
        pk = self.meta(table)[2]
        row = self.cur.execute(f"SELECT MAX([{pk}]) FROM [{table}]").fetchone()
        return row[0] if row[0] is not None else self.insert(table)

    def insert(self, table, **values):
        columns, fks, pk = self.meta(table)
        row = dict(values)
        for name, type_name, length, nullable, identity, generated in columns:
            if identity or generated or nullable or name in row:
                continue
            if name in fks:
                row[name] = self.parent(fks[name])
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


# Real pair. Integer text for the varchar -> int columns, GUID text for O3Relationship (review-group-3 seed constraints).
_TO_INT = {
    "HCO_SiteCapabilities": [("SiteCapabilitiesTimePointValueId", "SiteCapabilitiesTimePointValue")],
    "HCO_SiteCount": [("SiteCountTimePointValueId", "SiteCountTimePointValue"), ("SiteCountValueId", "SiteCountValue")],
    "HCO_SiteImgTrtUnitInfo": [("SiteImgTrtUnitInfoTimePointValueId", "SiteImgTrtUnitInfoTimePointValue"),
                               ("SiteImgTrtUnitInfoYearOfInstallation", "SiteImgTrtUnitInfoYearOfInstallation")],
    "HCO_SiteStaff": [("SiteStaffTimePointValueId", "SiteStaffTimePointValue")],
    "HCO_SiteUnitCount": [("SiteUnitCountTimePointValueId", "SiteUnitCountTimePointValue"),
                          ("SiteUnitCountValueId", "SiteUnitCountValue")],
    "HCO_SiteUnitUtilizationCount": [("SiteUnitUtilizationCountTimePointValueId", "SiteUnitUtilizationCountTimePointValue"),
                                     ("SiteUnitUtilizationCountValueId", "SiteUnitUtilizationCountValue")],
}
REAL_OVERRIDES = {(table, old): "1" for table, pairs in _TO_INT.items() for old, _ in pairs}
REAL_OVERRIDES.update({("O3Relationship", "KeyElementGUID1"): _guid(1), ("O3Relationship", "KeyElementGUID2"): _guid(2)})


def _real_seeds():
    """Seeds and checks of the real pair: (seeds in parent-first order, checks, backfills)."""
    seeds, checks = [], []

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
    add("DiagStaging", "PrimaryICDCodesWhenTreatingSecondaryId", "PrimaryICDCodesWhenTreatingSecondary",
        "SYNTHETIC_icd_v1", "SYNTHETIC_icd_v2", "SYNTHETIC_icd_gone")
    add("DiagStagingHN", "HPVStatus", "HPVStatus", Decimal(1), Decimal(2), Decimal(3), lambda d: f"{d:.9f}")
    add("DiagStagingHN", "LocationOfBiopsyAtDiagnosis", "LocationOfBiopsyAtDiagnosis", 7, 8, 9, str)
    add("PatientInformation", "AlchoholDrinksPerWeekId", "HistoryOfTobaccoUseId",
        "SYNTHETIC_tobacco_v1", "SYNTHETIC_tobacco_v2", "SYNTHETIC_tobacco_gone")
    add("ProviderReportedToxicity", "ToxictyCodingSystemId", "ToxicityCodingSystemId",
        "SYNTHETIC_tox_v1", "SYNTHETIC_tox_v2", "SYNTHETIC_tox_gone")
    seeds.append(Seed("PatientTreatmentOutcome"))
    seeds.append(Seed("RTPlanningStructure"))
    for table, pairs in _TO_INT.items():
        for old, new in pairs:
            add(table, old, new, "10", "11", "12", int)
    add("HCO_SiteStaff", "SiteStaffCountID", "SiteStaffCountID", 4, 5, 6, str)
    add("HCO_SiteUnitUtilizationCount", "SiteUnitUtilizationCountNameOfUnitId", "SiteUnitUtilizationCountNameOfUnit",
        "SYNTHETIC_unit_v1", "SYNTHETIC_unit_v2", "SYNTHETIC_unit_gone")
    add("PerformanceScore", "Value", "Value", 1, 2, 3, str)
    for col in ("KeyElementGUID1", "KeyElementGUID2"):
        n = 10 if col.endswith("1") else 20
        add("O3Relationship", col, col, _guid(n + 1), _guid(n + 2), _guid(n + 3), str.upper)  # pyodbc returns upper case
    # a None value is a nullable backfill: the column stays NULL
    backfills = [("DVHMetric", "ComparisonTypeId", "="), ("DiagStaging", "IsBaselineId", "Unknown"),
                 ("DiagStaging", "HistologyICDOSystem", "Unknown"), ("DiagStaging", "HistologyICDOCode", "Unknown"),
                 ("DiagStaging", "HistologyICDODescription", "Unknown"), ("DiagStaging", "MarginStatusId", None),
                 ("PatientTreatmentOutcome", "IsBaselineId", "Unknown"), ("RTPlanningStructure", "LocInstName", "Unknown"),
                 ("RTTreatedPlan", "ReasonForAdaptationOrRevision", "Unknown"),
                 ("HCO_SiteImgTrtUnitInfo", "SiteImgTrtUnitInfoMLCModel", "Unknown")]
    for seed in seeds:  # a table with no varying column is touched through HistoryUser
        seed.v2 = seed.v2 or {"HistoryUser": "SYNTHETIC_touched"}
    return seeds, checks, backfills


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


@pytest.fixture(scope="module")
def real(work):
    seeds, checks, backfills = _real_seeds()
    source = _build(work, "r25", f"src/Resources/{REAL_FROM}", REAL_FLAGS)
    seeder = Seeder(source, REAL_OVERRIDES)
    _apply(seeder, seeds)
    seeder.close()
    before_catalog, before_periods = _catalog(source), _periods(source)
    script = _migration_script(work, REAL_FROM, REAL_DIR, REAL_FLAGS)
    code, output = _sqlcmd(source, script)
    assert code == 0, f"real migration failed: {output[-2500:]}"
    fresh = _build(work, "r26", f"src/Resources/{REAL_TO}", REAL_FLAGS)
    return Migrated(source, fresh, script, output, before_catalog, before_periods, seeds, checks, backfills)


def test_ac6_real_catalog_equals_fresh_build(real):
    decisions = next(Path(REPO, REAL_DIR).glob("0001_*.json"))
    kept = _kept_columns(decisions, Path(REAL_TO).stem)
    assert len(kept) == 15
    nullable = _nullable_backfills(decisions)
    assert nullable == {("DiagStaging", "MarginStatusId")}
    _assert_same_catalog(_catalog(real.database), _catalog(real.fresh), kept, nullable)
    with closing(_connect(real.database)) as conn:
        rows = conn.cursor().execute("SELECT SchemaFile, BuildFlags FROM O3SchemaVersion ORDER BY O3SchemaVersionId")
        assert [tuple(r) for r in rows.fetchall()] == [(REAL_FROM, REAL_CANON), (REAL_TO, REAL_CANON)]


def test_ac7_real_values_and_periods(real):
    decisions = json.loads(next(Path(REPO, REAL_DIR).glob("0001_*.json")).read_text(encoding="utf-8"))
    checked = {(c.table or c.seed.table, c.new) for c in real.checks}
    due = {(r["table"], r["to"]) for r in decisions["renames"]["columns"]}
    due |= {(t["table"], t["to"]) for t in decisions["toggles"] if t["decision"] == "copy"}
    due |= {(t["table"], t["column"]) for t in decisions["type_changes"] if t["decision"] == "convert"}
    assert len(due) == 24 and due <= checked, f"decisions without a value check: {sorted(due - checked)}"
    assert set(real.backfills) == {(b["table"], b["column"], b.get("value")) for b in decisions["backfills"]}  # nullable: None
    _assert_checks(real.database, real.checks)
    for table, column, value in real.backfills:
        _assert_filled(real.database, table, column, value, real.before_periods)
    _assert_periods(real.before_periods, _periods(real.database))
    assert sum(1 for c, h in real.before_periods.values() if c and h) >= len(real.seeds)
    # the warning names the column as it is before the rename
    assert "warning drift: PatientInformation.AlchoholDrinksPerWeekId (current): 1 stored value(s)" in real.output
    assert "warning drift: PatientInformation.AlchoholDrinksPerWeekId (history): 2 stored value(s)" in real.output
    assert not re.search(r"SYNTHETIC_tobacco", real.output)  # warnings never print a value


# --- synthetic pair -------------------------------------------------------------------------------------------------

SYN_OVERRIDES = {("SYNTHETIC_Plan", "PlanFractions"): "1"}
_PLAN = Seed(
    "SYNTHETIC_Plan",
    v1=dict(PlanOldNote="SYNTHETIC_note_v1", PlanObsolete="SYNTHETIC_obsolete", PlanDose=Decimal(3), PlanFractions="5",
            PlanKindId="Primary", PlanFlagged="SYNTHETIC_flag_v1", PlanStatusId="Planned"),
    v2=dict(PlanOldNote="SYNTHETIC_note_v2", PlanDose=Decimal(4), PlanFractions="6", PlanFlagged="SYNTHETIC_flag_v2"),
    gone=dict(PlanOldNote="SYNTHETIC_note_gone", PlanDose=Decimal(7), PlanFractions="9", PlanKindId="Boost",
              PlanFlagged="SYNTHETIC_flag_gone", PlanStatusId="Planned"),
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
    seeder = Seeder(source, SYN_OVERRIDES)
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
    kept = _kept_columns(decisions, Path(SYN_TO).stem)
    assert kept == {("SYNTHETIC_Plan", "PlanOldNote"), ("SYNTHETIC_Plan", "PlanFlagged_pre_SYNTHETIC_O3_B")}
    _assert_same_catalog(_catalog(migrated.database), _catalog(migrated.fresh), kept)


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


# --- AC10: pre-checks and the drift warning -------------------------------------------------------------------------

def _seeded(work, **plan_values):
    """Synthetic from-database whose single plan row carries ``plan_values`` (and history for the ``history`` case)."""
    database = _syn_source(work, seeds=[Seed("SYNTHETIC_Course"), Seed("SYNTHETIC_Plan", v1=plan_values)])
    return database


def _history_value(work, column, bad, good):
    """A bad value only in a history row: inserted, then updated to a good one."""
    database = _syn_source(work, seeds=[Seed("SYNTHETIC_Course")])
    seeder = Seeder(database, SYN_OVERRIDES)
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
    seeder = Seeder(database, SYN_OVERRIDES)
    pk = seeder.insert("SYNTHETIC_Plan", PlanStatusId="SYNTHETIC_stale_v1")
    seeder.update("SYNTHETIC_Plan", pk, PlanStatusId="SYNTHETIC_stale_v2")
    seeder.close()
    code, output = _sqlcmd(database, syn_script)
    assert code == 0, output[-1500:]
    assert "warning drift: SYNTHETIC_Plan.PlanStatusId (current): 1 stored value(s) not in the target value list" in output
    assert "warning drift: SYNTHETIC_Plan.PlanStatusId (history): 1 stored value(s) not in the target value list" in output
    assert "SYNTHETIC_stale" not in output
    assert _values(database, "SYNTHETIC_Plan", "PlanStatusId") == ["SYNTHETIC_stale_v2"]  # kept as stored
    with closing(_connect(database)) as conn:
        assert conn.cursor().execute("SELECT COUNT(*) FROM O3SchemaVersion").fetchone()[0] == 2


def test_ac10_real_pair_guid_text_that_would_be_truncated_aborts(work, real):
    """Beyond the synthetic criterion: SQL Server converts 40 characters to a GUID by cutting at 36; the pre-check aborts."""
    database = _build(work, "guid", f"src/Resources/{REAL_FROM}", REAL_FLAGS)
    bad = _guid(5) + "0123"
    seeder = Seeder(database, REAL_OVERRIDES)
    seeder.insert("O3Relationship", KeyElementGUID1=bad)
    seeder.close()
    _run_unchanged(database, real.script, work,
                   "pre-check convert-text-to-guid failed: O3Relationship.KeyElementGUID1 (current): 1 row(s)",
                   "sqlcmd-b", forbidden=[bad, _guid(5)])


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
    flags = ["--include-lookup", *REAL_FLAGS]
    db = _build(work, "refresh", f"src/Resources/{REAL_TO}", flags)
    sql = ("SELECT NumericCode, KeyElement, Attribute, StandardValueItemName FROM StandardValuesLookup "
           "WHERE ActiveFlag = 1")
    with closing(_connect(db)) as conn:
        cur = conn.cursor()
        full = {tuple(r) for r in cur.execute(sql).fetchall()}
        assert len(full) == 1350
        versions = cur.execute("SELECT COUNT(*) FROM O3SchemaVersion").fetchone()[0]
        cur.execute("DELETE FROM StandardValuesLookup WHERE NumericCode IN "  # a pre-#40 build lacks 229 rows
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
    _cli("migrate", "--refresh-lookup", "--from", REAL_TO, "-o", str(script), "--include-lookup", *REAL_FLAGS)
    for mode in MODES:  # without -b and :on error exit, the NOEXEC prefix keeps the MERGE from running
        _run_unchanged(db, script, work, GUARD_REFRESH, mode)
