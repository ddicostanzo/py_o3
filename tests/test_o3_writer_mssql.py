"""Issue #8 / task-09: run ``ingest-dicom`` (template ``Pelvis - Prostate``) against a real MSSQL O3 2026 database
built through the same workflow helpers as the CLI DDL.

The database holds StandardValuesLookup and one foreign key per coded column (#253): the coded ``...Id`` columns store
the O3 NumericCode, so the assertions below compare codes (``coded_values.code_for``), never value names. A coded
attribute that allows several values lives in a value table, not in a column of its parent (#270): the XRT Delivery
Device is ``RTTreatedPlanDetailsXRT_DeliveryDevice``, so the writer's set replacement (stamp ``HistoryUser`` on every
other code and DELETE it, then INSERT the code) is checked there, including the remover the temporal history keeps.
The removals come first because the database collation ignores case and trailing spaces while the writer compares codes
byte for byte: a stored code that differs from the wanted one only in case or by a trailing space is replaced, not a
primary key violation (#272 CR-2, the last tests of the module).

Skipped unless PY_O3_IT_MSSQL_HOST / PY_O3_IT_MSSQL_PASSWORD are set; ``scripts/mssql_integration.sh``
sets them for an ephemeral SQL Server container. Synthetic data only.
"""
import contextlib
import json
import logging
import os
import re
import uuid
from datetime import datetime

import pytest
from pydicom import dcmread

pyodbc = pytest.importorskip("pyodbc", exc_type=ImportError)  # no libodbc on the host: skip, not error

from api.workflow import (  # noqa: E402
    canonical_build_flags,
    coded_foreign_key_constraints,
    create_model,
    ddl_commands,
    value_table_creators,
)
from dicom_ingest import cli as ingest_cli  # noqa: E402
from dicom_ingest import coded_values  # noqa: E402
from dicom_ingest.models import PlanFacts, PlanStatus  # noqa: E402
from dicom_ingest.o3_writer import O3Writer  # noqa: E402
from helpers.enums import SupportedSQLServers  # noqa: E402
from sql import o3_probes  # noqa: E402
from sql.connection.mssql import MSSQLConnection  # noqa: E402
from sql.data_model_to_sql.foreign_keys import (  # noqa: E402
    coded_foreign_key_name,
    parent_foreign_key_name,
    value_table_name,
    value_table_parent_column,
)
from tests.dicom_ingest_fixtures import DoseRef, RoiSpec, box_contours, build_plan_set, plane_centers  # noqa: E402
from tests.mssql_logins import _drop_login  # noqa: E402
from tests.test_dicom_ingest_cli import MRN, ROI_PTV, _dose, pydicom_state  # noqa: E402,F401

HOST = os.environ.get("PY_O3_IT_MSSQL_HOST")
pytestmark = pytest.mark.skipif(not HOST, reason="needs PY_O3_IT_MSSQL_HOST (scripts/mssql_integration.sh)")

SCHEMA = "src/Resources/O3_20261106_Fixed.json"
TEMPLATE = "Pelvis - Prostate"
ROI_UNMATCHED = "SYNTHETIC_UNMATCHED"
ROI_BLADDER = "Bldr"  # a Bladder-group alias, so Name (group) differs from LocInstName (ROI) without a duplicate (#22)
WRITER_TABLES = ("Patient", "RTCourse", "RTTreatedPlan", "RTTreatedPlanDetailsXRT", "RTPlanningStructureSet",
                 "RTPlanningStructure", "DVHCurve", "DVHMetric", "DVHIngestSource")
# the XRT Delivery Device allows several values (#270): its codes are rows of a value table, whose parent id column is
# named after the parent (names from the DDL rules, never from literals)
XRT = coded_values.XRT_TABLE
DEVICE_TABLE = coded_values.DELIVERY_DEVICE_VALUE_TABLE
DEVICE_COLUMN = coded_values.DELIVERY_DEVICE_COLUMN
XRT_ID = value_table_parent_column(XRT)
RACE_TABLE = o3_probes.RACE_VALUE_TABLE
# the coded columns the writer fills, each with the table that holds them (a value table for the Delivery Device) and
# the attribute its code comes from (coded_values)
WRITTEN_CODED = (("RTTreatedPlan", "PatientPositionId"), (DEVICE_TABLE, DEVICE_COLUMN),
                 ("RTPlanningStructure", "TypeId"), ("DVHCurve", "DoseUnitsId"), ("DVHMetric", "ComparisonTypeId"))
O3_CODE = re.compile(r"O3_\d{7}_\d{5}\Z")
SEED_USER = "FAKE_seed_user"  # the HistoryUser of a seeded value row, so the remover's stamp is told apart from it


def _code(attribute, name):
    """The NumericCode the writer stores for ``name`` (the same resolver the writer uses)."""
    return coded_values.code_for(attribute, name)


def _good_plan(root, number):
    """Rx PTV (ROI 1, a dose reference) plus a matched alias ROI, a Rectum duplicate pair and an unmatched ROI."""
    z = plane_centers(5, 25, 4)
    organ = box_contours((0, 0, 15), (10, 10, 10), z_planes=z)
    rois = [RoiSpec(1, ROI_PTV, box_contours((0, 0, 15), (20, 20, 20), z_planes=z), interpreted_type="PTV"),
            RoiSpec(2, ROI_BLADDER, organ), RoiSpec(3, "Rectum", organ), RoiSpec(4, "Rectum1", organ),
            RoiSpec(5, ROI_UNMATCHED, organ)]
    return build_plan_set(root, layout="dataprep", plan_number=number, rois=rois, dose=_dose(),
                          plan_kwargs={"dose_references": [DoseRef(roi_number=1)]})


def _config(database):
    return {"DRIVER": "{ODBC Driver 18 for SQL Server}", "SERVER": HOST, "DATABASE": database, "SCHEMA": "dbo",
            "AUTH": "SQL", "USERID": "sa", "PASSWORD": os.environ.get("PY_O3_IT_MSSQL_PASSWORD", ""),
            "ENCRYPT": "yes", "TRUSTSERVERCERTIFICATE": "yes"}  # self-signed cert in the throwaway container


def _build_database(*, coded_foreign_keys=True):
    """A fresh database from the full CLI DDL (``ddl_commands``: phi_allowed, no --clean, lookup and coded foreign keys).

    ``coded_foreign_keys=False`` leaves the foreign keys from the coded columns to the lookup out, which is what a
    database built before the coded columns stored O3 codes looks like to the writer's schema probe.
    """
    name = f"py_o3_it_{uuid.uuid4().hex[:8]}"
    master = MSSQLConnection(_config("master")).connection()
    master.autocommit = True
    master.cursor().execute(f"CREATE DATABASE {name}")
    master.close()
    sql = SupportedSQLServers.MSSQL
    model = create_model(SCHEMA, clean=False)
    commands = ddl_commands(model, sql, SCHEMA, phi_allowed=True)
    if not coded_foreign_keys:
        coded = coded_foreign_key_constraints(model, sql, True)
        assert len(coded) > 200 and set(coded) <= set(commands)
        commands = [command for command in commands if command not in coded]
    conn = MSSQLConnection(_config(name)).connection()
    cur = conn.cursor()
    for command in commands:  # raises if any FK is rejected (ON UPDATE CASCADE used to hit Msg 1785)
        if command.strip():  # the DDL has a bare newline separator between two statements
            cur.execute(command)
    conn.commit()
    conn.close()
    return name  # no DROP: the target is a throwaway container


@pytest.fixture(scope="module")
def database():
    """A fresh database per run, built from the same helpers as the CLI DDL."""
    return _build_database()


@pytest.fixture(scope="module")
def database_without_coded_foreign_keys():
    return _build_database(coded_foreign_keys=False)


@pytest.fixture
def db(database):
    conn = MSSQLConnection(_config(database)).connection()
    yield conn.cursor()
    conn.close()


INSERT_NEEDS_CODE = ("_insert: a NOT NULL column with a foreign key to StandardValuesLookup was not given a value; "
                     "pass a code for the column")


def _insert(cur, table, **values):
    """Insert one row, filling every other NOT NULL column with a placeholder; returns the new id.

    The fillers are 0 (int, bit, decimal), 1900-01-01 (datetime2), a fresh uuid (uniqueidentifier) and ``"FAKE"``
    (everything else). Limit: a NOT NULL column with a foreign key to ``StandardValuesLookup`` (a coded column, #253)
    has no valid filler, because ``"FAKE"`` is not a lookup code and the foreign key alone does not say which
    attribute's code would be valid. When the caller has not passed such a column in ``values``, ``_insert`` fails with
    ``INSERT_NEEDS_CODE`` instead of letting the server reject a made-up value. No table the tests fill has such a
    column today, so no container test reaches that branch (it is reviewed, not run).
    """
    cols = cur.execute(
        "SELECT c.name, t.name FROM sys.columns c JOIN sys.types t ON t.user_type_id = c.user_type_id "
        "WHERE c.object_id = OBJECT_ID(?) AND c.is_nullable = 0 AND c.is_identity = 0 "
        "AND c.generated_always_type = 0", table).fetchall()
    coded = {r[0] for r in cur.execute(
        "SELECT c.name FROM sys.foreign_keys fk "
        "JOIN sys.foreign_key_columns k ON k.constraint_object_id = fk.object_id "
        "JOIN sys.columns c ON c.object_id = k.parent_object_id AND c.column_id = k.parent_column_id "
        "WHERE fk.parent_object_id = OBJECT_ID(?) AND fk.referenced_object_id = OBJECT_ID(?) "
        "AND c.is_nullable = 0", table, o3_probes.LOOKUP_TABLE_NAME).fetchall()}
    if any(column not in values for column in coded):
        pytest.fail(INSERT_NEEDS_CODE, pytrace=False)
    placeholders = {"int": 0, "bit": 0, "decimal": 0, "datetime2": datetime(1900, 1, 1),
                    "uniqueidentifier": str(uuid.uuid4())}
    row = {c: placeholders.get(t, "FAKE") for c, t in cols} | values
    cur.execute(f"INSERT INTO {table} ({', '.join(row)}) OUTPUT INSERTED.{table}Id "
                f"VALUES ({', '.join('?' * len(row))})", *row.values())
    new_id = cur.fetchone()[0]
    cur.commit()
    return new_id


def _insert_device(cur, xrt_id, code, user):
    """Insert one Delivery Device row (a value table row, #270) under ``user`` and commit, so the writer can read it."""
    cur.execute(f"INSERT INTO {DEVICE_TABLE} ({XRT_ID}, {DEVICE_COLUMN}, HistoryUser) VALUES (?, ?, ?)",
                xrt_id, code, user)
    cur.commit()


def _device_codes(cur, xrt_id):
    """The current Delivery Device set of one XRT row, sorted."""
    return sorted(r[0] for r in cur.execute(
        f"SELECT {DEVICE_COLUMN} FROM {DEVICE_TABLE} WHERE {XRT_ID} = ?", xrt_id).fetchall())


def _device_history(cur, xrt_id):
    """``(code, HistoryUser, ValidFrom, ValidTo)`` of every history row of the XRT row's Delivery Device table, oldest
    period end first (then oldest start). Read from ``<value table>History`` directly: a stamp and DELETE in one
    transaction share the transaction's begin time, so the stamped row has ValidFrom = ValidTo, which every
    ``FOR SYSTEM_TIME`` form, ``ALL`` included, skips (spec D5)."""
    return [tuple(r) for r in cur.execute(
        f"SELECT {DEVICE_COLUMN}, HistoryUser, ValidFrom, ValidTo FROM {DEVICE_TABLE}History WHERE {XRT_ID} = ? "
        "ORDER BY ValidTo, ValidFrom", xrt_id).fetchall()]


def _assert_removed_by(history, code, user):
    """The last history row of ``code`` is the stamp of the writer that removed it (``user``), with a zero-length
    period; the row before it keeps the user the code was stored under (the seed's)."""
    rows = [row for row in history if row[0] == code]
    assert len(rows) >= 2, f"history of the removed code has {len(rows)} row(s)"
    _, stamped_user, valid_from, valid_to = rows[-1]
    assert stamped_user == user and valid_from == valid_to, "the remover's HistoryUser is not in the history"
    assert SEED_USER in {row[1] for row in rows[:-1]}, "the seeded user is not in the history"


def _ingest(monkeypatch, tmp_path, database, folder, tag):
    monkeypatch.setattr(MSSQLConnection, "create_connection", classmethod(lambda cls, _s: cls(_config(database))))
    out = tmp_path / f"{tag}.json"
    assert ingest_cli.main([str(folder), "--template", TEMPLATE, "--json-out", str(out)]) == 0
    return {p["plan_ordinal"]: p for p in json.loads(out.read_text())["plans"]}


def _rows(cur, sql, *params):
    return cur.execute(sql, *params).fetchall()


def test_tables_are_system_versioned(db):
    temporal = {r[0] for r in _rows(db, "SELECT name FROM sys.tables WHERE temporal_type = 2")}
    assert set(WRITER_TABLES) <= temporal
    assert {DEVICE_TABLE, RACE_TABLE} <= temporal  # a value table is system-versioned like every generated table


@pytest.fixture(scope="module")
def value_tables():
    """The value tables of the 2026 schema as the DDL builds them (``create_model(clean=False)``, phi_allowed), by
    name."""
    model = create_model(SCHEMA, clean=False)
    return {creator.table_name: creator for creator in value_table_creators(model, SupportedSQLServers.MSSQL, True)}


@pytest.mark.parametrize("parent, column", [(XRT, DEVICE_COLUMN),
                                            (o3_probes.CODED_FK_PARENT_TABLE, o3_probes.RACE_COLUMN)])
def test_a_multi_coded_attribute_is_a_value_table_with_its_two_foreign_keys(db, value_tables, parent, column):
    """#270 D3 on SQL Server: the column left the parent; the value table is system-versioned with its history table,
    has the parent id (INT NOT NULL) and the code (varchar(32) NOT NULL), PK_<table> over both, and exactly two NO
    ACTION
    foreign keys, to the parent and to StandardValuesLookup(NumericCode), named by the shared name functions."""
    table = value_table_name(parent, column)
    creator = value_tables[table]
    parent_id = creator.parent_id_column
    assert (creator.parent_table_name, creator.column_name) == (parent, column)
    assert _rows(db, "SELECT COL_LENGTH(?, ?)", parent, column)[0][0] is None  # no parent column
    assert [tuple(r) for r in _rows(
        db, "SELECT t.temporal_type, h.name FROM sys.tables t JOIN sys.tables h ON h.object_id = t.history_table_id "
            "WHERE t.name = ?", table)] == [(2, f"{table}History")]
    assert [tuple(r) for r in _rows(
        db, "SELECT c.name, ty.name, c.is_nullable FROM sys.columns c "
            "JOIN sys.types ty ON ty.user_type_id = c.user_type_id "
            "WHERE c.object_id = OBJECT_ID(?) AND c.generated_always_type = 0 ORDER BY c.column_id", table)] == [
        (parent_id, "int", 0), (column, "varchar", 0), ("HistoryUser", "varchar", 0)]
    assert [r[0] for r in _rows(db, "SELECT name FROM sys.key_constraints WHERE parent_object_id = OBJECT_ID(?) "
                                    "AND type = 'PK'", table)] == [creator.primary_key_name]
    assert [tuple(r) for r in _rows(
        db, "SELECT i.name, c.name FROM sys.indexes i JOIN sys.index_columns ic ON ic.object_id = i.object_id "
            "AND ic.index_id = i.index_id JOIN sys.columns c ON c.object_id = ic.object_id "
            "AND c.column_id = ic.column_id WHERE i.object_id = OBJECT_ID(?) AND i.is_primary_key = 1 "
            "ORDER BY ic.key_ordinal", table)] == [(creator.primary_key_name, parent_id), (creator.primary_key_name,
            column)]
    fks = {r[0]: tuple(r[1:]) for r in _rows(
        db, "SELECT fk.name, rt.name, fk.delete_referential_action, fk.update_referential_action, pc.name, rc.name "
            "FROM sys.foreign_keys fk JOIN sys.tables rt ON rt.object_id = fk.referenced_object_id "
            "JOIN sys.foreign_key_columns k ON k.constraint_object_id = fk.object_id "
            "JOIN sys.columns pc ON pc.object_id = k.parent_object_id AND pc.column_id = k.parent_column_id "
            "JOIN sys.columns rc ON rc.object_id = k.referenced_object_id AND rc.column_id = k.referenced_column_id "
            "WHERE fk.parent_object_id = OBJECT_ID(?)", table)}
    assert fks == {
        parent_foreign_key_name(table, parent, SupportedSQLServers.MSSQL): (parent, 0, 0, parent_id, parent_id),
        coded_foreign_key_name(table, column, SupportedSQLServers.MSSQL): (
            o3_probes.LOOKUP_TABLE_NAME, 0, 0, column, o3_probes.LOOKUP_KEY_COLUMN)}


def test_schema_version_row(db):
    (row,) = _rows(db, "SELECT SchemaFile, BuildFlags FROM O3SchemaVersion")
    assert row.SchemaFile == os.path.basename(SCHEMA)
    assert row.BuildFlags == canonical_build_flags(phi_allowed=True) == "include_lookup,phi_allowed"  # lookup always


def test_every_coded_column_references_the_lookup(db):
    """The rebuilt database holds the lookup and one FK per coded column, named as the DDL names it."""
    assert _rows(db, "SELECT COUNT(*) FROM StandardValuesLookup")[0][0] > 1000
    fks = _rows(db, "SELECT pt.name, pc.name, fk.name FROM sys.foreign_keys fk "
                    "JOIN sys.tables pt ON pt.object_id = fk.parent_object_id "
                    "JOIN sys.foreign_key_columns k ON k.constraint_object_id = fk.object_id "
                    "JOIN sys.columns pc ON pc.object_id = k.parent_object_id AND pc.column_id = k.parent_column_id "
                    "WHERE fk.referenced_object_id = OBJECT_ID('StandardValuesLookup')")
    found = {tuple(r) for r in fks}
    assert len(found) == len(fks) > 200  # one per column
    for table, column in WRITTEN_CODED:
        assert (table, column, coded_foreign_key_name(table, column, SupportedSQLServers.MSSQL)) in found


def _insert_patient(cur, sex_at_birth):
    """Try one Patient row with ``sex_at_birth`` and roll it back; raises what the server raises."""
    try:
        cur.execute("INSERT INTO Patient (MRN, PatIDS, SexAtBirthId, HistoryUser) VALUES (?, ?, ?, ?)",
                    MRN, "FAKE", sex_at_birth, "FAKE")
    finally:
        cur.rollback()


def test_a_value_name_in_a_coded_column_is_rejected_by_the_foreign_key(db):
    """#253: Patient.SexAtBirthId stores the lookup code; the value name 'Male' is refused, the code is accepted."""
    male = _code("Patient_SexAtBirth", "Male")
    assert O3_CODE.match(male)
    _insert_patient(db, male)
    with pytest.raises(pyodbc.IntegrityError):
        _insert_patient(db, "Male")
    assert _rows(db, "SELECT COUNT(*) FROM Patient WHERE SexAtBirthId = ?", male)[0][0] == 0  # nothing was kept


def _writer(database):
    return O3Writer(lambda: MSSQLConnection(_config(database)).connection(), TEMPLATE)


def test_schema_refusal_is_none_on_the_rebuilt_database(database):
    """The version row has the packaged SHA, Patient and the lookup are visible, and the NumericCode FK exists."""
    assert _writer(database).schema_refusal() is None


def test_schema_refusal_is_the_coded_fk_message_without_the_coded_foreign_key(database_without_coded_foreign_keys):
    """That database passes the version and visibility steps and fails only the coded-FK step."""
    assert _writer(database_without_coded_foreign_keys).schema_refusal() == o3_probes.MSG_CODED_FK


def test_a_login_with_no_permission_on_the_lookup_gets_the_not_visible_message(database):
    """#258: a SQL login that can read O3SchemaVersion and Patient but has nothing on StandardValuesLookup gets
    OBJECT_ID NULL for the lookup. The writer's probe says so, naming the table, and not that the database was built
    before coded columns stored O3 codes. Once the lookup is granted, the same holds for the Patient Race value table
    (#270 AC15): Patient and the lookup are visible, Patient_Race is not, and the message names Patient_Race. It passes
    once the login is granted SELECT on Patient_Race too."""
    login = f"FAKE_py_o3_it_{uuid.uuid4().hex[:8]}"
    password = f"FAKE_{uuid.uuid4().hex}Aa1!"
    master = MSSQLConnection(_config("master")).connection()
    master.autocommit = True
    admin = None
    login_created = user_created = False
    try:
        master.cursor().execute(f"CREATE LOGIN [{login}] WITH PASSWORD = N'{password}', CHECK_POLICY = OFF")
        login_created = True
        admin = MSSQLConnection(_config(database)).connection()
        admin.autocommit = True
        admin.cursor().execute(f"CREATE USER [{login}] FOR LOGIN [{login}]")
        user_created = True
        admin.cursor().execute(f"GRANT SELECT ON dbo.O3SchemaVersion TO [{login}]")
        admin.cursor().execute(f"GRANT SELECT ON dbo.Patient TO [{login}]")  # no role, nothing on the lookup
        restricted = O3Writer(
            lambda: MSSQLConnection(_config(database) | {"USERID": login, "PASSWORD": password}).connection(),
            TEMPLATE)

        assert restricted.schema_refusal() == o3_probes.MSG_NOT_VISIBLE.format(table="StandardValuesLookup")

        admin.cursor().execute(f"GRANT SELECT ON dbo.StandardValuesLookup TO [{login}]")
        # AC15: Patient and the lookup are granted, Patient_Race is not: the grant message, naming the value table
        # (not the rebuild message, which a missing grant must not be mistaken for)
        assert restricted.schema_refusal() == o3_probes.MSG_NOT_VISIBLE.format(table=o3_probes.RACE_VALUE_TABLE)
        assert restricted.schema_refusal() != o3_probes.MSG_PRE_270

        admin.cursor().execute(f"GRANT SELECT ON dbo.{o3_probes.RACE_VALUE_TABLE} TO [{login}]")  # positive control
        assert restricted.schema_refusal() is None
    finally:
        try:
            if user_created:
                with contextlib.suppress(pyodbc.Error):
                    admin.cursor().execute(f"DROP USER [{login}]")
            if admin is not None:
                admin.close()
        finally:
            try:
                if login_created:
                    _drop_login(master, login)
            finally:
                master.close()


def test_factory_connection_is_not_autocommit(database):
    conn = MSSQLConnection(_config(database)).connection()
    assert conn.autocommit is False  # a mid-plan failure must not leave the deletes committed
    conn.close()


@pytest.mark.parametrize("password", ["SYNTHETIC;Pw{1}}=x}", "{SYNTHETIC;Encrypt=no}"])
def test_connection_escapes_special_character_password(password):
    """#51: a SQL login whose password holds ';', '{', '}' and '=' connects through MSSQLConnection. The second
    password is wrapped in braces itself, which must be read as part of the password (values are literal)."""
    login = f"py_o3_it_{uuid.uuid4().hex[:8]}"
    escaped = password.replace("'", "''")
    master = MSSQLConnection(_config("master")).connection()
    master.autocommit = True
    master.cursor().execute(f"CREATE LOGIN [{login}] WITH PASSWORD = N'{escaped}', CHECK_POLICY = OFF")
    try:
        conn = MSSQLConnection(_config("master") | {"USERID": login, "PASSWORD": password}).connection()
        try:
            assert conn.cursor().execute("SELECT SUSER_SNAME()").fetchval() == login
        finally:
            conn.close()
    finally:
        try:
            _drop_login(master, login)
        finally:
            master.close()


def _generation(cur, plan_id):
    """The ids of the plan's DVH, metric and structure set rows, and the history row counts of its tables."""
    ids = {t: sorted(r[0] for r in _rows(cur, f"SELECT {t}Id FROM {t} WHERE RTTreatedPlanId = ?", plan_id))
           for t in ("DVHCurve", "DVHMetric", "RTPlanningStructureSet")}
    return ids | {f"{t}History": _rows(cur, f"SELECT COUNT(*) FROM {t}History WHERE RTTreatedPlanId = ?", plan_id)[0][0]
                  for t in (*ids, "RTTreatedPlan")}


def test_writer_end_to_end_and_rerun(db, database, tmp_path, monkeypatch, caplog):
    caplog.set_level(logging.INFO)
    folder = tmp_path / "in"
    plans = {n: _good_plan(folder, number=n) for n in (1, 2)}
    device_map = tmp_path / "devices.json"
    device_map.write_text(json.dumps({"SYNTHETIC_LINAC": "Linac"}))
    monkeypatch.setattr(coded_values, "DELIVERY_DEVICE_MAP_PATH", device_map)

    patient = _insert(db, "Patient", MRN=MRN)
    course = _insert(db, "RTCourse", PatientId=patient)
    plan_ids = {n: _insert(db, "RTTreatedPlan", RTCourseId=course, DicomPlanUID=p.plan.sop_instance_uid)
                for n, p in plans.items()}
    # plan 2: no EBRT row. Plan 1 starts on another real device code, stored in the value table under a FAKE_ user,
    # which the writer then replaces with Linac's (stamp and DELETE of the other code, then INSERT, D5 and #272 CR-2)
    other_device = _code(coded_values.DELIVERY_DEVICE_ATTRIBUTE, "Ring Linac")
    linac = _code(coded_values.DELIVERY_DEVICE_ATTRIBUTE, "Linac")
    xrt_id = _insert(db, "RTTreatedPlanDetailsXRT", RTTreatedPlanId=plan_ids[1])
    _insert_device(db, xrt_id, other_device, SEED_USER)
    assert _device_codes(db, xrt_id) == [other_device] and _device_history(db, xrt_id) == []
    history_after_first = None
    ingested = {}  # run -> plan number -> the rows' ids and history counts

    # the second run finds everything unchanged; before the third a metric, a structure and a plan column of plan 1 are
    # altered, so that run replaces plan 1's rows (FK delete order on real tables) and leaves plan 2's alone
    for run in ("first", "second", "third"):
        caplog.clear()
        if run == "third":
            db.commit()  # ends the read transaction: it began before the ingest wrote these rows (error 13535)
            db.execute("UPDATE DVHMetric SET Value = Value + 1 WHERE RTTreatedPlanId = ?", plan_ids[1])
            db.execute("UPDATE RTPlanningStructureSet SET Name = 'FAKE_altered' WHERE RTTreatedPlanId = ?", plan_ids[1])
            db.execute("UPDATE RTTreatedPlan SET DicomDoseUID = 'FAKE_altered' WHERE RTTreatedPlanId = ?", plan_ids[1])
            db.commit()
            ingested["altered"] = {n: _generation(db, pid) for n, pid in plan_ids.items()}
        result = _ingest(monkeypatch, tmp_path, database, folder, run)
        messages = [r.getMessage() for r in caplog.records]
        assert sum(m.endswith(": written (ok)") for m in messages) == 2, messages
        # rowcount == 0 on a missing EBRT row only warns (plan 2 has none)
        assert sum("no EBRT row for plan, skipped" in m for m in messages) == 1, messages

        # the set is {Linac} in the value table (the one XRT row; nothing is written to the parent for it), and the
        # code the writer inserted carries its own HistoryUser
        assert _device_codes(db, xrt_id) == [linac]
        assert _rows(db, f"SELECT HistoryUser FROM {DEVICE_TABLE} WHERE {XRT_ID} = ?", xrt_id)[0][0] == \
            coded_values.HISTORY_USER
        assert _rows(db, f"SELECT COUNT(*) FROM {DEVICE_TABLE}")[0][0] == 1  # plan 2 has no XRT row: nothing for it
        history = _device_history(db, xrt_id)
        _assert_removed_by(history, other_device, coded_values.HISTORY_USER)
        assert not [row for row in history if row[0] == linac]  # the code that stayed has no history
        if history_after_first is None:
            history_after_first = history
            # FOR SYSTEM_TIME ALL returns the removed code's earlier versions but skips the remover's zero-length
            # stamp row (every FOR SYSTEM_TIME form does); only DeliveryDeviceHistory shows the remover
            seen = {tuple(r) for r in _rows(db, f"SELECT HistoryUser, ValidFrom, ValidTo FROM {DEVICE_TABLE} "
                                                f"FOR SYSTEM_TIME ALL WHERE {XRT_ID} = ? AND {DEVICE_COLUMN} = ?",
                                            xrt_id, other_device)}
            assert seen == {(u, f, t) for c, u, f, t in history if c == other_device and f < t}
            assert SEED_USER in {u for u, _, _ in seen}
        else:  # an equal set is left untouched: no INSERT, stamp or DELETE, so no new history row
            assert history == history_after_first
        # both synthetic plans share geometry and dose, so their computed slots are identical
        slots, other = (p["slots"] for p in result.values())
        assert slots == other
        for n, pid in plan_ids.items():
            dose = dcmread(plans[n].dose.path)
            (plan_row,) = _rows(db, "SELECT DicomDoseUID, DoseCalculationVoxelSize, PatientPositionId, "
                                    "DicomStructureSetUID "
                                    "FROM RTTreatedPlan WHERE RTTreatedPlanId = ?", pid)
            assert plan_row.DicomDoseUID == plans[n].dose.sop_instance_uid
            assert float(plan_row.DoseCalculationVoxelSize) == pytest.approx(sum(dose.PixelSpacing) / 2, abs=1e-8)
            assert plan_row.PatientPositionId == _code(coded_values.PATIENT_POSITION_ATTRIBUTE, "Supine")  # default HFS
            assert plan_row.DicomStructureSetUID == plans[n].struct.sop_instance_uid
            # OUTPUT INSERTED ids: one structure set, its structures point at it
            (set_id,) = [r[0] for r in _rows(db, "SELECT RTPlanningStructureSetId FROM RTPlanningStructureSet "
                                                 "WHERE RTTreatedPlanId = ?", pid)]
            # Name = template group (Bladder for its alias, Rectum twice) or the ROI name (unmatched, Rx PTV);
            # LocInstName = ROI name
            # TypeId = the code of the O3 structure type of the ROI's interpreted type (PTV: Target, the rest ORGAN)
            target = _code(coded_values.STRUCTURE_TYPE_ATTRIBUTE, "Target")
            oar = _code(coded_values.STRUCTURE_TYPE_ATTRIBUTE, "Organ At Risk")
            structures = _rows(db, "SELECT Name, LocInstName, TypeId FROM RTPlanningStructure "
                                   "WHERE RTPlanningStructureSetId = ?", set_id)
            assert sorted(tuple(r) for r in structures) == sorted([
                ("Bladder", ROI_BLADDER, oar), ("Rectum", "Rectum", oar), ("Rectum", "Rectum1", oar),
                (ROI_UNMATCHED, ROI_UNMATCHED, oar), (ROI_PTV, ROI_PTV, target)])
            curves = _rows(db, "SELECT DVHCurveId, StructureName, Volume, MinDose, MaxDose, MeanDose, STDevDose, "
                               "MedianDose, CumulativeDVH, DoseUnitsId FROM DVHCurve WHERE RTTreatedPlanId = ?", pid)
            assert len(curves) == len(slots) == 4  # Rectum, Rectum #2, Bladder, Rx PTV; the unmatched ROI has none
            for slot in slots:
                (curve,) = [c for c in curves if c.StructureName == slot["slot_name"]]
                # bindings: floats into decimal(19,9), the long curve string into varchar(max)
                for col, key in (("Volume", "volume_cc"), ("MinDose", "min_dose"), ("MaxDose", "max_dose"),
                                 ("MeanDose", "mean_dose"), ("STDevDose", "stdev_dose"),
                                 ("MedianDose", "median_dose")):
                    assert float(getattr(curve, col)) == pytest.approx(slot[key], abs=1e-8), col
                assert curve.CumulativeDVH == slot["curve"] and len(slot["curve"]) > 8000  # past varchar(8000)
                assert curve.DoseUnitsId == _code(coded_values.DOSE_UNITS_ATTRIBUTE, coded_values.DOSE_UNITS)
                (side,) = _rows(db, "SELECT Template, ROIName, ROINumber, InGridFraction, TotalVolumeCC "
                                    "FROM DVHIngestSource WHERE DVHCurveId = ?", curve.DVHCurveId)
                assert (side.Template, side.ROIName, side.ROINumber) == (TEMPLATE, slot["roi_name"],
                                                                         slot["roi_number"])
                assert float(side.InGridFraction) == pytest.approx(slot["in_grid_fraction"], abs=1e-8)
                assert float(side.TotalVolumeCC) == pytest.approx(slot["total_volume_cc"], abs=1e-8)
                metric_rows = _rows(db, "SELECT Name, Value, ComparisonTypeId FROM DVHMetric "
                                        "WHERE RTTreatedPlanId = ? AND StructureName = ?", pid, slot["slot_name"])
                assert {r.ComparisonTypeId for r in metric_rows} == {
                    _code(coded_values.COMPARISON_TYPE_ATTRIBUTE, coded_values.COMPARISON_EQUAL)}
                metrics = {r.Name: r.Value for r in metric_rows}
                expected = {k: v for k, v in slot["metrics"].items() if v is not None}
                assert len(metric_rows) == len(expected) and metrics.keys() == expected.keys() and expected
                for k, v in expected.items():
                    assert float(metrics[k]) == pytest.approx(v, abs=1e-8), k
        ingested[run] = {n: _generation(db, pid) for n, pid in plan_ids.items()}
        # exactly one generation of rows after each run
        assert _rows(db, "SELECT COUNT(*) FROM DVHIngestSource")[0][0] == _rows(db, "SELECT COUNT(*) FROM DVHCurve")[0][0]
        assert _rows(db, "SELECT COUNT(*) FROM RTPlanningStructureSet")[0][0] == 2
        for table, column in WRITTEN_CODED:  # every coded value the writer stored is an O3 code, never a value name
            stored = [r[0] for r in _rows(db, f"SELECT {column} FROM {table} WHERE {column} IS NOT NULL")]
            assert stored and all(O3_CODE.match(value) for value in stored), (table, column)

    assert ingested["second"] == ingested["first"]  # same row ids, no history row
    assert ingested["third"][2] == ingested["first"][2]
    before, after = ingested["altered"][1], ingested["third"][1]
    assert not set(after["DVHCurve"]) & set(before["DVHCurve"])
    assert not set(after["RTPlanningStructureSet"]) & set(before["RTPlanningStructureSet"])
    assert after["RTTreatedPlanHistory"] == before["RTTreatedPlanHistory"] + 1


# --- a collation-equal stored code is replaced, not a primary key violation (#272 CR-2, AC3) ------------------------

# Spellings the database collation treats as the canonical code (case-insensitive; varchar '=' also ignores trailing
# spaces), which the writer's byte-for-byte comparison tells apart from it
COLLATION_EQUAL_SPELLINGS = {"lower": str.lower, "space": lambda code: code + " "}
CI_MACHINE = "SYNTHETIC_CI_LINAC"  # the machine name of the synthetic plans below (mapped to the Linac device)


def _assert_case_insensitive(cur):
    """The precondition: without a case-insensitive collation the seeded row would not collide with the wanted code,
    and the test below would prove nothing."""
    collation = _rows(cur, "SELECT CONVERT(varchar(128), DATABASEPROPERTYEX(DB_NAME(), 'Collation'))")[0][0]
    assert collation is not None and "_CI_" in collation, "the database collation is not case-insensitive"


@pytest.mark.parametrize("spelling", COLLATION_EQUAL_SPELLINGS)
def test_a_collation_equal_stored_device_code_is_replaced(db, database, spelling):
    """#272 CR-2 on SQL Server: the XRT row's Delivery Device value table holds the Linac code spelled lower-cased (or
    with one trailing space), seeded by a direct INSERT under a FAKE_ user. The database collation equates it with the
    canonical code, so an INSERT of the canonical code before the removal would hit ``PK_<value table>``. The write
    succeeds: the stored set is then the canonical code byte for byte (compared in Python and by DATALENGTH, never by a
    SQL ``=``), the seeded spelling is in ``<value table>History`` with the writer as its remover (ValidFrom =
    ValidTo), and a second write changes nothing in the value table. A fresh Patient, course, plan and XRT row per
    spelling, so nothing is cleaned up (the end-to-end test above counts the table's rows: these run after it)."""
    _assert_case_insensitive(db)
    linac = _code(coded_values.DELIVERY_DEVICE_ATTRIBUTE, "Linac")
    assert O3_CODE.match(linac)
    seeded = COLLATION_EQUAL_SPELLINGS[spelling](linac)
    assert seeded != linac and seeded.strip().lower() == linac.lower()  # differs byte for byte, equal to the collation

    tag = spelling.upper()
    mrn, plan_uid = f"SYNTHETIC_MRN_CI_{tag}", f"SYNTHETIC_UID_CI_{tag}"
    patient = _insert(db, "Patient", MRN=mrn)
    course = _insert(db, "RTCourse", PatientId=patient)
    plan = _insert(db, "RTTreatedPlan", RTCourseId=course, DicomPlanUID=plan_uid)
    xrt_id = _insert(db, "RTTreatedPlanDetailsXRT", RTTreatedPlanId=plan)
    _insert_device(db, xrt_id, seeded, SEED_USER)  # the lookup FK accepts it: equal to the code under the collation
    assert _device_codes(db, xrt_id) == [seeded] and _device_history(db, xrt_id) == []

    writer = O3Writer(lambda: MSSQLConnection(_config(database)).connection(), TEMPLATE, {CI_MACHINE: "Linac"})
    facts = PlanFacts(1, mrn, plan_uid, patient_position="HFS", machine_name=CI_MACHINE, dvh_status="skipped")
    for write in ("first", "second"):
        outcome = writer.write_plan(facts, [])
        assert (outcome.status, outcome.reasons) == (PlanStatus.PARTIAL, ["no structure set read", "dvh not written"])
        assert _device_codes(db, xrt_id) == [linac]  # byte for byte, as fetched into Python
        assert _rows(db, f"SELECT DATALENGTH({DEVICE_COLUMN}) FROM {DEVICE_TABLE} WHERE {XRT_ID} = ?",
                     xrt_id)[0][0] == len(linac)
        history = _device_history(db, xrt_id)
        _assert_removed_by(history, seeded, coded_values.HISTORY_USER)
        assert not [row for row in history if row[0] == linac]  # the code the writer inserted has no history
        current = [tuple(r) for r in _rows(
            db, f"SELECT HistoryUser, ValidFrom FROM {DEVICE_TABLE} WHERE {XRT_ID} = ?", xrt_id)]
        assert [user for user, _ in current] == [coded_values.HISTORY_USER]
        if write == "first":
            after_first = (history, current)
        else:  # an equal set is not written: no stamp, DELETE or INSERT, so no new history row and the same version
            assert (history, current) == after_first
