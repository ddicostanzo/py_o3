"""Issue #8 / task-09: run ``ingest-dicom`` (template ``Pelvis - Prostate``) against a real MSSQL O3 2026 database
built through the same workflow helpers as the CLI DDL.

Skipped unless PY_O3_IT_MSSQL_HOST / PY_O3_IT_MSSQL_PASSWORD are set; ``scripts/mssql_integration.sh``
sets them for an ephemeral SQL Server container. Synthetic data only.
"""
import contextlib
import json
import logging
import os
import time
import uuid
from datetime import datetime

import pytest
from pydicom import dcmread

pyodbc = pytest.importorskip("pyodbc", exc_type=ImportError)  # no libodbc on the host: skip, not error

from api.workflow import (  # noqa: E402
    create_model,
    create_tables,
    dvh_ingest_source_table,
    foreign_key_constraints,
    o3_schema_version_table,
)
from dicom_ingest import cli as ingest_cli  # noqa: E402
from dicom_ingest import coded_values  # noqa: E402
from helpers.enums import SupportedSQLServers  # noqa: E402
from sql.connection.mssql import MSSQLConnection  # noqa: E402
from tests.dicom_ingest_fixtures import DoseRef, RoiSpec, box_contours, build_plan_set, plane_centers  # noqa: E402
from tests.test_dicom_ingest_cli import MRN, ROI_PTV, _dose, pydicom_state  # noqa: E402,F401

HOST = os.environ.get("PY_O3_IT_MSSQL_HOST")
pytestmark = pytest.mark.skipif(not HOST, reason="needs PY_O3_IT_MSSQL_HOST (scripts/mssql_integration.sh)")

SCHEMA = "src/Resources/O3_20261106_Fixed.json"
TEMPLATE = "Pelvis - Prostate"
ROI_UNMATCHED = "SYNTHETIC_UNMATCHED"
ROI_BLADDER = "Bldr"  # a Bladder-group alias, so Name (group) differs from LocInstName (ROI) without a duplicate (#22)
WRITER_TABLES = ("Patient", "RTCourse", "RTTreatedPlan", "RTTreatedPlanDetailsXRT", "RTPlanningStructureSet",
                 "RTPlanningStructure", "DVHCurve", "DVHMetric", "DVHIngestSource")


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


@pytest.fixture(scope="module")
def database():
    """A fresh database per run, built from the same helpers as the CLI DDL (phi_allowed, no --clean)."""
    name = f"py_o3_it_{uuid.uuid4().hex[:8]}"
    master = MSSQLConnection(_config("master")).connection()
    master.autocommit = True
    master.cursor().execute(f"CREATE DATABASE {name}")
    master.close()
    sql = SupportedSQLServers.MSSQL
    model = create_model(SCHEMA, clean=False)
    conn = MSSQLConnection(_config(name)).connection()
    cur = conn.cursor()
    commands = [*create_tables(model, sql, True).values(), *foreign_key_constraints(model, sql),
                *dvh_ingest_source_table(sql), *o3_schema_version_table(SCHEMA, sql, "phi_allowed")]
    for command in commands:  # raises if any FK is rejected (ON UPDATE CASCADE used to hit Msg 1785)
        cur.execute(command)
    conn.commit()
    conn.close()
    return name  # no DROP: the target is a throwaway container


@pytest.fixture
def db(database):
    conn = MSSQLConnection(_config(database)).connection()
    yield conn.cursor()
    conn.close()


def _insert(cur, table, **values):
    """Insert one row, filling every other NOT NULL column with a placeholder; returns the new id."""
    cols = cur.execute(
        "SELECT c.name, t.name FROM sys.columns c JOIN sys.types t ON t.user_type_id = c.user_type_id "
        "WHERE c.object_id = OBJECT_ID(?) AND c.is_nullable = 0 AND c.is_identity = 0 "
        "AND c.generated_always_type = 0", table).fetchall()
    placeholders = {"int": 0, "bit": 0, "decimal": 0, "datetime2": datetime(1900, 1, 1),
                    "uniqueidentifier": str(uuid.uuid4())}
    row = {c: placeholders.get(t, "FAKE") for c, t in cols} | values
    cur.execute(f"INSERT INTO {table} ({', '.join(row)}) OUTPUT INSERTED.{table}Id "
                f"VALUES ({', '.join('?' * len(row))})", *row.values())
    new_id = cur.fetchone()[0]
    cur.commit()
    return new_id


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


def test_schema_version_row(db):
    (row,) = _rows(db, "SELECT SchemaFile, BuildFlags FROM O3SchemaVersion")
    assert row.SchemaFile == os.path.basename(SCHEMA)
    assert row.BuildFlags == "phi_allowed"  # the fixture builds with phi_allowed only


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


def _drop_login(master, login, attempts=20):
    """Drop a test login once its sessions are gone (#84).

    A closed connection's session can still be listed for a moment (or be held by a connection pool), and DROP LOGIN
    then fails with Msg 15434. End any listed session, tolerating one that ends between the SELECT and the KILL
    (Msg 6106), and retry the drop briefly.
    """
    cursor = master.cursor()
    for attempt in range(attempts):
        sessions = cursor.execute(
            "SELECT session_id FROM sys.dm_exec_sessions WHERE login_name = ?", login).fetchall()
        for (sid,) in sessions:
            with contextlib.suppress(pyodbc.Error):  # already ended (Msg 6106)
                cursor.execute(f"KILL {int(sid)}")
        try:
            cursor.execute(f"DROP LOGIN [{login}]")
            return
        except pyodbc.Error:
            if attempt == attempts - 1:
                raise
            time.sleep(0.25)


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
    _insert(db, "RTTreatedPlanDetailsXRT", RTTreatedPlanId=plan_ids[1], DeliveryDeviceId="FAKE")  # plan 2: none

    for run in ("first", "second"):  # the second run replaces the first: FK delete order on real tables
        caplog.clear()
        result = _ingest(monkeypatch, tmp_path, database, folder, run)
        messages = [r.getMessage() for r in caplog.records]
        assert sum(m.endswith(": written (ok)") for m in messages) == 2, messages
        # rowcount == 0 on a missing EBRT row only warns (plan 2 has none)
        assert sum("no EBRT row for plan, skipped" in m for m in messages) == 1, messages

        assert _rows(db, "SELECT DeliveryDeviceId FROM RTTreatedPlanDetailsXRT")[0][0] == "Linac"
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
            assert plan_row.PatientPositionId == "Supine"  # fixture default HFS
            assert plan_row.DicomStructureSetUID == plans[n].struct.sop_instance_uid
            # OUTPUT INSERTED ids: one structure set, its structures point at it
            (set_id,) = [r[0] for r in _rows(db, "SELECT RTPlanningStructureSetId FROM RTPlanningStructureSet "
                                                 "WHERE RTTreatedPlanId = ?", pid)]
            # Name = template group (Bladder for its alias, Rectum twice) or the ROI name (unmatched, Rx PTV);
            # LocInstName = ROI name
            structures = _rows(db, "SELECT Name, LocInstName FROM RTPlanningStructure "
                                   "WHERE RTPlanningStructureSetId = ?", set_id)
            assert sorted(tuple(r) for r in structures) == sorted([
                ("Bladder", ROI_BLADDER), ("Rectum", "Rectum"), ("Rectum", "Rectum1"),
                (ROI_UNMATCHED, ROI_UNMATCHED), (ROI_PTV, ROI_PTV)])
            curves = _rows(db, "SELECT DVHCurveId, StructureName, Volume, MinDose, MaxDose, MeanDose, STDevDose, "
                               "MedianDose, CumulativeDVH FROM DVHCurve WHERE RTTreatedPlanId = ?", pid)
            assert len(curves) == len(slots) == 4  # Rectum, Rectum #2, Bladder, Rx PTV; the unmatched ROI has none
            for slot in slots:
                (curve,) = [c for c in curves if c.StructureName == slot["slot_name"]]
                # bindings: floats into decimal(19,9), the long curve string into varchar(max)
                for col, key in (("Volume", "volume_cc"), ("MinDose", "min_dose"), ("MaxDose", "max_dose"),
                                 ("MeanDose", "mean_dose"), ("STDevDose", "stdev_dose"),
                                 ("MedianDose", "median_dose")):
                    assert float(getattr(curve, col)) == pytest.approx(slot[key], abs=1e-8), col
                assert curve.CumulativeDVH == slot["curve"] and len(slot["curve"]) > 8000  # past varchar(8000)
                (side,) = _rows(db, "SELECT Template, ROIName, ROINumber, InGridFraction, TotalVolumeCC "
                                    "FROM DVHIngestSource WHERE DVHCurveId = ?", curve.DVHCurveId)
                assert (side.Template, side.ROIName, side.ROINumber) == (TEMPLATE, slot["roi_name"],
                                                                         slot["roi_number"])
                assert float(side.InGridFraction) == pytest.approx(slot["in_grid_fraction"], abs=1e-8)
                assert float(side.TotalVolumeCC) == pytest.approx(slot["total_volume_cc"], abs=1e-8)
                metric_rows = _rows(db, "SELECT Name, Value, ComparisonTypeId FROM DVHMetric "
                                        "WHERE RTTreatedPlanId = ? AND StructureName = ?", pid, slot["slot_name"])
                assert {r.ComparisonTypeId for r in metric_rows} == {"="}
                metrics = {r.Name: r.Value for r in metric_rows}
                expected = {k: v for k, v in slot["metrics"].items() if v is not None}
                assert len(metric_rows) == len(expected) and metrics.keys() == expected.keys() and expected
                for k, v in expected.items():
                    assert float(metrics[k]) == pytest.approx(v, abs=1e-8), k
        # exactly one generation of rows after each run
        assert _rows(db, "SELECT COUNT(*) FROM DVHIngestSource")[0][0] == _rows(db, "SELECT COUNT(*) FROM DVHCurve")[0][0]
        assert _rows(db, "SELECT COUNT(*) FROM RTPlanningStructureSet")[0][0] == 2
