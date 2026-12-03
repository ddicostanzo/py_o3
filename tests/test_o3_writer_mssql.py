"""Issue #8: run ``ingest-dicom`` against a real MSSQL O3 database built from the generated DDL.

Skipped unless PY_O3_IT_MSSQL_HOST / PY_O3_IT_MSSQL_PASSWORD are set; ``scripts/mssql_integration.sh``
sets them for an ephemeral SQL Server container. Synthetic data only.
"""
import json
import logging
import os
import uuid
from datetime import datetime

import pytest
from pydicom import dcmread

pyodbc = pytest.importorskip("pyodbc", exc_type=ImportError)  # no libodbc on the host: skip, not error

from api.workflow import create_model, create_tables, dvh_ingest_source_table, foreign_key_constraints  # noqa: E402
from dicom_ingest import cli as ingest_cli  # noqa: E402
from dicom_ingest import coded_values  # noqa: E402
from helpers.enums import SupportedSQLServers  # noqa: E402
from sql.connection.mssql import MSSQLConnection  # noqa: E402
from tests.test_dicom_ingest_cli import MRN, _good_plan, pydicom_state  # noqa: E402,F401

HOST = os.environ.get("PY_O3_IT_MSSQL_HOST")
pytestmark = pytest.mark.skipif(not HOST, reason="needs PY_O3_IT_MSSQL_HOST (scripts/mssql_integration.sh)")

SCHEMA = "src/Resources/O3_20250128_Fixed.json"
WRITER_TABLES = ("Patient", "RTCourse", "RTTreatedPlan", "RTTreatedPlanDetailsXRT", "RTPlanningStructureSet",
                 "RTPlanningStructure", "DVHCurve", "DVHMetric", "DVHIngestSource")

def _config(database):
    return {"DRIVER": "{ODBC Driver 18 for SQL Server}", "SERVER": HOST, "DATABASE": database, "SCHEMA": "dbo",
            "AUTH": "SQL", "USERID": "sa", "PASSWORD": os.environ.get("PY_O3_IT_MSSQL_PASSWORD", ""),
            "ENCRYPT": "yes", "TRUSTSERVERCERTIFICATE": "yes"}  # self-signed cert in the throwaway container


@pytest.fixture(scope="module")
def database():
    """A fresh database per run, built from the same DDL the CLI prints (AC12: phi_allowed, no --clean)."""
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
                *dvh_ingest_source_table(sql)]
    for command in commands:
        cur.execute(command)
    conn.commit()
    # every generated FK loads (ON UPDATE CASCADE used to fail two of them with Msg 1785)
    assert cur.execute("SELECT COUNT(*) FROM sys.foreign_keys").fetchone()[0] == \
        sum(c.count("FOREIGN KEY") for c in commands)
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
    placeholders = {"int": 0, "bit": 0, "decimal": 0, "datetime2": datetime(1900, 1, 1)}
    row = {c: placeholders.get(t, "FAKE") for c, t in cols} | values
    cur.execute(f"INSERT INTO {table} ({', '.join(row)}) OUTPUT INSERTED.{table}Id "
                f"VALUES ({', '.join('?' * len(row))})", *row.values())
    new_id = cur.fetchone()[0]
    cur.commit()
    return new_id


def _ingest(monkeypatch, tmp_path, database, folder, tag):
    monkeypatch.setattr(MSSQLConnection, "create_connection", classmethod(lambda cls, _s: cls(_config(database))))
    out = tmp_path / f"{tag}.json"
    assert ingest_cli.main([str(folder), "--template", "Default", "--json-out", str(out)]) == 0
    return {p["plan_ordinal"]: p for p in json.loads(out.read_text())["plans"]}


def _rows(cur, sql, *params):
    return cur.execute(sql, *params).fetchall()


def test_tables_are_system_versioned(db):
    temporal = {r[0] for r in _rows(db, "SELECT name FROM sys.tables WHERE temporal_type = 2")}
    assert set(WRITER_TABLES) <= temporal


def test_factory_connection_is_not_autocommit(database):
    conn = MSSQLConnection(_config(database)).connection()
    assert conn.autocommit is False  # a mid-plan failure must not leave the deletes committed
    conn.close()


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
            (plan_row,) = _rows(db, "SELECT DicomDoseUID, DoseCalculationVoxelSize, PatientPositionId "
                                    "FROM RTTreatedPlan WHERE RTTreatedPlanId = ?", pid)
            assert plan_row.DicomDoseUID == plans[n].dose.sop_instance_uid
            assert float(plan_row.DoseCalculationVoxelSize) == pytest.approx(sum(dose.PixelSpacing) / 2, abs=1e-8)
            assert plan_row.PatientPositionId == "Supine"  # fixture default HFS
            # OUTPUT INSERTED ids: one structure set, its structures point at it
            (set_id,) = [r[0] for r in _rows(db, "SELECT RTPlanningStructureSetId FROM RTPlanningStructureSet "
                                                 "WHERE RTTreatedPlanId = ?", pid)]
            assert _rows(db, "SELECT COUNT(*) FROM RTPlanningStructure WHERE RTPlanningStructureSetId = ?",
                         set_id)[0][0] == 2
            curves = _rows(db, "SELECT DVHCurveId, StructureName, Volume, MinDose, MaxDose, MeanDose, STDevDose, "
                               "MedianDose, CummulativeDVH FROM DVHCurve WHERE RTTreatedPlanId = ?", pid)
            assert len(curves) == len(slots) >= 1
            for slot in slots:
                (curve,) = [c for c in curves if c.StructureName == slot["slot_name"]]
                # bindings: floats into decimal(19,9), the long curve string into varchar(max)
                for col, key in (("Volume", "volume_cc"), ("MinDose", "min_dose"), ("MaxDose", "max_dose"),
                                 ("MeanDose", "mean_dose"), ("STDevDose", "stdev_dose"),
                                 ("MedianDose", "median_dose")):
                    assert float(getattr(curve, col)) == pytest.approx(slot[key], abs=1e-8), col
                assert curve.CummulativeDVH == slot["curve"] and len(slot["curve"]) > 8000  # past varchar(8000)
                (side,) = _rows(db, "SELECT Template, ROIName, ROINumber, InGridFraction, TotalVolumeCC "
                                    "FROM DVHIngestSource WHERE DVHCurveId = ?", curve.DVHCurveId)
                assert (side.Template, side.ROIName, side.ROINumber) == ("Default", slot["roi_name"],
                                                                         slot["roi_number"])
                assert float(side.InGridFraction) == pytest.approx(slot["in_grid_fraction"], abs=1e-8)
                assert float(side.TotalVolumeCC) == pytest.approx(slot["total_volume_cc"], abs=1e-8)
                metric_rows = _rows(db, "SELECT Name, Value FROM DVHMetric WHERE RTTreatedPlanId = ? "
                                        "AND StructureName = ?", pid, slot["slot_name"])
                metrics = dict(metric_rows)
                expected = {k: v for k, v in slot["metrics"].items() if v is not None}
                assert len(metric_rows) == len(expected) and metrics.keys() == expected.keys() and expected
                for k, v in expected.items():
                    assert float(metrics[k]) == pytest.approx(v, abs=1e-8), k
        # exactly one generation of rows after each run
        assert _rows(db, "SELECT COUNT(*) FROM DVHIngestSource")[0][0] == _rows(db, "SELECT COUNT(*) FROM DVHCurve")[0][0]
        assert _rows(db, "SELECT COUNT(*) FROM RTPlanningStructureSet")[0][0] == 2
