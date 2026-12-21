"""Issue #8 / task-09: run ``ingest-dicom`` (template ``Pelvis - Prostate``) against a real MSSQL O3 2026 database
built through the same workflow helpers as the CLI DDL.

The database holds StandardValuesLookup and one foreign key per coded column (#253): the coded ``...Id`` columns store
the O3 NumericCode, so the assertions below compare codes (``coded_values.code_for``), never value names.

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

from api.workflow import canonical_build_flags, coded_foreign_key_constraints, create_model, ddl_commands  # noqa: E402
from dicom_ingest import cli as ingest_cli  # noqa: E402
from dicom_ingest import coded_values  # noqa: E402
from dicom_ingest.o3_writer import O3Writer  # noqa: E402
from helpers.enums import SupportedSQLServers  # noqa: E402
from sql import o3_probes  # noqa: E402
from sql.connection.mssql import MSSQLConnection  # noqa: E402
from sql.data_model_to_sql.foreign_keys import coded_foreign_key_name  # noqa: E402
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
# the coded columns the writer fills, each with the attribute its code comes from (coded_values)
WRITTEN_CODED = (("RTTreatedPlan", "PatientPositionId"), ("RTTreatedPlanDetailsXRT", "DeliveryDeviceId"),
                 ("RTPlanningStructure", "TypeId"), ("DVHCurve", "DoseUnitsId"), ("DVHMetric", "ComparisonTypeId"))
O3_CODE = re.compile(r"O3_\d{7}_\d{5}\Z")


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
    before coded columns stored O3 codes; once the login is granted SELECT it passes."""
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

        admin.cursor().execute(f"GRANT SELECT ON dbo.StandardValuesLookup TO [{login}]")  # positive control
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
    # plan 2: no EBRT row. Plan 1 starts on another real device code, which the writer then replaces with Linac's
    other_device = _code(coded_values.DELIVERY_DEVICE_ATTRIBUTE, "Ring Linac")
    _insert(db, "RTTreatedPlanDetailsXRT", RTTreatedPlanId=plan_ids[1], DeliveryDeviceId=other_device)

    for run in ("first", "second"):  # the second run replaces the first: FK delete order on real tables
        caplog.clear()
        result = _ingest(monkeypatch, tmp_path, database, folder, run)
        messages = [r.getMessage() for r in caplog.records]
        assert sum(m.endswith(": written (ok)") for m in messages) == 2, messages
        # rowcount == 0 on a missing EBRT row only warns (plan 2 has none)
        assert sum("no EBRT row for plan, skipped" in m for m in messages) == 1, messages

        assert _rows(db, "SELECT DeliveryDeviceId FROM RTTreatedPlanDetailsXRT")[0][0] == _code(
            coded_values.DELIVERY_DEVICE_ATTRIBUTE, "Linac")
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
        # exactly one generation of rows after each run
        assert _rows(db, "SELECT COUNT(*) FROM DVHIngestSource")[0][0] == _rows(db, "SELECT COUNT(*) FROM DVHCurve")[0][0]
        assert _rows(db, "SELECT COUNT(*) FROM RTPlanningStructureSet")[0][0] == 2
        for table, column in WRITTEN_CODED:  # every coded value the writer stored is an O3 code, never a value name
            stored = [r[0] for r in _rows(db, f"SELECT {column} FROM {table} WHERE {column} IS NOT NULL")]
            assert stored and all(O3_CODE.match(value) for value in stored), (table, column)
