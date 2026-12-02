"""Tests for the DICOM-ingest O3 writer, coded values and the DVHIngestSource DDL.

The writer runs against a recording fake connection; no database or ODBC driver is needed.
All data is synthetic.
"""
import json
import logging
import re
from pathlib import Path

import pytest

from api.workflow import create_model, dvh_ingest_source_table
from dicom_ingest import coded_values
from dicom_ingest.coded_values import (
    DELIVERY_DEVICES,
    DeliveryDeviceMapError,
    load_delivery_device_map,
    position_to_o3,
    structure_type_to_o3,
)
from dicom_ingest.models import (
    PlanFacts,
    PlanStatus,
    RoiFacts,
    SlotResult,
    StructureSetFacts,
)
from dicom_ingest.o3_writer import O3Writer
from helpers.enums import SupportedSQLServers
from sql.data_model_to_sql.table_generator import KeyElementTableCreator

O3_JSON = Path(__file__).resolve().parent.parent / "src" / "Resources" / "O3_20250128_Fixed.json"
MRN = "FAKE_MRN_0001"
PLAN_UID = "FAKE_PLAN_UID"
DOSE_UID = "FAKE_DOSE_UID"
RS_UID = "FAKE_RS_UID"
ROI_NAME = "FAKE_ROI_NAME"
EXC_TEXT = "FAKE_SECRET_EXCEPTION_TEXT"


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self._rows = []
        self.rowcount = 1

    def execute(self, sql, *params):
        self.conn.events.append(("execute", sql, params))
        for key, exc in self.conn.raise_on:
            if key in sql:
                raise exc
        self.rowcount = self.conn.rowcount
        if "OUTPUT INSERTED" in sql:
            self.conn.next_id += 1
            self._rows = [(self.conn.next_id,)]
        else:
            self._rows = next((rows for key, rows in self.conn.script if key in sql), [])

    def fetchall(self):
        return list(self._rows)

    def fetchone(self):
        return self._rows[0] if self._rows else None


class FakeConnection:
    def __init__(self, patients=((7,),), plans=((11, 7),), rowcount=1, raise_on=()):
        self.script = [("FROM Patient", list(patients)), ("FROM RTTreatedPlan p", list(plans))]
        self.rowcount = rowcount
        self.raise_on = list(raise_on)
        self.next_id = 100
        self.events = []

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.events.append(("commit",))

    def rollback(self):
        self.events.append(("rollback",))

    def close(self):
        self.events.append(("close",))

    @property
    def statements(self):
        return [e for e in self.events if e[0] == "execute"]

    @property
    def writes(self):
        return [e for e in self.statements if not e[1].lstrip().upper().startswith("SELECT")]

    def kinds(self):
        return [e[0] for e in self.events if e[0] != "execute"]


class Factory:
    def __init__(self, **kw):
        self.kw = kw
        self.conns = []

    def __call__(self):
        conn = FakeConnection(**self.kw)
        self.conns.append(conn)
        return conn


def make_slot(name="PTV", roi_number=3, metrics=None, **kw):
    base = dict(slot_name=name, roi_name=ROI_NAME, roi_number=roi_number, group_name="PTV",
                min_dose=1.0, max_dose=9.0, mean_dose=5.0, stdev_dose=0.5, median_dose=5.0,
                in_grid_fraction=1.0, total_volume_cc=12.0, volume_cc=12.0,
                curve="0,100.0000;900,0.0000;",
                metrics={"D95%[cGy]": 4800.0} if metrics is None else metrics)
    base.update(kw)
    return SlotResult(**base)


def make_facts(**kw):
    base = dict(plan_ordinal=1, patient_id=MRN, rtplan_uid=PLAN_UID, rtdose_uid=DOSE_UID,
                dose_pixel_spacing=(2.0, 3.0), patient_position="HFS", machine_name="FAKE_MACHINE",
                structure_set=StructureSetFacts("FAKE_LABEL", RS_UID, [
                    RoiFacts(1, "FAKE_ROI_A", "PTV"), RoiFacts(2, "FAKE_ROI_B", "ORGAN"),
                    RoiFacts(3, "FAKE_ROI_C", None)]),
                dvh_status="ok")
    base.update(kw)
    return PlanFacts(**base)


def writer(factory, machine_map=None):
    return O3Writer(factory, "FAKE_TEMPLATE", {"FAKE_MACHINE": "Linac"} if machine_map is None else machine_map)


def run(facts=None, slots=None, machine_map=None, **conn_kw):
    factory = Factory(**conn_kw)
    outcome = writer(factory, machine_map).write_plan(facts or make_facts(), [make_slot()] if slots is None else slots)
    assert len(factory.conns) == 1
    return outcome, factory.conns[0]


def sql_starting(conn, prefix):
    return [e for e in conn.statements if e[1].startswith(prefix)]


# --- DDL -------------------------------------------------------------------------------------------------------

class TestDVHIngestSourceDDL:
    def test_mssql_ddl_has_columns_and_period(self):
        create, fk = dvh_ingest_source_table(SupportedSQLServers.MSSQL)
        assert create.startswith("CREATE TABLE DVHIngestSource")
        assert "DVHIngestSourceId INT IDENTITY(1, 1) NOT NULL PRIMARY KEY" in create
        for col in ("DVHCurveId int NOT NULL", "Template varchar(max) NOT NULL", "ROIName varchar(max) NOT NULL",
                    "ROINumber int NOT NULL", "InGridFraction decimal(19,9) NOT NULL",
                    "TotalVolumeCC decimal(19,9) NOT NULL", "HistoryUser varchar(max) NOT NULL"):
            assert col in create
        assert "ValidFrom datetime2 GENERATED ALWAYS AS ROW Start" in create
        assert "ValidTo datetime2 GENERATED ALWAYS AS ROW End" in create
        assert "PERIOD FOR SYSTEM_TIME(ValidFrom, ValidTo)" in create
        assert "SYSTEM_VERSIONING = ON" in create
        assert fk.startswith("ALTER TABLE DVHIngestSource ADD CONSTRAINT")
        assert "FOREIGN KEY (DVHCurveId) REFERENCES DVHCurve (DVHCurveId)" in fk

    def test_psql_ddl_builds(self):
        create, fk = dvh_ingest_source_table(SupportedSQLServers.PSQL)
        assert "DVHIngestSource" in create and "REFERENCES DVHCurve" in fk


# --- coded values ----------------------------------------------------------------------------------------------

class TestCodedValues:
    @pytest.mark.parametrize("code,value", [
        ("HFS", "Supine"), ("FFS", "Supine"), ("HFP", "Prone"), ("FFP", "Prone"),
        ("HFDL", "Decubitus"), ("HFDR", "Decubitus"), ("FFDL", "Decubitus"), ("FFDR", "Decubitus"),
        ("SITTING", None), (None, None), ("", None)])
    def test_position(self, code, value):
        assert position_to_o3(code) == value

    @pytest.mark.parametrize("roi_type,value", [
        ("PTV", "Target"), ("CTV", "Target"), ("GTV", "Target"), ("ITV", "Target"),
        ("ORGAN", "Organ At Risk"), ("AVOIDANCE", "Organ At Risk"),
        ("MARKER", "Image Guidance"), ("REGISTRATION", "Image Guidance"), ("ISOCENTER", "Image Guidance"),
        ("CONTROL", "Dose Tuning"), ("DOSE_REGION", "Dose Tuning"),
        ("EXTERNAL", None), ("", None), (None, None)])
    def test_structure_type(self, roi_type, value):
        assert structure_type_to_o3(roi_type) == value

    def test_shipped_map_is_empty_object(self):
        assert json.loads(coded_values.DELIVERY_DEVICE_MAP_PATH.read_text()) == {}
        assert load_delivery_device_map() == {}

    def test_map_loads_valid_and_rejects_unlisted_value(self, tmp_path):
        good = tmp_path / "good.json"
        good.write_text(json.dumps({"FAKE_MACHINE": "Linac"}))
        assert load_delivery_device_map(good) == {"FAKE_MACHINE": "Linac"}
        bad = tmp_path / "bad.json"
        bad.write_text(json.dumps({"FAKE_MACHINE": "Cyclotron"}))
        with pytest.raises(DeliveryDeviceMapError):
            load_delivery_device_map(bad)
        notdict = tmp_path / "list.json"
        notdict.write_text("[]")
        with pytest.raises(DeliveryDeviceMapError):
            load_delivery_device_map(notdict)

    def test_every_coded_constant_is_in_the_o3_standard_values(self):
        lists = {}
        for ke in json.loads(O3_JSON.read_text(encoding="utf-8-sig")):
            for attr in ke["list_attributes"]:
                lists[attr["StringCode"]] = {re.sub(r"\s*\{O3_[^}]*\}$", "", v)
                                             for v in attr.get("StandardValuesList") or []}
        assert set(coded_values.POSITION_MAP.values()) <= lists["RTTreatedPlan_PatientPosition"]
        assert set(coded_values.STRUCTURE_TYPE_MAP.values()) <= lists["RTPlanningStructure_Type"]
        assert coded_values.DOSE_UNITS in lists["DVHCurve_DoseUnits"]
        assert set(DELIVERY_DEVICES) <= lists["RTTreatedPlanDetailsXRT_DeliveryDevice"]
        assert {"Supine", "Prone", "Decubitus"} == set(coded_values.POSITION_MAP.values())
        assert {"Target", "Organ At Risk", "Image Guidance", "Dose Tuning"} == set(
            coded_values.STRUCTURE_TYPE_MAP.values())


# --- matching and refusal --------------------------------------------------------------------------------------

class TestMatchingRefusals:
    @pytest.mark.parametrize("conn_kw", [
        dict(patients=()),
        dict(patients=((7,), (8,))),
        dict(plans=()),
        dict(plans=((11, 7), (12, 7))),
        dict(plans=((11, 8),)),
    ], ids=["no-patient", "two-patients", "no-plan", "two-plans", "other-patient"])
    def test_refused_with_no_writes(self, conn_kw):
        outcome, conn = run(**conn_kw)
        assert outcome.status is PlanStatus.REFUSED
        assert conn.writes == []
        assert "commit" not in conn.kinds() and "rollback" in conn.kinds()

    def test_matching_selects_by_mrn_then_plan_uid_through_course(self):
        _, conn = run()
        first, second = conn.statements[0], conn.statements[1]
        assert "FROM Patient WHERE MRN = ?" in first[1] and first[2] == (MRN,)
        assert "JOIN RTCourse" in second[1] and "DicomPlanUID = ?" in second[1] and second[2] == (PLAN_UID,)

    def test_refusal_is_logged_without_identifiers(self, caplog):
        caplog.set_level(logging.DEBUG)
        run(patients=())
        assert any("plan #1: refused" in r.getMessage() for r in caplog.records)
        assert MRN not in caplog.text and PLAN_UID not in caplog.text


class TestTransaction:
    def test_one_connection_one_commit_all_parameterized(self):
        outcome, conn = run()
        assert outcome.status is PlanStatus.WRITTEN
        assert conn.kinds() == ["commit", "close"]
        for _, sql, params in conn.statements:
            assert sql.count("?") == len(params), sql
            for fake in (MRN, PLAN_UID, DOSE_UID, RS_UID, ROI_NAME, "FAKE_TEMPLATE", "FAKE_MACHINE", "FAKE_LABEL"):
                assert fake not in sql

    def test_exception_rolls_back_and_logs_only_class_name(self, caplog):
        caplog.set_level(logging.DEBUG)
        outcome, conn = run(raise_on=[("INSERT INTO DVHMetric", RuntimeError(EXC_TEXT))])
        assert outcome.status is PlanStatus.REFUSED
        assert outcome.reasons == ["RuntimeError"]
        assert conn.kinds() == ["rollback", "close"]
        assert EXC_TEXT not in caplog.text and "RuntimeError" in caplog.text

    def test_connection_failure_is_refused(self):
        def boom():
            raise OSError(EXC_TEXT)
        outcome = O3Writer(boom, "T").write_plan(make_facts(), [make_slot()])
        assert outcome.status is PlanStatus.REFUSED and outcome.reasons == ["OSError"]

    def test_incomplete_slot_refused_before_connecting(self):
        factory = Factory()
        outcome = writer(factory).write_plan(make_facts(), [make_slot(curve=None)])
        assert outcome.status is PlanStatus.REFUSED and factory.conns == []


# --- plan, EBRT ------------------------------------------------------------------------------------------------

class TestPlanUpdate:
    def test_updates_only_the_three_columns(self):
        _, conn = run()
        (upd,) = sql_starting(conn, "UPDATE RTTreatedPlan SET")
        assert upd[1] == ("UPDATE RTTreatedPlan SET DicomDoseUID = ?, DoseCalculationVoxelSize = ?, "
                          "PatientPositionId = ?, HistoryUser = ? WHERE RTTreatedPlanId = ?")
        assert upd[2] == (DOSE_UID, 2.5, "Supine", "py-o3 ingest-dicom", 11)

    @pytest.mark.parametrize("kw", [dict(rtdose_uid=None), dict(dose_pixel_spacing=None),
                                    dict(rtdose_uid=None, dose_pixel_spacing=None)])
    def test_dose_columns_untouched_unless_both_present(self, kw):
        _, conn = run(make_facts(**kw))
        (upd,) = sql_starting(conn, "UPDATE RTTreatedPlan SET")
        assert "DicomDoseUID" not in upd[1] and "DoseCalculationVoxelSize" not in upd[1]
        assert None not in upd[2]

    def test_unmapped_position_left_unchanged_with_warning(self, caplog):
        caplog.set_level(logging.WARNING)
        _, conn = run(make_facts(patient_position="XX"))
        (upd,) = sql_starting(conn, "UPDATE RTTreatedPlan SET")
        assert "PatientPositionId" not in upd[1]
        assert any(r.levelno == logging.WARNING for r in caplog.records)

    def test_nothing_to_update_means_no_plan_update(self):
        _, conn = run(make_facts(rtdose_uid=None, patient_position=None))
        assert sql_starting(conn, "UPDATE RTTreatedPlan SET") == []


class TestEbrt:
    def test_update_only(self):
        _, conn = run()
        assert [e[2] for e in sql_starting(conn, "UPDATE RTTreatedPlanDetailsXRT")] == [
            ("Linac", "py-o3 ingest-dicom", 11)]
        assert not [e for e in conn.statements if re.match(r"(INSERT|DELETE)\b.*RTTreatedPlanDetailsXRT", e[1])]

    def test_unmapped_machine_skipped_with_warning(self, caplog):
        caplog.set_level(logging.WARNING)
        _, conn = run(machine_map={})
        assert sql_starting(conn, "UPDATE RTTreatedPlanDetailsXRT") == []
        assert any(r.levelno == logging.WARNING for r in caplog.records)

    def test_no_ebrt_row_warns_and_continues(self, caplog):
        caplog.set_level(logging.WARNING)
        outcome, conn = run(rowcount=0)
        assert outcome.status is not PlanStatus.REFUSED
        assert any("no EBRT row" in r.getMessage() for r in caplog.records)
        assert not [e for e in conn.statements if e[1].startswith("INSERT INTO RTTreatedPlanDetailsXRT")]


# --- structures ------------------------------------------------------------------------------------------------

class TestStructures:
    def test_delete_structures_then_set_then_insert(self):
        _, conn = run()
        order = [e[1].split(" (")[0].split(" WHERE")[0] for e in conn.writes
                 if "RTPlanningStructure" in e[1]]
        assert order == ["DELETE FROM RTPlanningStructure", "DELETE FROM RTPlanningStructureSet",
                         "INSERT INTO RTPlanningStructureSet", "INSERT INTO RTPlanningStructure",
                         "INSERT INTO RTPlanningStructure", "INSERT INTO RTPlanningStructure"]

    def test_values_and_type_mapping(self):
        _, conn = run()
        (ss,) = sql_starting(conn, "INSERT INTO RTPlanningStructureSet")
        assert ss[2] == (11, "FAKE_LABEL", RS_UID, "py-o3 ingest-dicom")
        rows = [e[2] for e in sql_starting(conn, "INSERT INTO RTPlanningStructure (")]
        assert rows == [(101, "FAKE_ROI_A", "Target", "py-o3 ingest-dicom"),
                        (101, "FAKE_ROI_B", "Organ At Risk", "py-o3 ingest-dicom"),
                        (101, "FAKE_ROI_C", None, "py-o3 ingest-dicom")]

    def test_no_structure_set_means_no_structure_statements_and_partial(self):
        outcome, conn = run(make_facts(structure_set=None))
        assert not [e for e in conn.statements if "RTPlanningStructure" in e[1]]
        assert outcome.status is PlanStatus.PARTIAL


# --- DVH -------------------------------------------------------------------------------------------------------

class TestDvh:
    def test_delete_order_then_inserts(self):
        _, conn = run()
        order = [e[1].split(" (")[0].split(" WHERE")[0] for e in conn.writes if "DVH" in e[1]]
        assert order == ["DELETE FROM DVHIngestSource", "DELETE FROM DVHMetric", "DELETE FROM DVHCurve",
                         "INSERT INTO DVHCurve", "INSERT INTO DVHIngestSource", "INSERT INTO DVHMetric"]

    def test_row_values(self):
        _, conn = run()
        (curve,) = sql_starting(conn, "INSERT INTO DVHCurve")
        assert curve[2] == (11, "PTV", 12.0, "cGy", 0, 1.0, 9.0, 5.0, 0.5, 5.0, "0,100.0000;900,0.0000;",
                            "py-o3 ingest-dicom")
        (side,) = sql_starting(conn, "INSERT INTO DVHIngestSource")
        assert side[2] == (conn.next_id, "FAKE_TEMPLATE", ROI_NAME, 3, 1.0, 12.0, "py-o3 ingest-dicom")
        (metric,) = sql_starting(conn, "INSERT INTO DVHMetric")
        assert metric[2] == (11, "PTV", "D95%[cGy]", 4800.0, "py-o3 ingest-dicom")

    def test_history_user_on_every_write(self):
        _, conn = run()
        for _, sql, params in conn.writes:
            if sql.startswith(("INSERT", "UPDATE")):
                assert "py-o3 ingest-dicom" in params, sql

    @pytest.mark.parametrize("status", ["skipped", "pending"])
    def test_skipped_dvh_deletes_nothing(self, status):
        outcome, conn = run(make_facts(dvh_status=status))
        assert not [e for e in conn.statements if "DVH" in e[1]]
        assert outcome.status is PlanStatus.PARTIAL

    @pytest.mark.parametrize("slots", [[], [make_slot("Rectum", skip_reason="outside dose grid", min_dose=None, curve=None, volume_cc=None)]])
    def test_ok_dvh_without_writable_slots_keeps_existing_rows(self, slots):
        outcome, conn = run(slots=slots)
        assert not [e for e in conn.statements if "DVH" in e[1]]
        assert outcome.status is PlanStatus.PARTIAL
        assert "no DVH slots to write" in outcome.reasons

    def test_none_metric_writes_no_row_and_warns(self, caplog):
        caplog.set_level(logging.WARNING)
        _, conn = run(slots=[make_slot(metrics={"D95%[cGy]": 4800.0, "D0.03cc[cGy]": None})])
        assert [e[2][2] for e in sql_starting(conn, "INSERT INTO DVHMetric")] == ["D95%[cGy]"]
        assert any("no value" in r.getMessage() for r in caplog.records)

    def test_skipped_slot_writes_nothing_and_plan_is_partial(self):
        skipped = make_slot("Rectum", skip_reason="outside dose grid", min_dose=None, curve=None, volume_cc=None)
        outcome, conn = run(slots=[skipped, make_slot("PTV")])
        assert outcome.status is PlanStatus.PARTIAL
        assert [e[2][1] for e in sql_starting(conn, "INSERT INTO DVHCurve")] == ["PTV"]
        assert len(sql_starting(conn, "INSERT INTO DVHIngestSource")) == 1
        assert [e[2][1] for e in sql_starting(conn, "INSERT INTO DVHMetric")] == ["PTV"]
        assert "commit" in conn.kinds()

    def test_all_written_is_written(self):
        outcome, _ = run()
        assert outcome.status is PlanStatus.WRITTEN and outcome.reasons == []


# --- schema conformance (AC12) ---------------------------------------------------------------------------------

SQL_WORDS = {
    "SELECT", "FROM", "WHERE", "JOIN", "ON", "INSERT", "INTO", "VALUES", "UPDATE", "SET", "DELETE", "IN", "OUTPUT",
    "INSERTED", "p", "c",
}


def ddl_schema():
    """{table: {column: not_null}} from the generated O3 DDL plus the DVHIngestSource DDL."""
    model = create_model(str(O3_JSON), clean=False)
    ddls = [KeyElementTableCreator(SupportedSQLServers.MSSQL, ke, phi_allowed=True).sql_table()
            for ke in model.key_elements.values()]
    ddls.append(dvh_ingest_source_table(SupportedSQLServers.MSSQL)[0])
    schema = {}
    for ddl in ddls:
        table = re.match(r"CREATE TABLE (\w+)", ddl).group(1)
        cols = {}
        for line in ddl.splitlines():
            m = re.match(r"(\w+) (INT|int|varchar|datetime2|decimal|bit)", line.strip())
            if m:
                cols[m.group(1)] = "NOT NULL" in line
        schema[table] = cols
    return schema


class TestSchemaConformance:
    def test_every_name_exists_and_not_null_columns_are_filled(self):
        schema = ddl_schema()
        known = set(schema) | {c for cols in schema.values() for c in cols}
        _, conn = run()
        assert conn.statements
        inserted = set()
        for _, sql, _p in conn.statements:
            unknown = set(re.findall(r"[A-Za-z_]\w*", sql)) - SQL_WORDS - known
            assert not unknown, (sql, unknown)
            m = re.match(r"INSERT INTO (\w+) \(([^)]*)\)", sql)
            if m:
                table, cols = m.group(1), [c.strip() for c in m.group(2).split(",")]
                inserted.add(table)
                required = {c for c, nn in schema[table].items() if nn and c != f"{table}Id"}
                assert required <= set(cols), (table, required - set(cols))
        assert inserted == {"RTPlanningStructureSet", "RTPlanningStructure", "DVHCurve", "DVHIngestSource",
                            "DVHMetric"}
