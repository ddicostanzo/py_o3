"""Tests for the DICOM-ingest O3 writer, coded values and the DVHIngestSource DDL.

The writer runs against a recording fake connection; no database or ODBC driver is needed.
All data is synthetic.
"""
import json
import logging
import re
import subprocess
import sys
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import numpy as np
import pytest

from api.standard_value_codes import StandardValueCodes, UnknownStandardValue
from api.workflow import create_model, dvh_ingest_source_table, value_table_creators
from aria_load import preflight
from aria_load.rows import RowSchema
from dicom_ingest import coded_values, o3_writer
from dicom_ingest.coded_values import (
    DELIVERY_DEVICES,
    DeliveryDeviceMapError,
    delivery_device_for,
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
from dicom_ingest.o3_writer import (
    CODED_FK_COLUMN,
    CODED_FK_PARENT_TABLE,
    REASON_CLI_TARGET_SLOT,
    O3Unreachable,
    O3Writer,
    pre_db_refusal,
    slot_failure_reason,
)
from dicom_ingest.slots import RX_TYPES
from helpers.enums import SupportedSQLServers
from sql import o3_probes
from sql.data_model_to_sql import foreign_keys
from sql.data_model_to_sql.table_generator import KeyElementTableCreator
from sql.owned_tables import DVHIngestSource

O3_JSON = Path(__file__).resolve().parent.parent / "src" / "Resources" / "O3_20261106_Fixed.json"
# The O3 codes the writer binds (the NumericCode of each value name), written out so the test does not rely on the
# resolver it checks.
SUPINE = "O3_0190220_00001"
LINAC = "O3_0220030_00001"
RING_LINAC = "O3_0220030_00002"
TARGET = "O3_0300070_00001"
ORGAN_AT_RISK = "O3_0300070_00002"
CGY = "O3_0290030_00001"
EQUAL = "O3_0430040_00011"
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
    def __init__(self, patients=((7,),), plans=((11, 7),), rowcount=1, raise_on=(), xrt_ids=((21,),),
                 device_set=(), stored=()):
        self.script = [*stored, ("FROM Patient", list(patients)), ("FROM RTTreatedPlan p", list(plans)),
                       ("FROM RTTreatedPlanDetailsXRT WHERE RTTreatedPlanId", list(xrt_ids)),
                       (f"FROM {coded_values.DELIVERY_DEVICE_VALUE_TABLE} WHERE", [(code,) for code in device_set])]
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


DEVICE_TABLE = coded_values.DELIVERY_DEVICE_VALUE_TABLE  # RTTreatedPlanDetailsXRT_DeliveryDevice (#270)
XRT_ID = 21  # the XRT row the fake connection lists for plan 11


def device_inserts(conn):
    """The Delivery Device value table INSERT statements, as (statement, params)."""
    return sql_starting(conn, f"INSERT INTO {DEVICE_TABLE}")


# --- DDL -------------------------------------------------------------------------------------------------------

class TestDVHIngestSourceDDL:
    def test_mssql_ddl_has_columns_and_period(self):
        create, _, fk = dvh_ingest_source_table(SupportedSQLServers.MSSQL)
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
        create, _, fk = dvh_ingest_source_table(SupportedSQLServers.PSQL)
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

    @pytest.mark.parametrize("code", ["hfs", " HFS ", "Hfs", "HFS	"])
    def test_position_matches_case_and_whitespace_insensitively(self, code):
        assert position_to_o3(code) == "Supine"

    def test_machine_map_matches_case_and_whitespace_insensitively(self, tmp_path):
        p = tmp_path / "map.json"
        p.write_text(json.dumps({"SYNTHETIC_TrueBeam1": "Linac"}), encoding="utf-8")
        machine_map = load_delivery_device_map(p)
        assert delivery_device_for(machine_map, " synthetic_truebeam1 ") == "Linac"
        assert delivery_device_for(machine_map, "SYNTHETIC_TrueBeam2") is None
        assert delivery_device_for(machine_map, None) is None
        _, conn = run(make_facts(machine_name="synthetic_truebeam1 "), machine_map=machine_map)
        assert [e[2] for e in device_inserts(conn)] == [(XRT_ID, LINAC, "py-o3 ingest-dicom")]

    def test_writer_normalizes_a_raw_map(self):
        _, conn = run(make_facts(machine_name="fake_machine"), machine_map={" FAKE_Machine": "Ring Linac"})
        assert [e[2] for e in device_inserts(conn)] == [(XRT_ID, RING_LINAC, "py-o3 ingest-dicom")]

    def test_machine_map_refuses_keys_that_collide_after_normalizing(self, tmp_path, capsys):
        p = tmp_path / "map.json"
        p.write_text(json.dumps({"SYNTHETIC_A": "Linac", " synthetic_a": "MR Linac"}), encoding="utf-8")
        with pytest.raises(DeliveryDeviceMapError) as exc:
            load_delivery_device_map(p)
        assert "SYNTHETIC" not in str(exc.value).upper()  # the message names no machine
        with pytest.raises(DeliveryDeviceMapError):
            O3Writer(Factory(), "T", {"SYNTHETIC_A": "Linac", "synthetic_a": "Linac"})

    def test_shipped_map_holds_the_site_machines(self):
        raw = json.loads(coded_values.DELIVERY_DEVICE_MAP_PATH.read_text())
        loaded = load_delivery_device_map()  # every value is on the O3 Delivery Device list
        assert len(loaded) == len(raw) == 21
        assert delivery_device_for(loaded, "tb_sd_2060") == "Linac"
        assert delivery_device_for(loaded, "TB_SD_2353") == "Linac"   # missing from R14; full dry run 2026-12-10
        assert delivery_device_for(loaded, "HA_ET_2062") == "Ring Linac"
        assert delivery_device_for(loaded, "Gamma Knife") == "Multi-Source"
        # no O3 value fits: protons, afterloaders (brachy applicators are a different list), Y-90
        # nor commissioning machines (TB_*_MODEL: user decision, 2026-12-10)
        for name in ("PB360_TR1", "PB360_TR2", "H64A067", "H651517", "Y-90", "TB_SD_MODEL", "TB_HD_MODEL"):
            assert delivery_device_for(loaded, name) is None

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

    def test_every_coded_constant_resolves_through_the_standard_value_codes(self):
        """Each name the ingest writes has a NumericCode under the attribute of the column it is written to."""
        codes = StandardValueCodes(create_model(str(O3_JSON), clean=True))
        position, structure, device = (coded_values.PATIENT_POSITION_ATTRIBUTE, coded_values.STRUCTURE_TYPE_ATTRIBUTE,
                                       coded_values.DELIVERY_DEVICE_ATTRIBUTE)
        for attribute, names in [
            (position, coded_values.POSITION_MAP.values()),
            (structure, coded_values.STRUCTURE_TYPE_MAP.values()),
            (device, DELIVERY_DEVICES),
            (device, load_delivery_device_map().values()),
            (coded_values.DOSE_UNITS_ATTRIBUTE, [coded_values.DOSE_UNITS]),
            (coded_values.COMPARISON_TYPE_ATTRIBUTE, [coded_values.COMPARISON_EQUAL]),
        ]:
            for name in names:
                code = codes.code_for(attribute, name)
                assert code in codes.codes_for(attribute), (attribute, name)
        assert codes.code_for(coded_values.DOSE_UNITS_ATTRIBUTE, coded_values.DOSE_UNITS) == CGY
        assert codes.code_for(coded_values.COMPARISON_TYPE_ATTRIBUTE, coded_values.COMPARISON_EQUAL) == EQUAL
        assert {"Supine", "Prone", "Decubitus"} == set(coded_values.POSITION_MAP.values())
        assert {"Target", "Organ At Risk", "Image Guidance", "Dose Tuning"} == set(
            coded_values.STRUCTURE_TYPE_MAP.values())

    def test_the_cached_resolver_is_the_clean_packaged_schema_one(self):
        reference = StandardValueCodes(create_model(str(O3_JSON), clean=True))
        cached = coded_values.standard_value_codes()
        assert cached is coded_values.standard_value_codes()
        for attribute in (coded_values.PATIENT_POSITION_ATTRIBUTE, coded_values.STRUCTURE_TYPE_ATTRIBUTE,
                          coded_values.DELIVERY_DEVICE_ATTRIBUTE, coded_values.DOSE_UNITS_ATTRIBUTE,
                          coded_values.COMPARISON_TYPE_ATTRIBUTE):
            assert cached.codes_for(attribute) == reference.codes_for(attribute)

    def test_each_attribute_is_the_one_of_its_column(self):
        """TypeId and DoseUnitsId exist on several tables; the constants must name the column's own attribute."""
        for table, column, attribute in [
            ("RTTreatedPlan", "PatientPositionId", coded_values.PATIENT_POSITION_ATTRIBUTE),
            ("RTTreatedPlanDetailsXRT", "DeliveryDeviceId", coded_values.DELIVERY_DEVICE_ATTRIBUTE),
            ("RTPlanningStructure", "TypeId", coded_values.STRUCTURE_TYPE_ATTRIBUTE),
            ("DVHCurve", "DoseUnitsId", coded_values.DOSE_UNITS_ATTRIBUTE),
            ("DVHMetric", "ComparisonTypeId", coded_values.COMPARISON_TYPE_ATTRIBUTE),
        ]:
            model = create_model(str(O3_JSON), clean=True)
            creator = KeyElementTableCreator(SupportedSQLServers.MSSQL, model.key_elements_by_string_code[table],
                                             phi_allowed=True)
            creator.sql_table()
            # a multi-coded attribute (the Delivery Device) is no parent column: its column is on its value table (#270)
            assert [c.attribute.string_code for c in [*creator.columns, *creator.multi_coded_attributes]
                    if hasattr(c, "attribute") and c.column_name == column] == [attribute]

    def test_a_delivery_map_value_without_a_code_aborts_at_load(self, tmp_path, monkeypatch):
        monkeypatch.setattr(coded_values, "DELIVERY_DEVICES", (*DELIVERY_DEVICES, "FAKE_Device"))
        bad = tmp_path / "bad.json"
        bad.write_text(json.dumps({"FAKE_MACHINE": "FAKE_Device"}))
        with pytest.raises(DeliveryDeviceMapError) as err:
            load_delivery_device_map(bad)
        assert "FAKE_Device" not in str(err.value) and "O3_" not in str(err.value)

    def test_code_for_raises_for_a_name_the_attribute_does_not_list(self):
        with pytest.raises(UnknownStandardValue):
            coded_values.code_for(coded_values.PATIENT_POSITION_ATTRIBUTE, "FAKE_Position")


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
        assert outcome.reasons == ["slot result incomplete"]

    def test_every_slot_failing_is_refused_before_connecting(self, caplog):
        caplog.set_level(logging.DEBUG)
        failed = dict(min_dose=None, curve=None, volume_cc=None)
        slots = [make_slot("A", 1, skip_reason=slot_failure_reason(TypeError(EXC_TEXT)), **failed),
                 make_slot("B", 2, skip_reason=slot_failure_reason(RuntimeError(EXC_TEXT)), **failed)]
        factory = Factory()
        outcome = writer(factory).write_plan(make_facts(), slots)
        assert outcome.status is PlanStatus.REFUSED and outcome.reasons == ["every DVH slot failed"]
        assert factory.conns == []
        assert any("plan #1: refused (every DVH slot failed)" in r.getMessage() for r in caplog.records)
        assert EXC_TEXT not in caplog.text

    @pytest.mark.parametrize("other", [
        dict(skip_reason="structure has no usable closed planar contours", min_dose=None, curve=None, volume_cc=None),
        dict()], ids=["data-skip", "written"])
    def test_not_every_slot_failing_is_not_refused(self, other):
        failed = make_slot("A", 1, skip_reason=slot_failure_reason(TypeError()), min_dose=None, curve=None,
                           volume_cc=None)
        assert pre_db_refusal(make_facts(), [failed, make_slot("B", 2, **other)]) is None
        assert pre_db_refusal(make_facts(dvh_status="skipped"), [failed]) is None
        assert pre_db_refusal(make_facts(), []) is None

    def test_cli_target_slot_refused_before_connecting(self, caplog):
        caplog.set_level(logging.DEBUG)
        factory = Factory()
        slots = [make_slot("A", 1, target_source="rx"), make_slot("B", 2, target_source="cli")]
        outcome = writer(factory).write_plan(make_facts(), slots)
        assert factory.conns == []
        assert outcome.status is PlanStatus.REFUSED
        assert outcome.reasons == [REASON_CLI_TARGET_SLOT]
        assert REASON_CLI_TARGET_SLOT == "a DVH slot came from --target (dry run only)"
        assert any(f"plan #1: refused ({REASON_CLI_TARGET_SLOT})" in r.getMessage() for r in caplog.records)
        assert ROI_NAME not in caplog.text

    def test_cli_target_slot_refused_even_when_dvh_skipped(self):
        factory = Factory()
        outcome = writer(factory).write_plan(make_facts(dvh_status="skipped"), [make_slot(target_source="cli")])
        assert factory.conns == [] and outcome.reasons == [REASON_CLI_TARGET_SLOT]

    def test_pre_db_refusal_ignores_cli_target_slots(self):
        """The dry run shares pre_db_refusal, so it must not refuse --target runs."""
        assert pre_db_refusal(make_facts(), [make_slot(target_source="cli")]) is None

    @pytest.mark.parametrize("source", ["rx", None])
    def test_rx_and_group_slots_are_written(self, source):
        outcome, conn = run(slots=[make_slot(target_source=source)])
        assert outcome.status is PlanStatus.WRITTEN and conn.kinds() == ["commit", "close"]


class TestCodesResolveBeforeAnyWrite:
    @pytest.mark.parametrize("what", ["position", "device", "structure type"])
    def test_an_unresolvable_name_refuses_before_connecting_with_the_class_name(self, monkeypatch, caplog, what):
        caplog.set_level(logging.DEBUG)
        monkeypatch.setattr(coded_values, "POSITION_MAP", {"HFS": "FAKE_Position"} if what == "position"
                            else coded_values.POSITION_MAP)
        monkeypatch.setattr(coded_values, "STRUCTURE_TYPE_MAP", {"PTV": "FAKE_Type", "ORGAN": "Organ At Risk"}
                            if what == "structure type" else coded_values.STRUCTURE_TYPE_MAP)
        machine_map = {"FAKE_MACHINE": "FAKE_Device"} if what == "device" else None
        factory = Factory()
        outcome = writer(factory, machine_map).write_plan(make_facts(), [make_slot()])
        assert outcome.status is PlanStatus.REFUSED and outcome.reasons == ["UnknownStandardValue"]
        assert factory.conns == []  # nothing was opened, so nothing was written
        for secret in (MRN, PLAN_UID, DOSE_UID, RS_UID, "FAKE_Position", "FAKE_Type", "FAKE_Device", "O3_"):
            assert secret not in caplog.text and secret not in str(outcome.reasons)


PROBE_SHA = o3_probes.expected_schema_sha256(o3_probes.PACKAGED_SCHEMA_FILE)
SRC = Path(__file__).resolve().parent.parent / "src"


def probe_conn(version=((PROBE_SHA, "phi_allowed"),), visible=(1, 1), coded_fk=1, raise_on=(),
               race_column=None, race_visible=1, race_fk=1):
    """A fake connection answering the version, the three visibility, the two coded-FK and the race column statements.

    ``visible`` answers Patient then the lookup; ``race_visible`` answers ``Patient_Race``. ``coded_fk`` answers the
    statement bound to ``Patient`` and ``race_fk`` the one bound to ``Patient_Race``. ``race_column`` is the
    ``COL_LENGTH`` of ``Patient.RaceId`` (None: the column does not exist, the healthy case, #270).

    Answers are keyed on the ``o3_probes`` statement constants by equality, never on SQL substrings, so a
    reworded statement is still answered and an unknown statement fails the test. ``raise_on`` holds
    ``(statement constant, exception)`` pairs.
    """
    conn = FakeConnection()
    answers = iter(visible)

    class Cursor(FakeCursor):
        def execute(self, sql, *params):
            self.conn.events.append(("execute", sql, params))
            for statement, exc in raise_on:
                if sql == statement:
                    raise exc
            if sql == o3_probes.VERSION_SQL:
                self._rows = list(version)
            elif sql == o3_probes.VISIBLE_SQL:  # one answer per visibility query: Patient, lookup
                self._rows = [(race_visible if params == (o3_probes.RACE_VALUE_TABLE,) else next(answers),)]
            elif sql == o3_probes.RACE_COLUMN_SQL:
                self._rows = [(race_column,)]
            elif sql == o3_probes.CODED_FK_SQL:
                self._rows = [(race_fk if params[0] == o3_probes.RACE_VALUE_TABLE else coded_fk,)]
            else:
                raise AssertionError("a statement the probe does not send")

    conn.cursor = lambda: Cursor(conn)
    return conn


class TestSchemaRefusal:
    def test_check_coded_schema_is_gone(self):
        assert not hasattr(O3Writer, "check_coded_schema")

    def test_a_database_that_passes_every_step_returns_none(self):
        conn = probe_conn()
        assert O3Writer(lambda: conn, "FAKE_TEMPLATE").schema_refusal() is None
        assert [(sql, params) for _, sql, params in conn.statements] == [
            (o3_probes.VERSION_SQL, ()),
            (o3_probes.VISIBLE_SQL, ("Patient",)),
            (o3_probes.VISIBLE_SQL, (foreign_keys.LOOKUP_TABLE_NAME,)),
            (o3_probes.CODED_FK_SQL, (CODED_FK_PARENT_TABLE, foreign_keys.LOOKUP_TABLE_NAME, CODED_FK_COLUMN,
                                      foreign_keys.LOOKUP_KEY_COLUMN)),
            (o3_probes.RACE_COLUMN_SQL, (CODED_FK_PARENT_TABLE, "RaceId")),  # #270
            (o3_probes.VISIBLE_SQL, ("Patient_Race",)),
            (o3_probes.CODED_FK_SQL, ("Patient_Race", foreign_keys.LOOKUP_TABLE_NAME, "RaceId",
                                      foreign_keys.LOOKUP_KEY_COLUMN))]
        assert conn.kinds() == ["rollback", "close"]  # the read transaction ends and the connection closes

    def test_the_statements_are_the_o3_probes_objects(self):
        conn = probe_conn()
        O3Writer(lambda: conn, "FAKE_TEMPLATE").schema_refusal()
        sent = {id(sql) for _, sql, _ in conn.statements}
        assert {id(o3_probes.VERSION_SQL), id(o3_probes.VISIBLE_SQL), id(o3_probes.CODED_FK_SQL),
                id(o3_probes.RACE_COLUMN_SQL)} <= sent

    def test_the_expected_sha_is_the_packaged_schema_files(self):
        assert o3_probes.expected_schema_sha256() == PROBE_SHA
        other = probe_conn(version=(("0" * 64, "phi_allowed"),))
        assert O3Writer(lambda: other, "FAKE_TEMPLATE").schema_refusal() == o3_probes.MSG_VERSION

    @pytest.mark.parametrize("flags", ["", None, "clean,include_lookup"])
    def test_a_version_row_without_phi_allowed_passes(self, flags):
        conn = probe_conn(version=((PROBE_SHA, flags),))
        assert O3Writer(lambda: conn, "FAKE_TEMPLATE").schema_refusal() is None

    def test_a_missing_row_is_the_read_message(self):
        conn = probe_conn(version=())
        assert O3Writer(lambda: conn, "FAKE_TEMPLATE").schema_refusal() == o3_probes.MSG_VERSION_READ

    def test_an_unreadable_version_table_is_the_read_message(self):
        conn = probe_conn(raise_on=[(o3_probes.VERSION_SQL, RuntimeError("Invalid object name"))])
        assert O3Writer(lambda: conn, "FAKE_TEMPLATE").schema_refusal() == o3_probes.MSG_VERSION_READ
        assert conn.kinds() == ["rollback", "close"]
        assert len(conn.statements) == 1  # the first failure stops the probe

    @pytest.mark.parametrize("visible,table", [((0, 1), "Patient"), ((1, 0), "StandardValuesLookup")])
    def test_an_invisible_table_is_named(self, visible, table):
        conn = probe_conn(visible=visible)
        message = O3Writer(lambda: conn, "FAKE_TEMPLATE").schema_refusal()
        assert message == o3_probes.MSG_NOT_VISIBLE.format(table=table)
        assert not [1 for _, sql, _ in conn.statements if sql is o3_probes.CODED_FK_SQL]

    @pytest.mark.parametrize("answer", [0, None])
    def test_a_missing_coded_foreign_key_is_the_coded_fk_message(self, answer):
        conn = probe_conn(coded_fk=answer)
        assert O3Writer(lambda: conn, "FAKE_TEMPLATE").schema_refusal() == o3_probes.MSG_CODED_FK

    @pytest.mark.parametrize("knobs,expected", [
        (dict(race_column=8), o3_probes.MSG_PRE_270),
        (dict(race_visible=0), o3_probes.MSG_NOT_VISIBLE.format(table="Patient_Race")),
        (dict(race_fk=0), o3_probes.MSG_PRE_270),
        (dict(race_fk=None), o3_probes.MSG_PRE_270)])
    def test_a_database_without_the_race_value_table_is_refused(self, knobs, expected):
        """#270 AC15: the three refusal cases of the race probe, after the existing probes pass."""
        conn = probe_conn(**knobs)
        assert O3Writer(lambda: conn, "FAKE_TEMPLATE").schema_refusal() == expected
        assert conn.kinds() == ["rollback", "close"]

    def test_the_race_probe_comes_after_the_coded_fk_probe(self):
        conn = probe_conn(coded_fk=0, race_column=8)
        assert O3Writer(lambda: conn, "FAKE_TEMPLATE").schema_refusal() == o3_probes.MSG_CODED_FK
        assert not [1 for _, sql, _ in conn.statements if sql is o3_probes.RACE_COLUMN_SQL]

    @pytest.mark.parametrize("key,expected", [
        (o3_probes.VERSION_SQL, o3_probes.MSG_VERSION_READ),
        (o3_probes.VISIBLE_SQL, o3_probes.MSG_NOT_VISIBLE.format(table="Patient")),
        (o3_probes.RACE_COLUMN_SQL, o3_probes.MSG_PRE_270),
        (o3_probes.CODED_FK_SQL, o3_probes.MSG_CODED_FK)])
    def test_a_driver_error_gives_the_step_message_and_never_its_text(self, key, expected, capsys, caplog):
        caplog.set_level(logging.DEBUG)
        conn = probe_conn(raise_on=[(key, RuntimeError(f"driver text {EXC_TEXT} {MRN}"))])
        message = O3Writer(lambda: conn, "FAKE_TEMPLATE").schema_refusal()
        assert message == expected
        out = capsys.readouterr()
        for text in (message, out.out, out.err, caplog.text):
            assert EXC_TEXT not in text and MRN not in text

    def test_the_connection_factory_failure_propagates(self):
        def factory():
            raise RuntimeError(EXC_TEXT)

        with pytest.raises(O3Unreachable) as raised:
            O3Writer(factory, "FAKE_TEMPLATE").schema_refusal()
        assert raised.value.error_class == "RuntimeError"
        assert EXC_TEXT not in str(raised.value) and "RuntimeError" in str(raised.value)

    def test_a_cursor_failure_propagates_after_the_connection_is_closed(self):
        conn = FakeConnection()
        conn.cursor = lambda: (_ for _ in ()).throw(OSError(EXC_TEXT))
        with pytest.raises(O3Unreachable) as raised:
            O3Writer(lambda: conn, "FAKE_TEMPLATE").schema_refusal()
        assert raised.value.error_class == "OSError" and EXC_TEXT not in str(raised.value)
        assert conn.kinds() == ["rollback", "close"]

    @pytest.mark.parametrize("fail", ["factory", "cursor"])
    def test_o3_unreachable_chains_to_no_driver_exception(self, fail):
        """Raised outside the except that caught the driver error: no __cause__ or __context__ carries its text."""
        conn = FakeConnection()
        conn.cursor = lambda: (_ for _ in ()).throw(OSError(EXC_TEXT))

        def factory():
            raise RuntimeError(EXC_TEXT)

        with pytest.raises(O3Unreachable) as raised:
            O3Writer(factory if fail == "factory" else lambda: conn, "FAKE_TEMPLATE").schema_refusal()
        assert raised.value.__cause__ is None and raised.value.__context__ is None

    def test_the_expected_sha_is_computed_before_the_connection_opens(self, monkeypatch):
        def missing(*_):
            raise FileNotFoundError(EXC_TEXT)

        monkeypatch.setattr(o3_probes, "expected_schema_sha256", missing)
        opened = []
        with pytest.raises(FileNotFoundError):
            O3Writer(lambda: opened.append(1), "FAKE_TEMPLATE").schema_refusal()
        assert opened == []

    def test_the_module_owns_no_probe_statement_or_lookup_name(self):
        for name in ("_CODED_FK_SQL", "CODED_FK_LOOKUP_TABLE"):
            assert not hasattr(o3_writer, name)
        assert o3_writer.o3_probes is o3_probes
        assert CODED_FK_PARENT_TABLE is o3_probes.CODED_FK_PARENT_TABLE

    def test_importing_the_writer_and_the_cli_does_not_import_pyodbc(self):
        """An ingest dry run needs no ODBC driver."""
        code = ("import sys; sys.path.insert(0, sys.argv[1]); import dicom_ingest.o3_writer, dicom_ingest.cli; "
                "print('pyodbc' in sys.modules)")
        result = subprocess.run([sys.executable, "-I", "-c", code, str(SRC)], capture_output=True, text=True,
                                check=True)
        assert result.stdout.strip() == "False", result.stderr

    def test_the_probe_names_are_the_ones_load_aria_binds(self):
        """The statement and the names are the ``o3_probes`` objects, which preflight composes (no copy to drift)."""
        assert CODED_FK_PARENT_TABLE == preflight.CODED_FK_PARENT_TABLE == o3_probes.CODED_FK_PARENT_TABLE
        assert preflight.MSG_CODED_FK is o3_probes.MSG_CODED_FK

    def test_the_schema_file_is_the_one_load_aria_checks_the_database_against(self):
        assert coded_values.O3_SCHEMA_PATH is preflight.SCHEMA_FILE is o3_probes.PACKAGED_SCHEMA_FILE

    def test_shared_columns_get_the_same_code_from_load_aria_and_ingest(self):
        """AriaSourceKey.SharedValues compares PatientPositionId and DeliveryDeviceId across the two writers."""
        schema = RowSchema(create_model(str(O3_JSON), clean=True))
        for value in set(coded_values.POSITION_MAP.values()):
            assert (schema.coded_value("RTTreatedPlan", "PatientPositionId", value)
                    == coded_values.code_for(coded_values.PATIENT_POSITION_ATTRIBUTE, value))
        for value in DELIVERY_DEVICES:
            assert (schema.coded_value("RTTreatedPlanDetailsXRT", "DeliveryDeviceId", value)
                    == coded_values.code_for(coded_values.DELIVERY_DEVICE_ATTRIBUTE, value))

    def test_the_probed_column_is_the_ddl_name_of_the_probed_attribute(self):
        model = create_model(str(O3_JSON), clean=True)
        creator = KeyElementTableCreator(SupportedSQLServers.MSSQL,
                                         model.key_elements_by_string_code[CODED_FK_PARENT_TABLE], phi_allowed=True)
        creator.sql_table()
        assert [c.column_name for c in creator.columns
                if hasattr(c, "attribute") and c.attribute.string_code == "Patient_SexAtBirth"] == [CODED_FK_COLUMN]


# --- plan, EBRT ------------------------------------------------------------------------------------------------

class TestPlanUpdate:
    def test_updates_only_the_four_columns(self):
        _, conn = run()
        (upd,) = sql_starting(conn, "UPDATE RTTreatedPlan SET")
        assert upd[1] == ("UPDATE RTTreatedPlan SET DicomDoseUID = ?, DoseCalculationVoxelSize = ?, "
                          "DicomStructureSetUID = ?, PatientPositionId = ?, HistoryUser = ? "
                          "WHERE RTTreatedPlanId = ?")
        assert upd[2] == (DOSE_UID, 2.5, RS_UID, SUPINE, "py-o3 ingest-dicom", 11)

    def test_structure_set_uid_untouched_without_structure_set(self):
        _, conn = run(make_facts(structure_set=None))
        (upd,) = sql_starting(conn, "UPDATE RTTreatedPlan SET")
        assert "DicomStructureSetUID" not in upd[1] and RS_UID not in upd[2]

    def test_structure_set_uid_is_set_even_when_nothing_else_is(self):
        _, conn = run(make_facts(rtdose_uid=None, patient_position=None))
        (upd,) = sql_starting(conn, "UPDATE RTTreatedPlan SET")
        assert upd[1] == "UPDATE RTTreatedPlan SET DicomStructureSetUID = ?, HistoryUser = ? WHERE RTTreatedPlanId = ?"
        assert upd[2] == (RS_UID, "py-o3 ingest-dicom", 11)

    @pytest.mark.parametrize("kw", [dict(rtdose_uid=None), dict(dose_pixel_spacing=None),
                                    dict(rtdose_uid=None, dose_pixel_spacing=None)])
    def test_dose_columns_untouched_unless_both_present(self, kw):
        _, conn = run(make_facts(**kw))
        (upd,) = sql_starting(conn, "UPDATE RTTreatedPlan SET")
        assert "DicomDoseUID" not in upd[1] and "DoseCalculationVoxelSize" not in upd[1]
        assert None not in upd[2] and "DicomStructureSetUID = ?" in upd[1]

    def test_unmapped_position_left_unchanged_with_warning(self, caplog):
        caplog.set_level(logging.WARNING)
        _, conn = run(make_facts(patient_position="XX"))
        (upd,) = sql_starting(conn, "UPDATE RTTreatedPlan SET")
        assert "PatientPositionId" not in upd[1]
        assert any(r.levelno == logging.WARNING for r in caplog.records)

    def test_nothing_to_update_means_no_plan_update(self):
        _, conn = run(make_facts(rtdose_uid=None, patient_position=None, structure_set=None))
        assert sql_starting(conn, "UPDATE RTTreatedPlan SET") == []


class TestEbrt:
    def test_the_code_is_inserted_into_the_value_table_only(self):
        _, conn = run()
        assert [e[2] for e in device_inserts(conn)] == [(XRT_ID, LINAC, "py-o3 ingest-dicom")]
        assert sql_starting(conn, "UPDATE RTTreatedPlanDetailsXRT SET") == []
        assert not [e for e in conn.statements
                    if re.match(r"(INSERT INTO|DELETE FROM)\s+RTTreatedPlanDetailsXRT\b", e[1])]

    def test_unmapped_machine_skipped_with_warning(self, caplog):
        caplog.set_level(logging.WARNING)
        _, conn = run(machine_map={})
        assert sql_starting(conn, "UPDATE RTTreatedPlanDetailsXRT") == []
        assert not [e for e in conn.statements if DEVICE_TABLE in e[1]]
        assert any(r.levelno == logging.WARNING for r in caplog.records)

    def test_no_ebrt_row_warns_and_continues(self, caplog):
        caplog.set_level(logging.WARNING)
        outcome, conn = run(xrt_ids=())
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
        (ins,) = {e[1] for e in sql_starting(conn, "INSERT INTO RTPlanningStructure (")}
        assert ins == ("INSERT INTO RTPlanningStructure (RTPlanningStructureSetId, Name, LocInstName, TypeId, "
                       "HistoryUser) VALUES (?, ?, ?, ?, ?)")
        rows = [e[2] for e in sql_starting(conn, "INSERT INTO RTPlanningStructure (")]
        # the default slot is an Rx slot on ROI 3, so every Name falls back to the ROI name
        assert rows == [(101, "FAKE_ROI_A", "FAKE_ROI_A", TARGET, "py-o3 ingest-dicom"),
                        (101, "FAKE_ROI_B", "FAKE_ROI_B", ORGAN_AT_RISK, "py-o3 ingest-dicom"),
                        (101, "FAKE_ROI_C", "FAKE_ROI_C", None, "py-o3 ingest-dicom")]

    def test_no_structure_set_means_no_structure_statements_and_partial(self):
        outcome, conn = run(make_facts(structure_set=None))
        assert not [e for e in conn.statements if "RTPlanningStructure" in e[1]]
        assert outcome.status is PlanStatus.PARTIAL


def structure_facts(**kw):
    rois = [RoiFacts(1, "FAKE_RECTUM", "ORGAN"), RoiFacts(2, "FAKE_RECTUM1", "ORGAN"),
            RoiFacts(3, "FAKE_RX_PTV", "PTV"), RoiFacts(4, "FAKE_UNMATCHED", "ORGAN")]
    return make_facts(structure_set=StructureSetFacts("FAKE_LABEL", RS_UID, rois), **kw)


def group_slots():
    return [make_slot("Rectum", 1, group_name="Rectum"), make_slot("Rectum #2", 2, group_name="Rectum"),
            make_slot("FAKE_RX_PTV", 3, group_name="PTV")]


def name_rows(conn):
    """{LocInstName: Name} from the RTPlanningStructure inserts (params: set id, Name, LocInstName, ...)."""
    rows = sql_starting(conn, "INSERT INTO RTPlanningStructure (")
    out = {e[2][2]: e[2][1] for e in rows}
    assert len(out) == len(rows)
    return out


EXPECTED_NAMES = {"FAKE_RECTUM": "Rectum", "FAKE_RECTUM1": "Rectum", "FAKE_RX_PTV": "FAKE_RX_PTV",
                  "FAKE_UNMATCHED": "FAKE_UNMATCHED"}


class TestStructureNames:
    """AC14: Name = group name of the first non-Rx slot on the ROI number, else the ROI name."""

    def test_matched_duplicate_rx_and_unmatched(self):
        _, conn = run(structure_facts(), group_slots())
        assert name_rows(conn) == EXPECTED_NAMES

    def test_name_is_group_name_not_slot_name(self):
        _, conn = run(structure_facts(), group_slots())
        assert "Rectum #2" not in name_rows(conn).values()

    def test_dvh_skipped_for_the_plan_still_maps_names(self):
        outcome, conn = run(structure_facts(dvh_status="skipped"), group_slots())
        assert name_rows(conn) == EXPECTED_NAMES
        assert not [e for e in conn.statements if "DVH" in e[1]]
        assert outcome.status is PlanStatus.PARTIAL

    def test_pending_dvh_status_still_maps_names(self):
        _, conn = run(structure_facts(dvh_status="pending"), group_slots())
        assert name_rows(conn) == EXPECTED_NAMES

    def test_single_skipped_slot_still_maps_its_roi(self):
        slots = group_slots()
        slots[1] = make_slot("Rectum #2", 2, group_name="Rectum", skip_reason="outside dose grid",
                             min_dose=None, curve=None, volume_cc=None)
        _, conn = run(structure_facts(), slots)
        assert name_rows(conn) == EXPECTED_NAMES
        assert [e[2][1] for e in sql_starting(conn, "INSERT INTO DVHCurve")] == ["Rectum", "FAKE_RX_PTV"]

    def test_all_slots_skipped_still_maps_names(self):
        skipped = dict(skip_reason="outside dose grid", min_dose=None, curve=None, volume_cc=None)
        slots = [make_slot("Rectum", 1, group_name="Rectum", **skipped),
                 make_slot("Rectum #2", 2, group_name="Rectum", **skipped)]
        _, conn = run(structure_facts(), slots)
        assert name_rows(conn)["FAKE_RECTUM1"] == "Rectum"

    def test_no_slots_means_roi_names(self):
        _, conn = run(structure_facts(), [])
        assert name_rows(conn) == {r.name: r.name for r in structure_facts().structure_set.rois}

    def test_first_slot_in_order_wins_and_rx_slots_are_ignored(self):
        assert RX_TYPES == ("PTV", "CTV", "GTV")
        slots = [make_slot("FAKE_RECTUM", 1, group_name="PTV"), make_slot("Rectum", 1, group_name="Rectum"),
                 make_slot("Other", 1, group_name="Bowel")]
        _, conn = run(structure_facts(), slots)
        assert name_rows(conn)["FAKE_RECTUM"] == "Rectum"

    def test_no_log_line_carries_names_or_uids(self, caplog):
        caplog.set_level(logging.DEBUG)
        slots = group_slots()
        slots[1] = make_slot("Rectum #2", 2, group_name="Rectum", skip_reason="outside dose grid",
                             min_dose=None, curve=None, volume_cc=None)
        run(structure_facts(), slots)
        assert caplog.records
        for secret in ("FAKE_RECTUM", "FAKE_RX_PTV", "FAKE_UNMATCHED", "Rectum", RS_UID, PLAN_UID, DOSE_UID, MRN):
            assert secret not in caplog.text

    def test_locinstname_is_always_the_roi_name(self):
        _, conn = run(structure_facts(), group_slots())
        assert set(name_rows(conn)) == {r.name for r in structure_facts().structure_set.rois}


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
        assert curve[1] == ("INSERT INTO DVHCurve (RTTreatedPlanId, StructureName, Volume, DoseUnitsId, AlphaBeta, "
                            "MinDose, MaxDose, MeanDose, STDevDose, MedianDose, CumulativeDVH, HistoryUser) "
                            "OUTPUT INSERTED.DVHCurveId VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
        assert curve[2] == (11, "PTV", 12.0, CGY, 0, 1.0, 9.0, 5.0, 0.5, 5.0, "0,100.0000;900,0.0000;",
                            "py-o3 ingest-dicom")
        (side,) = sql_starting(conn, "INSERT INTO DVHIngestSource")
        assert side[2] == (conn.next_id, "FAKE_TEMPLATE", ROI_NAME, 3, 1.0, 12.0, "py-o3 ingest-dicom")
        (metric,) = sql_starting(conn, "INSERT INTO DVHMetric")
        assert metric[1] == ("INSERT INTO DVHMetric (RTTreatedPlanId, StructureName, Name, Value, ComparisonTypeId, "
                             "HistoryUser) VALUES (?, ?, ?, ?, ?, ?)")
        assert metric[2] == (11, "PTV", "D95%[cGy]", 4800.0, EQUAL, "py-o3 ingest-dicom")

    def test_every_metric_row_is_equal_comparison_including_unknown_forms(self):
        slots = [make_slot("A", 1, metrics={"D95%[cGy]": 1.0, "V20Gy[%]": 2.0, "WEIRD": 3.0}),
                 make_slot("B", 2, metrics={"Mean[cGy]": 4.0})]
        _, conn = run(slots=slots)
        rows = sql_starting(conn, "INSERT INTO DVHMetric")
        assert len(rows) == 4 and {e[2][4] for e in rows} == {EQUAL}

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


# --- an unchanged plan is not rewritten ------------------------------------------------------------------------

PLAN_KEY, STRUCTURE_KEY = "FROM RTTreatedPlan WITH", "FROM RTPlanningStructureSet LEFT JOIN"
CURVE_KEY, METRIC_KEY = "FROM DVHCurve LEFT JOIN", "FROM DVHMetric"


def _as_stored(row):
    """The row as pyodbc reads it back: a float bound to a decimal(19,9) column comes back as a Decimal."""
    return tuple(Decimal(repr(v)).quantize(Decimal("1e-9"), rounding=ROUND_HALF_UP) if isinstance(v, float) else v
                 for v in row)


def _stored_rows(conn):
    """What the writer's reads return once the rows ``conn`` wrote are in the database, by the key of each read."""
    (plan,) = [e[2][:-2] for e in sql_starting(conn, "UPDATE RTTreatedPlan SET")]
    (label, uid) = sql_starting(conn, "INSERT INTO RTPlanningStructureSet")[0][2][1:3]
    structures = [(label, uid, *e[2][1:4], 101) for e in sql_starting(conn, "INSERT INTO RTPlanningStructure (")]
    curves = [e[2][1:-1] for e in sql_starting(conn, "INSERT INTO DVHCurve")]
    sides = [e[2][1:-1] for e in sql_starting(conn, "INSERT INTO DVHIngestSource")]
    metrics = [e[2][1:-1] for e in sql_starting(conn, "INSERT INTO DVHMetric")]
    return {PLAN_KEY: [_as_stored(plan)], STRUCTURE_KEY: structures, METRIC_KEY: [_as_stored(m) for m in metrics],
            CURVE_KEY: [_as_stored(c + s) for c, s in zip(curves, sides, strict=True)]}


def _slots():
    return [make_slot("PTV", 3, metrics={"D95%[cGy]": 4800.123456789012, "D0.03cc[cGy]": None}, volume_cc=1 / 3),
            make_slot("Rectum", 1, skip_reason="outside dose grid", min_dose=None, curve=None, volume_cc=None),
            make_slot("Bladder", 2, group_name="Bladder")]


def _written(conn):
    """The tables a run wrote, without the Delivery Device set (it has its own compare)."""
    return {re.match(r"(?:INSERT INTO|DELETE FROM|UPDATE) (\w+)", e[1]).group(1) for e in conn.writes} - {DEVICE_TABLE}


DVH_TABLES = {"DVHCurve", "DVHIngestSource", "DVHMetric"}
STRUCTURE_TABLES = {"RTPlanningStructureSet", "RTPlanningStructure"}


class TestUnchangedPlan:
    @staticmethod
    def _second(change=None, facts=None, slots=None):
        """The second run of one plan against the rows of the first, after ``change(rows)``."""
        _, first = run(slots=_slots())
        assert _written(first) == {"RTTreatedPlan"} | STRUCTURE_TABLES | DVH_TABLES
        rows = _stored_rows(first)
        if change is not None:
            change(rows)
        return run(facts, _slots() if slots is None else slots, stored=list(rows.items()))

    def test_an_identical_second_run_writes_nothing_and_logs_and_returns_the_same(self, caplog):
        caplog.set_level(logging.INFO)
        first, _ = run(slots=_slots())
        messages = [r.getMessage() for r in caplog.records]
        assert sum("skipped, nothing written" in m for m in messages) == 1
        assert sum("metric has no value" in m for m in messages) == 1
        caplog.clear()
        run(slots=_slots())  # the rows of _second's first run
        caplog.clear()
        second, conn = self._second()
        assert _written(conn) == set()
        assert (second.status, second.reasons) == (first.status, first.reasons) == (PlanStatus.PARTIAL,
                                                                                    ["1 slot(s) skipped"])
        assert [r.getMessage() for r in caplog.records][-len(messages):] == messages
        assert "commit" in conn.kinds()

    def test_the_plan_row_is_locked_before_anything_of_the_plan_is_compared(self):
        """The skipped UPDATE used to serialise two ingests of one plan; the locking read does it now."""
        _, conn = self._second()
        (lock,) = [i for i, e in enumerate(conn.statements) if PLAN_KEY in e[1]]
        assert conn.statements[lock][1].endswith("FROM RTTreatedPlan WITH (UPDLOCK, HOLDLOCK) WHERE RTTreatedPlanId = ?")
        assert lock < min(i for i, e in enumerate(conn.statements) if STRUCTURE_KEY in e[1] or CURVE_KEY in e[1])

    @pytest.mark.parametrize("key, column, value, written", [
        (PLAN_KEY, 0, "FAKE_OLD_DOSE_UID", {"RTTreatedPlan"}),
        (PLAN_KEY, 1, Decimal("2.500000001"), {"RTTreatedPlan"}),
        (PLAN_KEY, 3, None, {"RTTreatedPlan"}),
        (STRUCTURE_KEY, 0, "FAKE_OLD_LABEL", STRUCTURE_TABLES),
        (STRUCTURE_KEY, 2, "fake_roi_a", STRUCTURE_TABLES),  # text is compared exactly, unlike the collation
        (STRUCTURE_KEY, 4, None, STRUCTURE_TABLES),
        (CURVE_KEY, 1, Decimal("0.333333334"), DVH_TABLES),
        (CURVE_KEY, 9, "0,100.0000;900,0.0001;", DVH_TABLES),
        (CURVE_KEY, 10, "FAKE_OLD_TEMPLATE", DVH_TABLES),
        (CURVE_KEY, 14, None, DVH_TABLES),
        (METRIC_KEY, 2, Decimal("4800.123456788"), DVH_TABLES),
        (METRIC_KEY, 3, "O3_0430040_00005", DVH_TABLES)])
    def test_one_changed_value_replaces_its_part_only(self, key, column, value, written):
        def change(rows):
            first = list(rows[key][0])
            assert first[column] != value
            first[column] = value
            rows[key] = [tuple(first), *rows[key][1:]]

        _, conn = self._second(change)
        assert _written(conn) == written

    @pytest.mark.parametrize("key, written", [(STRUCTURE_KEY, STRUCTURE_TABLES), (CURVE_KEY, DVH_TABLES),
                                              (METRIC_KEY, DVH_TABLES)])
    @pytest.mark.parametrize("change", [lambda rows: rows[:-1], lambda rows: [*rows, rows[-1]]],
                             ids=["one-missing", "one-extra"])
    def test_a_missing_or_extra_row_replaces_its_part(self, key, written, change):
        _, conn = self._second(lambda rows: rows.update({key: change(rows[key])}))
        assert _written(conn) == written

    def test_a_structure_set_without_rois_is_recognised(self):
        facts = make_facts(structure_set=StructureSetFacts("FAKE_LABEL", RS_UID, []))
        _, conn = self._second(lambda rows: rows.update({STRUCTURE_KEY: [("FAKE_LABEL", RS_UID, None, None, None, 101)]}),
                               facts)
        assert _written(conn) == set()

    def test_the_same_structures_split_over_two_sets_are_replaced(self):
        def split(rows):
            rows[STRUCTURE_KEY] = [*rows[STRUCTURE_KEY][:-1], (*rows[STRUCTURE_KEY][-1][:-1], 102)]

        _, conn = self._second(split)
        assert _written(conn) == STRUCTURE_TABLES

    def test_a_numpy_float_compares_like_a_float(self):
        slots = _slots()
        slots[0].mean_dose = np.float64(slots[0].mean_dose)
        _, conn = self._second(slots=slots)
        assert _written(conn) == set()


# --- schema conformance (AC12) ---------------------------------------------------------------------------------

SQL_WORDS = {
    "SELECT", "FROM", "WHERE", "JOIN", "ON", "INSERT", "INTO", "VALUES", "UPDATE", "SET", "DELETE", "IN", "OUTPUT",
    "INSERTED", "p", "c", "WITH", "UPDLOCK", "HOLDLOCK", "AND", "LEFT", "ORDER", "BY",
}


def ddl_schema():
    """{table: {column: not_null}} for the 2026 _Fixed MSSQL build (phi_allowed), its value tables, and DVHIngestSource.

    O3 columns come from each generator's structured ``column_spec`` (the source the DDL text is rendered from), so
    no column type can be missed (#22). The identity, HistoryUser and temporal columns are added from the table
    creator's own fixed columns; ValidFrom/ValidTo are generated, so never required.
    """
    model = create_model(str(O3_JSON), clean=False)
    schema = {}
    for element in model.key_elements.values():
        creator = KeyElementTableCreator(SupportedSQLServers.MSSQL, element, phi_allowed=True)
        creator.sql_table()  # populates creator.columns
        cols = {c.column_spec.name: not c.column_spec.nullable for c in creator.columns}
        schema[creator.table_name] = cols | _fixed_columns(creator)
    for value_table in value_table_creators(model, SupportedSQLServers.MSSQL, True):
        # parent id and value column are NOT NULL; the table has no identity column (its key is the pair)
        assert value_table.history_user_column.startswith("HistoryUser ")
        schema[value_table.table_name] = {
            value_table.parent_id_column: True, value_table.column_name: True,
            "HistoryUser": "NOT NULL" in value_table.history_user_column, "ValidFrom": False, "ValidTo": False}
    side = DVHIngestSource(SupportedSQLServers.MSSQL)
    schema[side.table_name] = {name: "NOT NULL" in text for name, text in side.static_columns.items()} | _fixed_columns(
        side)
    return schema


def _fixed_columns(table):
    assert table.identity_column.startswith(f"{table.table_name}Id ") and "NOT NULL" in table.identity_column
    assert table.history_user_column.startswith("HistoryUser ")
    return {f"{table.table_name}Id": True, "HistoryUser": "NOT NULL" in table.history_user_column,
            "ValidFrom": False, "ValidTo": False}


class TestSchemaConformance:
    def test_2026_column_names_are_what_the_ddl_has(self):
        schema = ddl_schema()
        assert "CumulativeDVH" in schema["DVHCurve"] and "CummulativeDVH" not in schema["DVHCurve"]
        assert schema["DVHMetric"]["ComparisonTypeId"] is True
        assert schema["RTPlanningStructure"]["LocInstName"] is True
        assert "DicomStructureSetUID" in schema["RTTreatedPlan"]
        assert schema["O3Measurement"]["KeyElementGUID"] is True  # uniqueidentifier: the old DDL regex skipped it

    @pytest.mark.parametrize("stored", [(), (RING_LINAC,)], ids=["empty_set", "other_code_stored"])
    def test_every_name_exists_and_not_null_columns_are_filled(self, stored):
        schema = ddl_schema()
        _, conn = run(structure_facts(), group_slots(), device_set=stored)
        assert conn.statements
        if stored:  # the replacement runs the stamp and the DELETE too, and they are checked below like the rest
            assert sql_starting(conn, f"UPDATE {DEVICE_TABLE} SET HistoryUser") and sql_starting(
                conn, f"DELETE FROM {DEVICE_TABLE}")
        inserted = set()
        for _, sql, _p in conn.statements:
            words = set(re.findall(r"[A-Za-z_]\w*", sql)) - SQL_WORDS
            tables = words & set(schema)
            assert tables, sql
            ins = re.fullmatch(r"INSERT INTO (\w+) \(([^)]*)\)(?: OUTPUT INSERTED\.(\w+))? VALUES \([?, ]*\)", sql)
            upd = re.fullmatch(r"UPDATE (\w+) SET (.*) WHERE (\w+) = \?", sql)
            if ins:  # every column of a single-table write must be in that table (#13), not in any named table
                table, cols = ins.group(1), [c.strip() for c in ins.group(2).split(",")]
                named = cols + ([ins.group(3)] if ins.group(3) else [])
            elif upd:
                table, cols = upd.group(1), re.findall(r"(\w+) = \?", upd.group(2))
                assert len(cols) == upd.group(2).count("?"), sql
                named = cols + [upd.group(3)]
            if ins or upd:
                assert words == {table, *named}, (sql, words - {table, *named})
                assert set(named) <= set(schema[table]), (sql, set(named) - set(schema[table]))
            else:  # SELECT/DELETE with joins or subqueries: each column must belong to a table the statement names
                columns = {c for t in tables for c in schema[t]}
                unknown = words - tables - columns
                assert not unknown, (sql, unknown)
            if ins:
                inserted.add(table)
                required = {c for c, nn in schema[table].items() if nn and c != f"{table}Id"}
                assert required <= set(cols), (table, required - set(cols))
        assert inserted == {"RTPlanningStructureSet", "RTPlanningStructure", "DVHCurve", "DVHIngestSource",
                            "DVHMetric", DEVICE_TABLE}
