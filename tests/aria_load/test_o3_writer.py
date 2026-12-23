"""The O3 writer (spec 2026-12-04-aria-load.md 7.3-7.5, 8): resolve, adopt, insert, compare, update, sidecar upsert,
one transaction per patient. A scripted fake connection records every statement and its parameters; no database.
Values are SYNTHETIC_ / FAKE_ only."""
from __future__ import annotations

import json
import re
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyodbc
import pytest

from api.data_model import O3DataModel
from aria_load import o3_writer
from aria_load import rows as rows_mod
from aria_load.maps import load_maps
from aria_load.o3_writer import O3ConnectionLost, O3Writer, PatientResult, TableCounts
from aria_load.rows import (
    BRACHY_DETAILS,
    COURSE,
    HISTORY_USER,
    PATIENT,
    PATIENT_INFORMATION,
    PLAN,
    PRESCRIPTION,
    TARGET_DOSE,
    XRT_DETAILS,
    O3Row,
    RowRef,
    RowSchema,
    missing_required_values,
)
from helpers.enums import SupportedSQLServers
from sql.dialects import get_dialect
from sql.owned_tables import aria_source_key_create
from tests.aria_load.aria_fakes import (
    ADOPT_MARK,
    PATIENT_ADOPT,
    SIDECAR_SELECT,
    SKIP_REASON,
    WriterFakeConnection,
    WriterFakeDb,
    skip_row,
)
from tests.aria_load.test_rows import (
    BRACHY_TECH,
    POS,
    XRT_DEV,
    XRT_TECH,
    build,
    ebrt_bundle,
    make_anat,
    make_rx,
    o3code,
    rx_bundle,
)

ROOT = Path(__file__).resolve().parent.parent.parent
FIXED_SCHEMA = ROOT / "src" / "Resources" / "O3_20261106_Fixed.json"
RUN_START = datetime(2026, 12, 4, 6, 30, 0)
EARLIER = datetime(2026, 11, 1, 3, 0, 0)

# Coded columns hold O3 codes, so do the shared columns and the SharedValues the sidecar keeps (#253). The writer is
# generic over values; these are real codes of the column's own attribute so the tests read like a real run.
SUPINE, PRONE, DECUBITUS = (o3code(POS, name) for name in ("Supine", "Prone", "Decubitus"))
LINAC, RING_LINAC, KV = (o3code(XRT_DEV, name) for name in ("Linac", "Ring Linac", "kV"))
CODE_RE = re.compile(r"O3_\d{7}_\d{5}")


@pytest.fixture(scope="module")
def schema() -> RowSchema:
    return RowSchema(O3DataModel(str(FIXED_SCHEMA), clean=True))


# ------------------------------------------------------------------ fixtures over the shared writer fake database

@pytest.fixture
def db() -> WriterFakeDb:
    return WriterFakeDb()


@pytest.fixture
def conn(db: WriterFakeDb) -> WriterFakeConnection:
    return WriterFakeConnection(db)


@pytest.fixture
def writer(conn: WriterFakeConnection, schema: RowSchema) -> O3Writer:
    return O3Writer(conn, schema, RUN_START)


# ------------------------------------------------------------------ row factories

def _patient(schema: RowSchema, **owned: Any) -> O3Row:
    c = schema.column
    values = {c(PATIENT, "Patient_MRN"): "SYNTHETIC_MRN_1", c(PATIENT, "Patient_PatIDS"): "Aria",
              c(PATIENT, "Patient_DateOfBirth"): date(1950, 1, 2)}
    values.update(owned)
    return O3Row(table=PATIENT, natural_key={c(PATIENT, "Patient_MRN"): values[c(PATIENT, "Patient_MRN")]},
                 natural_scope="root", source_table="DimPatient", source_key="5001", patient_source_key="5001",
                 owned=values, shared={}, parent=None, parent_column=None)


def _info(schema: RowSchema) -> O3Row:
    c = schema.column
    return O3Row(table=PATIENT_INFORMATION, natural_key={}, natural_scope="parent", source_table="DimPatient",
                 source_key="5001", patient_source_key="5001",
                 owned={c(PATIENT_INFORMATION, "PatientInformation_DateOfRecord"): date(2020, 3, 4)},
                 shared={}, parent=RowRef(PATIENT, "5001"),
                 parent_column=schema.parent_column(PATIENT_INFORMATION, PATIENT))


def _course(schema: RowSchema, name: str | None = "SYNTHETIC_COURSE_A", key: str = "6001", **owned: Any) -> O3Row:
    c = schema.column
    values = {c(COURSE, "RTCourse_Name"): name, c(COURSE, "RTCourse_DateOfRecord"): date(2021, 5, 6),
              c(COURSE, "RTCourse_NSessionsInCourse"): 10}
    values.update(owned)
    return O3Row(table=COURSE, natural_key={c(COURSE, "RTCourse_Name"): name}, natural_scope="parent",
                 source_table="DimCourse", source_key=key, patient_source_key="5001", owned=values, shared={},
                 parent=RowRef(PATIENT, "5001"), parent_column=schema.parent_column(COURSE, PATIENT))


def _plan(schema: RowSchema, position: str | None = SUPINE, uid: str | None = "SYNTHETIC_UID_1", **owned: Any) -> O3Row:
    c = schema.column
    values = {c(PLAN, "RTTreatedPlan_Name"): "SYNTHETIC_PLAN", c(PLAN, "RTTreatedPlan_NFractionsDelivered"): 5,
              c(PLAN, "RTTreatedPlan_IsPlanSum"): 0, c(PLAN, "RTTreatedPlan_IsPlanRepCumulativePhase"): 0,
              c(PLAN, "RTTreatedPlan_IsPlanRepCumulativeCourse"): 0, c(PLAN, "RTTreatedPlan_DicomPlan_UID"): uid}
    values.update(owned)
    return O3Row(table=PLAN, natural_key={c(PLAN, "RTTreatedPlan_DicomPlan_UID"): uid},
                 natural_scope="patient_checked", source_table="DimPlan", source_key="7001",
                 patient_source_key="5001", owned=values,
                 shared={c(PLAN, "RTTreatedPlan_PatientPosition"): position},
                 parent=RowRef(COURSE, "6001"), parent_column=schema.parent_column(PLAN, COURSE))


def _xrt(schema: RowSchema, device: str | None = LINAC) -> O3Row:
    """An XRT details row: Energy is a column; Technique and the shared Delivery Device are value-table sets (#270)."""
    c = schema.column
    return O3Row(table=XRT_DETAILS, natural_key={}, natural_scope="parent", source_table="DimPlan",
                 source_key="7001", patient_source_key="5001",
                 owned={c(XRT_DETAILS, "RTTreatedPlanDetailsXRT_Energy"): "X06"}, shared={},
                 parent=RowRef(PLAN, "7001"), parent_column=schema.parent_column(XRT_DETAILS, PLAN),
                 sets={c(XRT_DETAILS, "RTTreatedPlanDetailsXRT_Technique"): (o3code(XRT_TECH, "IMRT"),)},
                 shared_sets={c(XRT_DETAILS, "RTTreatedPlanDetailsXRT_DeliveryDevice"):
                              () if device is None else (device,)})


def _brachy(schema: RowSchema) -> O3Row:
    c = schema.column
    return O3Row(table=BRACHY_DETAILS, natural_key={}, natural_scope="parent", source_table="DimPlan",
                 source_key="7001", patient_source_key="5001",
                 owned={c(BRACHY_DETAILS, "RTTreatedPlanDetailsBrachytherapy_Energy"): "Ir-192"},
                 shared={}, parent=RowRef(PLAN, "7001"),
                 parent_column=schema.parent_column(BRACHY_DETAILS, PLAN),
                 sets={c(BRACHY_DETAILS, "RTTreatedPlanDetailsBrachytherapy_Technique"):
                       (o3code(BRACHY_TECH, "INSTIT"),)})


def _target(schema: RowSchema) -> O3Row:
    c = schema.column
    return O3Row(table=TARGET_DOSE, natural_key={c(TARGET_DOSE, "RTTreatedPlanTargetDose_VolumeName"): "SYNTHETIC_PTV"},
                 natural_scope="parent", source_table="DimPlan", source_key="7001", patient_source_key="5001",
                 owned={c(TARGET_DOSE, "RTTreatedPlanTargetDose_VolumeName"): "SYNTHETIC_PTV",
                        c(TARGET_DOSE, "RTTreatedPlanTargetDose_VolumeDose"): Decimal("50.0"),
                        c(TARGET_DOSE, "RTTreatedPlanTargetDose_DoseUnit"): "Gy"},
                 shared={}, parent=RowRef(PLAN, "7001"), parent_column=schema.parent_column(TARGET_DOSE, PLAN))


def _full_bundle(schema: RowSchema) -> list[O3Row]:
    return [_patient(schema), _info(schema), _course(schema), _plan(schema), _xrt(schema), _target(schema)]


def _sidecar_row(row: O3Row, o3_id: int, *, shared: dict | None = None, sidecar_id: int = 900) -> tuple:
    """What the sidecar SELECT returns: (AriaSourceKeyId, O3RowId, SharedValues)."""
    return (sidecar_id, o3_id, None if shared is None else json.dumps(shared))


def _known(db: WriterFakeDb, row: O3Row, o3_id: int, current: dict | None, *, shared: dict | None = None,
           sidecar_id: int = 900) -> None:
    """Script the sidecar and the current-values SELECT for ``row`` (the row exists in O3 with ``current``)."""
    db.when(f"{SIDECAR_SELECT} = CAST(? AS varchar(64)) AND SourceKey = CAST(? AS varchar(64)) AND O3Table = CAST(? AS varchar(64))", lambda p: (
        [_sidecar_row(row, o3_id, shared=shared, sidecar_id=sidecar_id)] if p[2] == row.table and p[1] == row.source_key
        else []))
    if current is not None:
        columns = list(row.owned) + list(row.shared)
        db.when(f"FROM {row.table} WHERE", lambda p, c=columns, cur=current, t=row.table: (
            [tuple(cur.get(name) for name in c)] if p == (o3_id,) else []))


def _current(row: O3Row, **overrides: Any) -> dict:
    values = {**row.owned, **row.shared}
    values.update(overrides)
    return values


def _updates(db: WriterFakeDb, table: str) -> list[tuple[str, tuple[Any, ...]]]:
    return db.sql(f"UPDATE {table} SET")


def _inserts(db: WriterFakeDb, table: str) -> list[tuple[str, tuple[Any, ...]]]:
    return db.sql(f"INSERT INTO {table} ")


# ------------------------------------------------------------------ insert path, order, transaction

class TestInsertAndTransaction:
    def test_new_patient_inserts_parents_before_children_and_commits_once(self, writer, conn, db, schema):
        result = writer.write_patient(_full_bundle(schema))
        assert result == PatientResult(committed=True, reason=None, refused_table=None, skips=())
        order = [re.match(r"INSERT INTO (\w+) ", s).group(1) for s, _ in db.statements
                 if s.startswith("INSERT INTO") and "AriaSourceKey" not in s]
        # a row's value-table sets follow the row's own INSERT, before its children (#270)
        technique = schema.value_table(XRT_DETAILS, schema.column(XRT_DETAILS, "RTTreatedPlanDetailsXRT_Technique"))
        device = schema.value_table(XRT_DETAILS, schema.column(XRT_DETAILS, "RTTreatedPlanDetailsXRT_DeliveryDevice"))
        assert order == [PATIENT, PATIENT_INFORMATION, COURSE, PLAN, XRT_DETAILS, technique.name, device.name,
                         TARGET_DOSE]
        assert conn.commits == 1 and conn.rollbacks == 0
        assert db.events[-1] == "COMMIT" and db.events.count("COMMIT") == 1

    def test_child_foreign_keys_carry_the_parents_new_ids(self, writer, db, schema):
        writer.write_patient(_full_bundle(schema))
        for table in (PATIENT, COURSE, PLAN):
            sql, _ = _inserts(db, table)[0]
            assert f"OUTPUT INSERTED.{schema.identity_column(table)}" in sql
        patient_id = 101
        (info_sql, info_params), = _inserts(db, PATIENT_INFORMATION)
        assert schema.parent_column(PATIENT_INFORMATION, PATIENT) in info_sql
        assert patient_id in info_params
        (course_sql, course_params), = _inserts(db, COURSE)
        assert patient_id in course_params
        course_id = 103  # Patient 101, PatientInformation 102, RTCourse 103
        (plan_sql, plan_params), = _inserts(db, PLAN)
        assert course_id in plan_params
        plan_id = 104
        for table in (XRT_DETAILS, TARGET_DOSE):
            (_, params), = _inserts(db, table)
            assert plan_id in params

    def test_insert_binds_history_user_and_omits_none_values(self, writer, db, schema):
        c = schema.column
        writer.write_patient([_patient(schema, **{c(PATIENT, "Patient_DateOfBirth"): None})])
        (sql, params), = _inserts(db, PATIENT)
        assert "DateOfBirth" not in sql
        assert HISTORY_USER in params
        assert "HistoryUser" in sql
        assert sql.count("?") == len(params)

    def test_shared_column_is_inserted_when_not_none_and_omitted_when_none(self, writer, db, schema):
        position = schema.column(PLAN, "RTTreatedPlan_PatientPosition")
        writer.write_patient([_patient(schema), _course(schema), _plan(schema, position=SUPINE)])
        (sql, params), = _inserts(db, PLAN)
        assert position in sql and SUPINE in params
        db.statements.clear()
        writer.write_patient([_patient(schema), _course(schema), _plan(schema, position=None)])
        (sql, _), = _inserts(db, PLAN)
        assert position not in sql

    def test_sidecar_row_is_inserted_per_row_in_the_same_transaction(self, writer, conn, db, schema):
        rows = _full_bundle(schema)
        writer.write_patient(rows)
        sidecar = db.sql("INSERT INTO AriaSourceKey")
        assert len(sidecar) == len(rows)
        columns = ("SourceTable, SourceKey, O3Table, O3RowId, PatientSourceKey, SharedValues, FirstLoadedAt, "
                   "LastSeenAt, HistoryUser")
        for (sql, params), row in zip(sidecar, rows, strict=True):
            assert f"({columns})" in sql
            source_table, source_key, o3_table, o3_id, patient_key, shared, first, last, user = params
            assert (source_table, source_key, o3_table, patient_key) == (
                row.source_table, row.source_key, row.table, "5001")
            assert first == RUN_START and last == RUN_START and user == HISTORY_USER
            assert isinstance(o3_id, int)
        assert conn.commits == 1
        assert db.events.index("COMMIT") > max(i for i, e in enumerate(db.events) if e == "INSERT")

    def test_sidecar_row_o3_id_is_the_inserted_id(self, writer, db, schema):
        writer.write_patient([_patient(schema)])
        (_, params), = db.sql("INSERT INTO AriaSourceKey")
        assert params[3] == 101

    def test_sidecar_stores_shared_values_as_json(self, writer, db, schema):
        position = schema.column(PLAN, "RTTreatedPlan_PatientPosition")
        device = schema.column(XRT_DETAILS, "RTTreatedPlanDetailsXRT_DeliveryDevice")
        writer.write_patient([_patient(schema), _course(schema), _plan(schema), _xrt(schema)])
        by_table = {p[2]: p for _, p in db.sql("INSERT INTO AriaSourceKey")}
        assert json.loads(by_table[PLAN][5]) == {position: SUPINE}
        assert json.loads(by_table[XRT_DETAILS][5]) == {device: [LINAC]}  # a set (#270): a list of codes
        assert by_table[PATIENT][5] is None

    def test_counts_per_table(self, writer, schema):
        writer.write_patient(_full_bundle(schema))
        assert writer.counts[PATIENT] == TableCounts(inserted=1)
        assert writer.counts[TARGET_DOSE] == TableCounts(inserted=1)
        assert set(writer.counts) >= {PATIENT, PATIENT_INFORMATION, COURSE, PLAN, XRT_DETAILS, BRACHY_DETAILS,
                                      TARGET_DOSE}

    def test_each_patient_is_its_own_transaction(self, writer, conn, db, schema):
        writer.write_patient([_patient(schema)])
        writer.write_patient([_patient(schema)])
        assert conn.commits == 2
        assert db.events.count("COMMIT") == 2
        assert writer.counts[PATIENT].inserted == 2

    def test_a_child_whose_parent_is_not_earlier_in_the_bundle_is_a_programming_error(self, writer, conn, schema):
        with pytest.raises(ValueError):
            writer.write_patient([_course(schema)])
        assert conn.rollbacks == 1 and conn.commits == 0


# ------------------------------------------------------------------ resolve: sidecar, adopt

class TestResolution:
    def test_sidecar_hit_does_not_adopt_or_insert(self, writer, db, schema):
        row = _patient(schema)
        _known(db, row, 42, _current(row))
        result = writer.write_patient([row])
        assert result.committed
        assert not db.sql("SELECT", ADOPT_MARK)
        assert not _inserts(db, PATIENT)
        (_, params), = db.sql("UPDATE AriaSourceKey SET")
        assert params[0] == 42
        assert writer.counts[PATIENT] == TableCounts(unchanged=1)

    def test_sidecar_lookup_uses_source_key_and_table(self, writer, db, schema):
        writer.write_patient([_patient(schema)])
        (sql, params), = db.sql("SELECT", SIDECAR_SELECT)
        assert params == ("DimPatient", "5001", PATIENT)

    def test_stale_sidecar_whose_row_is_gone_inserts_and_repoints_the_sidecar(self, writer, db, schema):
        row = _patient(schema)
        _known(db, row, 42, None, sidecar_id=900)
        writer.write_patient([row])
        assert len(_inserts(db, PATIENT)) == 1
        (sql, params), = db.sql("UPDATE AriaSourceKey SET")
        assert params[0] == 101 and params[-1] == 900
        assert not db.sql("INSERT INTO AriaSourceKey")
        assert writer.counts[PATIENT].inserted == 1

    def test_adopts_on_exactly_one_natural_key_match(self, writer, db, schema):
        row = _patient(schema)
        db.when(PATIENT_ADOPT, [(77, None)])
        db.when(f"FROM {PATIENT} WHERE", [tuple(_current(row).get(n) for n in row.owned)])
        result = writer.write_patient([row])
        assert result.committed
        (sql, params), = db.sql("SELECT", PATIENT_ADOPT)
        assert "MRN = ?" in sql and "SYNTHETIC_MRN_1" in params
        assert not _inserts(db, PATIENT)
        (_, sidecar), = db.sql("INSERT INTO AriaSourceKey")
        assert sidecar[3] == 77
        assert writer.counts[PATIENT].adopted == 1
        assert writer.counts[PATIENT].inserted == 0

    def test_adopted_row_is_compared_and_updated_when_different(self, writer, db, schema):
        row = _patient(schema)
        stale_mrn_row = _current(row, **{schema.column(PATIENT, "Patient_DateOfBirth"): date(1949, 1, 1)})
        db.when(PATIENT_ADOPT, [(77, None)])
        db.when(f"FROM {PATIENT} WHERE", [tuple(stale_mrn_row.get(n) for n in row.owned)])
        writer.write_patient([row])
        (sql, params), = _updates(db, PATIENT)
        assert "DateOfBirth = ?" in sql
        assert writer.counts[PATIENT].adopted == 1 and writer.counts[PATIENT].updated == 1

    def test_more_than_one_match_refuses_the_patient(self, writer, conn, db, schema):
        db.when(PATIENT_ADOPT, [(77, None), (78, None)])
        result = writer.write_patient([_patient(schema), _info(schema)])
        assert result == PatientResult(False, "ambiguous existing row: Patient", PATIENT, ())
        assert conn.rollbacks == 1 and conn.commits == 0
        assert not _inserts(db, PATIENT)
        assert writer.counts[PATIENT] == TableCounts(refused=1)
        assert writer.counts[PATIENT_INFORMATION] == TableCounts()

    def test_ambiguity_after_earlier_inserts_rolls_the_whole_patient_back(self, writer, conn, db, schema):
        db.when(f"FROM {COURSE} t", [(8, None), (9, None)])
        result = writer.write_patient([_patient(schema), _course(schema)])
        assert result.reason == "ambiguous existing row: RTCourse" and result.refused_table == COURSE
        assert len(_inserts(db, PATIENT)) == 1  # sent, then rolled back
        assert conn.rollbacks == 1 and conn.commits == 0
        assert writer.counts[PATIENT] == TableCounts()  # the rolled-back insert is not counted
        assert writer.counts[COURSE] == TableCounts(refused=1)

    def test_patient_row_claimed_by_another_source_key_is_ambiguous(self, writer, db, schema):
        db.when(PATIENT_ADOPT, [(77, 321)])
        result = writer.write_patient([_patient(schema)])
        assert result.reason == "ambiguous existing row: Patient"

    def test_course_row_claimed_by_another_source_key_is_not_adoptable(self, writer, db, schema):
        db.when(f"FROM {COURSE} t", [(8, 321)])
        result = writer.write_patient([_patient(schema), _course(schema)])
        assert result.committed
        assert len(_inserts(db, COURSE)) == 1
        assert writer.counts[COURSE] == TableCounts(inserted=1)

    def test_parent_scope_adoption_filters_on_parent_id_and_natural_key(self, writer, db, schema):
        writer.write_patient([_patient(schema), _course(schema)])
        (sql, params), = db.sql("SELECT", f"FROM {COURSE} t")
        assert f"{schema.parent_column(COURSE, PATIENT)} = ?" in sql and "Name = ?" in sql
        assert params == (COURSE, 101, "SYNTHETIC_COURSE_A")

    def test_empty_natural_key_adopts_the_parents_only_row(self, writer, db, schema):
        db.when(f"FROM {PATIENT_INFORMATION} t", [(55, None)])
        info = _info(schema)
        db.when(f"FROM {PATIENT_INFORMATION} WHERE", [tuple(_current(info).get(n) for n in info.owned)])
        writer.write_patient([_patient(schema), info])
        (sql, params), = db.sql("SELECT", f"FROM {PATIENT_INFORMATION} t")
        assert "Name" not in sql and 101 in params
        assert not _inserts(db, PATIENT_INFORMATION)
        assert writer.counts[PATIENT_INFORMATION].adopted == 1

    def test_blank_natural_key_value_skips_adoption(self, writer, db, schema):
        writer.write_patient([_patient(schema), _course(schema, name=None)])
        assert not db.sql("SELECT", f"FROM {COURSE} t")
        assert len(_inserts(db, COURSE)) == 1

    def test_plan_adopted_by_uid_checks_the_course_patient(self, writer, db, schema):
        db.when("JOIN RTCourse c", lambda p: [(31, None, 101, 102)])  # plan of new patient 101, under new course 102
        plan = _plan(schema)
        db.when(f"FROM {PLAN} WHERE", [tuple(_current(plan).get(n) for n in list(plan.owned) + list(plan.shared))])
        result = writer.write_patient([_patient(schema), _course(schema), plan])
        assert result.committed
        (sql, params), = db.sql("SELECT", "JOIN RTCourse c")
        assert "DicomPlanUID = ?" in sql and params[-1] == "SYNTHETIC_UID_1"
        assert not _inserts(db, PLAN)
        assert writer.counts[PLAN].adopted == 1

    def test_plan_of_another_patient_refuses_the_patient(self, writer, conn, db, schema):
        db.when("JOIN RTCourse c", [(31, None, 999, 102)])
        result = writer.write_patient([_patient(schema), _course(schema), _plan(schema)])
        assert result == PatientResult(False, "plan belongs to another patient", PLAN, ())
        assert conn.rollbacks == 1 and conn.commits == 0
        assert writer.counts[PLAN] == TableCounts(refused=1)

    def test_two_plans_with_the_same_uid_are_ambiguous(self, writer, db, schema):
        db.when("JOIN RTCourse c", [(31, None, 101, 102), (32, None, 101, 102)])
        result = writer.write_patient([_patient(schema), _course(schema), _plan(schema)])
        assert result.reason == "ambiguous existing row: RTTreatedPlan"

    def test_plan_claimed_by_another_source_key_is_ambiguous(self, writer, db, schema):
        db.when("JOIN RTCourse c", [(31, 321, 101, 102)])
        result = writer.write_patient([_patient(schema), _course(schema), _plan(schema)])
        assert result.reason == "ambiguous existing row: RTTreatedPlan"

    def test_plan_under_another_course_of_the_patient_refuses_the_patient(self, writer, conn, db, schema):
        # review-5 W2: the loader does not re-parent a plan it did not create
        db.when("JOIN RTCourse c", [(31, None, 101, 555)])
        result = writer.write_patient([_patient(schema), _course(schema), _plan(schema)])
        assert result == PatientResult(False, "plan belongs to another course", PLAN, ())
        assert conn.rollbacks == 1 and conn.commits == 0

    def test_plan_without_uid_cannot_adopt(self, writer, db, schema):
        writer.write_patient([_patient(schema), _course(schema), _plan(schema, uid=None)])
        assert not db.sql("SELECT", "JOIN RTCourse c")
        assert len(_inserts(db, PLAN)) == 1


# ------------------------------------------------------------------ compare then update

class TestCompareAndUpdate:
    def test_unchanged_row_issues_no_update_but_the_sidecar_is_touched(self, writer, conn, db, schema):
        row = _patient(schema)
        _known(db, row, 42, _current(row), sidecar_id=900)
        writer.write_patient([row])
        assert not _updates(db, PATIENT)
        (sql, params), = db.sql("UPDATE AriaSourceKey SET")
        assert params[-1] == 900 and RUN_START in params
        assert conn.commits == 1
        assert writer.counts[PATIENT] == TableCounts(unchanged=1)

    def test_only_differing_columns_are_updated_with_history_user(self, writer, db, schema):
        c = schema.column
        row = _patient(schema)
        _known(db, row, 42, _current(row, **{c(PATIENT, "Patient_DateOfBirth"): date(1949, 1, 1)}))
        writer.write_patient([row])
        (sql, params), = _updates(db, PATIENT)
        assert sql == (f"UPDATE {PATIENT} SET DateOfBirth = ?, HistoryUser = ? "
                       f"WHERE {schema.identity_column(PATIENT)} = ?")
        assert params == (date(1950, 1, 2), HISTORY_USER, 42)
        assert writer.counts[PATIENT] == TableCounts(updated=1)

    def test_a_value_that_becomes_none_is_updated_to_null(self, writer, db, schema):
        c = schema.column
        row = _patient(schema, **{c(PATIENT, "Patient_DateOfBirth"): None})
        _known(db, row, 42, _current(row, **{c(PATIENT, "Patient_DateOfBirth"): datetime(1950, 1, 2)}))
        writer.write_patient([row])
        (sql, params), = _updates(db, PATIENT)
        assert "DateOfBirth = ?" in sql and params[0] is None

    def test_decimal_is_compared_at_the_column_scale(self, writer, db, schema):
        c = schema.column
        age = c(PATIENT, "Patient_AgeAtDeath")
        row = _patient(schema, **{age: Decimal("71.5")})
        _known(db, row, 42, _current(row, **{age: Decimal("71.500000000")}))
        writer.write_patient([row])
        assert not _updates(db, PATIENT)

    def test_decimal_difference_beyond_the_scale_is_ignored_and_within_it_updates(self, writer, db, schema):
        age = schema.column(PATIENT, "Patient_AgeAtDeath")
        row = _patient(schema, **{age: Decimal("71.5000000004")})
        _known(db, row, 42, _current(row, **{age: Decimal("71.500000000")}))
        writer.write_patient([row])
        assert not _updates(db, PATIENT)
        db.rules.clear()
        row = _patient(schema, **{age: Decimal("71.6")})
        _known(db, row, 42, _current(row, **{age: Decimal("71.500000000")}))
        writer.write_patient([row])
        assert len(_updates(db, PATIENT)) == 1

    def test_float_from_the_driver_is_compared_as_decimal(self, writer, db, schema):
        age = schema.column(PATIENT, "Patient_AgeAtDeath")
        row = _patient(schema, **{age: Decimal("71.5")})
        _known(db, row, 42, _current(row, **{age: 71.5}))
        writer.write_patient([row])
        assert not _updates(db, PATIENT)

    def test_date_is_compared_with_datetime2_as_dates(self, writer, db, schema):
        dob = schema.column(PATIENT, "Patient_DateOfBirth")
        row = _patient(schema, **{dob: date(1950, 1, 2)})
        _known(db, row, 42, _current(row, **{dob: datetime(1950, 1, 2, 0, 0, 0)}))
        writer.write_patient([row])
        assert not _updates(db, PATIENT)
        db.rules.clear()
        _known(db, row, 42, _current(row, **{dob: datetime(1950, 1, 3, 0, 0, 0)}))
        writer.write_patient([row])
        assert len(_updates(db, PATIENT)) == 1

    def test_bit_column_true_equals_one(self, writer, db, schema):
        flag = schema.column(PLAN, "RTTreatedPlan_IsPlanSum")
        row = _plan(schema, **{flag: 1})
        _known(db, row, 42, _current(row, **{flag: True}))
        writer.write_patient([_patient(schema), _course(schema), row])
        assert not _updates(db, PLAN)

    def test_strings_are_compared_exactly(self, writer, db, schema):
        name = schema.column(PLAN, "RTTreatedPlan_Name")
        row = _plan(schema)
        _known(db, row, 42, _current(row, **{name: "synthetic_plan"}))
        writer.write_patient([_patient(schema), _course(schema), row])
        (sql, params), = _updates(db, PLAN)
        assert "Name = ?" in sql and params[0] == "SYNTHETIC_PLAN"

    def test_update_never_sets_the_parent_foreign_key_or_other_columns(self, writer, db, schema):
        c = schema.column
        row = _course(schema, **{c(COURSE, "RTCourse_NSessionsInCourse"): 12})
        _known(db, row, 42, _current(row, **{c(COURSE, "RTCourse_NSessionsInCourse"): 10}))
        writer.write_patient([_patient(schema), row])
        (sql, _), = _updates(db, COURSE)
        assert schema.parent_column(COURSE, PATIENT) not in sql

    def test_sidecar_update_refreshes_last_seen_patient_key_and_history_user(self, writer, db, schema):
        row = _patient(schema)
        _known(db, row, 42, _current(row), sidecar_id=900)
        writer.write_patient([row])
        (sql, params), = db.sql("UPDATE AriaSourceKey SET")
        assert sql == ("UPDATE AriaSourceKey SET O3RowId = ?, PatientSourceKey = ?, SharedValues = ?, "
                       "LastSeenAt = ?, HistoryUser = ? WHERE AriaSourceKeyId = ?")
        assert params == (42, "5001", None, RUN_START, HISTORY_USER, 900)


# ------------------------------------------------------------------ shared columns (7.4)

class TestSharedColumns:
    @staticmethod
    def _position(schema):
        return schema.column(PLAN, "RTTreatedPlan_PatientPosition")

    def _run(self, writer, db, schema, *, current, stored, position=SUPINE):
        pos = self._position(schema)
        row = _plan(schema, position=position)
        _known(db, row, 42, _current(row, **{pos: current}), shared=stored)
        writer.write_patient([_patient(schema), _course(schema), row])

    def _stored(self, db):
        updates = [p for s, p in db.sql("UPDATE AriaSourceKey SET") if p[-1] == 900]
        return json.loads(updates[0][2]) if updates and updates[0][2] else None

    def test_written_when_current_is_null(self, writer, db, schema):
        pos = self._position(schema)
        self._run(writer, db, schema, current=None, stored=None, position=SUPINE)
        (sql, params), = _updates(db, PLAN)
        assert f"{pos} = ?" in sql and params[0] == SUPINE
        assert self._stored(db) == {pos: SUPINE}

    def test_written_when_current_equals_the_loaders_last_value(self, writer, db, schema):
        pos = self._position(schema)
        self._run(writer, db, schema, current=PRONE, stored={pos: PRONE}, position=SUPINE)
        (sql, params), = _updates(db, PLAN)
        assert params[0] == SUPINE
        assert self._stored(db) == {pos: SUPINE}

    def test_left_alone_when_current_differs_from_the_loaders_last_value(self, writer, db, schema):
        pos = self._position(schema)
        self._run(writer, db, schema, current=DECUBITUS, stored={pos: PRONE}, position=SUPINE)
        assert not _updates(db, PLAN)
        assert self._stored(db) == {pos: PRONE}  # the loader's last write is kept, not the unwritten value

    def test_left_alone_when_no_sidecar_entry_and_current_is_set(self, writer, db, schema):
        self._run(writer, db, schema, current=DECUBITUS, stored=None, position=SUPINE)
        assert not _updates(db, PLAN)
        assert self._stored(db) is None

    def test_never_written_with_none_even_when_current_equals_the_sidecar(self, writer, db, schema):
        pos = self._position(schema)
        self._run(writer, db, schema, current=PRONE, stored={pos: PRONE}, position=None)
        assert not _updates(db, PLAN)
        assert self._stored(db) == {pos: PRONE}

    def test_same_value_is_not_rewritten(self, writer, db, schema):
        pos = self._position(schema)
        self._run(writer, db, schema, current=SUPINE, stored={pos: SUPINE}, position=SUPINE)
        assert not _updates(db, PLAN)
        assert writer.counts[PLAN].unchanged == 1

    def test_shared_and_owned_changes_share_one_update(self, writer, db, schema):
        pos = self._position(schema)
        name = schema.column(PLAN, "RTTreatedPlan_Name")
        row = _plan(schema, position=SUPINE)
        _known(db, row, 42, _current(row, **{pos: None, name: "Old"}))
        writer.write_patient([_patient(schema), _course(schema), row])
        (sql, params), = _updates(db, PLAN)
        assert sql.startswith(f"UPDATE {PLAN} SET ") and "Name = ?" in sql and f"{pos} = ?" in sql
        assert sql.count("HistoryUser") == 1

    def _device_table(self, schema):
        device = schema.column(XRT_DETAILS, "RTTreatedPlanDetailsXRT_DeliveryDevice")
        return device, schema.value_table(XRT_DETAILS, device).name

    def test_xrt_delivery_device_follows_the_same_rule(self, writer, db, schema):
        """The shared Delivery Device is a set in its value table (#270): a stored set that differs from the loader's
        last one (here ``kV`` against ``Ring Linac``) is left alone, and nothing is written for it."""
        device, table = self._device_table(schema)
        row = _xrt(schema, device=LINAC)
        _known(db, row, 42, _current(row), shared={device: [RING_LINAC]})
        db.when(f"SELECT {device} FROM {table} WHERE", [(KV,)])
        writer.write_patient([_patient(schema), _course(schema), _plan(schema), row])
        assert not _updates(db, XRT_DETAILS)
        assert not db.sql(f"INSERT INTO {table}") and not db.sql(f"DELETE FROM {table}")
        assert not db.sql(f"UPDATE {table} SET")

    def test_xrt_delivery_device_is_replaced_when_the_stored_set_is_the_loaders_last_one(self, writer, db, schema):
        device, table = self._device_table(schema)
        row = _xrt(schema, device=LINAC)
        _known(db, row, 42, _current(row), shared={device: [RING_LINAC]})
        db.when(f"SELECT {device} FROM {table} WHERE", [(RING_LINAC,)])
        writer.write_patient([_patient(schema), _course(schema), _plan(schema), row])
        assert not _updates(db, XRT_DETAILS)  # the parent row is never updated for a set
        (_, inserted), = db.sql(f"INSERT INTO {table}")
        assert inserted[1] == LINAC
        (_, removed), = db.sql(f"DELETE FROM {table}")
        assert removed[1] == RING_LINAC

    def test_built_shared_values_are_codes(self, schema):
        """The rows the loader builds hold codes, so SharedValues never holds a value name (#253). The Delivery Device
        is a set (#270), so it is in ``shared_sets`` and not in ``shared``."""
        built = build(ebrt_bundle(), load_maps(), schema)
        by = {r.table: r for r in built.rows}
        shared = {**by[PLAN].shared, **by[XRT_DETAILS].shared}
        assert set(shared) == {"PatientPositionId"} and by[XRT_DETAILS].shared == {}
        assert all(CODE_RE.fullmatch(v) for v in shared.values())
        assert set(by[XRT_DETAILS].shared_sets) == {"DeliveryDeviceId"}
        assert all(CODE_RE.fullmatch(v) for codes in by[XRT_DETAILS].shared_sets.values() for v in codes)

    def test_sidecar_shared_values_hold_codes_written_through_the_writer(self, writer, db, schema):
        built = build(ebrt_bundle(), load_maps(), schema)
        writer.write_patient(list(built.rows))
        stored = {p[2]: json.loads(p[5]) for _, p in db.sql("INSERT INTO AriaSourceKey") if p[5]}
        assert stored == {PLAN: {"PatientPositionId": SUPINE}, XRT_DETAILS: {"DeliveryDeviceId": [LINAC]}}
        assert all(CODE_RE.fullmatch(v) for values in stored.values() for code in values.values()
                   for v in ([code] if isinstance(code, str) else code))

    def test_a_code_ingest_dicom_wrote_is_compared_as_a_code(self, writer, db, schema):
        """ingest-dicom stores codes too: a held code that is not the loader's last one is left alone; the loader's
        own last code is replaced."""
        pos = self._position(schema)
        self._run(writer, db, schema, current=PRONE, stored={pos: SUPINE}, position=DECUBITUS)
        assert not _updates(db, PLAN)
        assert self._stored(db) == {pos: SUPINE}

    def test_malformed_shared_values_json_counts_as_empty(self, writer, db, schema):
        pos = self._position(schema)
        row = _plan(schema, position=SUPINE)
        db.when(f"{SIDECAR_SELECT} = CAST(? AS varchar(64)) AND SourceKey = CAST(? AS varchar(64)) AND O3Table = CAST(? AS varchar(64))",
                lambda p: [(900, 42, "{not json")] if p[2] == PLAN else [])
        columns = list(row.owned) + list(row.shared)
        db.when(f"FROM {PLAN} WHERE", [tuple(_current(row, **{pos: PRONE}).get(n) for n in columns)])
        writer.write_patient([_patient(schema), _course(schema), row])
        assert not _updates(db, PLAN)


# ------------------------------------------------------------------ details type conflict (7.5 entity skip)

class TestDetailsTypeConflict:
    def test_xrt_row_is_skipped_when_the_plan_has_a_brachy_row(self, writer, conn, db, schema):
        db.when(f"FROM {BRACHY_DETAILS} WHERE", [(1,)])
        result = writer.write_patient(_full_bundle(schema))
        assert result == PatientResult(True, None, None, ((XRT_DETAILS, "details type conflict"),),
                                       ((XRT_DETAILS, "DimPlan", "7001"),))
        assert not _inserts(db, XRT_DETAILS)
        assert len(_inserts(db, TARGET_DOSE)) == 1  # the rest is written
        assert conn.commits == 1 and conn.rollbacks == 0
        assert writer.counts[XRT_DETAILS] == TableCounts(skipped=1)
        assert not [p for _, p in db.sql("INSERT INTO AriaSourceKey") if p[2] == XRT_DETAILS]

    def test_brachy_row_is_skipped_when_the_plan_has_an_xrt_row(self, writer, db, schema):
        db.when(f"FROM {XRT_DETAILS} WHERE", [(1,)])
        result = writer.write_patient([_patient(schema), _course(schema), _plan(schema), _brachy(schema)])
        assert result.committed and result.skips == ((BRACHY_DETAILS, "details type conflict"),)
        assert result.skipped_keys == ((BRACHY_DETAILS, "DimPlan", "7001"),)
        assert not _inserts(db, BRACHY_DETAILS)

    def test_conflict_query_filters_on_the_plan_id(self, writer, db, schema):
        writer.write_patient([_patient(schema), _course(schema), _plan(schema), _xrt(schema)])
        (sql, params), = db.sql("SELECT", f"FROM {BRACHY_DETAILS} WHERE")
        assert f"{schema.parent_column(BRACHY_DETAILS, PLAN)} = ?" in sql and params == (103,)

    def test_no_conflict_inserts_normally(self, writer, db, schema):
        result = writer.write_patient([_patient(schema), _course(schema), _plan(schema), _brachy(schema)])
        assert result.skips == () and len(_inserts(db, BRACHY_DETAILS)) == 1

    def test_a_details_row_the_loader_already_owns_is_still_updated(self, writer, db, schema):
        row = _xrt(schema)
        db.when(f"FROM {BRACHY_DETAILS} WHERE", [(1,)])
        energy = schema.column(XRT_DETAILS, "RTTreatedPlanDetailsXRT_Energy")
        _known(db, row, 42, _current(row, **{energy: "X05"}))
        result = writer.write_patient([_patient(schema), _course(schema), _plan(schema), row])
        assert result.skips == () and len(_updates(db, XRT_DETAILS)) == 1
        # the Technique set (a value table since #270) is written too: it was empty, so its code is inserted
        technique = schema.value_table(XRT_DETAILS, schema.column(XRT_DETAILS, "RTTreatedPlanDetailsXRT_Technique"))
        (_, inserted), = db.sql(f"INSERT INTO {technique.name}")
        assert inserted[1] == o3code(XRT_TECH, "IMRT")


# ------------------------------------------------------------------ refusals and errors

class TestRefusals:
    def test_required_value_missing_refuses_with_the_fixed_reason_and_rolls_back(self, writer, conn, db, schema):
        mrn = schema.column(PATIENT, "Patient_MRN")
        bad = _patient(schema, **{mrn: None})
        result = writer.write_patient([bad, _info(schema)])
        assert result == PatientResult(False, f"required value missing: {PATIENT}.MRN", PATIENT, ())
        assert conn.rollbacks == 1 and conn.commits == 0
        assert not _inserts(db, PATIENT)
        assert writer.counts[PATIENT] == TableCounts(refused=1)

    def test_required_value_missing_on_a_later_row_rolls_back_earlier_rows(self, writer, conn, db, schema):
        name = schema.column(PLAN, "RTTreatedPlan_Name")
        result = writer.write_patient([_patient(schema), _course(schema), _plan(schema, **{name: None})])
        assert result.reason == f"required value missing: {PLAN}.Name"
        assert conn.commits == 0 and conn.rollbacks == 1
        assert writer.counts[PATIENT] == TableCounts()

    def test_database_error_refuses_with_the_class_name_only(self, writer, conn, db, schema):
        db.fail("INSERT INTO RTCourse", pyodbc.IntegrityError("23000", "FAKE_MRN_LEAK violates constraint"))
        result = writer.write_patient([_patient(schema), _course(schema)])
        assert result == PatientResult(False, "database error: IntegrityError", COURSE, ())
        assert "FAKE_MRN_LEAK" not in repr(result)
        assert conn.rollbacks == 1 and conn.commits == 0
        assert writer.counts[COURSE] == TableCounts(refused=1)
        assert writer.counts[PATIENT] == TableCounts()

    def test_the_run_continues_after_a_database_error(self, writer, conn, db, schema):
        db.fail("INSERT INTO RTCourse", pyodbc.DataError("22001", "FAKE_text truncated"))
        first = writer.write_patient([_patient(schema), _course(schema)])
        db.failures.clear()
        second = writer.write_patient([_patient(schema)])
        assert not first.committed and second.committed
        assert conn.commits == 1 and conn.rollbacks == 1

    @pytest.mark.parametrize("error", [
        pyodbc.OperationalError("08S01", "FAKE_MRN_LEAK communication link failure"),
        pyodbc.InterfaceError("IM002", "FAKE_MRN_LEAK driver not found"),
        pyodbc.Error("08001", "FAKE_MRN_LEAK unable to connect"),
        pyodbc.ProgrammingError("Attempt to use a closed connection."),
    ])
    def test_connection_level_error_aborts_the_run_after_rollback(self, writer, conn, db, schema, error):
        db.fail("INSERT INTO RTCourse", error)
        with pytest.raises(O3ConnectionLost) as raised:
            writer.write_patient([_patient(schema), _course(schema)])
        assert str(raised.value) == type(error).__name__
        assert raised.value.error_class == type(error).__name__
        assert "FAKE_MRN_LEAK" not in repr(raised.value.args)
        assert raised.value.__cause__ is None and raised.value.__suppress_context__
        assert conn.rollbacks == 1 and conn.commits == 0

    def test_a_connection_error_on_commit_aborts_too(self, writer, conn, db, schema):
        def commit_fails():
            raise pyodbc.OperationalError("08S01", "FAKE_lost")
        conn.commit = commit_fails
        with pytest.raises(O3ConnectionLost):
            writer.write_patient([_patient(schema)])
        assert conn.rollbacks == 1

    def test_a_closed_connection_aborts_the_run(self, writer, conn, schema):
        conn.closed = True
        with pytest.raises(O3ConnectionLost) as raised:
            writer.write_patient([_patient(schema)])
        assert raised.value.error_class == "ProgrammingError"

    def test_a_rollback_failure_does_not_hide_the_original_error(self, writer, conn, db, schema):
        db.fail("INSERT INTO RTCourse", pyodbc.OperationalError("08S01", "FAKE_lost"))

        def rollback_fails():
            raise pyodbc.OperationalError("08S01", "FAKE_rollback")
        conn.rollback = rollback_fails
        with pytest.raises(O3ConnectionLost) as raised:
            writer.write_patient([_patient(schema), _course(schema)])
        assert raised.value.error_class == "OperationalError"

    def test_a_non_database_error_rolls_back_and_propagates(self, writer, conn, db, schema):
        db.fail("INSERT INTO RTCourse", RuntimeError("FAKE_bug"))
        with pytest.raises(RuntimeError):
            writer.write_patient([_patient(schema), _course(schema)])
        assert conn.rollbacks == 1 and conn.commits == 0

    def test_refused_patient_counts_are_not_merged_but_committed_ones_are(self, writer, db, schema):
        db.fail("INSERT INTO RTCourse", pyodbc.DataError("22001", "FAKE"))
        writer.write_patient([_patient(schema), _course(schema)])
        db.failures.clear()
        writer.write_patient([_patient(schema), _course(schema)])
        assert writer.counts[PATIENT] == TableCounts(inserted=1)
        assert writer.counts[COURSE] == TableCounts(inserted=1, refused=1)


# ------------------------------------------------------------------ parameters, identifiers, binding, setup

class TestSqlHygiene:
    def test_values_only_travel_as_parameters(self, writer, db, schema):
        c = schema.column
        rows = [_patient(schema, **{c(PATIENT, "Patient_CauseOfDeath"): "SYNTHETIC_CAUSE"}), _info(schema),
                _course(schema), _plan(schema), _xrt(schema), _target(schema)]
        writer.write_patient(rows)
        for sql, params in db.statements:
            assert sql.count("?") == len(params)
            assert "SYNTHETIC" not in sql and "FAKE" not in sql

    def test_unicode_free_text_is_bound_as_a_str_parameter(self, writer, db, schema):
        cause = schema.column(PATIENT, "Patient_CauseOfDeath")
        text = "SYNTHETIC_cause é中文"
        writer.write_patient([_patient(schema, **{cause: text})])
        (sql, params), = _inserts(db, PATIENT)
        bound = [p for p in params if p == text]
        assert len(bound) == 1 and type(bound[0]) is str
        assert not any(isinstance(p, bytes) for _, ps in db.statements for p in ps)

    def test_identifiers_go_through_the_dialect(self, conn, db, schema):
        class Bracketing:
            """Quotes every identifier so a test can see each one pass through ``identifier``."""

            def __init__(self):
                self.seen = set()
                self._real = get_dialect(SupportedSQLServers.MSSQL)

            def identifier(self, name):
                self.seen.add(name)
                return f"[{name}]"

            def history_user_column(self):
                return self._real.history_user_column()

        dialect = Bracketing()
        writer = O3Writer(conn, schema, RUN_START, dialect=dialect)
        writer.write_patient([_patient(schema), _course(schema)])
        (sql, _), = _inserts_bracketed(db, PATIENT)
        assert f"INSERT INTO [{PATIENT}] ([MRN]" in sql and "OUTPUT INSERTED.[PatientId]" in sql
        for statement, _ in db.statements:
            bare = re.sub(r"\[[^\]]+\]", "", statement)
            assert not re.search(r"\b(Patient|RTCourse|AriaSourceKey|MRN|HistoryUser)\b", bare), statement
        assert {PATIENT, COURSE, "AriaSourceKey", "HistoryUser", "SourceKey"} <= dialect.seen

    def test_sidecar_columns_exist_in_the_ddl(self):
        ddl = aria_source_key_create(SupportedSQLServers.MSSQL)
        for name in (*o3_writer.SIDECAR_COLUMNS, o3_writer.SIDECAR_IDENTITY, o3_writer.SIDECAR_TABLE):
            assert re.search(rf"\b{name}\b", ddl), name

    def test_history_user_column_name_comes_from_the_dialect_and_is_not_a_loader_column(self, writer, schema):
        assert writer.history_user_column == "HistoryUser"
        for table in (PATIENT, COURSE, PLAN):
            assert "HistoryUser" not in {s.name for s in schema.specs(table)}

    def test_connection_with_autocommit_on_is_rejected(self, conn, schema):
        conn.autocommit = True
        with pytest.raises(ValueError):
            O3Writer(conn, schema, RUN_START)

    def test_run_start_must_be_naive(self, conn, schema):
        with pytest.raises(ValueError):
            O3Writer(conn, schema, datetime(2026, 12, 4, tzinfo=UTC))

    def test_last_seen_is_the_run_start_not_now(self, conn, db, schema):
        w = O3Writer(conn, schema, EARLIER)
        w.write_patient([_patient(schema)])
        (_, params), = db.sql("INSERT INTO AriaSourceKey")
        assert params[6] == EARLIER and params[7] == EARLIER

    def test_first_loaded_at_is_never_updated(self, writer, db, schema):
        row = _patient(schema)
        _known(db, row, 42, _current(row))
        writer.write_patient([row])
        (sql, _), = db.sql("UPDATE AriaSourceKey SET")
        assert "FirstLoadedAt" not in sql

    def test_no_logging_of_values(self, writer, db, schema, caplog):
        import logging
        caplog.set_level(logging.DEBUG)
        db.fail("INSERT INTO RTCourse", pyodbc.DataError("22001", "FAKE_MRN_LEAK"))
        writer.write_patient([_patient(schema), _course(schema)])
        assert "SYNTHETIC" not in caplog.text and "FAKE_MRN_LEAK" not in caplog.text


def _inserts_bracketed(db: WriterFakeDb, table: str):
    return db.sql(f"INSERT INTO [{table}] ")


def test_table_counts_add_and_default():
    total = TableCounts()
    total.add(TableCounts(inserted=1, refused=2))
    total.add(TableCounts(inserted=2, updated=1))
    assert total == TableCounts(inserted=3, updated=1, refused=2)
    assert TableCounts().adopted == 0 and TableCounts().skipped == 0


class TestReviewFive:
    """Wave-5 review fixes: idempotence with lossy varchar text, failed rollback, empty input, rounding."""

    def test_non_ascii_text_compares_in_its_stored_form(self, writer, db, schema):
        # varchar(max) stores a character outside the code page lossily; the stored form must not cause an UPDATE
        name = schema.column(PLAN, "RTTreatedPlan_Name")
        row = _plan(schema, **{name: "SYNTHETIC_PLAN ≥ T3"})
        db.when("SELECT CONVERT(varchar(max), ?)", lambda p: [("SYNTHETIC_PLAN ? T3",)])
        _known(db, row, 42, _current(row, **{name: "SYNTHETIC_PLAN ? T3"}))
        writer.write_patient([_patient(schema), _course(schema), row])
        assert not _updates(db, PLAN)
        assert writer.counts[PLAN].unchanged == 1

    def test_non_ascii_conversion_is_cached(self, writer, db, schema):
        name = schema.column(PLAN, "RTTreatedPlan_Name")
        row = _plan(schema, **{name: "SYNTHETIC ≥"})
        db.when("SELECT CONVERT(varchar(max), ?)", lambda p: [("SYNTHETIC ?",)])
        _known(db, row, 42, _current(row, **{name: "SYNTHETIC ?"}))
        for _ in range(2):
            writer.write_patient([_patient(schema), _course(schema), row])
        assert len(db.sql("SELECT CONVERT")) == 1
        assert not _updates(db, PLAN)

    def test_ascii_text_needs_no_conversion(self, writer, db, schema):
        writer.write_patient(_full_bundle(schema))
        assert not db.sql("SELECT CONVERT")

    def test_a_failed_rollback_stops_the_run(self, writer, conn, db, schema):
        db.when("JOIN RTCourse c", [(31, None, 999, 102)])  # refusal path -> rollback

        def broken_rollback() -> None:
            raise pyodbc.ProgrammingError("SYNTHETIC driver text")

        conn.rollback = broken_rollback
        with pytest.raises(O3ConnectionLost) as exc:
            writer.write_patient([_patient(schema), _course(schema), _plan(schema)])
        assert str(exc.value) == "ProgrammingError"
        with pytest.raises(O3ConnectionLost):  # latched: nothing further is attempted
            writer.write_patient([_patient(schema)])
        assert conn.commits == 0

    def test_after_a_lost_connection_nothing_further_is_attempted(self, writer, conn, db, schema):
        db.fail("INSERT INTO Patient", pyodbc.OperationalError("08S01", "SYNTHETIC"))
        with pytest.raises(O3ConnectionLost):
            writer.write_patient([_patient(schema)])
        count = len(db.statements)
        with pytest.raises(O3ConnectionLost):
            writer.write_patient([_patient(schema)])
        assert len(db.statements) == count

    def test_no_rows_is_a_no_op(self, writer, conn, db):
        assert writer.write_patient([]) == PatientResult(True, None, None, ())
        assert not db.statements and conn.commits == 0

    def test_decimal_compare_rounds_half_away_from_zero_like_sql_server(self):
        from aria_load.o3_writer import _normalise
        assert _normalise(Decimal("1.0000000005"), "decimal(19,9)") == Decimal("1.000000001")


class TestParentMoved:
    """Code review PR #164: a row resolved through the sidecar must still sit under the bundle's parent. The parent
    FK is written only on INSERT, so a course merged into another patient (or a plan moved to another course) would
    otherwise be updated in place under its old parent."""

    PARENT_SELECT = "SELECT p."

    @staticmethod
    def _known_all(db, rows_ids):
        """Script the sidecar for several rows at once (``_known`` scripts one: the first sidecar rule answers all)."""
        ids = {(row.table, row.source_key): o3_id for row, o3_id in rows_ids}
        db.when(SIDECAR_SELECT, lambda p: [_sidecar_row(None, ids[(p[2], p[1])], sidecar_id=900 + ids[(p[2], p[1])])]
                if (p[2], p[1]) in ids else [])
        for row, o3_id in rows_ids:
            columns = list(row.owned) + list(row.shared)
            current = _current(row)
            db.when(f"FROM {row.table} WHERE", lambda p, c=columns, cur=current, i=o3_id: (
                [tuple(cur.get(name) for name in c)] if p == (i,) else []))

    def _setup(self, db, schema, *, course_parent: int, plan_parent: int):
        patient, course, plan = _patient(schema), _course(schema), _plan(schema)
        self._known_all(db, [(patient, 10), (course, 20), (plan, 30)])
        db.when(f"FROM {COURSE} p WHERE", [(course_parent,)])
        db.when(f"FROM {PLAN} p WHERE", [(plan_parent,)])
        return [patient, course, plan]

    def test_unmoved_rows_commit_unchanged(self, writer, conn, db, schema):
        result = writer.write_patient(self._setup(db, schema, course_parent=10, plan_parent=20))
        assert result.committed
        assert len(db.sql(self.PARENT_SELECT)) == 2  # course and plan checked; Patient has no parent
        assert writer.counts[COURSE] == TableCounts(unchanged=1)
        assert writer.counts[PLAN] == TableCounts(unchanged=1)

    def test_course_moved_to_another_patient_refuses_the_patient(self, writer, conn, db, schema):
        result = writer.write_patient(self._setup(db, schema, course_parent=11, plan_parent=20))
        assert result == PatientResult(False, "source row moved to another parent: RTCourse", COURSE, ())
        assert conn.rollbacks == 1 and conn.commits == 0
        assert not _updates(db, COURSE)
        assert writer.counts[COURSE] == TableCounts(refused=1)

    def test_plan_moved_to_another_course_refuses_the_patient(self, writer, conn, db, schema):
        result = writer.write_patient(self._setup(db, schema, course_parent=10, plan_parent=21))
        assert result == PatientResult(False, "source row moved to another parent: RTTreatedPlan", PLAN, ())
        assert conn.rollbacks == 1 and conn.commits == 0
        assert writer.counts[PLAN] == TableCounts(refused=1)

    def test_every_parented_row_resolved_by_sidecar_is_checked(self, writer, db, schema):
        # the class, not the instance: each row with a parent column that resolves through the sidecar is checked
        rows = [_patient(schema), _info(schema), _course(schema), _plan(schema)]
        self._known_all(db, [(row, 10 + i) for i, row in enumerate(rows)])
        writer.write_patient(rows)
        checked = {sql.split(" FROM ")[1].split(" ")[0] for sql, _ in db.sql(self.PARENT_SELECT)}
        assert checked == {r.table for r in rows if r.parent_column is not None}


class TestPatIdsRefusal:
    """PatIDS is set on insert only (spec 2026-12-05-aria-load-165, Patient): a resolved Patient whose stored PatIDS is
    not exactly this run's value refuses the patient, whichever path resolved it."""

    REASON = "PatIDS differs from this run"
    CONVERT = "SELECT CONVERT(varchar(max), ?)"

    @staticmethod
    def _col(schema):
        return schema.column(PATIENT, "Patient_PatIDS")

    @staticmethod
    def _adopt(db, row, stored, o3_id=77):
        """The Patient is found by MRN (no sidecar row) and holds ``stored`` as its current values."""
        db.when(PATIENT_ADOPT, [(o3_id, None)])
        current = _current(row, **stored)
        db.when(f"FROM {PATIENT} WHERE", lambda p: [tuple(current.get(n) for n in row.owned)] if p == (o3_id,) else [])

    def _assert_refused(self, writer, conn, db, result):
        assert result == PatientResult(False, self.REASON, PATIENT, ())
        assert conn.rollbacks == 1 and conn.commits == 0
        assert not db.sql("UPDATE") and not db.sql("INSERT") and not db.sql("MERGE")
        assert writer.counts[PATIENT] == TableCounts(refused=1)
        for table in (PATIENT_INFORMATION, COURSE, PLAN):
            assert writer.counts[table] == TableCounts()
            assert not [s for s, p in db.statements if table in p]  # no later row of the bundle is resolved

    def test_the_reason_constant_is_the_fixed_text(self):
        assert o3_writer.REFUSAL_PATIDS == "PatIDS differs from this run"

    def test_adopted_patient_with_another_patids_refuses_and_writes_nothing(self, writer, conn, db, schema):
        row = _patient(schema)
        self._adopt(db, row, {self._col(schema): "Other"})
        result = writer.write_patient([row, _info(schema), _course(schema)])
        self._assert_refused(writer, conn, db, result)

    def test_patient_resolved_through_the_sidecar_with_another_patids_refuses(self, writer, conn, db, schema):
        row = _patient(schema)
        _known(db, row, 42, _current(row, **{self._col(schema): "Other"}))
        result = writer.write_patient([row, _info(schema), _course(schema)])
        self._assert_refused(writer, conn, db, result)
        assert not db.sql("SELECT", ADOPT_MARK)

    def test_stale_sidecar_re_resolved_by_mrn_to_a_row_with_another_patids_refuses(self, writer, conn, db, schema):
        row = _patient(schema)
        _known(db, row, 42, None)  # the sidecar points at a deleted row
        self._adopt(db, row, {self._col(schema): "Other"})
        result = writer.write_patient([row, _info(schema), _course(schema)])
        self._assert_refused(writer, conn, db, result)
        assert db.sql("SELECT", PATIENT_ADOPT)  # it did re-resolve by MRN

    @pytest.mark.parametrize("stored", ["aria", "ARIA", "Aria ", " Aria", "Aria  ", "", None])
    def test_a_difference_in_case_or_spaces_or_a_blank_also_refuses(self, writer, conn, db, schema, stored):
        row = _patient(schema)
        _known(db, row, 42, _current(row, **{self._col(schema): stored}))
        result = writer.write_patient([row, _info(schema), _course(schema)])
        self._assert_refused(writer, conn, db, result)

    @pytest.mark.parametrize("stored", ["aria", "ARIA", "Aria ", " Aria", "Aria  ", "", None])
    def test_a_difference_in_case_or_spaces_or_a_blank_also_refuses_on_the_adopt_path(
            self, writer, conn, db, schema, stored):
        row = _patient(schema)
        self._adopt(db, row, {self._col(schema): stored})
        result = writer.write_patient([row, _info(schema), _course(schema)])
        self._assert_refused(writer, conn, db, result)
        assert db.sql("SELECT", PATIENT_ADOPT)  # resolved by MRN, not through the sidecar
        assert not db.sql("INSERT INTO AriaSourceKey")  # no sidecar row is written for the refused adoption

    def test_the_counted_refusal_is_the_patient_table_even_when_a_later_row_follows(self, writer, db, schema):
        row = _patient(schema)
        _known(db, row, 42, _current(row, **{self._col(schema): "aria"}))
        writer.write_patient([row, _info(schema)])
        assert writer.counts[PATIENT].refused == 1
        assert writer.counts[PATIENT_INFORMATION].refused == 0

    def test_equal_patids_through_the_sidecar_issues_no_patids_update(self, writer, db, schema):
        row = _patient(schema)
        dob = schema.column(PATIENT, "Patient_DateOfBirth")
        _known(db, row, 42, _current(row, **{dob: date(1949, 1, 1)}))
        assert writer.write_patient([row]).committed
        (sql, params), = _updates(db, PATIENT)
        assert "PatIDS" not in sql and "DateOfBirth = ?" in sql

    def test_equal_patids_adopts_as_before(self, writer, db, schema):
        row = _patient(schema)
        self._adopt(db, row, {})
        assert writer.write_patient([row]).committed
        assert not _updates(db, PATIENT) and not _inserts(db, PATIENT)
        assert writer.counts[PATIENT] == TableCounts(adopted=1, unchanged=1)

    def test_equal_patids_on_a_stale_sidecar_re_resolves_by_mrn(self, writer, conn, db, schema):
        row = _patient(schema)
        _known(db, row, 42, None)
        self._adopt(db, row, {})
        assert writer.write_patient([row]).committed
        assert conn.commits == 1
        (_, params), = db.sql("UPDATE AriaSourceKey SET")
        assert params[0] == 77
        assert writer.counts[PATIENT] == TableCounts(adopted=1, unchanged=1)

    def test_a_new_patient_is_inserted_with_the_runs_patids(self, writer, db, schema):
        row = _patient(schema, **{self._col(schema): "FAKE_IDS"})
        assert writer.write_patient([row]).committed
        (sql, params), = _inserts(db, PATIENT)
        assert "FAKE_IDS" in params
        assert writer.counts[PATIENT] == TableCounts(inserted=1)

    def test_non_ascii_patids_compares_as_the_varchar_column_stores_it(self, writer, conn, db, schema):
        col = self._col(schema)
        row = _patient(schema, **{col: "SYNTHETIC_Äria"})
        db.when(self.CONVERT, [("SYNTHETIC_Aria",)])  # what the server's code page stores
        _known(db, row, 42, _current(row, **{col: "SYNTHETIC_Aria"}))
        assert writer.write_patient([row]).committed
        assert not _updates(db, PATIENT)

    def test_non_ascii_patids_still_refuses_when_the_stored_text_differs(self, writer, conn, db, schema):
        col = self._col(schema)
        row = _patient(schema, **{col: "SYNTHETIC_Äria"})
        db.when(self.CONVERT, [("SYNTHETIC_Aria",)])
        _known(db, row, 42, _current(row, **{col: "SYNTHETIC_Other"}))
        result = writer.write_patient([row])
        assert result == PatientResult(False, self.REASON, PATIENT, ())
        assert conn.rollbacks == 1 and not db.sql("UPDATE") and not db.sql("INSERT")


# ------------------------------------------------------------------ several parents, scope none, skip rows (hand-built)

PATIENT_REF = RowRef(PATIENT, "5001")
COURSE_REF = RowRef(COURSE, "6001")


def _plan_two_parents(schema: RowSchema, *, scope: str = "patient_checked") -> O3Row:
    """A plan row with two parents (course and patient) built by hand; ``PatientId`` is a stand-in second FK column."""
    plan = _plan(schema)
    return O3Row(table=PLAN, natural_key=plan.natural_key, natural_scope=scope, source_table="DimPlan",
                 source_key="7001", patient_source_key="5001", owned=plan.owned, shared=plan.shared,
                 parents=((schema.parent_column(PLAN, COURSE), COURSE_REF), ("PatientId", PATIENT_REF)))


def _target_scope_none(schema: RowSchema) -> O3Row:
    return O3Row(table=TARGET_DOSE, natural_key={}, natural_scope="none", source_table="DimPlan",
                 source_key="7001", patient_source_key="5001", owned=_target(schema).owned, shared={},
                 parent=RowRef(PLAN, "7001"), parent_column=schema.parent_column(TARGET_DOSE, PLAN))


class TestSeveralParents:
    def test_insert_fills_every_parent_column_with_its_parents_new_id(self, writer, db, schema):
        assert writer.write_patient([_patient(schema), _course(schema), _plan_two_parents(schema)]).committed
        (sql, params), = _inserts(db, PLAN)
        columns = sql.split("(", 1)[1].split(")", 1)[0].split(", ")
        assert columns[:2] == [schema.parent_column(PLAN, COURSE), "PatientId"]
        assert params[:2] == (102, 101)  # Patient 101, RTCourse 102
        assert sql.count("?") == len(params)

    def test_parents_in_the_row_keep_the_single_parent_spelling(self, schema):
        row = _plan_two_parents(schema)
        assert (row.parent, row.parent_column) == (COURSE_REF, schema.parent_column(PLAN, COURSE))

    def _resolved(self, db, schema, *, course_parent: int, patient_parent: int):
        patient, course, plan = _patient(schema), _course(schema), _plan_two_parents(schema)
        TestParentMoved._known_all(db, [(patient, 10), (course, 20), (plan, 30)])
        db.when(f"FROM {PLAN} p WHERE", [(course_parent, patient_parent)])
        return [patient, course, plan]

    def test_every_parent_column_is_read_on_resolve_and_unmoved_rows_commit(self, writer, db, schema):
        assert writer.write_patient(self._resolved(db, schema, course_parent=20, patient_parent=10)).committed
        (sql, params), = db.sql("SELECT p.", f"FROM {PLAN} p")
        assert sql.startswith(f"SELECT p.{schema.parent_column(PLAN, COURSE)}, p.PatientId FROM {PLAN} p")
        assert params == (30,)
        assert writer.counts[PLAN] == TableCounts(unchanged=1)

    @pytest.mark.parametrize("course_parent, patient_parent", [(21, 10), (20, 11), (21, 11)],
                             ids=["course_moved", "patient_moved", "both_moved"])
    def test_a_moved_parent_refuses_with_the_existing_reason(self, writer, conn, db, schema, course_parent,
                                                              patient_parent):
        result = writer.write_patient(self._resolved(db, schema, course_parent=course_parent,
                                                     patient_parent=patient_parent))
        assert result == PatientResult(False, o3_writer.REFUSAL_MOVED.format(table=PLAN), PLAN, ())
        assert conn.rollbacks == 1 and conn.commits == 0 and not _updates(db, PLAN)
        assert writer.counts[PLAN] == TableCounts(refused=1)

    def test_a_row_is_skipped_when_any_parent_is_skipped(self, writer, conn, db, schema):
        other = RowRef(COURSE, "6002")
        plan = O3Row(table=PLAN, natural_key={}, natural_scope="none", source_table="DimPlan", source_key="7001",
                     patient_source_key="5001", owned=_plan(schema).owned, shared={},
                     parents=((schema.parent_column(PLAN, COURSE), COURSE_REF), ("OtherCourseId", other)))
        rows = [_patient(schema), _course(schema), skip_row(COURSE, "6002", source_table="DimCourse",
                                                             parents=[("PatientId", PATIENT_REF)]), plan]
        result = writer.write_patient(rows)
        assert result.committed and result.skips == ((COURSE, SKIP_REASON), (PLAN, SKIP_REASON))
        assert result.skipped_keys == ((COURSE, "DimCourse", "6002"), (PLAN, "DimPlan", "7001"))
        assert not _inserts(db, PLAN)
        assert writer.counts[PLAN] == TableCounts(skipped=1)

    def test_a_parent_that_is_not_earlier_in_the_bundle_is_still_a_programming_error(self, writer, conn, schema):
        with pytest.raises(ValueError):
            writer.write_patient([_patient(schema), _plan_two_parents(schema)])
        assert conn.rollbacks == 1 and conn.commits == 0

    def test_parent_scope_adoption_matches_every_parent_column(self, writer, db, schema):
        row = _plan_two_parents(schema, scope="parent")
        writer.write_patient([_patient(schema), _course(schema), row])
        (sql, params), = db.sql("SELECT", f"FROM {PLAN} t ")
        assert f"t.{schema.parent_column(PLAN, COURSE)} = ?" in sql and "t.PatientId = ?" in sql
        assert params[:3] == (PLAN, 102, 101)


class TestPrescriptionParentMovedEndToEnd:
    """#233: the real builder's RTPrescription row (two parents, RTCourse and Patient) through the writer. A loaded
    prescription whose stored PatientId is no longer the bundle's patient refuses the patient, as for one parent."""

    @pytest.fixture(scope="class")
    def maps(self):
        return load_maps()

    def _write(self, writer, db, schema, maps, *, moved_patient: bool):
        built = rows_mod.build_bundle(rx_bundle([make_rx()], [make_anat()]), maps, schema, patids="Aria").rows
        assert any(r.table == PRESCRIPTION and len(r.parents) == 2 for r in built)
        ids = {r.ref: 10 + n for n, r in enumerate(built)}
        TestParentMoved._known_all(db, [(r, ids[r.ref]) for r in built])
        stored: dict[int, tuple[int, ...]] = {}
        for r in built:
            parent_ids = tuple(ids[ref] for _, ref in r.parents)
            if r.table == PRESCRIPTION and moved_patient:
                parent_ids = (*parent_ids[:-1], parent_ids[-1] + 1000)  # PatientId is the second parent
            stored[ids[r.ref]] = parent_ids
        for table in {r.table for r in built if r.parents}:
            db.when(f"FROM {table} p WHERE", lambda p: [stored[p[0]]] if p[0] in stored else [])
        return built, writer.write_patient(built)

    def test_the_prescription_row_checks_both_parent_columns(self, writer, db, schema, maps):
        built, result = self._write(writer, db, schema, maps, moved_patient=False)
        assert result.committed
        (sql, _), = db.sql("SELECT p.", f"FROM {PRESCRIPTION} p")
        assert sql.startswith(f"SELECT p.{schema.parent_column(PRESCRIPTION, COURSE)}, p.PatientId FROM {PRESCRIPTION}")
        assert writer.counts[PRESCRIPTION] == TableCounts(unchanged=1)

    def test_a_prescription_moved_to_another_patient_refuses_the_patient(self, writer, conn, db, schema, maps):
        _, result = self._write(writer, db, schema, maps, moved_patient=True)
        assert result == PatientResult(False, o3_writer.REFUSAL_MOVED.format(table=PRESCRIPTION), PRESCRIPTION, ())
        assert conn.rollbacks == 1 and conn.commits == 0 and not _updates(db, PRESCRIPTION)
        assert writer.counts[PRESCRIPTION] == TableCounts(refused=1)


class TestScopeNone:
    def test_never_adopts_and_inserts(self, writer, db, schema):
        row = _target_scope_none(schema)
        db.when(f"FROM {TARGET_DOSE} t ", [(77, None)])  # an adoptable row exists; scope none must not look
        result = writer.write_patient([_patient(schema), _course(schema), _plan(schema), row])
        assert result.committed
        assert not db.sql("SELECT", f"FROM {TARGET_DOSE} t ")
        assert len(_inserts(db, TARGET_DOSE)) == 1
        assert writer.counts[TARGET_DOSE] == TableCounts(inserted=1)

    def test_a_sidecar_hit_updates_in_place(self, writer, db, schema):
        row = _target_scope_none(schema)
        dose = schema.column(TARGET_DOSE, "RTTreatedPlanTargetDose_VolumeDose")
        _known(db, row, 42, _current(row, **{dose: Decimal("40.0")}))
        result = writer.write_patient([_patient(schema), _course(schema), _plan(schema), row])
        assert result.committed
        assert not db.sql("SELECT", f"FROM {TARGET_DOSE} t ") and not _inserts(db, TARGET_DOSE)
        assert len(_updates(db, TARGET_DOSE)) == 1
        assert writer.counts[TARGET_DOSE].updated == 1

    def test_a_stale_sidecar_reinserts_and_repoints(self, writer, db, schema):
        row = _target_scope_none(schema)
        _known(db, row, 42, None, sidecar_id=900)  # the sidecar names O3 row 42, which no longer exists
        db.when(f"FROM {TARGET_DOSE} t ", [(77, None)])
        result = writer.write_patient([_patient(schema), _course(schema), _plan(schema), row])
        assert result.committed
        assert not db.sql("SELECT", f"FROM {TARGET_DOSE} t ")
        (_, params), = _inserts(db, TARGET_DOSE)
        (_, repoint), = [(s, p) for s, p in db.sql("UPDATE AriaSourceKey SET") if p[-1] == 900]
        new_id = 104  # Patient 101, RTCourse 102, RTTreatedPlan 103, then this row
        assert repoint[0] == new_id and 103 in params
        assert writer.counts[TARGET_DOSE] == TableCounts(inserted=1)


class TestSkipRows:
    def test_a_skip_row_is_counted_and_never_written(self, writer, conn, db, schema):
        rows = [_patient(schema), _course(schema), skip_row(PLAN, "7001", parents=[(
            schema.parent_column(PLAN, COURSE), COURSE_REF)])]
        db.statements.clear()
        result = writer.write_patient(rows)
        assert result == PatientResult(True, None, None, ((PLAN, SKIP_REASON),), ((PLAN, "DimPlan", "7001"),))
        assert not _inserts(db, PLAN) and not _updates(db, PLAN)
        assert not [p for _, p in db.sql("INSERT INTO AriaSourceKey") if p[2] == PLAN]
        assert not [s for s, _ in db.statements if PLAN in s]  # no read of any kind
        assert writer.counts[PLAN] == TableCounts(skipped=1)
        assert conn.commits == 1 and conn.rollbacks == 0
        assert len(_inserts(db, COURSE)) == 1  # the rest of the patient is written

    def test_children_of_a_skip_row_are_skipped_with_its_reason(self, writer, db, schema):
        parent = (schema.parent_column(PLAN, COURSE), COURSE_REF)
        rows = [_patient(schema), _course(schema), skip_row(PLAN, "7001", parents=[parent]), _xrt(schema),
                _target(schema)]
        result = writer.write_patient(rows)
        assert result.skips == ((PLAN, SKIP_REASON), (XRT_DETAILS, SKIP_REASON), (TARGET_DOSE, SKIP_REASON))
        assert result.skipped_keys == ((PLAN, "DimPlan", "7001"), (XRT_DETAILS, "DimPlan", "7001"),
                                       (TARGET_DOSE, "DimPlan", "7001"))
        assert not _inserts(db, XRT_DETAILS) and not _inserts(db, TARGET_DOSE)
        assert writer.counts[XRT_DETAILS] == TableCounts(skipped=1)

    def test_a_skip_row_is_exempt_from_the_required_value_check(self, writer, schema):
        row = skip_row(PLAN, "7001", parents=[(schema.parent_column(PLAN, COURSE), COURSE_REF)])
        assert row.owned == {} and missing_required_values(row, schema) == ()
        assert writer.write_patient([_patient(schema), _course(schema), row]).committed

    def test_a_skip_row_whose_parent_was_not_written_does_not_raise(self, writer, schema):
        row = skip_row(PLAN, "7001", parents=[(schema.parent_column(PLAN, COURSE), COURSE_REF)])
        assert writer.write_patient([row]).skips == ((PLAN, SKIP_REASON),)

    def test_a_skip_row_adds_no_refusal_to_the_counts_of_a_later_refusal(self, writer, schema):
        c = schema.column
        bad_patient = _patient(schema, **{c(PATIENT, "Patient_MRN"): None})
        result = writer.write_patient([bad_patient, skip_row(PLAN, "7001")])
        assert result == PatientResult(False, "required value missing: Patient.MRN", PATIENT, ())
        assert writer.counts[PLAN] == TableCounts()


# ------------------------------------------------------------------ spec 2026-12-09 6: prescriptions no longer approved

LOOKUP = "SourceKey IN ("


def _lookup_statements(db: WriterFakeDb) -> list[tuple[str, tuple[Any, ...]]]:
    return db.sql("SELECT SourceKey FROM AriaSourceKey", LOOKUP)


class TestNoLongerApprovedLookup:
    """The writer reads AriaSourceKey for the unapproved prescriptions of a committing patient, in its transaction."""

    UNAPPROVED = (("Draft", 4242002), ("Retired", 4242001), ("Retired", 4242003))

    def test_a_hit_is_returned_with_its_status_label_and_key(self, writer, db, schema):
        db.when(LOOKUP, lambda p: [("4242001",), ("4242003",)])
        result = writer.write_patient(_full_bundle(schema), self.UNAPPROVED)
        assert result.committed and result.skips == () and result.skipped_keys == ()
        assert result.no_longer_approved == (("Retired", "4242001"), ("Retired", "4242003"))

    def test_the_lookup_is_one_parameterized_read_only_select_before_the_commit(self, writer, conn, db, schema):
        db.when(LOOKUP, [("4242001",)])
        writer.write_patient(_full_bundle(schema), self.UNAPPROVED)
        (sql, params), = _lookup_statements(db)
        assert sql.startswith("SELECT ") and "AriaSourceKey" in sql
        assert params == ("RTPrescription", "DimPrescription", "5001", "4242002", "4242001", "4242003")
        assert "4242" not in sql and sql.count("?") == len(params)  # every value is a parameter
        assert db.events.index("SELECT", db.events.index("INSERT")) < db.events.index("COMMIT")
        assert db.events[-1] == "COMMIT" and conn.commits == 1

    def test_the_lookup_is_scoped_to_the_patients_source_key(self, writer, db, schema):
        # #232: a sidecar row of another patient (e.g. after an Aria patient merge) is not listed under this one
        db.when(LOOKUP, [])
        writer.write_patient(_full_bundle(schema), self.UNAPPROVED)
        (sql, params), = _lookup_statements(db)
        assert "PatientSourceKey = " in sql and params[2] == "5001"

    def test_no_unapproved_prescription_means_no_lookup(self, writer, db, schema):
        result = writer.write_patient(_full_bundle(schema))
        assert result.no_longer_approved == () and not _lookup_statements(db)
        writer.write_patient(_full_bundle(schema), ())
        assert not _lookup_statements(db)

    def test_a_long_list_is_chunked(self, writer, db, schema, monkeypatch):
        monkeypatch.setattr(o3_writer, "_LOOKUP_CHUNK", 2)
        db.when(LOOKUP, lambda p: [(k,) for k in p[3:] if k in ("4242001", "4242003")])
        result = writer.write_patient(_full_bundle(schema), self.UNAPPROVED)
        assert [len(p) for _, p in _lookup_statements(db)] == [5, 4]
        assert all(p[2] == "5001" for _, p in _lookup_statements(db))
        assert sorted(result.no_longer_approved) == [("Retired", "4242001"), ("Retired", "4242003")]

    def test_a_hit_does_not_change_the_counts(self, writer, db, schema):
        db.when(LOOKUP, [("4242001",)])
        writer.write_patient(_full_bundle(schema), self.UNAPPROVED)
        assert all(c.skipped == 0 and c.refused == 0 for c in writer.counts.values())
        assert writer.counts[PRESCRIPTION] == TableCounts()

    def test_a_refused_patient_gets_no_lookup_result(self, writer, db, schema):
        db.when(LOOKUP, [("4242001",)])
        bad = _patient(schema, **{schema.column(PATIENT, "Patient_MRN"): None})
        result = writer.write_patient([bad, _info(schema)], self.UNAPPROVED)
        assert not result.committed and result.no_longer_approved == () and not _lookup_statements(db)

    def test_a_database_error_in_the_lookup_refuses_the_patient_by_class_name(self, writer, conn, db, schema):
        db.fail(LOOKUP, pyodbc.ProgrammingError("SYNTHETIC_SECRET_VALUE"))
        result = writer.write_patient(_full_bundle(schema), self.UNAPPROVED)
        assert not result.committed and result.reason == "database error: ProgrammingError"
        assert result.no_longer_approved == () and conn.rollbacks == 1 and conn.commits == 0
        assert "SYNTHETIC_SECRET_VALUE" not in str(result)

    def test_a_lost_connection_in_the_lookup_raises_connection_lost(self, writer, db, schema):
        db.fail(LOOKUP, pyodbc.OperationalError("08S01", "SYNTHETIC_SECRET_VALUE"))
        with pytest.raises(O3ConnectionLost) as info:
            writer.write_patient(_full_bundle(schema), self.UNAPPROVED)
        assert "SYNTHETIC_SECRET_VALUE" not in str(info.value)

    def test_the_default_result_has_no_hits(self):
        assert PatientResult(True, None, None, ()).no_longer_approved == ()
