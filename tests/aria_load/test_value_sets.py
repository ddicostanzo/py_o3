"""Owned value sets of the loader (#270 D4, D5, D7, D9; spec 2026-12-22-multi-value-coded-270.md AC8, AC9, AC12-AC14).

A multi-coded attribute lives in a value table, not in the parent row. These tests cover ``RowSchema`` (value tables,
required multi columns), the row builders (``O3Row.sets`` / ``shared_sets``) and ``O3Writer`` (lock, read, stamp,
DELETE, INSERT, counts) on ``MemoryO3``. Each test builds its model and ``RowSchema`` itself (function-scoped ``env``
fixture), never from a module-scoped fixture. SYNTHETIC_ / FAKE_ values only.
"""
from __future__ import annotations

import copy
import json
import re
from dataclasses import replace
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import NamedTuple

import pytest

from api.data_model import O3DataModel
from api.standard_value_codes import StandardValueCodes, UnknownStandardValue
from aria_load import rows
from aria_load.maps import AriaMaps, load_maps
from aria_load.models import BrachyRecord, CourseRecord, PatientBundle, PatientRecord, PlanRecord, TreatmentRecord
from aria_load.o3_writer import REFUSAL_REQUIRED, O3Writer, PatientResult
from aria_load.rows import (
    BRACHY_DETAILS,
    HISTORY_USER,
    PATIENT,
    PLAN,
    XRT_DETAILS,
    O3Row,
    RowRef,
    RowSchema,
    missing_required_values,
    required_column_gaps,
)

from .aria_fakes import RUN_START, MemoryO3, WriterFakeConnection

D = Decimal
ROOT = Path(__file__).resolve().parent.parent.parent
FIXED_SCHEMA = ROOT / "src" / "Resources" / "O3_20261106_Fixed.json"
T0 = datetime(2026, 3, 2, 8, 0)
LATER = datetime(2026, 12, 5, 6, 30, 0)
EARLIER_USER = "SYNTHETIC earlier user"

RACE = "Patient_Race"
XRT_TECH, XRT_LEAF, XRT_DEV = ("RTTreatedPlanDetailsXRT_Technique", "RTTreatedPlanDetailsXRT_IMRTLeafMotion",
                               "RTTreatedPlanDetailsXRT_DeliveryDevice")
BRACHY_TECH, BRACHY_DEV = "RTTreatedPlanDetailsBrachytherapy_Technique", "RTTreatedPlanDetailsBrachytherapy_DeliveryDevice"
ADAPT = "RTTreatedPlan_AdaptationOrRevision"


class Env(NamedTuple):
    model: O3DataModel
    schema: RowSchema
    maps: AriaMaps
    codes: StandardValueCodes


def build_env(model: O3DataModel | None = None) -> Env:
    model = model or O3DataModel(str(FIXED_SCHEMA), clean=True)
    return Env(model, RowSchema(model), load_maps(), StandardValueCodes(model))


@pytest.fixture
def env() -> Env:
    """The model, schema and maps, built inside each test (function scope)."""
    return build_env()


# ------------------------------------------------------------------ synthetic bundles

def _patient(**kw) -> PatientRecord:
    base = dict(dim_patient_id=1, ctr_patient_ser=101, patient_id="SYNTHETIC_MRN_1", date_of_birth=date(2000, 1, 1),
                death_date=None, death_status="Alive", death_cause=None, gender="Male", race="White",
                language="English", clinical_trial="Yes", hstry_datetime=datetime(2026, 3, 1, 12, 30),
                postal_code="SYNTHETIC_ZIP")
    base.update(kw)
    return PatientRecord(**base)


def _plan(**kw) -> PlanRecord:
    base = dict(ctr_plan_setup_ser=11, ctr_course_ser=21, plan_setup_id="SYNTHETIC_PLAN", plan_uid="FAKE_UID_1",
                treatment_type="Linac", rt_treatment_technique="ARC VMAT", energy_mode="", volume_id="SYNTHETIC_PTV",
                primary_ref_point_planned=D("30"), no_fractions=10, no_fractions_treated=10,
                treatment_orientation="HFS")
    base.update(kw)
    return PlanRecord(**base)


def _record(plan: int = 11, fx: int = 1, machine: str = "TB_SD_2022", rtype: str | None = "X") -> TreatmentRecord:
    return TreatmentRecord(
        ctr_plan_setup_ser=plan, record_time=T0, record_status="Treated", treatment_delivery_type="TREATMENT",
        radiation_type=rtype, nominal_energy=D(6000), fraction_number=fx, dim_actual_machine_id=7,
        actual_machine_id=machine, machine_hospital_name="OSUCCC - James", ctr_prescription_ser=None)


def ebrt_bundle(race: str | None = "White", technique: str = "ARC VMAT", machine: str = "TB_SD_2022") -> PatientBundle:
    return PatientBundle(
        _patient(race=race), (CourseRecord(21, "SYNTHETIC_COURSE", "Curative"),),
        (_plan(rt_treatment_technique=technique),), (_record(fx=1, machine=machine), _record(fx=2, machine=machine)))


def brachy_bundle(technique: str = "INTERSTITIAL") -> PatientBundle:
    plan = _plan(treatment_type="Brachy", treatment_technique=technique)
    return PatientBundle(_patient(), (CourseRecord(21, "SYNTHETIC_COURSE", "Curative"),), (plan,),
                         (_record(rtype=None),), (BrachyRecord(11, "Ir-192", 1),))


def build(env: Env, bundle: PatientBundle) -> tuple[O3Row, ...]:
    return rows.build_bundle_rows(bundle, env.maps, env.schema)


def by_table(built: tuple[O3Row, ...]) -> dict[str, O3Row]:
    return {row.table: row for row in built}


# ------------------------------------------------------------------ write harness

def write(mem: MemoryO3, env: Env, built: tuple[O3Row, ...], start: datetime = RUN_START
          ) -> tuple[O3Writer, PatientResult]:
    writer = O3Writer(WriterFakeConnection(mem), env.schema, start)
    return writer, writer.write_patient(built)


def value_statements(mem: MemoryO3, table: str, mark: int = 0) -> list[str]:
    """The SQL of the statements on the value table ``table`` (an exact table name token), from ``mark``."""
    token = re.compile(rf"(?<![\w.]){re.escape(table)}(?![\w])")
    return [sql for sql, _ in mem.statements[mark:] if token.search(sql)]


def kinds(statements: list[str]) -> list[str]:
    return [sql.split(" ", 1)[0] for sql in statements]


def only_id(mem: MemoryO3, table: str) -> int:
    (found,) = mem.tables[table]
    return found


# ------------------------------------------------------------------ RowSchema

class TestRowSchemaValueTables:
    def test_knows_each_written_tables_multi_columns_and_value_tables(self, env):
        s = env.schema
        assert [(v.name, v.parent_column, v.column) for v in s.value_tables(PATIENT)] == [
            ("Patient_Race", "PatientId", "RaceId")]
        assert [v.name for v in s.value_tables(XRT_DETAILS)] == [
            "RTTreatedPlanDetailsXRT_Technique", "RTTreatedPlanDetailsXRT_IMRTLeafMotion",
            "RTTreatedPlanDetailsXRT_DeliveryDevice"]
        assert [v.name for v in s.value_tables(BRACHY_DETAILS)] == [
            "RTTreatedPlanDetailsBrachytherapy_Technique", "RTTreatedPlanDetailsBrachytherapy_DeliveryDevice"]
        assert "RTTreatedPlan_AdaptationOrRevision" in [v.name for v in s.value_tables(PLAN)]
        assert set(s.value_table_names()) >= {"Patient_Race", "RTTreatedPlan_ImageGuidance"}
        assert s.is_multi(PATIENT, "RaceId") and not s.is_multi(PATIENT, "SexAtBirthId")
        assert s.value_table(PATIENT, "RaceId").required is False

    def test_names_come_from_the_ddl_objects(self, env):
        from api.workflow import value_table_creators
        from helpers.enums import SupportedSQLServers

        creators = value_table_creators(env.model, SupportedSQLServers.MSSQL, True)
        assert sorted(env.schema.value_table_names()) == sorted(c.table_name for c in creators
                                                                if c.parent_table_name in rows.WRITTEN_TABLES)

    def test_a_multi_column_is_named_but_has_no_parent_column_spec(self, env):
        assert env.schema.column(PATIENT, RACE) == "RaceId"
        assert env.schema.attribute_of(PATIENT, "RaceId") == RACE
        assert "RaceId" not in {spec.name for spec in env.schema.specs(PATIENT)}
        assert "RaceId" not in env.schema.required_columns(PATIENT)

    def test_coded_set_resolves_each_name_and_writes_a_duplicate_once(self, env):
        white, asian = (env.codes.code_for(RACE, name) for name in ("White", "Asian"))
        assert env.schema.coded_set(PATIENT, "RaceId", ["White", "Asian", "White"]) == (white, asian)
        assert env.schema.coded_set(PATIENT, "RaceId", "White") == (white,)
        assert env.schema.coded_set(PATIENT, "RaceId", None) == ()
        assert env.schema.coded_set(PATIENT, "RaceId", ()) == ()

    def test_coded_set_refuses_an_unlisted_name(self, env):
        with pytest.raises(UnknownStandardValue):
            env.schema.coded_set(PATIENT, "RaceId", ["White", "SYNTHETIC_NOT_A_RACE"])

    def test_nothing_caches_the_multi_result_across_schemas(self):
        """Two schemas built one after the other, one with the Race flag set to No, answer each for itself."""
        base = O3DataModel(str(FIXED_SCHEMA), clean=True)
        data = copy.deepcopy(base.json_obj)
        hits = [a for ke in data for a in ke["list_attributes"] if a["StringCode"] == "Patient_Race"]
        assert len(hits) == 1
        hits[0]["MoreThanOneValueAllowed"] = "No"
        single = build_env(O3DataModel.from_dict(data, clean=True))
        multi = build_env()
        assert multi.schema.value_tables(PATIENT) and single.schema.value_tables(PATIENT) == ()
        assert multi.schema.is_multi(PATIENT, "RaceId") and not single.schema.is_multi(PATIENT, "RaceId")


# ------------------------------------------------------------------ O3Row and the builders

class TestOwnedSetsInRows:
    def test_sets_default_to_empty_and_a_skip_row_has_none(self, env):
        row = O3Row(table=PATIENT, natural_key={}, natural_scope="root", source_table="DimPatient", source_key="1",
                    patient_source_key="1", owned={}, shared={})
        assert row.sets == {} and row.shared_sets == {}
        assert replace(row, sets={"RaceId": ("X",)}).sets == {"RaceId": ("X",)}
        assert row.sets is not O3Row.__dataclass_fields__["sets"].default_factory()
        skip = rows._make_row(env.schema, rows.PLAN, {}, bundle=ebrt_bundle(), source_table="DimPlan", source_key=11,
                              parent=RowRef(rows.COURSE, "21"), skip_reason="SYNTHETIC reason")
        assert skip.sets == {} and skip.shared_sets == {}

    def test_patient_race_is_a_set_and_not_an_owned_column(self, env):
        row = by_table(build(env, ebrt_bundle(race="White")))[PATIENT]
        assert row.sets == {"RaceId": (env.codes.code_for(RACE, "White"),)}
        assert "RaceId" not in row.owned and "RaceId" not in row.shared and row.shared_sets == {}
        assert "SexAtBirthId" in row.owned

    @pytest.mark.parametrize("race", [None, "Hispanic", "SYNTHETIC_RACE"])
    def test_no_race_value_is_an_empty_set_not_a_missing_key(self, env, race):
        row = by_table(build(env, ebrt_bundle(race=race)))[PATIENT]
        assert row.sets == {"RaceId": ()}

    def test_xrt_details_sets(self, env):
        row = by_table(build(env, ebrt_bundle(technique="ARC VMAT")))[XRT_DETAILS]
        assert row.sets == {"TechniqueId": (env.codes.code_for(XRT_TECH, "VMAT"),), "IMRTLeafMotionId": ()}
        assert set(row.owned) == {"Energy"} and row.shared == {}
        assert row.shared_sets == {"DeliveryDeviceId": (env.codes.code_for(XRT_DEV, "Linac"),)}  # carried, not written

    def test_an_unmapped_machine_gives_an_empty_shared_set(self, env):
        row = by_table(build(env, ebrt_bundle(machine="SYNTHETIC_MACHINE")))[XRT_DETAILS]
        assert row.shared_sets == {"DeliveryDeviceId": ()}

    def test_brachy_details_sets(self, env):
        row = by_table(build(env, brachy_bundle()))[BRACHY_DETAILS]
        assert row.sets == {"TechniqueId": (env.codes.code_for(BRACHY_TECH, "INSTIT"),), "DeliveryDeviceId": ()}
        assert set(row.owned) == {"Energy"} and row.shared == {} and row.shared_sets == {}

    def test_the_plan_row_owns_an_empty_adaptation_set(self, env):
        row = by_table(build(env, ebrt_bundle()))[PLAN]
        assert row.sets == {"AdaptationOrRevisionId": ()}
        assert "AdaptationOrRevisionId" not in row.owned
        assert set(row.shared) == {"PatientPositionId"}  # a single shared column stays a column

    def test_only_loader_columns_have_a_set(self, env):
        """The plan has 11 value tables; the loader owns one of them, the others are never in ``sets``."""
        built = build(env, ebrt_bundle())
        assert len(env.schema.value_tables(PLAN)) == 11
        assert set(by_table(built)[PLAN].sets) == {"AdaptationOrRevisionId"}


# ------------------------------------------------------------------ required multi attributes (D4, AC12)

def required_env(attribute: str) -> Env:
    """A synthetic schema: the Fixed one with ``attribute`` made NOT NULL (AllowNullValues No), so a multi attribute
    is required. No written table has a required multi attribute today."""
    base = O3DataModel(str(FIXED_SCHEMA), clean=True)
    data = copy.deepcopy(base.json_obj)
    hits = [a for ke in data for a in ke["list_attributes"] if a["StringCode"] == attribute]
    assert len(hits) == 1
    hits[0]["AllowNullValues"] = "No"
    return build_env(O3DataModel.from_dict(data, clean=True))


class TestRequiredMultiAttributes:
    def test_no_written_table_has_a_required_multi_attribute_today(self, env):
        assert all(env.schema.required_multi_columns(t) == () for t in rows.WRITTEN_TABLES)
        assert required_column_gaps(env.schema) == []

    def test_required_comes_from_the_attribute_column(self):
        schema = required_env(XRT_TECH).schema
        assert schema.required_multi_columns(XRT_DETAILS) == ("TechniqueId",)
        assert schema.value_table(XRT_DETAILS, "TechniqueId").required is True
        assert schema.value_table(XRT_DETAILS, "IMRTLeafMotionId").required is False
        assert "TechniqueId" not in schema.required_columns(XRT_DETAILS)  # no NOT NULL column in the parent

    def test_an_empty_set_is_missing(self):
        e = required_env(XRT_TECH)
        row = by_table(build(e, ebrt_bundle(technique="MODULAT_SCANNING")))[XRT_DETAILS]  # the map gives no technique
        assert row.sets["TechniqueId"] == ()
        assert missing_required_values(row, e.schema) == ("TechniqueId",)
        assert missing_required_values(replace(row, sets={}), e.schema) == ("TechniqueId",)  # absent is missing too
        full = by_table(build(e, ebrt_bundle()))[XRT_DETAILS]
        assert missing_required_values(full, e.schema) == ()

    def test_the_shared_set_counts_for_a_required_shared_column(self):
        e = required_env(XRT_DEV)
        row = by_table(build(e, ebrt_bundle()))[XRT_DETAILS]
        assert missing_required_values(row, e.schema) == ()
        assert missing_required_values(replace(row, shared_sets={"DeliveryDeviceId": ()}), e.schema) == (
            "DeliveryDeviceId",)

    def test_required_column_gaps_cover_a_required_multi_attribute(self):
        schema = required_env(XRT_TECH).schema
        assert (XRT_DETAILS, "TechniqueId") in required_column_gaps(schema)  # no non-null source is declared
        sources = {**rows.NON_NULL_SOURCES, XRT_DETAILS: (XRT_TECH,)}
        assert required_column_gaps(schema, sources) == []
        # an attribute the builders never set is a gap whatever is declared
        gap_schema = required_env("RTTreatedPlan_ImageGuidance").schema
        assert (PLAN, "ImageGuidanceId") in required_column_gaps(
            gap_schema, {**rows.NON_NULL_SOURCES, PLAN: (*rows.NON_NULL_SOURCES[PLAN], "RTTreatedPlan_ImageGuidance")})

    def test_the_writer_refuses_an_empty_required_set_before_any_statement(self):
        e = required_env(XRT_TECH)
        mem = MemoryO3(e.schema)
        writer, result = write(mem, e, build(e, ebrt_bundle(technique="MODULAT_SCANNING")))
        assert not result.committed and result.refused_table == XRT_DETAILS
        assert result.reason == REFUSAL_REQUIRED.format(table=XRT_DETAILS, column="TechniqueId")
        assert mem.statements == [] and writer.counts[XRT_DETAILS].refused == 1

    def test_a_required_set_with_a_value_is_written(self):
        e = required_env(XRT_TECH)
        mem = MemoryO3(e.schema)
        _, result = write(mem, e, build(e, ebrt_bundle()))
        assert result.committed
        assert mem.codes("RTTreatedPlanDetailsXRT_Technique", only_id(mem, XRT_DETAILS)) == {
            e.codes.code_for(XRT_TECH, "VMAT")}

    def test_a_duplicate_in_a_set_is_written_once(self, env):
        mem = MemoryO3(env.schema)
        patient = by_table(build(env, ebrt_bundle()))[PATIENT]
        code = env.codes.code_for(RACE, "White")
        _, result = write(mem, env, (replace(patient, sets={"RaceId": (code, code)}),))
        assert result.committed
        inserts = [s for s in value_statements(mem, "Patient_Race") if s.startswith("INSERT")]
        assert len(inserts) == 1
        assert mem.codes("Patient_Race", only_id(mem, PATIENT)) == {code}


# ------------------------------------------------------------------ the writer (AC8, AC9, AC13, AC14)

class TestPatientRaceSet:
    """AC8."""

    def first_load(self, env, race="White", history_user=HISTORY_USER):
        mem = MemoryO3(env.schema)
        built = tuple(replace(r, history_user=history_user) for r in build(env, ebrt_bundle(race=race)))
        _, result = write(mem, env, built)
        assert result.committed
        return mem

    def test_the_set_is_written_into_patient_race_after_the_parent_insert(self, env):
        mem = self.first_load(env)
        pid = only_id(mem, PATIENT)
        assert mem.codes("Patient_Race", pid) == {env.codes.code_for(RACE, "White")}
        assert mem.values["Patient_Race"][(pid, env.codes.code_for(RACE, "White"))]["HistoryUser"] == HISTORY_USER
        sql = [s for s, _ in mem.statements]
        parent_insert = next(i for i, s in enumerate(sql) if s.startswith("INSERT INTO Patient ("))
        lock = next(i for i, s in enumerate(sql) if "UPDLOCK" in s and "FROM Patient " in s)
        value_insert = next(i for i, s in enumerate(sql) if s.startswith("INSERT INTO Patient_Race"))
        assert parent_insert < lock < value_insert
        _, params = next((s, p) for s, p in mem.statements if s.startswith("INSERT INTO Patient_Race"))
        assert params == (pid, env.codes.code_for(RACE, "White"), HISTORY_USER)  # parameterized, no OUTPUT
        assert "OUTPUT" not in sql[value_insert]

    def test_a_reload_with_the_same_value_writes_nothing_to_the_value_table(self, env):
        mem = self.first_load(env)
        mark = len(mem.statements)
        writer, result = write(mem, env, build(env, ebrt_bundle(race="White")), LATER)
        assert result.committed
        statements = value_statements(mem, "Patient_Race", mark)
        assert kinds(statements) == ["SELECT"]  # the set read only: no INSERT, UPDATE or DELETE
        assert mem.removed == []
        assert writer.counts[PATIENT].unchanged == 1 and writer.counts[PATIENT].updated == 0

    def test_a_different_value_stamps_and_deletes_the_old_code_then_inserts_the_new_one(self, env):
        mem = self.first_load(env, history_user=EARLIER_USER)
        pid = only_id(mem, PATIENT)
        white, asian = (env.codes.code_for(RACE, name) for name in ("White", "Asian"))
        mark = len(mem.statements)
        writer, result = write(mem, env, build(env, ebrt_bundle(race="Asian")), LATER)
        assert result.committed
        assert kinds(value_statements(mem, "Patient_Race", mark)) == ["SELECT", "UPDATE", "DELETE", "INSERT"]
        assert mem.codes("Patient_Race", pid) == {asian}
        assert mem.removed == [("Patient_Race", pid, white, HISTORY_USER)]  # the stamp: who removed the code
        stamp = next((s, p) for s, p in mem.statements[mark:] if s.startswith("UPDATE Patient_Race"))
        assert stamp[1] == (HISTORY_USER, pid, white)
        assert writer.counts[PATIENT].updated == 1 and writer.counts[PATIENT].unchanged == 0

    def test_a_reload_with_no_value_stamps_and_empties_the_set(self, env):
        mem = self.first_load(env, history_user=EARLIER_USER)
        pid = only_id(mem, PATIENT)
        white = env.codes.code_for(RACE, "White")
        mark = len(mem.statements)
        _, result = write(mem, env, build(env, ebrt_bundle(race=None)), LATER)
        assert result.committed
        assert kinds(value_statements(mem, "Patient_Race", mark)) == ["SELECT", "UPDATE", "DELETE"]
        assert mem.codes("Patient_Race", pid) == set()
        assert mem.removed == [("Patient_Race", pid, white, HISTORY_USER)]

    def test_a_mis_cased_stored_code_is_removed_before_the_wanted_code_is_inserted(self, env):
        """CR-2: the collation ignores case, so INSERT 'ABC' while 'abc' is stored would hit the primary key."""
        mem = MemoryO3(env.schema)
        patient = by_table(build(env, ebrt_bundle()))[PATIENT]
        write(mem, env, (replace(patient, sets={"RaceId": ("SYNTHETIC_abc",)}),))
        pid = only_id(mem, PATIENT)
        assert mem.codes("Patient_Race", pid) == {"SYNTHETIC_abc"}
        mark = len(mem.statements)
        _, result = write(mem, env, (replace(patient, sets={"RaceId": ("SYNTHETIC_ABC",)}),), LATER)
        assert result.committed
        writes = [(s.split(" ", 1)[0], p) for s, p in mem.statements[mark:]
                  if re.search(r"(?<![\w.])Patient_Race(?!\w)", s) and not s.startswith("SELECT")]
        assert writes == [("UPDATE", (HISTORY_USER, pid, "SYNTHETIC_abc")), ("DELETE", (pid, "SYNTHETIC_abc")),
                          ("INSERT", (pid, "SYNTHETIC_ABC", HISTORY_USER))]
        assert mem.codes("Patient_Race", pid) == {"SYNTHETIC_ABC"}
        assert mem.removed == [("Patient_Race", pid, "SYNTHETIC_abc", HISTORY_USER)]

    def test_both_removals_precede_the_insert_when_two_stored_codes_go_and_one_arrives(self, env):
        """W1-N3: each removal is a stamp then a DELETE; an interleaved remove, INSERT, remove would fail."""
        mem = MemoryO3(env.schema)
        patient = by_table(build(env, ebrt_bundle()))[PATIENT]
        write(mem, env, (replace(patient, sets={"RaceId": ("SYNTHETIC_a", "SYNTHETIC_b")}),))
        pid = only_id(mem, PATIENT)
        mark = len(mem.statements)
        _, result = write(mem, env, (replace(patient, sets={"RaceId": ("SYNTHETIC_c",)}),), LATER)
        assert result.committed
        assert kinds(value_statements(mem, "Patient_Race", mark)) == [
            "SELECT", "UPDATE", "DELETE", "UPDATE", "DELETE", "INSERT"]
        writes = [(s.split(" ", 1)[0], p) for s, p in mem.statements[mark:]
                  if re.search(r"(?<![\w.])Patient_Race(?!\w)", s) and not s.startswith("SELECT")]
        assert writes == [("UPDATE", (HISTORY_USER, pid, "SYNTHETIC_a")), ("DELETE", (pid, "SYNTHETIC_a")),
                          ("UPDATE", (HISTORY_USER, pid, "SYNTHETIC_b")), ("DELETE", (pid, "SYNTHETIC_b")),
                          ("INSERT", (pid, "SYNTHETIC_c", HISTORY_USER))]
        assert mem.codes("Patient_Race", pid) == {"SYNTHETIC_c"}

    def test_every_removal_precedes_every_insert_when_two_codes_are_added_and_one_removed(self, env):
        mem = MemoryO3(env.schema)
        patient = by_table(build(env, ebrt_bundle()))[PATIENT]
        write(mem, env, (replace(patient, sets={"RaceId": ("SYNTHETIC_a", "SYNTHETIC_b")}),))
        pid = only_id(mem, PATIENT)
        mark = len(mem.statements)
        write(mem, env, (replace(patient, sets={"RaceId": ("SYNTHETIC_b", "SYNTHETIC_z", "SYNTHETIC_c")}),), LATER)
        writes = [(s.split(" ", 1)[0], p) for s, p in mem.statements[mark:]
                  if re.search(r"(?<![\w.])Patient_Race(?!\w)", s) and not s.startswith("SELECT")]
        assert writes == [("UPDATE", (HISTORY_USER, pid, "SYNTHETIC_a")), ("DELETE", (pid, "SYNTHETIC_a")),
                          ("INSERT", (pid, "SYNTHETIC_z", HISTORY_USER)),  # the loader's order, not sorted
                          ("INSERT", (pid, "SYNTHETIC_c", HISTORY_USER))]
        assert mem.codes("Patient_Race", pid) == {"SYNTHETIC_b", "SYNTHETIC_z", "SYNTHETIC_c"}

    def test_a_set_with_two_codes_replaces_only_the_difference(self, env):
        mem = MemoryO3(env.schema)
        patient = by_table(build(env, ebrt_bundle()))[PATIENT]
        a, b, c = (env.codes.code_for(RACE, n) for n in ("White", "Asian", "Black or African American"))
        write(mem, env, (replace(patient, sets={"RaceId": (a, b)}),))
        pid = only_id(mem, PATIENT)
        mark = len(mem.statements)
        write(mem, env, (replace(patient, sets={"RaceId": (b, c)}),), LATER)
        assert mem.codes("Patient_Race", pid) == {b, c}
        assert [p for s, p in mem.statements[mark:] if s.startswith("INSERT INTO Patient_Race")] == [
            (pid, c, HISTORY_USER)]
        assert [r[2] for r in mem.removed] == [a]

    def test_a_set_only_change_counts_the_row_updated_once_even_with_a_column_change(self, env):
        mem = self.first_load(env)
        built = build(env, ebrt_bundle(race="Asian"))
        patient = by_table(built)[PATIENT]
        both = replace(patient, owned={**patient.owned, "CauseOfDeath": "SYNTHETIC cause"})
        writer, result = write(mem, env, (both,), LATER)
        assert result.committed
        assert writer.counts[PATIENT].updated == 1 and writer.counts[PATIENT].unchanged == 0

    def test_an_error_in_a_set_statement_rolls_the_patient_back_with_a_fixed_reason(self, env):
        import pyodbc

        mem = MemoryO3(env.schema)
        mem.fail("INSERT INTO Patient_Race", pyodbc.IntegrityError("23000", "SYNTHETIC driver text"))
        writer, result = write(mem, env, build(env, ebrt_bundle()))
        assert not result.committed and result.reason == "database error: IntegrityError"
        assert "SYNTHETIC" not in result.reason and writer.counts[PATIENT].refused == 1


class TestOtherOwnedSets:
    """AC9: technique sets behave as Race; the always-empty ones are stamped and emptied."""

    @pytest.mark.parametrize(("table", "attribute", "column", "bundle_a", "bundle_b", "value_a", "value_b"), [
        (XRT_DETAILS, XRT_TECH, "TechniqueId", ebrt_bundle(technique="ARC VMAT"), ebrt_bundle(technique="STATIC IMRT"),
         "VMAT", "IMRT"),
        (BRACHY_DETAILS, BRACHY_TECH, "TechniqueId", brachy_bundle("INTERSTITIAL"), brachy_bundle("INTRACAVITARY"),
         "INSTIT", "CAV"),
    ])
    def test_a_technique_set_behaves_as_race(self, env, table, attribute, column, bundle_a, bundle_b, value_a, value_b):
        mem = MemoryO3(env.schema)
        value_table = env.schema.value_table(table, column).name
        write(mem, env, build(env, bundle_a))
        details = only_id(mem, table)
        old, new = env.codes.code_for(attribute, value_a), env.codes.code_for(attribute, value_b)
        assert mem.codes(value_table, details) == {old}
        mark = len(mem.statements)
        write(mem, env, build(env, bundle_a), LATER)
        assert kinds(value_statements(mem, value_table, mark)) == ["SELECT"]
        mark = len(mem.statements)
        write(mem, env, build(env, bundle_b), LATER)
        assert kinds(value_statements(mem, value_table, mark)) == ["SELECT", "UPDATE", "DELETE", "INSERT"]
        assert mem.codes(value_table, details) == {new}
        assert mem.removed == [(value_table, details, old, HISTORY_USER)]

    @pytest.mark.parametrize(("table", "attribute", "column", "bundle"), [
        (PLAN, ADAPT, "AdaptationOrRevisionId", ebrt_bundle()),
        (XRT_DETAILS, XRT_LEAF, "IMRTLeafMotionId", ebrt_bundle()),
        (BRACHY_DETAILS, BRACHY_DEV, "DeliveryDeviceId", brachy_bundle()),
    ])
    def test_an_always_empty_set_stamps_and_deletes_a_seeded_code(self, env, table, attribute, column, bundle):
        mem = MemoryO3(env.schema)
        write(mem, env, build(env, bundle))
        parent = only_id(mem, table)
        value_table = env.schema.value_table(table, column).name
        assert mem.codes(value_table, parent) == set()
        seeded = sorted(env.codes.codes_for(attribute))[0]
        mem.seed_value(value_table, parent, seeded, history_user="SYNTHETIC person")
        mark = len(mem.statements)
        writer, result = write(mem, env, build(env, bundle), LATER)
        assert result.committed
        assert kinds(value_statements(mem, value_table, mark)) == ["SELECT", "UPDATE", "DELETE"]
        assert mem.codes(value_table, parent) == set()
        assert mem.removed == [(value_table, parent, seeded, HISTORY_USER)]
        assert writer.counts[table].updated == 1

    def test_only_the_rows_own_sets_are_touched(self, env):
        """A stored code of a value table the loader does not own (RTTreatedPlan_ImageGuidance) is left alone."""
        mem = MemoryO3(env.schema)
        write(mem, env, build(env, ebrt_bundle()))
        plan = only_id(mem, PLAN)
        mem.seed_value("RTTreatedPlan_ImageGuidance", plan, "SYNTHETIC_CODE")
        mark = len(mem.statements)
        write(mem, env, build(env, ebrt_bundle()), LATER)
        assert value_statements(mem, "RTTreatedPlan_ImageGuidance", mark) == []
        assert mem.codes("RTTreatedPlan_ImageGuidance", plan) == {"SYNTHETIC_CODE"}


class TestSharedDeliveryDeviceSet:
    """AC10 (D8): the XRT DeliveryDevice set is shared with ingest-dicom and keeps today's single-column rule."""

    @staticmethod
    def load(env, machine="TB_SD_2022", start=RUN_START, mem=None):
        mem = mem or MemoryO3(env.schema)
        writer, result = write(mem, env, build(env, ebrt_bundle(machine=machine)), start)
        assert result.committed
        return mem, writer

    @staticmethod
    def code(env, name):
        return env.codes.code_for(XRT_DEV, name)

    @staticmethod
    def parent_updates(mem, mark=0):
        return [s for s, _ in mem.statements[mark:] if s.startswith(f"UPDATE {XRT_DETAILS} SET")]

    def test_the_first_load_writes_the_set_and_records_it_sorted_in_shared_values(self, env):
        mem, writer = self.load(env)
        details = only_id(mem, XRT_DETAILS)
        linac = self.code(env, "Linac")
        assert mem.codes(XRT_DEV, details) == {linac}
        assert mem.values[XRT_DEV][(details, linac)]["HistoryUser"] == HISTORY_USER
        assert mem.shared_values(XRT_DETAILS, details) == {"DeliveryDeviceId": [linac]}
        assert writer.counts[XRT_DETAILS].inserted == 1
        _, params = next((s, p) for s, p in mem.statements if s.startswith(f"INSERT INTO {XRT_DEV}"))
        assert params == (details, linac, HISTORY_USER)

    def test_the_shared_set_never_reaches_the_parent_rows_shared_dict(self, env):
        built = by_table(build(env, ebrt_bundle()))[XRT_DETAILS]
        assert built.shared == {} and set(built.shared_sets) == {"DeliveryDeviceId"}
        mem, _ = self.load(env)
        assert not any("DeliveryDeviceId" in s for s, _ in mem.statements
                       if re.match(rf"(INSERT INTO|UPDATE) {XRT_DETAILS}\b(?!_)", s))

    def test_a_reload_with_the_same_machine_reads_the_set_and_writes_nothing(self, env):
        mem, _ = self.load(env)
        details = only_id(mem, XRT_DETAILS)
        mark = len(mem.statements)
        _, writer = self.load(env, start=LATER, mem=mem)
        assert kinds(value_statements(mem, XRT_DEV, mark)) == ["SELECT"]
        assert mem.removed == []
        assert writer.counts[XRT_DETAILS].unchanged == 1 and writer.counts[XRT_DETAILS].updated == 0
        assert mem.shared_values(XRT_DETAILS, details) == {"DeliveryDeviceId": [self.code(env, "Linac")]}

    def test_a_changed_machine_replaces_the_set_when_it_still_equals_shared_values(self, env):
        mem, _ = self.load(env)
        details = only_id(mem, XRT_DETAILS)
        mark = len(mem.statements)
        _, writer = self.load(env, machine="HA_ET_2062", start=LATER, mem=mem)
        ring, linac = self.code(env, "Ring Linac"), self.code(env, "Linac")
        assert kinds(value_statements(mem, XRT_DEV, mark)) == ["SELECT", "UPDATE", "DELETE", "INSERT"]
        assert mem.codes(XRT_DEV, details) == {ring}
        assert mem.removed == [(XRT_DEV, details, linac, HISTORY_USER)]
        assert mem.shared_values(XRT_DETAILS, details) == {"DeliveryDeviceId": [ring]}
        assert writer.counts[XRT_DETAILS].updated == 1 and writer.counts[XRT_DETAILS].unchanged == 0

    def test_a_shared_set_write_alone_counts_the_row_updated_without_a_parent_update(self, env):
        mem, _ = self.load(env, machine="SYNTHETIC_MACHINE")
        details = only_id(mem, XRT_DETAILS)
        assert mem.codes(XRT_DEV, details) == set()
        mark = len(mem.statements)
        _, writer = self.load(env, start=LATER, mem=mem)
        assert mem.codes(XRT_DEV, details) == {self.code(env, "Linac")}
        assert writer.counts[XRT_DETAILS].updated == 1 and writer.counts[XRT_DETAILS].unchanged == 0
        assert self.parent_updates(mem, mark) == []
        assert kinds(value_statements(mem, XRT_DEV, mark)) == ["SELECT", "INSERT"]

    def test_a_set_ingest_dicom_changed_is_left_alone_and_shared_values_is_kept(self, env):
        mem, _ = self.load(env)
        details = only_id(mem, XRT_DETAILS)
        ingest = self.code(env, "Ring Linac")
        mem.replace_set(XRT_DEV, details, [ingest])
        mark = len(mem.statements)
        _, writer = self.load(env, start=LATER, mem=mem)
        assert kinds(value_statements(mem, XRT_DEV, mark)) == ["SELECT"]
        assert mem.codes(XRT_DEV, details) == {ingest} and mem.removed == []
        assert mem.shared_values(XRT_DETAILS, details) == {"DeliveryDeviceId": [self.code(env, "Linac")]}
        assert writer.counts[XRT_DETAILS].unchanged == 1

    def test_ingest_dicoms_set_stays_even_when_it_equals_the_loaders_new_set(self, env):
        """Today's single-column corner: held != SharedValues, so nothing is written and SharedValues is not moved."""
        mem, _ = self.load(env)
        details = only_id(mem, XRT_DETAILS)
        ring = self.code(env, "Ring Linac")
        mem.replace_set(XRT_DEV, details, [ring])
        mark = len(mem.statements)
        self.load(env, machine="HA_ET_2062", start=LATER, mem=mem)
        assert kinds(value_statements(mem, XRT_DEV, mark)) == ["SELECT"]
        assert mem.shared_values(XRT_DETAILS, details) == {"DeliveryDeviceId": [self.code(env, "Linac")]}

    def test_an_emptied_stored_set_is_written_again(self, env):
        mem, _ = self.load(env)
        details = only_id(mem, XRT_DETAILS)
        mem.replace_set(XRT_DEV, details, [])
        _, writer = self.load(env, machine="HA_ET_2062", start=LATER, mem=mem)
        ring = self.code(env, "Ring Linac")
        assert mem.codes(XRT_DEV, details) == {ring}
        assert mem.shared_values(XRT_DETAILS, details) == {"DeliveryDeviceId": [ring]}
        assert writer.counts[XRT_DETAILS].updated == 1

    def test_an_empty_loader_set_never_changes_the_stored_set_or_shared_values(self, env):
        mem, _ = self.load(env)
        details = only_id(mem, XRT_DETAILS)
        mark = len(mem.statements)
        _, writer = self.load(env, machine="SYNTHETIC_MACHINE", start=LATER, mem=mem)
        assert [k for k in kinds(value_statements(mem, XRT_DEV, mark)) if k != "SELECT"] == []
        assert mem.codes(XRT_DEV, details) == {self.code(env, "Linac")} and mem.removed == []
        assert mem.shared_values(XRT_DETAILS, details) == {"DeliveryDeviceId": [self.code(env, "Linac")]}
        assert writer.counts[XRT_DETAILS].unchanged == 1
        # the kept entry still lets the next mapped run replace the set
        self.load(env, machine="HA_ET_2062", start=LATER, mem=mem)
        assert mem.codes(XRT_DEV, details) == {self.code(env, "Ring Linac")}

    def test_a_kept_shared_values_entry_survives_a_run_that_leaves_the_set_alone(self, env):
        mem, _ = self.load(env)
        details = only_id(mem, XRT_DETAILS)
        mem.replace_set(XRT_DEV, details, [self.code(env, "Ring Linac")])
        self.load(env, machine="HA_ET_2062", start=LATER, mem=mem)
        assert mem.shared_values(XRT_DETAILS, details) == {"DeliveryDeviceId": [self.code(env, "Linac")]}
        mem.replace_set(XRT_DEV, details, [self.code(env, "Linac")])  # ingest-dicom restores what the loader wrote
        self.load(env, machine="HA_ET_2062", start=LATER, mem=mem)
        assert mem.codes(XRT_DEV, details) == {self.code(env, "Ring Linac")}

    def test_a_row_with_no_recorded_set_leaves_a_stored_set_alone(self, env):
        """An adopted row (no SharedValues yet) that ingest-dicom already filled is not overwritten."""
        mem, _ = self.load(env)
        details = only_id(mem, XRT_DETAILS)
        (sidecar,) = [r for r in mem.sidecar.values() if r["O3Table"] == XRT_DETAILS]
        sidecar["SharedValues"] = None
        mem.replace_set(XRT_DEV, details, [self.code(env, "Ring Linac")])
        self.load(env, start=LATER, mem=mem)
        assert mem.codes(XRT_DEV, details) == {self.code(env, "Ring Linac")}
        assert mem.shared_values(XRT_DETAILS, details) is None

    def test_a_scalar_shared_values_entry_counts_as_nothing_recorded(self, env):
        mem, _ = self.load(env)
        details = only_id(mem, XRT_DETAILS)
        (sidecar,) = [r for r in mem.sidecar.values() if r["O3Table"] == XRT_DETAILS]
        linac = self.code(env, "Linac")
        sidecar["SharedValues"] = json.dumps({"DeliveryDeviceId": linac})  # the pre-#270 single-column form
        mark = len(mem.statements)
        self.load(env, machine="HA_ET_2062", start=LATER, mem=mem)
        assert kinds(value_statements(mem, XRT_DEV, mark)) == ["SELECT"]  # not equal to a string's characters
        assert mem.codes(XRT_DEV, details) == {linac}

    def test_two_codes_are_recorded_sorted_and_compared_without_order(self, env):
        mem = MemoryO3(env.schema)
        built = build(env, ebrt_bundle())
        a, b = sorted(env.codes.codes_for(XRT_DEV))[:2]

        def with_set(*codes):
            return tuple(replace(r, shared_sets={"DeliveryDeviceId": codes}) if r.table == XRT_DETAILS else r
                         for r in built)

        write(mem, env, with_set(b, a, b))  # first-occurrence order, one duplicate
        details = only_id(mem, XRT_DETAILS)
        assert mem.codes(XRT_DEV, details) == {a, b}
        assert mem.shared_values(XRT_DETAILS, details) == {"DeliveryDeviceId": [a, b]}
        mark = len(mem.statements)
        _, result = write(mem, env, with_set(a, b), LATER)
        assert result.committed and kinds(value_statements(mem, XRT_DEV, mark)) == ["SELECT"]
        write(mem, env, with_set(a), LATER)  # stored {a, b} equals the record: replaced
        assert mem.codes(XRT_DEV, details) == {a} and mem.shared_values(XRT_DETAILS, details) == {"DeliveryDeviceId": [a]}

    def test_the_shared_set_read_is_preceded_by_the_parent_row_lock_even_without_owned_sets(self, env):
        mem = MemoryO3(env.schema)
        built = tuple(replace(r, sets={}) if r.table == XRT_DETAILS else r for r in build(env, ebrt_bundle()))
        write(mem, env, built)
        details = only_id(mem, XRT_DETAILS)
        lock = f"SELECT 1 FROM {XRT_DETAILS} WITH (UPDLOCK, HOLDLOCK) WHERE {XRT_DETAILS}Id = ?"
        read = f"SELECT DeliveryDeviceId FROM {XRT_DEV} WHERE {XRT_DETAILS}Id = ?"
        sql = [(s, p) for s, p in mem.statements]
        assert (lock, (details,)) in sql and (read, (details,)) in sql
        assert sql.index((lock, (details,))) < sql.index((read, (details,)))
        assert sum(1 for s, _ in sql if s == lock) == 1

    def test_the_lock_is_taken_once_per_row_for_owned_and_shared_sets(self, env):
        mem, _ = self.load(env)
        locks = [s for s, _ in mem.statements if "UPDLOCK" in s and f"FROM {XRT_DETAILS} " in s]
        assert len(locks) == 1

    def test_an_empty_shared_set_on_a_new_row_records_nothing(self, env):
        mem, _ = self.load(env, machine="SYNTHETIC_MACHINE")
        assert mem.shared_values(XRT_DETAILS, only_id(mem, XRT_DETAILS)) is None
        assert "INSERT" not in kinds(value_statements(mem, XRT_DEV))


class TestLockAndStatementShapes:
    """AC13 and AC14."""

    def full_run(self, env):
        mem = MemoryO3(env.schema)
        write(mem, env, build(env, ebrt_bundle()))
        write(mem, env, build(env, ebrt_bundle(race="Asian", technique="STATIC IMRT")), LATER)
        write(mem, env, build(env, brachy_bundle()), LATER)
        return mem

    def test_every_set_read_is_preceded_by_a_lock_select_on_its_parent_in_the_same_transaction(self, env):
        mem = self.full_run(env)
        value_tables = {v.name: t for t in rows.WRITTEN_TABLES for v in env.schema.value_tables(t)}
        reads = 0
        for index, (sql, params) in enumerate(mem.statements):
            found = re.match(r"SELECT \w+ FROM (\w+) WHERE (\w+) = \?$", sql)
            if not found or found.group(1) not in value_tables:
                continue
            reads += 1
            parent = value_tables[found.group(1)]
            lock = f"SELECT 1 FROM {parent} WITH (UPDLOCK, HOLDLOCK) WHERE {parent}Id = ?"
            last_lock = max(i for i, (s, p) in enumerate(mem.statements[:index]) if s == lock and p == params)
            # ``events`` also holds COMMIT / ROLLBACK, so map statement indices to event indices first
            position = [i for i, e in enumerate(mem.events) if e not in ("COMMIT", "ROLLBACK")]
            assert not any(e in ("COMMIT", "ROLLBACK")
                           for e in mem.events[position[last_lock]:position[index]])  # same transaction
        assert reads >= 6

    def test_a_lock_is_one_parameterized_select_with_both_hints(self, env):
        mem = self.full_run(env)
        locks = [(s, p) for s, p in mem.statements if "UPDLOCK" in s]
        assert locks and all(re.fullmatch(r"SELECT 1 FROM \w+ WITH \(UPDLOCK, HOLDLOCK\) WHERE \w+ = \?", s)
                             and len(p) == 1 and isinstance(p[0], int) for s, p in locks)

    def test_a_row_without_sets_takes_no_lock(self, env):
        mem = MemoryO3(env.schema)
        info = [r for r in build(env, ebrt_bundle()) if r.table == rows.PATIENT_INFORMATION]
        assert info and not info[0].sets  # the loader owns no multi column of PatientInformation
        patient = by_table(build(env, ebrt_bundle()))[PATIENT]
        write(mem, env, (replace(patient, sets={}), *info))
        assert mem.statements and not [s for s, _ in mem.statements if "UPDLOCK" in s]

    def test_multi_columns_never_appear_in_a_parent_tables_statements(self, env):
        mem = self.full_run(env)
        value_tables = set(env.schema.value_table_names())
        multi = {t: {v.column for v in env.schema.value_tables(t)} for t in rows.WRITTEN_TABLES}
        checked = 0
        for sql, _ in mem.statements:
            found = (re.match(r"INSERT INTO (\w+)", sql) or re.match(r"UPDATE (\w+)", sql)
                     or re.match(r"SELECT .*? FROM (\w+)", sql))
            if not found or found.group(1) not in multi or found.group(1) in value_tables:
                continue
            checked += 1
            words = set(re.findall(r"\w+", sql.split("UPDLOCK")[0]))
            assert not words & multi[found.group(1)], sql
        assert checked > 20

    def test_a_built_row_never_has_a_multi_column_in_owned_or_shared(self, env):
        for bundle in (ebrt_bundle(), brachy_bundle()):
            for row in build(env, bundle):
                multi = {v.column for v in env.schema.value_tables(row.table)}
                assert not multi & (set(row.owned) | set(row.shared) | set(row.natural_key))
                assert set(row.sets) | set(row.shared_sets) <= multi

    def test_statements_and_refusals_carry_no_value(self, env):
        mem = self.full_run(env)
        value_sql = [s for t in env.schema.value_table_names() for s in value_statements(mem, t)]
        assert value_sql and not any(re.search(r"O3_\d{7}_\d{5}|White|Asian|SYNTHETIC", s) for s in value_sql)
        e = required_env(XRT_TECH)
        _, result = write(MemoryO3(e.schema), e, build(e, ebrt_bundle(technique="MODULAT_SCANNING")))
        assert result.reason == "required value missing: RTTreatedPlanDetailsXRT.TechniqueId"
