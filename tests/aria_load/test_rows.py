"""Tests for the per-patient row builders (spec 2026-12-04-aria-load.md, 5.1-5.7, 7.3, 7.4). Synthetic data only."""
from __future__ import annotations

import ast
import dataclasses
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from api.data_model import O3DataModel
from aria_load import rows, rules
from aria_load.maps import load_maps
from aria_load.models import (
    BillingDay,
    BrachyRecord,
    CourseRecord,
    PatientBundle,
    PatientRecord,
    PlanRecord,
    TreatmentRecord,
)
from aria_load.rows import RowRef, RowSchema

D = Decimal
ROOT = Path(__file__).resolve().parent.parent.parent
FIXED_SCHEMA = ROOT / "src" / "Resources" / "O3_20261106_Fixed.json"
ROWS_SOURCE = ROOT / "src" / "aria_load" / "rows.py"

T0 = datetime(2026, 3, 2, 8, 0)
HOSPITAL = "OSUCCC - James"


@pytest.fixture(scope="module")
def maps():
    return load_maps()


@pytest.fixture(scope="module")
def schema():
    return RowSchema(O3DataModel(str(FIXED_SCHEMA)))


def rec(plan=11, t=T0, status="Treated", dtype="TREATMENT", rtype="X", energy=6000, fx=1, key=7,
        machine="TB_SD_2022", hosp=HOSPITAL):
    return TreatmentRecord(
        ctr_plan_setup_ser=plan, record_time=t, record_status=status, treatment_delivery_type=dtype,
        radiation_type=rtype, nominal_energy=None if energy is None else D(energy), fraction_number=fx,
        dim_actual_machine_id=key, actual_machine_id=machine, machine_hospital_name=hosp)


def make_patient(**kw):
    base = dict(
        dim_patient_id=1, ctr_patient_ser=101, patient_id="SYNTHETIC_MRN_1", date_of_birth=date(2000, 1, 1),
        death_date=datetime(2004, 1, 1, 14, 30), death_status="Dead", death_cause="SYNTHETIC cause",
        gender="Male", race="White", language="English", clinical_trial="Yes",
        hstry_datetime=datetime(2026, 3, 1, 12, 30), postal_code="SYNTHETIC_ZIP")
    base.update(kw)
    return PatientRecord(**base)


def make_course(**kw):
    base = dict(ctr_course_ser=21, course_id="SYNTHETIC_COURSE", intent_label="Curative")
    base.update(kw)
    return CourseRecord(**base)


def make_plan(**kw):
    base = dict(
        ctr_plan_setup_ser=11, ctr_course_ser=21, plan_setup_id="SYNTHETIC_PLAN", plan_uid="FAKE_UID_1",
        treatment_type="Linac", rt_treatment_technique="ARC VMAT", energy_mode="", volume_id="SYNTHETIC_PTV",
        primary_ref_point_planned=D("30"), no_fractions=10, no_fractions_treated=10,
        treatment_orientation="HFS")
    base.update(kw)
    return PlanRecord(**base)


def ebrt_bundle(**plan_kw):
    return PatientBundle(
        make_patient(), (make_course(),), (make_plan(**plan_kw),),
        (rec(t=T0, fx=1), rec(t=T0.replace(day=3), fx=2)))


def by_table(built):
    return {r.table: r for r in built}


# ------------------------------------------------------------------ schema resolver

class TestRowSchema:
    def test_columns_come_from_the_ddl_naming(self, schema):
        assert schema.column(rows.PATIENT, "Patient_MRN") == "MRN"
        assert schema.column(rows.PATIENT, "Patient_SexAtBirth") == "SexAtBirthId"
        assert schema.column(rows.PLAN, "RTTreatedPlan_DoseDeliveryCategory") == "DoseDeliveryCategoryId"

    def test_unknown_attribute_raises(self, schema):
        with pytest.raises(KeyError):
            schema.column(rows.PATIENT, "Patient_NoSuchThing")

    def test_parent_and_identity_columns(self, schema):
        assert schema.parent_column(rows.COURSE, rows.PATIENT) == "PatientId"
        assert schema.parent_column(rows.PLAN, rows.COURSE) == "RTCourseId"
        assert schema.parent_column(rows.XRT_DETAILS, rows.PLAN) == "RTTreatedPlanId"
        assert schema.identity_column(rows.PLAN) == "RTTreatedPlanId"
        assert schema.identity_column(rows.COURSE) == "RTCourseId"
        with pytest.raises(KeyError):
            schema.parent_column(rows.PLAN, rows.PATIENT)

    def test_patient_has_no_parent(self, schema):
        assert not [s for s in schema.specs(rows.PATIENT) if s.name == "PatientId"]


# ------------------------------------------------------------------ Patient 5.1

class TestPatientRow:
    def test_columns_of_spec_5_1(self, maps, schema):
        row = rows.build_patient_row(ebrt_bundle(), maps, schema)
        assert row.table == "Patient"
        assert row.owned == {
            "MRN": "SYNTHETIC_MRN_1", "PatIDS": "Aria",
            "DateOfBirth": date(2000, 1, 1), "YearOfBirth": 2000,
            "DateOfDeath": date(2004, 1, 1), "AgeAtDeath": D("4.0000"),
            "CauseOfDeath": "SYNTHETIC cause", "SexAtBirthId": "Male", "RaceId": "White", "EthnicityId": None}
        assert row.shared == {}
        assert row.natural_key == {"MRN": "SYNTHETIC_MRN_1"}
        assert row.natural_scope == "root"
        assert row.parent is None and row.parent_column is None

    def test_date_of_death_is_a_date_not_a_datetime(self, maps, schema):
        row = rows.build_patient_row(ebrt_bundle(), maps, schema)
        died = row.owned["DateOfDeath"]
        assert type(died) is date

    def test_patids_default_and_override(self, maps, schema):
        b = ebrt_bundle()
        assert rows.build_patient_row(b, maps, schema, patids="SYNTHETIC_SITE").owned["PatIDS"] == "SYNTHETIC_SITE"
        assert rows.build_patient_row(b, maps, schema, patids="  ").owned["PatIDS"] == "Aria"
        assert rows.build_patient_row(b, maps, schema, patids=None).owned["PatIDS"] == "Aria"

    def test_missing_dates_give_none(self, maps, schema):
        p = make_patient(date_of_birth=None, death_date=None, death_cause="  ")
        row = rows.build_patient_row(PatientBundle(p), maps, schema)
        assert row.owned["DateOfBirth"] is None and row.owned["YearOfBirth"] is None
        assert row.owned["DateOfDeath"] is None and row.owned["AgeAtDeath"] is None
        assert row.owned["CauseOfDeath"] is None

    def test_age_at_death_needs_both_dates(self, maps, schema):
        p = make_patient(date_of_birth=None)
        assert rows.build_patient_row(PatientBundle(p), maps, schema).owned["AgeAtDeath"] is None

    def test_datetime_dob_becomes_a_date(self, maps, schema):
        p = make_patient(date_of_birth=datetime(1960, 5, 17, 9, 30))
        owned = rows.build_patient_row(PatientBundle(p), maps, schema).owned
        assert owned["DateOfBirth"] == date(1960, 5, 17) and type(owned["DateOfBirth"]) is date
        assert owned["YearOfBirth"] == 1960

    @pytest.mark.parametrize("gender, expected", [
        ("Male", "Male"), ("Female", "Female"), ("Unknown", "Not Disclosed"), ("Not Stated", "Not Disclosed"),
        ("Other", None), ("Transsexual", None), (None, None)])
    def test_sex_map(self, maps, schema, gender, expected):
        p = make_patient(gender=gender)
        assert rows.build_patient_row(PatientBundle(p), maps, schema).owned["SexAtBirthId"] == expected

    def test_hispanic_race_sets_ethnicity_and_not_race(self, maps, schema):
        p = make_patient(race="Hispanic")
        owned = rows.build_patient_row(PatientBundle(p), maps, schema).owned
        assert owned["EthnicityId"] == "Hispanic or Latino"
        assert owned["RaceId"] is None

    @pytest.mark.parametrize("race, expected", [
        ("White", "White"), ("Black", "Black or African American"), ("Chinese", "Asian"),
        ("Unknown", "Indeterminate"), (None, None)])
    def test_race_map_leaves_ethnicity_null(self, maps, schema, race, expected):
        p = make_patient(race=race)
        owned = rows.build_patient_row(PatientBundle(p), maps, schema).owned
        assert owned["RaceId"] == expected
        assert owned["EthnicityId"] is None

    def test_blank_mrn_becomes_none_so_the_writer_refuses(self, maps, schema):
        row = rows.build_patient_row(PatientBundle(make_patient(patient_id="   ")), maps, schema)
        assert row.owned["MRN"] is None
        assert row.natural_key == {"MRN": None}

    def test_source_keys(self, maps, schema):
        row = rows.build_patient_row(ebrt_bundle(), maps, schema)
        assert (row.source_table, row.source_key, row.patient_source_key) == ("DimPatient", "101", "101")
        assert row.ref == RowRef("Patient", "101")
        assert row.history_user == "py-o3 load-aria"

    def test_unmapped_counts_use_labels_and_never_the_ethnicity_map(self, maps, schema):
        p = make_patient(gender="Other", race="Hispanic")
        row = rows.build_patient_row(PatientBundle(p), maps, schema)
        assert set(row.unmapped) == {("sex", "Other", 1), ("race", "Hispanic", 1)}
        p2 = make_patient(gender="SYNTHETIC_ODD", race="SYNTHETIC_RACE")
        row2 = rows.build_patient_row(PatientBundle(p2), maps, schema)
        assert set(row2.unmapped) == {("sex", "<other>", 1), ("race", "<other>", 1)}
        assert not any("SYNTHETIC" in label for _, label, _ in row2.unmapped)


# ------------------------------------------------------------------ PatientInformation 5.2

class TestPatientInformationRow:
    def test_columns_of_spec_5_2(self, maps, schema):
        row = rows.build_patient_information_row(ebrt_bundle(), maps, schema)
        assert row.table == "PatientInformation"
        assert row.owned == {
            "DateOfRecord": date(2026, 3, 1), "AgeAtRecord": D("26.1629"), "VitalStatusId": "Dead",
            "HasBeenOnAnyClinicalTrial": 1, "PostalCodeDomicile": "SYNTHETIC_ZIP",
            "LanguageSpokenAtHomeId": "English"}
        assert row.shared == {}
        assert row.natural_key == {}
        assert row.natural_scope == "parent"
        assert row.parent == RowRef("Patient", "101")
        assert row.parent_column == "PatientId"
        assert (row.source_table, row.source_key, row.patient_source_key) == ("DimPatient", "101", "101")

    def test_vital_status_and_trial_rules(self, maps, schema):
        p = make_patient(death_date=None, death_status="Alive", clinical_trial="No", language=None, postal_code=None)
        owned = rows.build_patient_information_row(PatientBundle(p), maps, schema).owned
        assert owned["VitalStatusId"] == "Alive"
        assert owned["HasBeenOnAnyClinicalTrial"] is None
        assert owned["LanguageSpokenAtHomeId"] is None and owned["PostalCodeDomicile"] is None
        p = make_patient(death_date=None, death_status=None)
        assert rows.build_patient_information_row(PatientBundle(p), maps, schema).owned["VitalStatusId"] is None

    def test_missing_hstry_date_gives_none(self, maps, schema):
        p = make_patient(hstry_datetime=None)
        assert rows.build_patient_information_row(PatientBundle(p), maps, schema).owned["DateOfRecord"] is None

    def test_age_at_record_is_age_years_at_date_of_record(self, maps, schema):
        p = make_patient(date_of_birth=date(1990, 6, 15), hstry_datetime=datetime(2026, 3, 1, 23, 59))
        age = rows.build_patient_information_row(PatientBundle(p), maps, schema).owned["AgeAtRecord"]
        assert age == rules.age_years(date(2026, 3, 1), date(1990, 6, 15))
        assert isinstance(age, Decimal) and age.as_tuple().exponent == -4

    def test_age_at_record_none_without_dob(self, maps, schema):
        p = make_patient(date_of_birth=None)
        assert rows.build_patient_information_row(PatientBundle(p), maps, schema).owned["AgeAtRecord"] is None

    def test_age_at_record_none_without_date_of_record(self, maps, schema):
        p = make_patient(hstry_datetime=None)
        owned = rows.build_patient_information_row(PatientBundle(p), maps, schema).owned
        assert owned["AgeAtRecord"] is None and owned["DateOfRecord"] is None

    def test_language_unmapped_is_counted(self, maps, schema):
        row = rows.build_patient_information_row(PatientBundle(make_patient(language="UNDEFINED")), maps, schema)
        assert row.owned["LanguageSpokenAtHomeId"] is None
        assert row.unmapped == (("language", "UNDEFINED", 1),)


# ------------------------------------------------------------------ RTCourse 5.3, 5.4


class TestPatientRowEdges:
    def test_race_with_no_ethnicity_leaves_no_ethnicity_count(self, maps, schema):
        for race in ("SYNTHETIC_RACE", "Other", "White", None):
            row = rows.build_patient_row(PatientBundle(make_patient(race=race)), maps, schema)
            assert not any(name == "ethnicity" for name, _, _ in row.unmapped), race

    def test_age_at_death_is_null_when_death_precedes_the_date_of_birth(self, maps, schema):
        p = make_patient(date_of_birth=date(2000, 1, 2), death_date=datetime(2000, 1, 1, 9, 0))
        row = rows.build_patient_row(PatientBundle(p), maps, schema)
        assert row.owned["AgeAtDeath"] is None and row.unmapped == ()
        same = make_patient(date_of_birth=date(2000, 1, 1), death_date=datetime(2000, 1, 1, 9, 0))
        assert rows.build_patient_row(PatientBundle(same), maps, schema).owned["AgeAtDeath"] == D("0.0000")


class TestPatientInformationAgeBeforeBirth:
    def test_age_at_record_is_null_before_the_date_of_birth(self, maps, schema):
        p = make_patient(date_of_birth=date(2026, 3, 2), hstry_datetime=datetime(2026, 3, 1, 12, 30))
        row = rows.build_patient_information_row(PatientBundle(p), maps, schema)
        assert row.owned["AgeAtRecord"] is None and row.unmapped == ()
        same = make_patient(date_of_birth=date(2026, 3, 1), hstry_datetime=datetime(2026, 3, 1, 12, 30))
        assert rows.build_patient_information_row(PatientBundle(same), maps, schema).owned["AgeAtRecord"] == D("0.0000")


class TestCourseRow:
    def test_age_at_record_is_null_before_the_date_of_birth(self, maps, schema):
        b = dataclasses.replace(ebrt_bundle(), patient=make_patient(date_of_birth=date(2026, 3, 3)))
        row = rows.build_course_row(b, b.courses[0], maps, schema)
        assert row.owned["DateOfRecord"] == date(2026, 3, 2)
        assert row.owned["AgeAtRecord"] is None and row.unmapped == ()
        same = dataclasses.replace(ebrt_bundle(), patient=make_patient(date_of_birth=date(2026, 3, 2)))
        assert rows.build_course_row(same, same.courses[0], maps, schema).owned["AgeAtRecord"] == D("0.0000")

    def test_intent_filled_by_the_schedule_fallback_is_not_counted(self, maps, schema):
        b = PatientBundle(make_patient(), (make_course(intent_label="NA"),),
                          (make_plan(no_fractions=10, primary_ref_point_planned=D("30")),), (rec(),))
        row = rows.build_course_row(b, b.courses[0], maps, schema)
        assert row.owned["ObjectiveId"] == "Palliative" and row.facts.objective_source == "schedule"
        assert not any(name == "course_intent" for name, _, _ in row.unmapped)

    def test_intent_still_counted_when_the_objective_ends_null(self, maps, schema):
        b = PatientBundle(make_patient(), (make_course(intent_label="NA"),),
                          (make_plan(no_fractions=7, primary_ref_point_planned=D("31")),), (rec(),))
        row = rows.build_course_row(b, b.courses[0], maps, schema)
        assert row.owned["ObjectiveId"] is None
        assert row.unmapped == (("course_intent", "NA", 1),)

    def test_unknown_facility_is_counted_once_as_other(self, maps, schema):
        b = dataclasses.replace(ebrt_bundle(), treatment_records=(
            rec(hosp="SYNTHETIC_HOSPITAL"), rec(t=datetime(2026, 3, 3, 8, 0), hosp="SYNTHETIC_HOSPITAL")))
        row = rows.build_course_row(b, b.courses[0], maps, schema)
        assert row.owned["Facility"] == "SYNTHETIC_HOSPITAL"
        assert row.unmapped == (("facilities", "<other>", 1),)
        assert not any("SYNTHETIC" in label for _, label, _ in row.unmapped)

    def test_unknown_planned_machine_facility_is_counted(self, maps, schema):
        plan = make_plan(planned_machine_id="TB_SD_2022", planned_machine_hospital_name="SYNTHETIC_HOSPITAL")
        b = PatientBundle(make_patient(), (make_course(),), (plan,), (rec(machine="NA", hosp=None),))
        row = rows.build_course_row(b, b.courses[0], maps, schema)
        assert row.facts.facility_source == "plan"
        assert row.unmapped == (("facilities", "<other>", 1),)

    def test_known_or_missing_facility_is_not_counted(self, maps, schema):
        b = ebrt_bundle()
        assert not rows.build_course_row(b, b.courses[0], maps, schema).unmapped
        none = PatientBundle(make_patient(), (make_course(),), (make_plan(),), (rec(machine="NA", hosp=None),))
        row = rows.build_course_row(none, none.courses[0], maps, schema)
        assert row.owned["Facility"] is None and not row.unmapped

    def test_columns_of_spec_5_3(self, maps, schema):
        b = ebrt_bundle()
        row = rows.build_course_row(b, b.courses[0], maps, schema)
        assert row.table == "RTCourse"
        assert row.owned == {
            "Name": "SYNTHETIC_COURSE", "DateOfRecord": date(2026, 3, 2), "AgeAtRecord": D("26.1656"),
            "Facility": HOSPITAL, "FacilityPostalCode": "43210", "FacilityAddress": "460 W 10th Ave, Columbus OH",
            "ObjectiveId": "Definitive", "NSessionsInCourse": 2, "InvolvesReIrradiation": None}
        assert row.shared == {}
        assert row.natural_key == {"Name": "SYNTHETIC_COURSE"}
        assert row.natural_scope == "parent"
        assert row.parent == RowRef("Patient", "101") and row.parent_column == "PatientId"
        assert (row.source_table, row.source_key, row.patient_source_key) == ("DimCourse", "21", "101")
        assert row.facts.objective_source == "intent"
        assert row.facts.facility_source == "delivered"

    def test_age_is_none_without_dob(self, maps, schema):
        b = dataclasses.replace(ebrt_bundle(), patient=make_patient(date_of_birth=None))
        assert rows.build_course_row(b, b.courses[0], maps, schema).owned["AgeAtRecord"] is None

    def test_date_of_record_is_the_first_delivered_record(self, maps, schema):
        b = dataclasses.replace(ebrt_bundle(), treatment_records=(
            rec(t=datetime(2026, 3, 9, 9, 0)), rec(t=datetime(2026, 3, 5, 9, 0)),
            rec(t=datetime(2026, 3, 1, 9, 0), status="Active")))
        assert rows.build_course_row(b, b.courses[0], maps, schema).owned["DateOfRecord"] == date(2026, 3, 5)

    def test_bid_sessions_count_twice(self, maps, schema):
        b = dataclasses.replace(ebrt_bundle(), treatment_records=(
            rec(t=datetime(2026, 3, 2, 8, 0)), rec(t=datetime(2026, 3, 2, 15, 0)),
            rec(t=datetime(2026, 3, 3, 8, 0))))
        assert rows.build_course_row(b, b.courses[0], maps, schema).owned["NSessionsInCourse"] == 3

    def test_records_of_other_courses_are_ignored(self, maps, schema):
        other = make_plan(ctr_plan_setup_ser=12, ctr_course_ser=22, plan_uid="FAKE_UID_2")
        b = PatientBundle(make_patient(), (make_course(), make_course(ctr_course_ser=22, course_id="SYNTHETIC_C2")),
                          (make_plan(), other),
                          (rec(plan=11, t=datetime(2026, 3, 2, 8, 0)), rec(plan=12, t=datetime(2026, 4, 2, 8, 0))))
        assert rows.build_course_row(b, b.courses[1], maps, schema).owned["DateOfRecord"] == date(2026, 4, 2)
        assert rows.build_course_row(b, b.courses[0], maps, schema).owned["NSessionsInCourse"] == 1

    def test_facility_not_on_the_map_keeps_the_name_only(self, maps, schema):
        b = dataclasses.replace(ebrt_bundle(), treatment_records=(rec(hosp="SYNTHETIC_HOSPITAL"),))
        owned = rows.build_course_row(b, b.courses[0], maps, schema).owned
        assert owned["Facility"] == "SYNTHETIC_HOSPITAL"
        assert owned["FacilityPostalCode"] is None and owned["FacilityAddress"] is None

    def test_facility_falls_back_to_the_planned_machine(self, maps, schema):
        plan = make_plan(planned_machine_id="TB_SD_2022", planned_machine_hospital_name=HOSPITAL)
        b = PatientBundle(make_patient(), (make_course(),), (plan,), (rec(machine="NA", hosp=None),))
        row = rows.build_course_row(b, b.courses[0], maps, schema)
        assert row.owned["Facility"] == HOSPITAL
        assert row.facts.facility_source == "plan"

    def test_no_facility_at_all(self, maps, schema):
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(),), (rec(machine="NA", hosp=None),))
        row = rows.build_course_row(b, b.courses[0], maps, schema)
        assert row.owned["Facility"] is None and row.facts.facility_source == "none"

    def test_objective_by_schedule_is_reported(self, maps, schema):
        b = PatientBundle(make_patient(), (make_course(intent_label="NA"),),
                          (make_plan(no_fractions=10, primary_ref_point_planned=D("30")),), (rec(),))
        row = rows.build_course_row(b, b.courses[0], maps, schema)
        assert row.owned["ObjectiveId"] == "Palliative"
        assert row.facts.objective_source == "schedule"

    def test_objective_none_is_reported(self, maps, schema):
        b = PatientBundle(make_patient(), (make_course(intent_label=None),),
                          (make_plan(no_fractions=7, primary_ref_point_planned=D("31")),), (rec(),))
        row = rows.build_course_row(b, b.courses[0], maps, schema)
        assert row.owned["ObjectiveId"] is None
        assert row.facts.objective_source == "none"

    def test_schedule_ignores_brachy_plans(self, maps, schema):
        brachy = make_plan(ctr_plan_setup_ser=12, plan_uid="FAKE_UID_2", treatment_type="Brachy",
                           no_fractions=3, primary_ref_point_planned=D("7"))
        b = PatientBundle(make_patient(), (make_course(intent_label="NA"),),
                          (make_plan(no_fractions=10, primary_ref_point_planned=D("30")), brachy),
                          (rec(plan=11), rec(plan=12)), (BrachyRecord(12, "Ir-192", 1),))
        assert rows.build_course_row(b, b.courses[0], maps, schema).owned["ObjectiveId"] == "Palliative"

    def test_unmapped_intent_is_counted(self, maps, schema):
        b = PatientBundle(make_patient(), (make_course(intent_label="NA"),), (make_plan(no_fractions=7),), (rec(),))
        row = rows.build_course_row(b, b.courses[0], maps, schema)
        assert row.unmapped == (("course_intent", "NA", 1),)

    def test_blank_course_name_is_none(self, maps, schema):
        b = PatientBundle(make_patient(), (make_course(course_id="  "),), (make_plan(),), (rec(),))
        row = rows.build_course_row(b, b.courses[0], maps, schema)
        assert row.owned["Name"] is None and row.natural_key == {"Name": None}


# ------------------------------------------------------------------ RTTreatedPlan 5.5

class TestPlanRow:
    def test_columns_of_spec_5_5(self, maps, schema):
        b = ebrt_bundle()
        row = rows.build_plan_row(b, b.plans[0], maps, schema)
        assert row.table == "RTTreatedPlan"
        assert row.owned == {
            "Name": "SYNTHETIC_PLAN", "NFractionsIntended": 10, "NFractionsDelivered": 10,
            "ModalityId": "Photon", "DoseDeliveryCategoryId": "Moderately Hypofractionated",
            "IsPlanSum": 0, "IsPlanRepCumulativePhase": 0, "IsPlanRepCumulativeCourse": 0,
            "DicomPlanUID": "FAKE_UID_1", "AdaptationOrRevisionId": None, "ReasonForAdaptationOrRevision": None}
        assert row.shared == {"PatientPositionId": "Supine"}
        assert row.natural_key == {"DicomPlanUID": "FAKE_UID_1"}
        assert row.natural_scope == "patient_checked"
        assert row.parent == RowRef("RTCourse", "21") and row.parent_column == "RTCourseId"
        assert (row.source_table, row.source_key, row.patient_source_key) == ("DimPlan", "11", "101")
        assert row.facts.plan_class == "ebrt"
        assert row.facts.dose_category_path == "fractionation"

    def test_loader_never_sets_the_ingest_owned_columns(self, maps, schema):
        b = ebrt_bundle()
        row = rows.build_plan_row(b, b.plans[0], maps, schema)
        for name in ("DoseCalculationVoxelSize", "DicomDoseUID", "DicomStructureSetUID", "DicomImageSeriesUID"):
            assert name not in row.owned and name not in row.shared

    def test_fractions_delivered_falls_back_to_distinct_fraction_numbers(self, maps, schema):
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(no_fractions_treated=None),),
                          (rec(fx=1), rec(fx=1, t=T0.replace(hour=9)), rec(fx=2, t=T0.replace(day=3))))
        assert rows.build_plan_row(b, b.plans[0], maps, schema).owned["NFractionsDelivered"] == 2

    def test_position_via_position_to_o3(self, maps, schema):
        for code, expected in (("HFS", "Supine"), ("hfp", "Prone"), ("HFDL", "Decubitus"), ("XYZ", None), (None, None)):
            b = ebrt_bundle(treatment_orientation=code)
            assert rows.build_plan_row(b, b.plans[0], maps, schema).shared == {"PatientPositionId": expected}

    def test_dose_category_stereotactic_with_charge(self, maps, schema):
        plan = make_plan(no_fractions=3, primary_ref_point_planned=D("54"))
        course = make_course(dx_site_label="Bone")
        billing = (BillingDay(T0.date(), frozenset({"77373"}), True),)
        b = PatientBundle(make_patient(), (course,), (plan,), (rec(),), (), billing)
        row = rows.build_plan_row(b, plan, maps, schema)
        assert row.owned["DoseDeliveryCategoryId"] == "SBRT"
        assert row.facts.dose_category_path == "stereotactic"
        assert row.facts.site_unknown is False

    def test_unknown_site_stereotactic_is_reported(self, maps, schema):
        plan = make_plan(no_fractions=3, primary_ref_point_planned=D("54"), volume_id="SYNTHETIC_PTV")
        billing = (BillingDay(T0.date(), frozenset({"77373"}), True),)
        b = PatientBundle(make_patient(), (make_course(dx_site_label="NA"),), (plan,), (rec(),), (), billing)
        row = rows.build_plan_row(b, plan, maps, schema)
        assert row.owned["DoseDeliveryCategoryId"] is None
        assert row.facts.site_unknown is True
        assert row.facts.dose_category_path == "site_unknown"

    def test_brachy_plan_has_isotope_modality_and_no_category(self, maps, schema):
        plan = make_plan(treatment_type="Brachy", treatment_technique="INTRACAVITARY", no_fractions=3,
                         primary_ref_point_planned=D("21"))
        b = PatientBundle(make_patient(), (make_course(),), (plan,), (rec(rtype=None, energy=None),),
                          (BrachyRecord(11, "Ir-192", 1),))
        row = rows.build_plan_row(b, plan, maps, schema)
        assert row.owned["ModalityId"] == "HDR"
        assert row.owned["DoseDeliveryCategoryId"] is None
        assert row.facts.plan_class == "brachy"

    def test_radpharm_plan_by_machine_override(self, maps, schema):
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(),), (rec(machine="Y-90", rtype=None),))
        row = rows.build_plan_row(b, b.plans[0], maps, schema)
        assert row.owned["ModalityId"] == "RADPHARM" and row.owned["DoseDeliveryCategoryId"] is None
        assert row.facts.plan_class == "radpharm"

    def test_mixed_radiation_types_give_no_modality(self, maps, schema):
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(),),
                          (rec(rtype="X"), rec(rtype="E", t=T0.replace(day=3))))
        assert rows.build_plan_row(b, b.plans[0], maps, schema).owned["ModalityId"] is None

    def test_plan_without_course_raises_without_values(self, maps, schema):
        b = PatientBundle(make_patient(), (), (make_plan(),), (rec(),))
        with pytest.raises(ValueError) as exc:
            rows.build_plan_row(b, b.plans[0], maps, schema)
        assert "SYNTHETIC" not in str(exc.value) and "FAKE" not in str(exc.value)

    def test_unmapped_position_is_counted_as_other(self, maps, schema):
        b = ebrt_bundle(treatment_orientation="SYNTHETIC_ORIENT")
        row = rows.build_plan_row(b, b.plans[0], maps, schema)
        assert row.unmapped == (("patient_position", "<other>", 1),)
        b = ebrt_bundle(treatment_orientation=None)
        assert rows.build_plan_row(b, b.plans[0], maps, schema).unmapped == ()


# ------------------------------------------------------------------ plan details 5.6

class TestDetailsRows:
    def test_xrt_details_for_an_ebrt_plan(self, maps, schema):
        b = ebrt_bundle()
        row = rows.build_plan_details_row(b, b.plans[0], maps, schema)
        assert row.table == "RTTreatedPlanDetailsXRT"
        assert row.owned == {"TechniqueId": "VMAT", "IMRTLeafMotionId": None, "Energy": "X06"}
        assert row.shared == {"DeliveryDeviceId": "Linac"}
        assert row.natural_key == {}
        assert row.natural_scope == "parent"
        assert row.parent == RowRef("RTTreatedPlan", "11") and row.parent_column == "RTTreatedPlanId"
        assert (row.source_table, row.source_key, row.patient_source_key) == ("DimPlan", "11", "101")

    def test_unmapped_device_is_counted_and_mobetron_technique(self, maps, schema):
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(),),
                          (rec(machine="PB360_TR1", rtype="P", energy=150000),))
        row = rows.build_plan_details_row(b, b.plans[0], maps, schema)
        assert row.shared == {"DeliveryDeviceId": None}
        assert row.owned["Energy"] == "P150"
        assert ("delivery_device", "<other>", 1) in row.unmapped
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(),), (rec(machine="Mobetron"),))
        assert rows.build_plan_details_row(b, b.plans[0], maps, schema).owned["TechniqueId"] == "IORT"

    def test_no_machine_means_no_device_and_no_count(self, maps, schema):
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(),), (rec(machine="NA"),))
        row = rows.build_plan_details_row(b, b.plans[0], maps, schema)
        assert row.shared == {"DeliveryDeviceId": None}
        assert not any(name == "delivery_device" for name, _, _ in row.unmapped)

    def test_unmapped_technique_is_counted(self, maps, schema):
        b = ebrt_bundle(rt_treatment_technique="TOTAL")
        row = rows.build_plan_details_row(b, b.plans[0], maps, schema)
        assert row.owned["TechniqueId"] is None
        assert ("xrt_technique", "TOTAL", 1) in row.unmapped

    def test_mobetron_technique_override_is_not_counted_as_unmapped(self, maps, schema):
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(rt_treatment_technique="TOTAL"),),
                          (rec(machine="Mobetron"),))
        row = rows.build_plan_details_row(b, b.plans[0], maps, schema)
        assert row.owned["TechniqueId"] == "IORT"
        assert not any(name == "xrt_technique" for name, _, _ in row.unmapped)

    def test_unmapped_technique_still_counts_on_a_machine_without_an_override(self, maps, schema):
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(rt_treatment_technique="TOTAL"),), (rec(),))
        row = rows.build_plan_details_row(b, b.plans[0], maps, schema)
        assert row.owned["TechniqueId"] is None
        assert ("xrt_technique", "TOTAL", 1) in row.unmapped

    @staticmethod
    def _energy_row(maps, schema, records, **plan_kw):
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(**plan_kw),), tuple(records))
        return rows.build_plan_details_row(b, b.plans[0], maps, schema)

    def test_sub_500_kev_electron_gives_null_energy_and_one_count(self, maps, schema):
        row = self._energy_row(maps, schema, [rec(rtype="E", energy=300)])
        assert row.owned["Energy"] is None
        assert [u for u in row.unmapped if u[0] == "xrt_energy"] == [("xrt_energy", "<other>", 1)]

    def test_two_dropped_records_count_once_per_plan(self, maps, schema):
        row = self._energy_row(maps, schema, [rec(rtype="E", energy=300), rec(rtype="P", energy=200, fx=2)])
        assert row.owned["Energy"] is None
        assert [u for u in row.unmapped if u[0] == "xrt_energy"] == [("xrt_energy", "<other>", 1)]

    @pytest.mark.parametrize(("records", "energy"), [
        ([("E", 300), ("E", 6000)], "E06"),
        ([("P", 200), ("P", 226000)], "P226"),
        ([("E", 300), ("X", 6000)], "X06"),
        ([("E", 500)], "E01"),
    ])
    def test_partial_drop_is_not_counted(self, maps, schema, records, energy):
        row = self._energy_row(maps, schema, [rec(rtype=r, energy=e, fx=i + 1) for i, (r, e) in enumerate(records)])
        assert row.owned["Energy"] == energy
        assert not any(name == "xrt_energy" for name, _, _ in row.unmapped)

    def test_dropped_record_beside_an_unknown_type_is_counted(self, maps, schema):
        row = self._energy_row(maps, schema, [rec(rtype="E", energy=300), rec(rtype="Z", energy=6000, fx=2)])
        assert row.owned["Energy"] is None
        assert [u for u in row.unmapped if u[0] == "xrt_energy"] == [("xrt_energy", "<other>", 1)]

    def test_plan_with_no_energy_at_all_is_not_counted(self, maps, schema):
        row = self._energy_row(maps, schema, [rec(rtype="X", energy=None)])
        assert row.owned["Energy"] is None
        assert not any(name == "xrt_energy" for name, _, _ in row.unmapped)

    def test_machine_energy_override_suppresses_the_count(self, maps, schema):
        row = self._energy_row(maps, schema, [rec(rtype="E", energy=300, machine="Gamma Knife")])
        assert row.owned["Energy"] == "Co-60"
        assert not any(name == "xrt_energy" for name, _, _ in row.unmapped)

    def test_brachy_details(self, maps, schema):
        plan = make_plan(treatment_type="Brachy", treatment_technique="INTERSTITIAL")
        b = PatientBundle(make_patient(), (make_course(),), (plan,), (rec(rtype=None, energy=None),),
                          (BrachyRecord(11, "Ir-192", 1), BrachyRecord(11, "Ir-192", 1), BrachyRecord(11, "Co-60", 1)))
        row = rows.build_plan_details_row(b, plan, maps, schema)
        assert row.table == "RTTreatedPlanDetailsBrachytherapy"
        assert row.owned == {"TechniqueId": "INSTIT", "DeliveryDeviceId": None, "Energy": "Ir-192"}
        assert row.shared == {}
        assert row.parent == RowRef("RTTreatedPlan", "11")

    def test_brachy_energy_is_the_canonical_isotope(self, maps, schema):
        plan = make_plan(treatment_type="Brachy", treatment_technique="INTERSTITIAL")
        b = PatientBundle(make_patient(), (make_course(),), (plan,), (rec(rtype=None, energy=None),),
                          (BrachyRecord(11, "Ir 192", 1), BrachyRecord(11, "Iridium-192", 1)))
        row = rows.build_plan_details_row(b, plan, maps, schema)
        assert row.owned["Energy"] == "Ir-192"
        assert not any(name == "brachy_sources" for name, _, _ in row.unmapped)

    def test_brachy_unresolved_isotope_is_raw_and_counted_once_per_plan(self, maps, schema):
        plan = make_plan(treatment_type="Brachy", treatment_technique="INTERSTITIAL")
        b = PatientBundle(make_patient(), (make_course(),), (plan,), (rec(rtype=None, energy=None),),
                          (BrachyRecord(11, " SYNTHETIC_SOURCE ", 1), BrachyRecord(11, "SYNTHETIC_SOURCE", 1)))
        row = rows.build_plan_details_row(b, plan, maps, schema)
        assert row.owned["Energy"] == "SYNTHETIC_SOURCE"
        assert row.unmapped == (("brachy_sources", "<other>", 1),)
        assert not any("SYNTHETIC" in label for _, label, _ in row.unmapped)

    def test_brachy_unmapped_technique_counted(self, maps, schema):
        plan = make_plan(treatment_type="Brachy", treatment_technique="SYNTHETIC_TECH")
        b = PatientBundle(make_patient(), (make_course(),), (plan,), (rec(rtype=None),), (BrachyRecord(11, "Ir-192"),))
        row = rows.build_plan_details_row(b, plan, maps, schema)
        assert row.owned["TechniqueId"] is None and row.unmapped == (("brachy_technique", "<other>", 1),)

    def test_radpharm_plan_has_no_details_row(self, maps, schema):
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(),), (rec(machine="Y-90", rtype=None),))
        assert rows.build_plan_details_row(b, b.plans[0], maps, schema) is None


# ------------------------------------------------------------------ plan target dose 5.6

class TestTargetDoseRow:
    def test_ebrt_row(self, maps, schema):
        b = ebrt_bundle(primary_ref_point_planned=D("30.5"))
        row = rows.build_target_dose_row(b, b.plans[0], maps, schema)
        assert row.table == "RTTreatedPlanTargetDose"
        assert row.owned == {"VolumeName": "SYNTHETIC_PTV", "VolumeDose": D("30.5"), "DoseUnitId": "Gy"}
        assert row.shared == {}
        assert row.natural_key == {"VolumeName": "SYNTHETIC_PTV"}
        assert row.natural_scope == "parent"
        assert row.parent == RowRef("RTTreatedPlan", "11") and row.parent_column == "RTTreatedPlanId"
        assert (row.source_table, row.source_key, row.patient_source_key) == ("DimPlan", "11", "101")

    def test_proton_plan_uses_cge(self, maps, schema):
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(treatment_type="Proton"),),
                          (rec(machine="PB360_TR1", rtype="P", energy=150000),))
        assert rows.build_target_dose_row(b, b.plans[0], maps, schema).owned["DoseUnitId"] == "CGE"
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(treatment_type=None),),
                          (rec(machine="PB360_TR1", rtype="P", energy=150000),))
        assert rows.build_target_dose_row(b, b.plans[0], maps, schema).owned["DoseUnitId"] == "CGE"

    @pytest.mark.parametrize("kw", [{"volume_id": None}, {"volume_id": "  "}, {"primary_ref_point_planned": None}])
    def test_needs_volume_and_dose(self, maps, schema, kw):
        b = ebrt_bundle(**kw)
        assert rows.build_target_dose_row(b, b.plans[0], maps, schema) is None

    def test_zero_dose_is_still_present(self, maps, schema):
        b = ebrt_bundle(primary_ref_point_planned=D("0"))
        assert rows.build_target_dose_row(b, b.plans[0], maps, schema).owned["VolumeDose"] == D("0")

    def test_no_row_for_brachy_or_radpharm(self, maps, schema):
        brachy = make_plan(treatment_type="Brachy")
        b = PatientBundle(make_patient(), (make_course(),), (brachy,), (rec(rtype=None),), (BrachyRecord(11, "Ir-192"),))
        assert rows.build_target_dose_row(b, brachy, maps, schema) is None
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(),), (rec(machine="Y-90", rtype=None),))
        assert rows.build_target_dose_row(b, b.plans[0], maps, schema) is None


# ------------------------------------------------------------------ whole bundle

class TestBundleRows:
    def test_order_is_parents_before_children(self, maps, schema):
        brachy = make_plan(ctr_plan_setup_ser=12, plan_uid="FAKE_UID_2", treatment_type="Brachy",
                           treatment_technique="INTRACAVITARY")
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(), brachy),
                          (rec(plan=11), rec(plan=12, rtype=None)), (BrachyRecord(12, "Ir-192", 1),))
        built = rows.build_bundle_rows(b, maps, schema)
        assert [r.table for r in built] == [
            "Patient", "PatientInformation", "RTCourse",
            "RTTreatedPlan", "RTTreatedPlanDetailsXRT", "RTTreatedPlanTargetDose",
            "RTTreatedPlan", "RTTreatedPlanDetailsBrachytherapy"]
        seen: set[RowRef] = set()
        for r in built:
            assert r.parent is None or r.parent in seen
            assert r.ref not in seen, "refs are unique within a bundle"
            seen.add(r.ref)

    def test_each_row_carries_the_patient_source_key(self, maps, schema):
        built = rows.build_bundle_rows(ebrt_bundle(), maps, schema)
        assert {r.patient_source_key for r in built} == {"101"}
        assert {r.history_user for r in built} == {"py-o3 load-aria"}

    def test_patids_is_passed_through(self, maps, schema):
        built = rows.build_bundle_rows(ebrt_bundle(), maps, schema, patids="SYNTHETIC_SITE")
        assert built[0].owned["PatIDS"] == "SYNTHETIC_SITE"

    def test_equals_the_individual_builders(self, maps, schema):
        b = ebrt_bundle()
        built = rows.build_bundle_rows(b, maps, schema)
        assert built[0] == rows.build_patient_row(b, maps, schema)
        assert built[2] == rows.build_course_row(b, b.courses[0], maps, schema)
        assert built[3] == rows.build_plan_row(b, b.plans[0], maps, schema)

    def test_patient_without_courses(self, maps, schema):
        built = rows.build_bundle_rows(PatientBundle(make_patient()), maps, schema)
        assert [r.table for r in built] == ["Patient", "PatientInformation"]

    def test_all_columns_exist_in_the_ddl_and_are_disjoint(self, maps, schema):
        brachy = make_plan(ctr_plan_setup_ser=12, plan_uid="FAKE_UID_2", treatment_type="Brachy")
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(), brachy),
                          (rec(plan=11), rec(plan=12, rtype=None)), (BrachyRecord(12, "Ir-192", 1),))
        for r in rows.build_bundle_rows(b, maps, schema):
            ddl = {s.name for s in schema.specs(r.table)}
            assert set(r.owned) <= ddl and set(r.shared) <= ddl
            assert not set(r.owned) & set(r.shared)
            assert set(r.natural_key) <= set(r.owned)
            assert r.parent_column is None or (r.parent_column in ddl and r.parent_column not in r.owned)

    def test_rows_hold_no_aria_serial_in_facts_or_unmapped(self, maps, schema):
        for r in rows.build_bundle_rows(ebrt_bundle(), maps, schema):
            assert "101" not in repr(r.facts) and "SYNTHETIC" not in repr(r.unmapped)


# ------------------------------------------------------------------ required values at run time (7.2)

class TestMissingRequiredValues:
    def test_complete_row_has_none_missing(self, maps, schema):
        for r in rows.build_bundle_rows(ebrt_bundle(), maps, schema):
            assert rows.missing_required_values(r, schema) == ()

    def test_null_not_null_column_is_named(self, maps, schema):
        b = ebrt_bundle()
        patient = rows.build_patient_row(PatientBundle(make_patient(patient_id=" ")), maps, schema)
        assert rows.missing_required_values(patient, schema) == ("MRN",)
        info = rows.build_patient_information_row(PatientBundle(make_patient(hstry_datetime=None)), maps, schema)
        assert rows.missing_required_values(info, schema) == ("DateOfRecord",)
        plan = rows.build_plan_row(
            dataclasses.replace(b, plans=(make_plan(plan_setup_id=" "),)), make_plan(plan_setup_id=" "), maps, schema)
        assert rows.missing_required_values(plan, schema) == ("Name",)

    def test_nullable_none_values_are_fine(self, maps, schema):
        p = make_patient(date_of_birth=None, gender="Other")
        row = rows.build_patient_row(PatientBundle(p), maps, schema)
        assert rows.missing_required_values(row, schema) == ()


# ------------------------------------------------------------------ several parents, scope none, skip rows

PATIENT_REF = RowRef(rows.PATIENT, "101")
COURSE_REF = RowRef(rows.COURSE, "21")


def _bare(**kw):
    base = dict(table=rows.PLAN, natural_key={}, natural_scope="none", source_table="DimPlan", source_key="11",
                patient_source_key="101", owned={}, shared={})
    base.update(kw)
    return rows.O3Row(**base)


class TestO3RowParents:
    def test_single_parent_keywords_derive_parents(self):
        row = _bare(parent=COURSE_REF, parent_column="RTCourseId")
        assert row.parents == (("RTCourseId", COURSE_REF),)
        assert (row.parent, row.parent_column) == (COURSE_REF, "RTCourseId")

    def test_parents_derive_the_single_parent_fields_from_the_first_pair(self):
        row = _bare(parents=(("RTCourseId", COURSE_REF), ("PatientId", PATIENT_REF)))
        assert (row.parent, row.parent_column) == (COURSE_REF, "RTCourseId")
        assert row.parents[1] == ("PatientId", PATIENT_REF)

    def test_no_parent_is_none_and_empty(self):
        row = _bare()
        assert (row.parent, row.parent_column, row.parents) == (None, None, ())

    def test_both_spellings_must_agree(self):
        agree = _bare(parent=COURSE_REF, parent_column="RTCourseId",
                      parents=(("RTCourseId", COURSE_REF), ("PatientId", PATIENT_REF)))
        assert len(agree.parents) == 2
        with pytest.raises(ValueError):
            _bare(parent=COURSE_REF, parent_column="RTCourseId", parents=(("PatientId", PATIENT_REF),))

    def test_parent_without_column_is_refused(self):
        with pytest.raises(ValueError):
            _bare(parent=COURSE_REF)
        with pytest.raises(ValueError):
            _bare(parent_column="RTCourseId")

    def test_the_error_carries_no_value(self):
        with pytest.raises(ValueError) as info:
            _bare(parent=RowRef(rows.COURSE, "SYNTHETIC_KEY"), parent_column="SYNTHETIC_COLUMN",
                  parents=(("Other", COURSE_REF),))
        assert "SYNTHETIC" not in str(info.value)

    def test_row_is_equal_whichever_spelling_built_it(self):
        assert _bare(parent=COURSE_REF, parent_column="RTCourseId") == _bare(parents=(("RTCourseId", COURSE_REF),))

    def test_builders_keep_the_single_parent_pair(self, maps, schema):
        built = rows.build_bundle_rows(ebrt_bundle(), maps, schema)
        for r in built:
            assert r.parents == (() if r.parent is None else ((r.parent_column, r.parent),))


class TestMakeRowParents:
    def _make(self, schema, table, parent, **kw):
        b = ebrt_bundle()
        return rows._make_row(schema, table, kw.pop("values", {}), bundle=b, source_table="DimPlan", source_key=11,
                              parent=parent, **kw)

    def test_a_tuple_in_parent_table_resolves_every_foreign_key_column(self, schema, monkeypatch):
        monkeypatch.setitem(rows._PARENT_TABLE, rows.PLAN, (rows.COURSE, rows.PATIENT))
        monkeypatch.setitem(schema._parents[rows.PLAN], rows.PATIENT, "PatientId")
        values = {c: None for c in rows.TABLE_COLUMNS[rows.PLAN].owned + rows.TABLE_COLUMNS[rows.PLAN].shared}
        # refs in the caller's order, not the declared one: the declared order decides the first parent
        row = self._make(schema, rows.PLAN, (PATIENT_REF, COURSE_REF), values=values)
        assert row.parents == (("RTCourseId", COURSE_REF), ("PatientId", PATIENT_REF))
        assert (row.parent, row.parent_column) == (COURSE_REF, "RTCourseId")

    def test_the_parent_tables_must_match_the_declared_ones(self, schema):
        values = {c: None for c in rows.TABLE_COLUMNS[rows.PLAN].owned + rows.TABLE_COLUMNS[rows.PLAN].shared}
        with pytest.raises(ValueError):
            self._make(schema, rows.PLAN, (COURSE_REF, PATIENT_REF), values=values)
        with pytest.raises(ValueError):
            self._make(schema, rows.PLAN, None, values=values)

    def test_a_single_ref_still_works(self, schema):
        values = {c: None for c in rows.TABLE_COLUMNS[rows.PLAN].owned + rows.TABLE_COLUMNS[rows.PLAN].shared}
        row = self._make(schema, rows.PLAN, COURSE_REF, values=values)
        assert row.parents == (("RTCourseId", COURSE_REF),)


class TestSkipRowShape:
    def _skip(self, schema, table=rows.TARGET_DOSE, values=None, **kw):
        parent = kw.pop("parent", RowRef(rows.PLAN, "11"))
        return rows._make_row(schema, table, values or {}, bundle=ebrt_bundle(), source_table="DimPlan", source_key=11,
                              parent=parent, skip_reason="SYNTHETIC fixed reason", **kw)

    def test_make_row_builds_a_skip_row_without_the_declared_columns_check(self, schema):
        row = self._skip(schema)
        assert row.skip_reason == "SYNTHETIC fixed reason"
        assert (row.table, row.source_table, row.source_key, row.patient_source_key) == (
            rows.TARGET_DOSE, "DimPlan", "11", "101")
        assert row.parents == (("RTTreatedPlanId", RowRef(rows.PLAN, "11")),)
        assert row.owned == {} and row.shared == {} and row.natural_key == {}
        assert row.facts == rows.RowFacts() and row.unmapped == ()

    def test_a_normal_row_has_no_skip_reason_and_still_checks_its_columns(self, schema):
        with pytest.raises(ValueError):
            rows._make_row(schema, rows.TARGET_DOSE, {}, bundle=ebrt_bundle(), source_table="DimPlan", source_key=11,
                           parent=RowRef(rows.PLAN, "11"))

    def test_a_skip_row_carries_no_values(self, schema):
        with pytest.raises(ValueError):
            self._skip(schema, values={"RTTreatedPlanTargetDose_VolumeName": "SYNTHETIC_PTV"})

    def test_a_skip_row_has_no_missing_required_values(self, schema):
        assert rows.missing_required_values(self._skip(schema), schema) == ()
        assert rows.missing_required_values(self._skip(schema, table=rows.PLAN, parent=COURSE_REF), schema) == ()

    def test_a_skip_row_is_a_valid_parent_ref_for_children(self, schema):
        row = self._skip(schema, table=rows.PLAN, parent=COURSE_REF)
        assert row.ref == RowRef(rows.PLAN, "11")


# ------------------------------------------------------------------ rows.py hard-codes no column name

def _string_constants(path: Path) -> set[str]:
    """Every exact string literal in the module at ``path``.

    The column-name scan built on this sees exact string literals only: a name assembled in an f-string or by
    concatenation is not checked, because the scan reads the metadata (the literals), not the data flow (the
    invariant-test-sees-metadata-not-dataflow limit).
    """
    tree = ast.parse(path.read_text(encoding="utf-8"))
    return {n.value for n in ast.walk(tree) if isinstance(n, ast.Constant) and isinstance(n.value, str)}


def test_rows_py_hard_codes_no_column_name(schema):
    """Attribute, parent FK and identity column names come from the schema, never from literals in rows.py."""
    names: set[str] = set()
    for table in rows.WRITTEN_TABLES:
        names |= {s.name for s in schema.specs(table)}
        names.add(schema.identity_column(table))
    literals = _string_constants(ROWS_SOURCE)
    assert not names & literals, sorted(names & literals)


def test_hard_code_scan_catches_a_literal(schema, tmp_path):
    bad = tmp_path / "bad.py"
    bad.write_text('X = {"MRN": 1}\n', encoding="utf-8")
    names = {s.name for s in schema.specs(rows.PATIENT)}
    assert names & _string_constants(bad) == {"MRN"}


def test_string_codes_used_by_rows_exist_in_the_schema(schema):
    for table, codes in rows.TABLE_COLUMNS.items():
        for code in codes.owned + codes.shared:
            assert schema.column(table, code)


def test_declared_columns_of_spec_5(schema):
    expected = {
        "Patient": ("AgeAtDeath CauseOfDeath DateOfBirth DateOfDeath EthnicityId MRN PatIDS RaceId SexAtBirthId "
                    "YearOfBirth"),
        "PatientInformation": "AgeAtRecord DateOfRecord HasBeenOnAnyClinicalTrial LanguageSpokenAtHomeId "
                              "PostalCodeDomicile VitalStatusId",
        "RTCourse": ("AgeAtRecord DateOfRecord Facility FacilityAddress FacilityPostalCode InvolvesReIrradiation "
                     "Name NSessionsInCourse ObjectiveId"),
        "RTTreatedPlan": ("AdaptationOrRevisionId DicomPlanUID DoseDeliveryCategoryId IsPlanRepCumulativeCourse "
                          "IsPlanRepCumulativePhase IsPlanSum ModalityId NFractionsDelivered NFractionsIntended "
                          "Name ReasonForAdaptationOrRevision PatientPositionId"),
        "RTTreatedPlanDetailsXRT": "DeliveryDeviceId Energy IMRTLeafMotionId TechniqueId",
        "RTTreatedPlanDetailsBrachytherapy": "DeliveryDeviceId Energy TechniqueId",
        "RTTreatedPlanTargetDose": "DoseUnitId VolumeDose VolumeName",
    }
    for table, names in expected.items():
        codes = rows.TABLE_COLUMNS[table]
        got = {schema.column(table, c) for c in codes.owned + codes.shared}
        assert got == set(names.split()), table
    assert {schema.column(rows.PLAN, c) for c in rows.TABLE_COLUMNS[rows.PLAN].shared} == {"PatientPositionId"}
    assert {schema.column(rows.XRT_DETAILS, c) for c in rows.TABLE_COLUMNS[rows.XRT_DETAILS].shared} == {
        "DeliveryDeviceId"}
