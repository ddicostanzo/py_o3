"""Tests for the per-patient row builders (spec 2026-12-04-aria-load.md, 5.1-5.7, 7.3, 7.4). Synthetic data only."""
from __future__ import annotations

import ast
import dataclasses
import re
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from api.data_model import O3DataModel
from api.standard_value_codes import StandardValueCodes, UnknownStandardValue
from aria_load import rows, rules
from aria_load.maps import CodedMap, load_maps
from aria_load.models import (
    BillingDay,
    BrachyRecord,
    CourseRecord,
    PatientBundle,
    PatientRecord,
    PlanRecord,
    PrescriptionAnatomyRecord,
    PrescriptionRecord,
    TreatmentRecord,
)
from aria_load.rows import RowRef, RowSchema
from aria_load.runner import DryRunWriter

D = Decimal
ROOT = Path(__file__).resolve().parent.parent.parent
FIXED_SCHEMA = ROOT / "src" / "Resources" / "O3_20261106_Fixed.json"
ROWS_SOURCE = ROOT / "src" / "aria_load" / "rows.py"

T0 = datetime(2026, 3, 2, 8, 0)
HOSPITAL = "OSUCCC - James"

# The attribute of each coded column the tests read, by O3 string code (a column of the same name on another table
# has another attribute, so a test names the attribute, not the column).
SEX, RACE, ETH = "Patient_SexAtBirth", "Patient_Race", "Patient_Ethnicity"
VITAL, LANG, OBJ = "PatientInformation_VitalStatus", "PatientInformation_LanguageSpokenAtHome", "RTCourse_Objective"
PLAN_MOD, CAT, POS = "RTTreatedPlan_Modality", "RTTreatedPlan_DoseDeliveryCategory", "RTTreatedPlan_PatientPosition"
XRT_TECH, XRT_DEV = "RTTreatedPlanDetailsXRT_Technique", "RTTreatedPlanDetailsXRT_DeliveryDevice"
BRACHY_TECH = "RTTreatedPlanDetailsBrachytherapy_Technique"
PHASE_MOD, PHASE_TECH = "RTPhase_Modality", "RTPhase_Technique"
DOSE_UNIT = "RTTreatedPlanTargetDose_DoseUnit"
_CODES = StandardValueCodes(O3DataModel(str(FIXED_SCHEMA), clean=True))


def o3code(attribute: str, name: str | None) -> str | None:
    """The O3 code of ``name`` for ``attribute``, from the schema (None stays None)."""
    return _CODES.code_for(attribute, name)


@pytest.fixture(scope="module")
def maps():
    return load_maps()


@pytest.fixture(scope="module")
def schema():
    return RowSchema(O3DataModel(str(FIXED_SCHEMA)))


def rec(plan=11, t=T0, status="Treated", dtype="TREATMENT", rtype="X", energy=6000, fx=1, key=7,
        machine="TB_SD_2022", hosp=HOSPITAL, rx=None):
    return TreatmentRecord(
        ctr_plan_setup_ser=plan, record_time=t, record_status=status, treatment_delivery_type=dtype,
        radiation_type=rtype, nominal_energy=None if energy is None else D(energy), fraction_number=fx,
        dim_actual_machine_id=key, actual_machine_id=machine, machine_hospital_name=hosp, ctr_prescription_ser=rx)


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

    def test_attribute_of_gives_the_string_code_of_a_known_column(self, schema):
        assert schema.attribute_of(rows.PATIENT, "SexAtBirthId") == "Patient_SexAtBirth"
        assert schema.attribute_of(rows.PATIENT, "MRN") == "Patient_MRN"
        assert schema.attribute_of(rows.PLAN, "DoseDeliveryCategoryId") == "RTTreatedPlan_DoseDeliveryCategory"

    def test_attribute_of_inverts_column(self, schema):
        assert schema.attribute_of(rows.PATIENT, schema.column(rows.PATIENT, "Patient_Race")) == "Patient_Race"

    @pytest.mark.parametrize(("table", "column"), [
        (rows.PATIENT, "NoSuchColumn"),
        ("NoSuchTable", "MRN"),
        (rows.PLAN, "RTTreatedPlanId"),  # the identity column is not an attribute column
    ])
    def test_attribute_of_an_unknown_column_raises_key_error(self, schema, table, column):
        with pytest.raises(KeyError):
            schema.attribute_of(table, column)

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


# ------------------------------------------------------------------ coded columns hold O3 codes (#253)

CODE_RE = re.compile(r"O3_\d{7}_\d{5}")


class TestCodedColumns:
    def test_coded_value_turns_a_name_into_the_code_of_the_columns_own_attribute(self, schema):
        assert schema.coded_value(rows.PATIENT, "SexAtBirthId", "Male") == "O3_0010100_00001"
        assert schema.coded_value(rows.PATIENT, "RaceId", "White") == "O3_0010110_00005"
        # the same name under another attribute has another code: PatientInformation.GenderIdentity "Male"
        assert o3code("PatientInformation_GenderIdentity", "Male") == "O3_0020040_00004"
        assert schema.coded_value(rows.PATIENT, "SexAtBirthId", "Male") != "O3_0020040_00004"

    def test_the_same_column_name_on_two_tables_uses_each_tables_own_attribute(self, schema):
        xrt = schema.coded_value(rows.XRT_DETAILS, "TechniqueId", "VMAT")
        phase = schema.coded_value(rows.PHASE, "TechniqueId", "VMAT")
        assert xrt == o3code(XRT_TECH, "VMAT") and phase == o3code(PHASE_TECH, "VMAT")
        assert xrt != phase
        assert schema.coded_value(rows.TARGET_DOSE, "DoseUnitId", "Gy") == o3code(DOSE_UNIT, "Gy")
        assert schema.coded_value(rows.PHASE_TARGET_DOSE, "DoseUnitId", "Gy") == o3code(
            "RTPhaseTargetDose_DoseUnit", "Gy")

    def test_none_stays_none_and_an_uncoded_column_is_untouched(self, schema):
        assert schema.coded_value(rows.PATIENT, "SexAtBirthId", None) is None
        for column, value in (("MRN", "Male"), ("CauseOfDeath", "SYNTHETIC cause"), ("YearOfBirth", 2000)):
            assert schema.coded_value(rows.PATIENT, column, value) == value

    @pytest.mark.parametrize("name", ["SYNTHETIC_NOT_A_VALUE", "male", "Alive", "O3_0010100_00001", "", 5])
    def test_a_name_the_attribute_does_not_list_raises_and_names_no_code(self, schema, name):
        with pytest.raises(UnknownStandardValue) as caught:
            schema.coded_value(rows.PATIENT, "SexAtBirthId", name)
        assert "Patient_SexAtBirth" in str(caught.value)

    def test_unknown_column_raises(self, schema):
        with pytest.raises(KeyError):
            schema.coded_value(rows.PATIENT, "NoSuchColumn", "Male")

    def test_a_builder_given_an_unresolvable_name_raises_instead_of_writing_it(self, maps, schema):
        broken = dataclasses.replace(maps, sex=CodedMap("sex", "Patient_SexAtBirth", {"Male": "SYNTHETIC_NOT_O3"}))
        with pytest.raises(UnknownStandardValue) as caught:
            rows.build_patient_row(ebrt_bundle(), broken, schema)
        assert "SYNTHETIC_MRN_1" not in str(caught.value)

    def test_a_name_valid_for_another_attribute_is_refused_in_this_column(self, maps, schema):
        # "Alive" is a VitalStatus name, not a SexAtBirth name: a map pointing there must not write that code
        broken = dataclasses.replace(maps, sex=CodedMap("sex", "Patient_SexAtBirth", {"Male": "Alive"}))
        with pytest.raises(UnknownStandardValue):
            rows.build_patient_row(ebrt_bundle(), broken, schema)

    def test_a_shared_column_is_converted_and_checked_too(self, maps, schema, monkeypatch):
        monkeypatch.setattr(rows, "position_to_o3", lambda _code: "SYNTHETIC_NOT_O3")
        b = ebrt_bundle()
        with pytest.raises(UnknownStandardValue):
            rows.build_plan_row(b, b.plans[0], maps, schema)

    def test_shared_columns_hold_codes(self, maps, schema):
        b = ebrt_bundle()
        plan = rows.build_plan_row(b, b.plans[0], maps, schema)
        details = rows.build_plan_details_row(b, b.plans[0], maps, schema)
        assert plan.shared == {"PatientPositionId": o3code(POS, "Supine")}
        # the Delivery Device is multi-coded (#270): the shared column is a set, in a value table
        assert details.shared == {}
        assert details.shared_sets == {"DeliveryDeviceId": (o3code(XRT_DEV, "Linac"),)}

    def test_every_coded_value_of_every_built_row_is_an_o3_code_or_none(self, maps, schema):
        brachy = make_plan(ctr_plan_setup_ser=12, plan_uid="FAKE_UID_2", treatment_type="Brachy",
                           treatment_technique="INTRACAVITARY")
        brachy_bundle = PatientBundle(
            make_patient(), (make_course(),), (make_plan(), brachy), (rec(plan=11), rec(plan=12, rtype=None)),
            (BrachyRecord(12, "Ir-192", 1),))
        coded = {t: {schema.column(t, c) for c in cols.owned + cols.shared if _CODES.is_coded(c)}
                 for t, cols in rows.TABLE_COLUMNS.items()}
        attribute_of = {(t, schema.column(t, c)): c for t, cols in rows.TABLE_COLUMNS.items()
                        for c in cols.owned + cols.shared if _CODES.is_coded(c)}
        seen = 0
        for bundle_ in (rx_bundle([make_rx()], [make_anat()]), brachy_bundle):
            for row in build(bundle_, maps, schema).rows:
                for column in coded[row.table]:
                    if schema.is_multi(row.table, column):  # the codes of a value table: sets, not columns (#270)
                        values = {**row.sets, **row.shared_sets}[column]
                        assert column not in {**row.owned, **row.shared}, (row.table, column)
                    else:
                        values = (({**row.owned, **row.shared})[column],)
                    for value in values:
                        assert value is None or CODE_RE.fullmatch(value), (row.table, column)
                        # a code of the column's own attribute, never one of another attribute
                        assert value is None or value in _CODES.codes_for(attribute_of[(row.table, column)])
                        seen += value is not None
        assert seen > 20  # the sweep did meet coded values


# ------------------------------------------------------------------ Patient 5.1

class TestPatientRow:
    def test_columns_of_spec_5_1(self, maps, schema):
        row = rows.build_patient_row(ebrt_bundle(), maps, schema)
        assert row.table == "Patient"
        assert row.owned == {
            "MRN": "SYNTHETIC_MRN_1", "PatIDS": "Aria",
            "DateOfBirth": date(2000, 1, 1), "YearOfBirth": 2000,
            "DateOfDeath": date(2004, 1, 1), "AgeAtDeath": D("4.0000"),
            "CauseOfDeath": "SYNTHETIC cause", "SexAtBirthId": "O3_0010100_00001", "EthnicityId": None}
        assert row.sets == {"RaceId": ("O3_0010110_00005",)}  # Race is multi-coded: a set in Patient_Race (#270)
        assert row.shared == {} and row.shared_sets == {}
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
        assert rows.build_patient_row(PatientBundle(p), maps, schema).owned["SexAtBirthId"] == o3code(SEX, expected)

    def test_hispanic_race_sets_ethnicity_and_not_race(self, maps, schema):
        p = make_patient(race="Hispanic")
        row = rows.build_patient_row(PatientBundle(p), maps, schema)
        assert row.owned["EthnicityId"] == o3code(ETH, "Hispanic or Latino")
        assert row.sets["RaceId"] == () and "RaceId" not in row.owned  # an empty set: no value in Patient_Race

    @pytest.mark.parametrize("race, expected", [
        ("White", "White"), ("Black", "Black or African American"), ("Chinese", "Asian"),
        ("Unknown", "Indeterminate"), (None, None)])
    def test_race_map_leaves_ethnicity_null(self, maps, schema, race, expected):
        p = make_patient(race=race)
        row = rows.build_patient_row(PatientBundle(p), maps, schema)
        assert row.sets["RaceId"] == (() if expected is None else (o3code(RACE, expected),))
        assert row.owned["EthnicityId"] is None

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
            "DateOfRecord": date(2026, 3, 1), "AgeAtRecord": D("26.1629"), "VitalStatusId": o3code(VITAL, "Dead"),
            "HasBeenOnAnyClinicalTrial": 1, "PostalCodeDomicile": "SYNTHETIC_ZIP",
            "LanguageSpokenAtHomeId": o3code(LANG, "English")}
        assert row.shared == {}
        assert row.natural_key == {}
        assert row.natural_scope == "parent"
        assert row.parent == RowRef("Patient", "101")
        assert row.parent_column == "PatientId"
        assert (row.source_table, row.source_key, row.patient_source_key) == ("DimPatient", "101", "101")

    def test_vital_status_and_trial_rules(self, maps, schema):
        p = make_patient(death_date=None, death_status="Alive", clinical_trial="No", language=None, postal_code=None)
        owned = rows.build_patient_information_row(PatientBundle(p), maps, schema).owned
        assert owned["VitalStatusId"] == o3code(VITAL, "Alive")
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
        assert row.owned["ObjectiveId"] == o3code(OBJ, "Palliative") and row.facts.objective_source == "schedule"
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
            "ObjectiveId": o3code(OBJ, "Definitive"), "NSessionsInCourse": 2, "InvolvesReIrradiation": None}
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
        assert row.owned["ObjectiveId"] == o3code(OBJ, "Palliative")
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
        assert rows.build_course_row(b, b.courses[0], maps, schema).owned["ObjectiveId"] == o3code(OBJ, "Palliative")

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
            "ModalityId": o3code(PLAN_MOD, "Photon"),
            "DoseDeliveryCategoryId": o3code(CAT, "Moderately Hypofractionated"),
            "IsPlanSum": 0, "IsPlanRepCumulativePhase": 0, "IsPlanRepCumulativeCourse": 0,
            "DicomPlanUID": "FAKE_UID_1", "ReasonForAdaptationOrRevision": None}
        assert row.sets == {"AdaptationOrRevisionId": ()}  # multi-coded (#270): an empty set in its value table
        assert row.shared == {"PatientPositionId": o3code(POS, "Supine")}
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
        for dicom, expected in (("HFS", "Supine"), ("hfp", "Prone"), ("HFDL", "Decubitus"), ("XYZ", None), (None, None)):
            b = ebrt_bundle(treatment_orientation=dicom)
            assert rows.build_plan_row(b, b.plans[0], maps, schema).shared == {"PatientPositionId": o3code(POS, expected)}

    def test_dose_category_stereotactic_with_charge(self, maps, schema):
        plan = make_plan(no_fractions=3, primary_ref_point_planned=D("54"))
        course = make_course(dx_site_label="Bone")
        billing = (BillingDay(T0.date(), frozenset({"77373"}), True),)
        b = PatientBundle(make_patient(), (course,), (plan,), (rec(),), (), billing)
        row = rows.build_plan_row(b, plan, maps, schema)
        assert row.owned["DoseDeliveryCategoryId"] == o3code(CAT, "SBRT")
        assert row.facts.dose_category_path == "stereotactic"
        assert row.facts.site_unknown is False

    def test_another_plans_stereotactic_charge_is_ignored_for_a_low_dose_plan(self, maps, schema):  # #308
        srs = make_plan(ctr_plan_setup_ser=12, plan_uid="FAKE_UID_2", no_fractions=3, primary_ref_point_planned=D("54"),
                        rt_treatment_technique="SRS ARC")
        low = make_plan(no_fractions=5, primary_ref_point_planned=D("20"))
        billing = (BillingDay(T0.date(), frozenset({"77373"}), True),)
        b = PatientBundle(make_patient(), (make_course(dx_site_label="Bone"),), (srs, low), (rec(plan=12), rec()), (), billing)
        got = [rows.build_plan_row(b, p, maps, schema).owned["DoseDeliveryCategoryId"] for p in (srs, low)]
        assert got == [o3code(CAT, "SBRT"), o3code(CAT, "Moderately Hypofractionated")]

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
        assert row.owned["ModalityId"] == o3code(PLAN_MOD, "HDR")
        assert row.owned["DoseDeliveryCategoryId"] is None
        assert row.facts.plan_class == "brachy"

    def test_radpharm_plan_by_machine_override(self, maps, schema):
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(),), (rec(machine="Y-90", rtype=None),))
        row = rows.build_plan_row(b, b.plans[0], maps, schema)
        assert row.owned["ModalityId"] == o3code(PLAN_MOD, "RADPHARM") and row.owned["DoseDeliveryCategoryId"] is None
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
        assert row.owned == {"Energy": "X06"}
        assert row.sets == {"TechniqueId": (o3code(XRT_TECH, "VMAT"),), "IMRTLeafMotionId": ()}  # value tables (#270)
        assert row.shared == {} and row.shared_sets == {"DeliveryDeviceId": (o3code(XRT_DEV, "Linac"),)}
        assert row.natural_key == {}
        assert row.natural_scope == "parent"
        assert row.parent == RowRef("RTTreatedPlan", "11") and row.parent_column == "RTTreatedPlanId"
        assert (row.source_table, row.source_key, row.patient_source_key) == ("DimPlan", "11", "101")

    def test_unmapped_device_is_counted_and_mobetron_technique(self, maps, schema):
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(),),
                          (rec(machine="PB360_TR1", rtype="P", energy=150000),))
        row = rows.build_plan_details_row(b, b.plans[0], maps, schema)
        assert row.shared == {} and row.shared_sets == {"DeliveryDeviceId": ()}  # an unmapped machine: an empty set
        assert row.owned["Energy"] == "P150"
        assert ("delivery_device", "<other>", 1) in row.unmapped
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(),), (rec(machine="Mobetron"),))
        assert rows.build_plan_details_row(b, b.plans[0], maps, schema).sets["TechniqueId"] == (
            o3code(XRT_TECH, "IORT"),)

    def test_no_machine_means_no_device_and_no_count(self, maps, schema):
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(),), (rec(machine="NA"),))
        row = rows.build_plan_details_row(b, b.plans[0], maps, schema)
        assert row.shared == {} and row.shared_sets == {"DeliveryDeviceId": ()}
        assert not any(name == "delivery_device" for name, _, _ in row.unmapped)

    def test_unmapped_technique_is_counted(self, maps, schema):
        b = ebrt_bundle(rt_treatment_technique="TOTAL")
        row = rows.build_plan_details_row(b, b.plans[0], maps, schema)
        assert row.sets["TechniqueId"] == ()
        assert ("xrt_technique", "TOTAL", 1) in row.unmapped

    def test_mobetron_technique_override_is_not_counted_as_unmapped(self, maps, schema):
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(rt_treatment_technique="TOTAL"),),
                          (rec(machine="Mobetron"),))
        row = rows.build_plan_details_row(b, b.plans[0], maps, schema)
        assert row.sets["TechniqueId"] == (o3code(XRT_TECH, "IORT"),)
        assert not any(name == "xrt_technique" for name, _, _ in row.unmapped)

    def test_unmapped_technique_still_counts_on_a_machine_without_an_override(self, maps, schema):
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(rt_treatment_technique="TOTAL"),), (rec(),))
        row = rows.build_plan_details_row(b, b.plans[0], maps, schema)
        assert row.sets["TechniqueId"] == ()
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
        assert row.owned == {"Energy": "Ir-192"}
        assert row.sets == {"TechniqueId": (o3code(BRACHY_TECH, "INSTIT"),), "DeliveryDeviceId": ()}  # value tables
        assert row.shared == {} and row.shared_sets == {}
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
        assert row.sets["TechniqueId"] == () and row.unmapped == (("brachy_technique", "<other>", 1),)

    def test_radpharm_plan_has_no_details_row(self, maps, schema):
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(),), (rec(machine="Y-90", rtype=None),))
        assert rows.build_plan_details_row(b, b.plans[0], maps, schema) is None


# ------------------------------------------------------------------ plan target dose 5.6

class TestTargetDoseRow:
    def test_ebrt_row(self, maps, schema):
        b = ebrt_bundle(primary_ref_point_planned=D("30.5"))
        row = rows.build_target_dose_row(b, b.plans[0], maps, schema)
        assert row.table == "RTTreatedPlanTargetDose"
        assert row.owned == {"VolumeName": "SYNTHETIC_PTV", "VolumeDose": D("30.5"), "DoseUnitId": o3code(DOSE_UNIT, "Gy")}
        assert row.shared == {}
        assert row.natural_key == {"VolumeName": "SYNTHETIC_PTV"}
        assert row.natural_scope == "parent"
        assert row.parent == RowRef("RTTreatedPlan", "11") and row.parent_column == "RTTreatedPlanId"
        assert (row.source_table, row.source_key, row.patient_source_key) == ("DimPlan", "11", "101")

    def test_proton_plan_uses_cge(self, maps, schema):
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(treatment_type="Proton"),),
                          (rec(machine="PB360_TR1", rtype="P", energy=150000),))
        assert rows.build_target_dose_row(b, b.plans[0], maps, schema).owned["DoseUnitId"] == o3code(DOSE_UNIT, "CGE")
        b = PatientBundle(make_patient(), (make_course(),), (make_plan(treatment_type=None),),
                          (rec(machine="PB360_TR1", rtype="P", energy=150000),))
        assert rows.build_target_dose_row(b, b.plans[0], maps, schema).owned["DoseUnitId"] == o3code(DOSE_UNIT, "CGE")

    @pytest.mark.parametrize("kw", [{"volume_id": None}, {"volume_id": "  "}, {"primary_ref_point_planned": None}])
    def test_needs_volume_and_dose(self, maps, schema, kw):
        b = ebrt_bundle(**kw)
        assert rows.build_target_dose_row(b, b.plans[0], maps, schema) is None

    def test_zero_dose_is_still_present(self, maps, schema):
        b = ebrt_bundle(primary_ref_point_planned=D("0"))
        assert rows.build_target_dose_row(b, b.plans[0], maps, schema).owned["VolumeDose"] == D("0")

    @pytest.mark.parametrize("dose, skipped", [("-0.01", True), ("200", False), ("200.01", True), ("6000", True)])
    def test_an_implausible_dose_is_a_counted_skip(self, maps, schema, dose, skipped):
        b = ebrt_bundle(primary_ref_point_planned=D(dose))
        row = rows.build_target_dose_row(b, b.plans[0], maps, schema)
        assert row.skip_reason == (rows.SKIP_DOSE_IMPLAUSIBLE if skipped else None)
        assert (row.table, row.source_table, row.source_key) == ("RTTreatedPlanTargetDose", "DimPlan", "11")
        assert row.parent == RowRef("RTTreatedPlan", "11") and (row.owned == {}) is skipped
        # the whole patient still loads, and the skip is reported with the key that keeps the row out of the orphans
        built = rows.build_bundle_rows(b, maps, schema)
        result = DryRunWriter(schema).write_patient(built)
        assert result.committed
        assert result.skips == ((("RTTreatedPlanTargetDose", rows.SKIP_DOSE_IMPLAUSIBLE),) if skipped else ())
        assert (("RTTreatedPlanTargetDose", "DimPlan", "11") in result.skipped_keys) is skipped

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
        with pytest.raises(ValueError, match="must be given together"):
            _bare(parent=COURSE_REF)
        with pytest.raises(ValueError, match="must be given together"):
            _bare(parent_column="RTCourseId")

    def test_replace_with_new_parents_needs_the_single_spelling_cleared(self):
        row = _bare(parents=(("RTCourseId", COURSE_REF),))
        with pytest.raises(ValueError, match="parent=None and parent_column=None"):
            dataclasses.replace(row, parents=(("PatientId", PATIENT_REF),))
        moved = dataclasses.replace(row, parents=(("PatientId", PATIENT_REF),), parent=None, parent_column=None)
        assert moved.parents == (("PatientId", PATIENT_REF),)
        assert (moved.parent, moved.parent_column) == (PATIENT_REF, "PatientId")

    def test_replace_that_keeps_the_first_pair_needs_nothing_more(self):
        row = _bare(parents=(("RTCourseId", COURSE_REF),))
        wider = dataclasses.replace(row, parents=(("RTCourseId", COURSE_REF), ("PatientId", PATIENT_REF)))
        assert wider.parents[1] == ("PatientId", PATIENT_REF)
        assert dataclasses.replace(row, skip_reason="SYNTHETIC reason").parents == row.parents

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


# ------------------------------------------------------------------ Prescription and Phase stage (spec 2026-12-09)

RX_TABLES = (rows.PRESCRIPTION, rows.PHASE, rows.PRESCRIPTION_TARGET_DOSE, rows.PHASE_TARGET_DOSE)
RX_COURSE_REF = RowRef(rows.COURSE, "21")


def make_rx(ser=100, courses=(21,), name="SYNTHETIC_RX", status="Approved", fx=5, technique=None,
            approved=datetime(2026, 3, 1, 9, 30), dim_id=None):
    return PrescriptionRecord(
        dim_prescription_id=ser + 7000 if dim_id is None else dim_id, ctr_prescription_ser=ser,
        ctr_course_sers=tuple(courses), prescription_name=name, status=status, number_of_fractions=fx,
        technique=technique, approved_on=approved)


def make_anat(ser=100, anatomy=500, item=900, role=2, name="SYNTHETIC_PTV", item_type="TOTAL DOSE", value="60",
              unit="Gy"):
    return PrescriptionAnatomyRecord(
        ctr_prescription_ser=ser, ctr_prescription_anatomy_ser=anatomy, ctr_prescription_anatomy_item_ser=item,
        anatomy_role=role, anatomy_name=name, item_type=item_type, item_value=value, item_value_unit=unit)


def rx_bundle(prescriptions=(), anatomies=(), *, linked=True, plans=None, records=None):
    """The EBRT bundle of ``ebrt_bundle`` (course 21, plan 11) plus prescriptions; plan 11's records name rx 100."""
    base_plans = (make_plan(),) if plans is None else plans
    base_records = (rec(t=T0, fx=1, rx=100 if linked else None),
                    rec(t=T0.replace(day=3), fx=2, rx=100 if linked else None)) if records is None else records
    return PatientBundle(make_patient(), (make_course(),), base_plans, base_records, (),
                         prescriptions=tuple(prescriptions), anatomies=tuple(anatomies))


def build(bundle, maps, schema, **kw):
    return rows.build_bundle(bundle, maps, schema, patids="Aria", **kw)


def tables(built):
    return [r.table for r in built.rows]


def ref(table, key):
    return RowRef(table, str(key))


class TestSkipConstants:
    def test_rows_reexports_the_rule_reasons_with_the_spec_strings(self):
        assert rows.SKIP_NO_FRACTIONS == rules.SKIP_NO_FRACTIONS == "prescription without fraction count"
        assert rows.SKIP_NO_APPROVAL_DATE == rules.SKIP_NO_APPROVAL_DATE == "prescription without approval date"
        assert rows.SKIP_NO_NAME == rules.SKIP_NO_NAME == "prescription without name"
        assert rows.SKIP_SEVERAL_TOTAL_DOSES == rules.SKIP_SEVERAL_TOTAL_DOSES == "anatomy with several total doses"
        assert rows.SKIP_NO_DOSE_UNIT == rules.SKIP_NO_DOSE_UNIT == "dose item without unit"
        assert rows.SKIP_DOSE_NOT_NUMERIC == rules.SKIP_DOSE_NOT_NUMERIC == "dose item not numeric"
        assert rows.SKIP_DOSE_OUT_OF_RANGE == rules.SKIP_DOSE_OUT_OF_RANGE == "dose item out of range"
        assert rows.SKIP_DOSE_IMPLAUSIBLE == rules.SKIP_DOSE_IMPLAUSIBLE == "dose item implausible"


class TestRxTableDeclarations:
    def test_the_four_tables_join_every_declaration(self):
        for table in RX_TABLES:
            assert table in rows.WRITTEN_TABLES
            assert table in rows.TABLE_COLUMNS
            assert table in rows.NON_NULL_SOURCES
            assert table in rows._PARENT_TABLE
            assert rows._NATURAL_SCOPE[table] == "none"
            assert table not in rows._NATURAL_CODES

    def test_parent_tables(self):
        assert rows._PARENT_TABLE[rows.PRESCRIPTION] == (rows.COURSE, rows.PATIENT)
        assert rows._PARENT_TABLE[rows.PHASE] == rows.COURSE
        assert rows._PARENT_TABLE[rows.PRESCRIPTION_TARGET_DOSE] == rows.PRESCRIPTION
        assert rows._PARENT_TABLE[rows.PHASE_TARGET_DOSE] == rows.PHASE

    def test_non_null_sources(self, schema):
        named = {t: {schema.column(t, c) for c in rows.NON_NULL_SOURCES[t]} for t in RX_TABLES}
        assert named == {
            rows.PRESCRIPTION: {"Name", "NTxSessions", "DateOfRecord"},
            rows.PHASE: {"Name", "DateOfRecord", "NumberOfFractions"},
            rows.PRESCRIPTION_TARGET_DOSE: set(),
            rows.PHASE_TARGET_DOSE: {"VolumeName", "VolumeDose", "DoseUnitId"},
        }

    def test_declared_columns(self, schema):
        expected = {
            rows.PRESCRIPTION: ("AgeAtRecord DateOfRecord IsCourseCumulativePrescription IsPhasePrescription "
                                "IsPlanPrescription Name NSessionsPerDay NSessionsPerWeek NTxSessions"),
            rows.PHASE: "AgeAtRecord DateOfRecord ModalityId Name NumberOfFractions TechniqueId",
            rows.PRESCRIPTION_TARGET_DOSE: "DoseUnitId VolumeDose VolumeName",
            rows.PHASE_TARGET_DOSE: "DoseUnitId VolumeDose VolumeName",
        }
        for table, names in expected.items():
            codes = rows.TABLE_COLUMNS[table]
            assert {schema.column(table, c) for c in codes.owned + codes.shared} == set(names.split()), table
            assert codes.shared == ()

    def test_foreign_key_columns(self, schema):
        assert schema.parent_column(rows.PRESCRIPTION, rows.COURSE) == "RTCourseId"
        assert schema.parent_column(rows.PRESCRIPTION, rows.PATIENT) == "PatientId"
        assert schema.parent_column(rows.PHASE, rows.COURSE) == "RTCourseId"
        assert schema.parent_column(rows.PRESCRIPTION_TARGET_DOSE, rows.PRESCRIPTION) == "RTPrescriptionId"
        assert schema.parent_column(rows.PHASE_TARGET_DOSE, rows.PHASE) == "RTPhaseId"


# The stage-1 rows of ``ebrt_bundle``, frozen before the Prescription and Phase stage (#229): a prescription-free
# bundle must still build exactly these. Edit only for a deliberate stage-1 change.
_P, _C, _PL = RowRef(rows.PATIENT, "101"), RowRef(rows.COURSE, "21"), RowRef(rows.PLAN, "11")
STAGE_1_ROWS = (
    (rows.PATIENT, "DimPatient", "101", "root", (), {"MRN": "SYNTHETIC_MRN_1"}, {
        "MRN": "SYNTHETIC_MRN_1", "PatIDS": "Aria", "DateOfBirth": date(2000, 1, 1), "YearOfBirth": 2000,
        "DateOfDeath": date(2004, 1, 1), "AgeAtDeath": Decimal("4.0000"), "CauseOfDeath": "SYNTHETIC cause",
        "SexAtBirthId": o3code(SEX, "Male"), "EthnicityId": None}, {}),
    ("PatientInformation", "DimPatient", "101", "parent", (("PatientId", _P),), {}, {
        "DateOfRecord": date(2026, 3, 1), "AgeAtRecord": Decimal("26.1629"), "VitalStatusId": o3code(VITAL, "Dead"),
        "HasBeenOnAnyClinicalTrial": 1, "PostalCodeDomicile": "SYNTHETIC_ZIP", "LanguageSpokenAtHomeId": o3code(LANG, "English")},
     {}),
    (rows.COURSE, "DimCourse", "21", "parent", (("PatientId", _P),), {"Name": "SYNTHETIC_COURSE"}, {
        "Name": "SYNTHETIC_COURSE", "DateOfRecord": date(2026, 3, 2), "AgeAtRecord": Decimal("26.1656"),
        "Facility": "OSUCCC - James", "FacilityPostalCode": "43210", "FacilityAddress": "460 W 10th Ave, Columbus OH",
        "ObjectiveId": o3code(OBJ, "Definitive"), "NSessionsInCourse": 2, "InvolvesReIrradiation": None}, {}),
    (rows.PLAN, "DimPlan", "11", "patient_checked", (("RTCourseId", _C),), {"DicomPlanUID": "FAKE_UID_1"}, {
        "Name": "SYNTHETIC_PLAN", "NFractionsIntended": 10, "NFractionsDelivered": 10, "ModalityId": o3code(PLAN_MOD, "Photon"),
        "DoseDeliveryCategoryId": o3code(CAT, "Moderately Hypofractionated"), "IsPlanSum": 0, "IsPlanRepCumulativePhase": 0,
        "IsPlanRepCumulativeCourse": 0, "DicomPlanUID": "FAKE_UID_1",
        "ReasonForAdaptationOrRevision": None}, {"PatientPositionId": o3code(POS, "Supine")}),
    (rows.XRT_DETAILS, "DimPlan", "11", "parent", (("RTTreatedPlanId", _PL),), {}, {
        "Energy": "X06"}, {}),
    (rows.TARGET_DOSE, "DimPlan", "11", "parent", (("RTTreatedPlanId", _PL),), {"VolumeName": "SYNTHETIC_PTV"}, {
        "VolumeName": "SYNTHETIC_PTV", "VolumeDose": Decimal("30"), "DoseUnitId": o3code(DOSE_UNIT, "Gy")}, {}),
)


# The value-table sets of the same rows (#270): the multi-coded columns left ``owned`` and ``shared``. A row with no
# multi-coded loader column has no set.
STAGE_1_SETS = (
    ({"RaceId": (o3code(RACE, "White"),)}, {}),
    ({}, {}),
    ({}, {}),
    ({"AdaptationOrRevisionId": ()}, {}),
    ({"TechniqueId": (o3code(XRT_TECH, "VMAT"),), "IMRTLeafMotionId": ()},
     {"DeliveryDeviceId": (o3code(XRT_DEV, "Linac"),)}),
    ({}, {}),
)


def _shape(row):
    return (row.table, row.source_table, row.source_key, row.natural_scope, row.parents, row.natural_key, row.owned,
            row.shared)


class TestBuiltBundleWithoutPrescriptions:
    def test_the_rows_are_the_frozen_stage_1_rows(self, maps, schema):
        built = build(ebrt_bundle(), maps, schema)
        assert isinstance(built, rows.BuiltBundle)
        assert [_shape(r) for r in built.rows] == list(STAGE_1_ROWS)
        assert [(r.sets, r.shared_sets) for r in built.rows] == list(STAGE_1_SETS)
        assert all(r.patient_source_key == "101" and r.skip_reason is None for r in built.rows)
        assert (built.status_counts, built.several_courses, built.unapproved, built.covered_keys) == ((), 0, (), ())

    def test_build_bundle_rows_is_the_wrapper_and_forwards_patids(self, maps, schema):
        b = rx_bundle([make_rx()], [make_anat()])
        wrapped = rows.build_bundle_rows(b, maps, schema, patids="SYNTHETIC_SITE")
        assert isinstance(wrapped, tuple)
        assert wrapped == rows.build_bundle(b, maps, schema, patids="SYNTHETIC_SITE").rows
        assert wrapped[0].owned["PatIDS"] == "SYNTHETIC_SITE"
        assert rows.build_bundle_rows(b, maps, schema)[0].owned["PatIDS"] == "Aria"

    def test_only_unapproved_prescriptions_write_no_rows(self, maps, schema):
        b = rx_bundle([make_rx(ser=100, status="Retired"), make_rx(ser=101, status="Draft")], [make_anat()])
        built = build(b, maps, schema)
        assert built.rows == rows.build_bundle_rows(ebrt_bundle(), maps, schema)
        assert built.status_counts == (("Draft", 1), ("Retired", 1))
        assert built.unapproved == (("Draft", 101), ("Retired", 100))

    def test_a_patient_without_courses(self, maps, schema):
        built = build(PatientBundle(make_patient()), maps, schema)
        assert tables(built) == ["Patient", "PatientInformation"]


class TestApprovedPrescriptionRows:
    def _built(self, maps, schema, **rx_kw):
        b = rx_bundle([make_rx(**rx_kw)], [make_anat()])
        return b, build(b, maps, schema)

    def test_order_follows_the_courses_plan_rows(self, maps, schema):
        _, built = self._built(maps, schema)
        assert tables(built) == [
            "Patient", "PatientInformation", "RTCourse", "RTTreatedPlan", "RTTreatedPlanDetailsXRT",
            "RTTreatedPlanTargetDose", "RTPrescription", "RTPhase", "RTPrescriptionTargetDose",
            "RTPhaseTargetDose"]

    def test_parents_before_children_and_refs_unique(self, maps, schema):
        _, built = self._built(maps, schema)
        seen: set[RowRef] = set()
        for r in built.rows:
            assert all(p in seen for _, p in r.parents)
            assert r.ref not in seen
            seen.add(r.ref)

    def test_prescription_row(self, maps, schema):
        _, built = self._built(maps, schema)
        row = by_table(built.rows)[rows.PRESCRIPTION]
        assert row.parents == (("RTCourseId", RX_COURSE_REF), ("PatientId", ref(rows.PATIENT, 101)))
        assert (row.parent, row.parent_column) == (RX_COURSE_REF, "RTCourseId")
        assert (row.source_table, row.source_key, row.patient_source_key) == ("DimPrescription", "100", "101")
        assert row.natural_scope == "none" and row.natural_key == {} and row.shared == {}
        assert row.skip_reason is None
        assert row.owned == {
            "Name": "SYNTHETIC_RX", "NTxSessions": 5, "DateOfRecord": date(2026, 3, 1),
            "AgeAtRecord": rules.age_years(date(2026, 3, 1), date(2000, 1, 1)),
            "IsPlanPrescription": 0, "IsPhasePrescription": 1, "IsCourseCumulativePrescription": 0,
            "NSessionsPerDay": None, "NSessionsPerWeek": None}
        assert type(row.owned["DateOfRecord"]) is date

    def test_phase_row(self, maps, schema):
        _, built = self._built(maps, schema)
        row = by_table(built.rows)[rows.PHASE]
        assert row.parents == (("RTCourseId", RX_COURSE_REF),)
        assert (row.source_table, row.source_key) == ("DimPrescription", "100")
        assert row.natural_scope == "none" and row.natural_key == {}
        assert row.owned == {
            "Name": "SYNTHETIC_RX", "NumberOfFractions": 5, "DateOfRecord": date(2026, 3, 1),
            "AgeAtRecord": rules.age_years(date(2026, 3, 1), date(2000, 1, 1)),
            "ModalityId": o3code(PHASE_MOD, "Photon"), "TechniqueId": o3code(PHASE_TECH, "VMAT")}

    def test_target_dose_rows(self, maps, schema):
        _, built = self._built(maps, schema)
        by = by_table(built.rows)
        for table, parent_table, column in (
                (rows.PRESCRIPTION_TARGET_DOSE, rows.PRESCRIPTION, "RTPrescriptionId"),
                (rows.PHASE_TARGET_DOSE, rows.PHASE, "RTPhaseId")):
            row = by[table]
            assert row.parents == ((column, ref(parent_table, 100)),)
            assert (row.source_table, row.source_key, row.patient_source_key) == (
                "DimPrescriptionAnatomy", "500", "101")
            assert row.natural_scope == "none" and row.natural_key == {}
            assert row.owned == {"VolumeName": "SYNTHETIC_PTV", "VolumeDose": D("60"),
                                 "DoseUnitId": o3code(f"{table}_DoseUnit", "Gy")}
            assert isinstance(row.owned["VolumeDose"], Decimal)

    def test_all_columns_exist_and_values_are_complete(self, maps, schema):
        _, built = self._built(maps, schema)
        for r in built.rows:
            ddl = {s.name for s in schema.specs(r.table)}
            assert set(r.owned) <= ddl and not set(r.owned) & set(r.shared)
            assert all(c in ddl and c not in r.owned for c, _ in r.parents)
            assert rows.missing_required_values(r, schema) == ()

    def test_the_date_is_the_date_of_approved_on_without_conversion(self, maps, schema):
        _, built = self._built(maps, schema, approved=datetime(2026, 3, 1, 23, 59, 59))
        assert by_table(built.rows)[rows.PRESCRIPTION].owned["DateOfRecord"] == date(2026, 3, 1)
        _, built = self._built(maps, schema, approved=date(2026, 3, 2))
        assert by_table(built.rows)[rows.PHASE].owned["DateOfRecord"] == date(2026, 3, 2)

    def test_age_is_null_without_a_birth_date(self, maps, schema):
        b = dataclasses.replace(rx_bundle([make_rx()], [make_anat()]), patient=make_patient(date_of_birth=None))
        built = build(b, maps, schema)
        assert by_table(built.rows)[rows.PRESCRIPTION].owned["AgeAtRecord"] is None
        assert rows.missing_required_values(by_table(built.rows)[rows.PRESCRIPTION], schema) == ()

    def test_name_falls_back_to_the_first_linked_plan_id(self, maps, schema):
        _, built = self._built(maps, schema, name="  ")
        assert by_table(built.rows)[rows.PRESCRIPTION].owned["Name"] == "SYNTHETIC_PLAN"
        assert by_table(built.rows)[rows.PHASE].owned["Name"] == "SYNTHETIC_PLAN"

    def test_name_is_trimmed(self, maps, schema):
        _, built = self._built(maps, schema, name="  SYNTHETIC_RX  ")
        assert by_table(built.rows)[rows.PRESCRIPTION].owned["Name"] == "SYNTHETIC_RX"


class TestCourseOnlyPrescription:
    def test_no_linked_plan_gives_null_modality_and_the_rx_technique(self, maps, schema):
        b = rx_bundle([make_rx(technique="IMRT")], [make_anat()], linked=False)
        built = build(b, maps, schema)
        phase = by_table(built.rows)[rows.PHASE]
        assert phase.owned["ModalityId"] is None
        assert phase.owned["TechniqueId"] == o3code(PHASE_TECH, "IMRT")
        assert phase.unmapped == ()
        assert tables(built)[-4:] == list(RX_TABLES)

    def test_no_name_and_no_linked_plan_is_the_no_name_skip(self, maps, schema):
        b = rx_bundle([make_rx(name=None)], [make_anat()], linked=False)
        built = build(b, maps, schema)
        assert [r.skip_reason for r in built.rows[-4:]] == [rows.SKIP_NO_NAME] * 4


class TestPhaseTechniqueUnmapped:
    def test_label_off_the_map_is_counted_once_as_other(self, maps, schema):
        b = rx_bundle([make_rx(technique="SYNTHETIC_LABEL")], [make_anat()], linked=False)
        phase = by_table(build(b, maps, schema).rows)[rows.PHASE]
        assert phase.owned["TechniqueId"] is None
        assert phase.unmapped == (("rx_technique", "<other>", 1),)

    def test_allowed_label_that_maps_to_null_is_not_counted(self, maps, schema):
        b = rx_bundle([make_rx(technique="Stereotactic")], [make_anat()], linked=False)
        phase = by_table(build(b, maps, schema).rows)[rows.PHASE]
        assert phase.owned["TechniqueId"] is None
        assert phase.unmapped == ()

    def test_blank_or_null_label_is_not_counted(self, maps, schema):
        for label in (None, "  "):
            b = rx_bundle([make_rx(technique=label)], [make_anat()], linked=False)
            assert by_table(build(b, maps, schema).rows)[rows.PHASE].unmapped == ()

    def test_a_technique_from_the_plans_is_never_unmapped(self, maps, schema):
        b = rx_bundle([make_rx(technique="SYNTHETIC_LABEL")], [make_anat()])
        phase = by_table(build(b, maps, schema).rows)[rows.PHASE]
        assert phase.owned["TechniqueId"] == o3code(PHASE_TECH, "VMAT")
        assert phase.unmapped == ()

    def test_the_map_counter_is_never_used_for_rx_technique(self, maps, schema, monkeypatch):
        calls = []
        real = rows.UnmappedCounter.record
        monkeypatch.setattr(rows.UnmappedCounter, "record",
                            lambda self, cmap, value: calls.append(cmap) or real(self, cmap, value))
        b = rx_bundle([make_rx(technique="Stereotactic")], [make_anat()], linked=False)
        build(b, maps, schema)
        assert all(cmap is not maps.rx_technique for cmap in calls)


class TestSeveralPrescriptionsAndCourses:
    def _two_course_bundle(self, prescriptions, anatomies=()):
        c1, c2 = make_course(), make_course(ctr_course_ser=22, course_id="SYNTHETIC_COURSE_2")
        plans = (make_plan(), make_plan(ctr_plan_setup_ser=12, ctr_course_ser=22, plan_uid="FAKE_UID_2"))
        records = (rec(plan=11, t=T0), rec(plan=12, t=T0.replace(day=5)))
        return PatientBundle(make_patient(), (c1, c2), plans, records, (), prescriptions=tuple(prescriptions),
                             anatomies=tuple(anatomies))

    def test_rows_follow_their_own_course(self, maps, schema):
        b = self._two_course_bundle([make_rx(ser=100, courses=(22,)), make_rx(ser=101, courses=(21,))],
                                    [make_anat(ser=100, anatomy=500), make_anat(ser=101, anatomy=501, item=901)])
        built = build(b, maps, schema)
        assert tables(built) == [
            "Patient", "PatientInformation",
            "RTCourse", "RTTreatedPlan", "RTTreatedPlanDetailsXRT", "RTTreatedPlanTargetDose",
            "RTPrescription", "RTPhase", "RTPrescriptionTargetDose", "RTPhaseTargetDose",
            "RTCourse", "RTTreatedPlan", "RTTreatedPlanDetailsXRT", "RTTreatedPlanTargetDose",
            "RTPrescription", "RTPhase", "RTPrescriptionTargetDose", "RTPhaseTargetDose"]
        rx_rows = [r for r in built.rows if r.table == rows.PRESCRIPTION]
        assert [r.source_key for r in rx_rows] == ["101", "100"]
        assert [r.parent for r in rx_rows] == [ref(rows.COURSE, 21), ref(rows.COURSE, 22)]

    def test_several_courses_pick_the_earliest_and_count_once(self, maps, schema):
        b = self._two_course_bundle([make_rx(ser=100, courses=(21, 22))], [make_anat()])
        built = build(b, maps, schema)
        assert built.several_courses == 1
        assert [r.parent for r in built.rows if r.table == rows.PRESCRIPTION] == [ref(rows.COURSE, 21)]
        assert tables(built).count(rows.PRESCRIPTION) == 1

    def test_several_courses_counts_approved_prescriptions_only(self, maps, schema):
        b = self._two_course_bundle([make_rx(ser=100, courses=(21, 22)),
                                     make_rx(ser=101, courses=(21, 22), status="Retired"),
                                     make_rx(ser=102, courses=(22,))])
        assert build(b, maps, schema).several_courses == 1

    def test_prescriptions_of_a_course_keep_bundle_order(self, maps, schema):
        b = rx_bundle([make_rx(ser=105), make_rx(ser=103)], [])
        keys = [r.source_key for r in build(b, maps, schema).rows if r.table == rows.PHASE]
        assert keys == ["105", "103"]

    def test_mixed_statuses(self, maps, schema):
        b = rx_bundle([make_rx(ser=100), make_rx(ser=101, status=None), make_rx(ser=102, status="SYNTHETIC"),
                       make_rx(ser=103, status=" retired "), make_rx(ser=104, status="errorout")])
        built = build(b, maps, schema)
        assert tables(built).count(rows.PRESCRIPTION) == 1
        assert built.status_counts == (("<null>", 1), ("<other>", 1), ("ErrorOut", 1), ("Retired", 1))
        assert built.unapproved == (("<null>", 101), ("<other>", 102), ("ErrorOut", 104), ("Retired", 103))
        assert "SYNTHETIC" not in repr(built.status_counts) + repr(built.unapproved)

    def test_a_target_dose_pair_per_role_2_anatomy_in_serial_order(self, maps, schema):
        b = rx_bundle([make_rx()], [make_anat(anatomy=502, item=902, name="SYNTHETIC_B"),
                                    make_anat(anatomy=501, item=901, name="SYNTHETIC_A"),
                                    make_anat(anatomy=503, item=903, role=1, name="SYNTHETIC_OAR"),
                                    make_anat(anatomy=504, item=904, item_type="FRACTION DOSE")])
        built = build(b, maps, schema)
        assert [(r.table, r.source_key) for r in built.rows[-6:]] == [
            ("RTPrescription", "100"), ("RTPhase", "100"),
            ("RTPrescriptionTargetDose", "501"), ("RTPhaseTargetDose", "501"),
            ("RTPrescriptionTargetDose", "502"), ("RTPhaseTargetDose", "502")]
        assert built.rows[-1].owned["VolumeName"] == "SYNTHETIC_B"

    def test_a_prescription_without_anatomy_has_no_target_dose_rows(self, maps, schema):
        built = build(rx_bundle([make_rx()], []), maps, schema)
        assert tables(built)[-2:] == [rows.PRESCRIPTION, rows.PHASE]


class TestDoseValues:
    def _dose_rows(self, maps, schema, **anat_kw):
        built = build(rx_bundle([make_rx()], [make_anat(**anat_kw)]), maps, schema)
        by = by_table(built.rows)
        return by[rows.PRESCRIPTION_TARGET_DOSE], by[rows.PHASE_TARGET_DOSE]

    def test_cgy_is_divided_by_100_exactly(self, maps, schema):
        for row in self._dose_rows(maps, schema, value="6000", unit="cGy"):
            assert row.owned["VolumeDose"] == D("60") and isinstance(row.owned["VolumeDose"], Decimal)
            assert row.owned["DoseUnitId"] == o3code(f"{row.table}_DoseUnit", "Gy")

    def test_gy_keeps_its_decimal_digits(self, maps, schema):
        for row in self._dose_rows(maps, schema, value=" 54.125 ", unit=" Gy "):
            assert str(row.owned["VolumeDose"]) == "54.125"

    def test_a_proton_course_stays_gy(self, maps, schema):
        b = rx_bundle([make_rx()], [make_anat()], plans=(make_plan(treatment_type="Proton"),))
        by = by_table(build(b, maps, schema).rows)
        assert by[rows.TARGET_DOSE].owned["DoseUnitId"] == o3code(DOSE_UNIT, "CGE")
        assert by[rows.PRESCRIPTION_TARGET_DOSE].owned["DoseUnitId"] == o3code(
            "RTPrescriptionTargetDose_DoseUnit", "Gy")
        assert by[rows.PHASE_TARGET_DOSE].owned["DoseUnitId"] == o3code("RTPhaseTargetDose_DoseUnit", "Gy")


class TestPrescriptionLevelSkips:
    CASES = (
        ("fractions", dict(fx=0), rows.SKIP_NO_FRACTIONS),
        ("negative fractions", dict(fx=-1), rows.SKIP_NO_FRACTIONS),
        ("null fractions", dict(fx=None), rows.SKIP_NO_FRACTIONS),
        ("approval", dict(approved=None), rows.SKIP_NO_APPROVAL_DATE),
        ("name", dict(name=" "), rows.SKIP_NO_NAME),
    )

    @staticmethod
    def _bundle(label, rx_kw, anatomies):
        # the name case needs a prescription without a linked plan (a linked plan would supply the name)
        return rx_bundle([make_rx(**rx_kw)], anatomies, linked=label != "name")

    @pytest.mark.parametrize("label, rx_kw, reason", CASES, ids=[c[0] for c in CASES])
    def test_every_row_of_the_prescription_is_a_skip_row(self, maps, schema, label, rx_kw, reason):
        b = self._bundle(label, rx_kw, [make_anat(anatomy=500, item=900), make_anat(anatomy=501, item=901)])
        rx_rows = build(b, maps, schema).rows[-6:]
        assert [r.table for r in rx_rows] == [
            "RTPrescription", "RTPhase", "RTPrescriptionTargetDose", "RTPhaseTargetDose",
            "RTPrescriptionTargetDose", "RTPhaseTargetDose"]
        assert [r.skip_reason for r in rx_rows] == [reason] * 6
        for r in rx_rows:
            assert (r.owned, r.shared, r.natural_key, r.unmapped, r.facts) == ({}, {}, {}, (), rows.RowFacts())
            assert r.natural_scope == "none"
        assert [(r.source_table, r.source_key) for r in rx_rows] == [
            ("DimPrescription", "100"), ("DimPrescription", "100"), ("DimPrescriptionAnatomy", "500"),
            ("DimPrescriptionAnatomy", "500"), ("DimPrescriptionAnatomy", "501"), ("DimPrescriptionAnatomy", "501")]

    @pytest.mark.parametrize("label, rx_kw, reason", CASES, ids=[c[0] for c in CASES])
    def test_skip_rows_keep_the_parent_shapes(self, maps, schema, label, rx_kw, reason):
        presc, phase, td_rx, td_phase = build(self._bundle(label, rx_kw, [make_anat()]), maps, schema).rows[-4:]
        assert presc.parents == (("RTCourseId", RX_COURSE_REF), ("PatientId", ref(rows.PATIENT, 101)))
        assert phase.parents == (("RTCourseId", RX_COURSE_REF),)
        assert td_rx.parents == (("RTPrescriptionId", presc.ref),)
        assert td_phase.parents == (("RTPhaseId", phase.ref),)

    def test_the_first_applicable_reason_wins(self, maps, schema):
        b = rx_bundle([make_rx(fx=0, approved=None, name=None)], [], linked=False)
        assert build(b, maps, schema).rows[-1].skip_reason == rows.SKIP_NO_FRACTIONS

    def test_a_skipped_prescription_still_counts_toward_the_bundle_facts(self, maps, schema):
        b = rx_bundle([make_rx(ser=100, fx=0), make_rx(ser=101, status="Draft")], [])
        built = build(b, maps, schema)
        assert built.status_counts == (("Draft", 1),)
        assert built.unapproved == (("Draft", 101),)

    def test_a_skipped_prescription_does_not_stop_the_next_one(self, maps, schema):
        b = rx_bundle([make_rx(ser=100, fx=0), make_rx(ser=101)], [make_anat(ser=101, anatomy=501, item=901)])
        tail = [(r.table, r.source_key, r.skip_reason) for r in build(b, maps, schema).rows if r.table in RX_TABLES]
        assert tail == [
            ("RTPrescription", "100", rows.SKIP_NO_FRACTIONS), ("RTPhase", "100", rows.SKIP_NO_FRACTIONS),
            ("RTPrescription", "101", None), ("RTPhase", "101", None),
            ("RTPrescriptionTargetDose", "501", None), ("RTPhaseTargetDose", "501", None)]

    @pytest.mark.parametrize("label, rx_kw, reason", CASES, ids=[c[0] for c in CASES])
    def test_no_emitted_row_has_missing_required_values_even_with_null_target_doses(
            self, maps, schema, label, rx_kw, reason):
        """Review-1 W1: a prescription-level skip skips every target-dose row, so no real child row whose values
        would be None (no unit, not numeric, blank name) reaches the required-value check."""
        anatomies = [
            make_anat(anatomy=500, item=900, value="not a number"),
            make_anat(anatomy=501, item=901, unit=None),
            make_anat(anatomy=502, item=902, name=" "),
            make_anat(anatomy=503, item=903),
            make_anat(anatomy=503, item=904, value="61"),
        ]
        built = build(self._bundle(label, rx_kw, anatomies), maps, schema)
        emitted = [r for r in built.rows if r.table in RX_TABLES]
        assert len(emitted) == 2 + 2 * 4
        assert all(r.skip_reason == reason for r in emitted)
        for r in built.rows:
            assert rows.missing_required_values(r, schema) == (), r.table


class TestSkippedPrescriptionCoveredKeys:
    """#232: every anatomy of a skipped prescription is covered for the orphan count, but not counted as a skip."""

    ANATOMIES = (
        make_anat(anatomy=500, item=900),                                  # a target with a total dose
        make_anat(anatomy=501, item=901, item_type="DOSE PER FRACTION"),   # a target that lost its total dose
        make_anat(anatomy=502, item=902, role=1),                          # an OAR
        make_anat(anatomy=502, item=903, role=1, item_type="MAX DOSE"),    # the same anatomy, another item
    )

    def test_a_skipped_prescription_covers_both_target_dose_tables_of_every_anatomy(self, maps, schema):
        built = build(rx_bundle([make_rx(fx=0)], self.ANATOMIES), maps, schema)
        assert built.covered_keys == tuple(
            (table, "DimPrescriptionAnatomy", key) for key in ("500", "501", "502")
            for table in (rows.PRESCRIPTION_TARGET_DOSE, rows.PHASE_TARGET_DOSE))

    def test_skip_rows_stay_those_of_the_target_dose_decisions(self, maps, schema):
        built = build(rx_bundle([make_rx(fx=0)], self.ANATOMIES), maps, schema)
        skipped = [(r.table, r.source_key) for r in built.rows if r.skip_reason is not None]
        assert skipped == [(rows.PRESCRIPTION, "100"), (rows.PHASE, "100"),
                           (rows.PRESCRIPTION_TARGET_DOSE, "500"), (rows.PHASE_TARGET_DOSE, "500")]

    def test_a_loaded_prescription_covers_nothing(self, maps, schema):
        assert build(rx_bundle([make_rx()], self.ANATOMIES), maps, schema).covered_keys == ()

    def test_an_unapproved_prescription_covers_nothing(self, maps, schema):
        built = build(rx_bundle([make_rx(status="Retired", fx=0)], self.ANATOMIES), maps, schema)
        assert built.covered_keys == ()

    def test_the_default_is_empty(self):
        assert rows.BuiltBundle(()).covered_keys == ()


class TestAnatomyLevelSkips:
    CASES = (
        ("several", dict(), rows.SKIP_SEVERAL_TOTAL_DOSES),
        ("unit blank", dict(unit=" "), rows.SKIP_NO_DOSE_UNIT),
        ("unit lowercase", dict(unit="gy"), rows.SKIP_NO_DOSE_UNIT),
        ("unit none", dict(unit=None), rows.SKIP_NO_DOSE_UNIT),
        ("not numeric", dict(value="6,0"), rows.SKIP_DOSE_NOT_NUMERIC),
        ("negative", dict(value="-5"), rows.SKIP_DOSE_NOT_NUMERIC),
        ("out of range", dict(value="1" + "0" * 10), rows.SKIP_DOSE_OUT_OF_RANGE),
        ("implausible", dict(value="6000"), rows.SKIP_DOSE_IMPLAUSIBLE),
    )

    @pytest.mark.parametrize("label, kw, reason", CASES, ids=[c[0] for c in CASES])
    def test_only_that_anatomys_two_rows_are_skipped(self, maps, schema, label, kw, reason):
        bad = [make_anat(anatomy=501, item=901, **kw)]
        if label == "several":
            bad.append(make_anat(anatomy=501, item=902, value="61"))
        built = build(rx_bundle([make_rx()], [make_anat(anatomy=500, item=900)] + bad), maps, schema)
        assert [(r.table, r.source_key, r.skip_reason) for r in built.rows[-6:]] == [
            ("RTPrescription", "100", None), ("RTPhase", "100", None),
            ("RTPrescriptionTargetDose", "500", None), ("RTPhaseTargetDose", "500", None),
            ("RTPrescriptionTargetDose", "501", reason), ("RTPhaseTargetDose", "501", reason)]
        skips = built.rows[-2:]
        assert [r.owned for r in skips] == [{}, {}]
        assert skips[0].parents == (("RTPrescriptionId", ref(rows.PRESCRIPTION, 100)),)
        assert skips[1].parents == (("RTPhaseId", ref(rows.PHASE, 100)),)
        for r in built.rows:
            assert rows.missing_required_values(r, schema) == ()

    def test_an_anatomy_without_a_total_dose_item_writes_nothing_and_is_not_a_skip(self, maps, schema):
        built = build(rx_bundle([make_rx()], [make_anat(item_type="FRACTION DOSE")]), maps, schema)
        assert tables(built)[-2:] == [rows.PRESCRIPTION, rows.PHASE]
        assert all(r.skip_reason is None for r in built.rows)

    @pytest.mark.parametrize("name", [None, " "])
    def test_a_target_without_a_name_is_skipped_not_refused(self, maps, schema, name):
        built = build(rx_bundle([make_rx()], [make_anat(name=name), make_anat(anatomy=501, item=901)]), maps, schema)
        doses = [r for r in built.rows if r.table in (rows.PRESCRIPTION_TARGET_DOSE, rows.PHASE_TARGET_DOSE)]
        skipped = [r for r in doses if r.skip_reason is not None]
        assert {(r.table, r.source_key, r.skip_reason) for r in skipped} == {
            (rows.PRESCRIPTION_TARGET_DOSE, "500", rows.SKIP_NO_TARGET_NAME),
            (rows.PHASE_TARGET_DOSE, "500", rows.SKIP_NO_TARGET_NAME)}
        assert {r.source_key for r in doses if r.skip_reason is None} == {"501"}
        assert all(rows.missing_required_values(r, schema) == () for r in built.rows)


class TestRxRefusals:
    def test_ambiguous_prescription_propagates(self, maps, schema):
        b = rx_bundle([make_rx(ser=100, dim_id=1), make_rx(ser=100, dim_id=2)])
        with pytest.raises(rules.AmbiguousSourceRow) as info:
            build(b, maps, schema)
        assert str(info.value) == "ambiguous source row"

    def test_a_non_approved_duplicate_also_refuses(self, maps, schema):
        b = rx_bundle([make_rx(ser=100, status="Retired", dim_id=1), make_rx(ser=100, status="Retired", dim_id=2)])
        with pytest.raises(rules.AmbiguousSourceRow):
            build(b, maps, schema)

    def test_an_anatomy_under_two_prescriptions_refuses(self, maps, schema):
        b = rx_bundle([make_rx(ser=100), make_rx(ser=101)],
                      [make_anat(ser=100, anatomy=500), make_anat(ser=101, anatomy=500)])
        with pytest.raises(rules.AmbiguousSourceRow):
            build(b, maps, schema)

    def test_one_item_with_two_values_refuses(self, maps, schema):
        b = rx_bundle([make_rx()], [make_anat(value="60"), make_anat(value="70")])
        with pytest.raises(rules.AmbiguousSourceRow):
            build(b, maps, schema)

    def test_the_check_runs_before_any_row_is_built(self, maps, schema, monkeypatch):
        order = []
        real = rows.build_patient_row
        monkeypatch.setattr(rows, "build_patient_row", lambda *a, **k: order.append("patient") or real(*a, **k))
        monkeypatch.setattr(rules, "check_unambiguous_sources", lambda bundle: order.append("check"))
        build(rx_bundle([make_rx()], [make_anat()]), maps, schema)
        assert order[:2] == ["check", "patient"]

    def test_a_prescription_without_a_bundle_course_is_a_plain_value_error(self, maps, schema):
        with pytest.raises(ValueError) as info:
            build(rx_bundle([make_rx(courses=(999,))], []), maps, schema)
        assert not isinstance(info.value, rules.AmbiguousSourceRow)
        assert "SYNTHETIC" not in str(info.value) and "999" not in str(info.value)

    def test_an_unapproved_prescription_without_a_bundle_course_is_not_built(self, maps, schema):
        b = rx_bundle([make_rx(courses=(999,), status="Draft")], [])
        assert build(b, maps, schema).rows == rows.build_bundle_rows(ebrt_bundle(), maps, schema)

    def test_a_plan_without_a_course_still_raises(self, maps, schema):
        b = dataclasses.replace(ebrt_bundle(), plans=(make_plan(ctr_course_ser=999),))
        with pytest.raises(ValueError):
            build(b, maps, schema)


class TestRxBundleIsPhiFree:
    def test_no_dwh_value_in_facts_unmapped_counts_or_skip_rows(self, maps, schema):
        b = rx_bundle([make_rx(ser=100, technique="SYNTHETIC_LABEL"), make_rx(ser=101, status="SYNTHETIC_STATUS"),
                       make_rx(ser=102, fx=0, name="SYNTHETIC_SKIPPED")],
                      [make_anat(ser=100, anatomy=500, name="SYNTHETIC_ANATOMY")])
        built = build(b, maps, schema)
        text = repr(built.status_counts) + repr(built.several_courses) + repr(built.unapproved)
        text += "".join(repr(r.facts) + repr(r.unmapped) + str(r.skip_reason) for r in built.rows)
        assert "SYNTHETIC" not in text

    def test_no_numeric_serial_in_facts_unmapped_or_skip_reasons(self, maps, schema):
        # Distinctive serials, so a leak cannot hide among small numbers; rx 46813 is linked, 46814 is skipped
        # (no fractions), 46815 is unapproved; the anatomy has a distinctive anatomy and item serial.
        linked, skipped, unapproved, anatomy, item = 46813, 46814, 46815, 57924, 68035
        b = rx_bundle([make_rx(ser=linked), make_rx(ser=skipped, fx=0), make_rx(ser=unapproved, status="Draft")],
                      [make_anat(ser=linked, anatomy=anatomy, item=item),
                       make_anat(ser=skipped, anatomy=anatomy + 1, item=item + 1)],
                      records=(rec(t=T0, fx=1, rx=linked), rec(t=T0.replace(day=3), fx=2, rx=linked)))
        built = build(b, maps, schema)
        assert any(r.skip_reason for r in built.rows)  # the skip path is covered
        serials = [linked, skipped, unapproved, anatomy, item, anatomy + 1, item + 1,
                   *(ser + 7000 for ser in (linked, skipped, unapproved))]  # DimPrescriptionID of make_rx
        text = "".join(repr(r.facts) + repr(r.unmapped) + str(r.skip_reason) for r in built.rows)
        text += repr(built.status_counts) + repr(built.several_courses)
        for serial in serials:
            assert str(serial) not in text, serial
