"""Tests for the pure derivation rules (spec 2026-12-04-aria-load.md, 3, 4, 5.1-5.7). Synthetic data only."""
from __future__ import annotations

import dataclasses
from datetime import date, datetime, timedelta
from decimal import Decimal

import pytest

from aria_load import rules
from aria_load.maps import (
    TARGET_GROUP_NAMES,
    AriaMaps,
    BrachySources,
    MachineMap,
    MachineOverride,
    TargetSiteKeywords,
    load_maps,
)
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

D = Decimal
T0 = datetime(2026, 3, 2, 8, 0)
D1 = T0.date()


@pytest.fixture(scope="module")
def maps():
    return load_maps()


def rec(plan=1, t=T0, status="Treated", dtype="TREATMENT", rtype="X", energy=6000, fx=1, key=11,
        machine="TB_SD_2022", hosp="OSUCCC - James", fff=False, fluence=False):
    return TreatmentRecord(
        ctr_plan_setup_ser=plan, record_time=t, record_status=status, treatment_delivery_type=dtype,
        radiation_type=rtype, nominal_energy=None if energy is None else D(energy), fraction_number=fx,
        dim_actual_machine_id=key, actual_machine_id=machine, machine_hospital_name=hosp, is_fff=fff,
        has_fluence_mode=fluence)


def plan(**kw):
    base = dict(ctr_plan_setup_ser=1, ctr_course_ser=1, plan_setup_id="SYNTHETIC_PLAN", plan_uid="FAKE_UID",
                treatment_type="Linac", no_fractions=5, primary_ref_point_planned=D("30"))
    base.update(kw)
    return PlanRecord(**base)


def course(**kw):
    base = dict(ctr_course_ser=1, course_id="SYNTHETIC_COURSE")
    base.update(kw)
    return CourseRecord(**base)


def patient(**kw):
    base = dict(dim_patient_id=1, ctr_patient_ser=1, patient_id="SYNTHETIC_MRN")
    base.update(kw)
    return PatientRecord(**base)


# ---------------------------------------------------------------- models

def test_models_are_frozen_and_hold_the_criterion_fields():
    with pytest.raises(dataclasses.FrozenInstanceError):
        patient().gender = "x"  # type: ignore[misc]
    names = {m: {f.name for f in dataclasses.fields(m)} for m in
             (PatientRecord, CourseRecord, PlanRecord, TreatmentRecord, BrachyRecord, BillingDay)}
    assert {"dim_patient_id", "ctr_patient_ser", "patient_id", "date_of_birth", "death_date", "death_status",
            "death_cause", "gender", "race", "language", "clinical_trial", "hstry_datetime",
            "postal_code"} <= names[PatientRecord]
    assert {"ctr_course_ser", "course_id", "intent_label", "dx_site_label", "primary_icd_code",
            "primary_icd_scheme", "hstry_datetime"} <= names[CourseRecord]
    assert {"ctr_plan_setup_ser", "plan_setup_id", "plan_uid", "plan_intent", "treatment_type",
            "treatment_technique", "rt_treatment_technique", "energy_mode", "volume_id",
            "primary_ref_point_planned", "no_fractions", "no_fractions_treated", "treatment_orientation",
            "planned_machine_id", "hstry_datetime"} <= names[PlanRecord]
    assert {"record_time", "record_status", "treatment_delivery_type", "radiation_type", "nominal_energy",
            "fraction_number", "actual_machine_id", "machine_hospital_name"} <= names[TreatmentRecord]
    assert {"source_isotope_name", "delivered_number_of_pulses"} <= names[BrachyRecord]
    assert {"service_date", "stereotactic_codes", "has_any_charge"} <= names[BillingDay]


def test_bundle_groups_by_serial():
    p1, p2 = plan(), plan(ctr_plan_setup_ser=2, ctr_course_ser=2)
    c1, c2 = course(), course(ctr_course_ser=2)
    bundle = PatientBundle(patient(), (c1, c2), (p1, p2), (rec(plan=1), rec(plan=2), rec(plan=2)),
                           (BrachyRecord(2, "Ir-192", 1),))
    assert bundle.plans_of(c2) == (p2,)
    assert len(bundle.records_of(p2)) == 2
    assert bundle.brachy_of(p2) == (BrachyRecord(2, "Ir-192", 1),)
    assert bundle.brachy_of(p1) == ()


# ---------------------------------------------------------------- ages

@pytest.mark.parametrize("dob, on, expected", [
    (None, date(2026, 1, 1), None),
    (date(2000, 1, 1), date(2000, 1, 1), D("0.0000")),
    (date(2000, 1, 2), date(2000, 1, 1), None),                 # a record dated before the date of birth (#167)
    (date(2000, 1, 2), date(2000, 1, 2), D("0.0000")),
    (date(2000, 1, 1), date(2000, 1, 2), D("0.0027")),
    (date(2000, 1, 1), date(2000, 1, 6), D("0.0137")),
    (date(2000, 1, 1), date(2000, 12, 31), D("0.9993")),
    (date(2000, 1, 1), date(2004, 1, 1), D("4.0000")),          # 1461 days = 4 * 365.25
    (date(1960, 5, 17), date(2026, 3, 2), D("65.7906")),
    (datetime(1960, 5, 17, 13, 0), datetime(2026, 3, 2, 3, 0), D("65.7906")),   # times are ignored
])
def test_age_years(dob, on, expected):
    got = rules.age_years(on, dob)
    assert got == expected
    if expected is not None:
        assert isinstance(got, Decimal) and got.as_tuple().exponent == -4


def test_age_before_the_date_of_birth_is_none_for_datetimes():
    assert rules.age_years(datetime(2000, 1, 1, 23, 0), datetime(2000, 1, 2, 1, 0)) is None
    assert rules.age_years(datetime(2000, 1, 2, 1, 0), datetime(2000, 1, 2, 23, 0)) == D("0.0000")


def test_age_at_death_is_none_when_death_precedes_the_date_of_birth():
    p = patient(date_of_birth=date(2000, 1, 2), death_date=datetime(2000, 1, 1, 14, 30))
    assert rules.age_at_death(p) is None


def test_age_at_death_and_date_of_death():
    p = patient(date_of_birth=date(2000, 1, 1), death_date=datetime(2004, 1, 1, 14, 30))
    assert rules.date_of_death(p) == date(2004, 1, 1)
    assert rules.age_at_death(p) == D("4.0000")
    assert rules.age_at_death(patient(death_date=date(2004, 1, 1))) is None
    assert rules.age_at_death(patient(date_of_birth=date(2000, 1, 1))) is None
    assert rules.date_of_death(patient()) is None


# ---------------------------------------------------------------- delivered / treatment records

@pytest.mark.parametrize("kwargs, delivered, treatment", [
    ({}, True, True),
    ({"status": "Pt. Treated"}, True, True),
    ({"dtype": "CONTINUATION"}, True, True),
    ({"dtype": "PORT_FILM"}, True, False),
    ({"dtype": None}, True, False),
    ({"status": "Active"}, False, False),
    ({"status": None}, False, False),
    ({"t": None}, False, False),
    ({"status": "treated", "dtype": "treatment"}, True, True),    # case-insensitive
])
def test_delivered_and_treatment_records(kwargs, delivered, treatment):
    r = rec(**kwargs)
    assert rules.is_delivered(r) is delivered
    assert (r in rules.delivered_records([r])) is delivered
    assert (r in rules.treatment_records([r])) is treatment


def test_first_delivered_ignores_undelivered_and_orders_by_time():
    a = rec(t=T0 + timedelta(days=2))
    b = rec(t=T0 + timedelta(days=1))
    c = rec(t=T0 - timedelta(days=5), status="Active")
    d = rec(t=None)
    assert rules.first_delivered([a, c, d, b]) is b
    assert rules.first_delivered([c, d]) is None


# ---------------------------------------------------------------- sessions

def times(*offsets_min):
    return [rec(t=T0 + timedelta(minutes=m)) for m in offsets_min]


@pytest.mark.parametrize("offsets, expected", [
    ([], 0),
    ([0], 1),
    ([0, 0], 1),                      # same instant
    ([0, 120], 1),                    # exactly 2 h does not split
    ([0, 121], 2),
    ([0, 600], 2),                    # BID: morning and afternoon
    ([600, 0, 1440, 1440 + 60], 3),   # unordered input; the last pair is 1 h apart
    ([0, 100, 200, 300], 1),          # chained gaps under 2 h stay one session
    ([0, 120, 241], 2),
])
def test_count_sessions(offsets, expected):
    assert rules.count_sessions(times(*offsets)) == expected


def test_count_sessions_uses_delivered_records_only():
    rs = [rec(t=T0), rec(t=T0 + timedelta(minutes=110), status="Active"), rec(t=None),
          rec(t=T0 + timedelta(minutes=230), dtype="PORT_FILM")]
    # the Active row would bridge the gap; port film is delivered, so it counts
    assert rules.count_sessions(rs) == 2


# ---------------------------------------------------------------- treating machine

def test_placeholder_machine():
    for v in (None, "", "  ", "NA", "na"):
        assert rules.is_placeholder_machine(v)
    assert not rules.is_placeholder_machine("TB_SD_2022")


def test_treating_machine_is_most_frequent_ignoring_placeholder():
    rs = [rec(key=1, machine="NA", hosp=None)] * 5 + [rec(key=2, machine="TB_A", hosp="H1")] * 2 \
        + [rec(key=3, machine="TB_B", hosp="H2")]
    m = rules.treating_machine(rs)
    assert (m.dim_machine_id, m.machine_id) == (2, "TB_A")


def test_treating_machine_counts_treatment_records_only():
    rs = [rec(key=2, machine="TB_A", dtype="PORT_FILM")] * 3 + [rec(key=3, machine="TB_B")]
    assert rules.treating_machine(rs).machine_id == "TB_B"
    assert rules.treating_machine([rec(machine="NA", key=1)]) is None
    assert rules.treating_machine([rec(status="Active")]) is None
    assert rules.treating_machine([]) is None


def test_treating_machine_tie_goes_to_the_earliest_record():
    rs = [rec(key=3, machine="TB_B", t=T0 + timedelta(hours=3)), rec(key=2, machine="TB_A", t=T0),
          rec(key=2, machine="TB_A", t=T0 + timedelta(days=1)), rec(key=3, machine="TB_B", t=T0 + timedelta(days=2))]
    assert rules.treating_machine(rs).machine_id == "TB_A"


# ---------------------------------------------------------------- facility

def test_facility_from_earliest_real_delivered_machine(maps):
    rs = [rec(t=T0, machine="NA", key=1, hosp=None),
          rec(t=T0 + timedelta(days=2), machine="TB_B", key=3, hosp="The James Outpatient Care"),
          rec(t=T0 + timedelta(days=1), machine="TB_A", key=2, hosp="OSUCCC - James"),
          rec(t=T0 - timedelta(days=9), machine="TB_A", key=2, hosp="JamesCare Comprehensive Breast Center",
              status="Active")]
    res = rules.course_facility(rs, [], maps)
    assert res.source == "delivered" and res.hospital_name == "OSUCCC - James"
    assert res.facility.postal_code == "43210" and "460 W 10th" in res.facility.address


def test_facility_delivered_includes_non_treatment_records(maps):
    rs = [rec(t=T0, dtype="PORT_FILM", hosp="JamesCare Comprehensive Breast Center"), rec(t=T0 + timedelta(days=1))]
    assert rules.course_facility(rs, [], maps).hospital_name == "JamesCare Comprehensive Breast Center"


def test_facility_falls_back_to_a_plan_machine(maps):
    rs = [rec(machine="NA", key=1, hosp=None)]
    plans = [plan(ctr_plan_setup_ser=1, planned_machine_id="NA", planned_machine_hospital_name=None),
             plan(ctr_plan_setup_ser=2, planned_machine_id="TB_A",
                  planned_machine_hospital_name="The James Outpatient Care")]
    res = rules.course_facility(rs, plans, maps)
    assert res.source == "plan" and res.hospital_name == "The James Outpatient Care"
    assert res.facility.postal_code == "43210"


def test_facility_none_when_nothing_resolves(maps):
    res = rules.course_facility([], [plan(planned_machine_id="NA")], maps)
    assert (res.hospital_name, res.facility, res.source) == (None, None, "none")
    assert rules.course_facility([], [], maps).source == "none"


def test_facility_unmapped_hospital_keeps_name_without_address(maps):
    res = rules.course_facility([rec(hosp="FAKE_HOSPITAL")], [], maps)
    assert res.hospital_name == "FAKE_HOSPITAL" and res.facility is None and res.source == "delivered"


def test_facility_machine_without_hospital_falls_through_to_plan(maps):
    rs = [rec(hosp=None)]
    res = rules.course_facility(rs, [plan(planned_machine_id="TB_A", planned_machine_hospital_name="OSUCCC - James")],
                                maps)
    assert res.source == "plan" and res.hospital_name == "OSUCCC - James"


def test_facility_from_plans_ignores_a_placeholder_machine_and_a_blank_hospital_and_takes_the_lowest_plan(maps):
    named = dict(planned_machine_id="TB_A")
    plans = [plan(ctr_plan_setup_ser=4, planned_machine_hospital_name="FAKE_LATER", **named),
             plan(ctr_plan_setup_ser=3, planned_machine_hospital_name="FAKE_HOSPITAL", **named),
             plan(ctr_plan_setup_ser=2, planned_machine_hospital_name=" ", **named),
             plan(ctr_plan_setup_ser=1, planned_machine_id="NA", planned_machine_hospital_name="FAKE_PLACEHOLDER")]
    assert rules.course_facility([], plans, maps).hospital_name == "FAKE_HOSPITAL"


# ---------------------------------------------------------------- course objective

def sched_plan(fx, gy, **kw):
    return plan(no_fractions=fx, primary_ref_point_planned=None if gy is None else D(gy), **kw)


@pytest.mark.parametrize("label, expected", [
    ("Curative", "Definitive"), ("zRadical", "Definitive"), ("curative", "Definitive"),
    ("Palliative", "Palliative"), ("zEmergency", "Palliative"),
])
def test_objective_intent_wins_over_schedule(maps, label, expected):
    res = rules.course_objective(label, [sched_plan(10, "30")], maps)
    assert (res.value, res.source) == (expected, "intent")


@pytest.mark.parametrize("label", [None, "", "NA", "xUnknown", "Other", "zProtocol", "zConsult Only", "zBenign",
                                   "FAKE_LABEL"])
def test_objective_nothing_from_intent_tries_schedule(maps, label):
    res = rules.course_objective(label, [sched_plan(10, "30")], maps)
    assert (res.value, res.source) == ("Palliative", "schedule")


@pytest.mark.parametrize("fx, gy", [(5, "20"), (10, "30"), (1, "8"), (4, "14.8"), (4, "16"), (7, "21"),
                                    (3, "21"), (9, "27"), (10, "9"), (1, "4")])
def test_every_palliative_schedule_matches(maps, fx, gy):
    assert rules.course_objective(None, [sched_plan(fx, gy)], maps).source == "schedule"


@pytest.mark.parametrize("fx, gy, ok", [
    (10, "30.00", True),
    (10, "30.004", True),       # rounds to 30.00
    (10, "29.996", True),
    (10, "30.005", False),      # rounds half up to 30.01
    (10, "29.99", False),
    (10, "30.01", False),
    (11, "30", False),
    (10, None, False),
    (None, "30", False),
])
def test_schedule_match_is_exact_to_one_hundredth_gy(maps, fx, gy, ok):
    res = rules.course_objective(None, [sched_plan(fx, gy)], maps)
    assert (res.source == "schedule") is ok
    if not ok:
        assert res.value is None and res.source == "none"


def test_schedule_accepts_float_dose(maps):
    assert rules.course_objective(None, [sched_plan(4, 14.8)], maps).source == "schedule"


def test_schedule_needs_every_ebrt_plan_to_match(maps):
    two = [sched_plan(10, "30"), sched_plan(5, "20", ctr_plan_setup_ser=2)]
    assert rules.course_objective(None, two, maps).source == "schedule"
    mixed = [sched_plan(10, "30"), sched_plan(5, "25", ctr_plan_setup_ser=2)]
    assert rules.course_objective(None, mixed, maps).source == "none"


def test_schedule_never_applies_with_srs_technique_or_no_ebrt_plan(maps):
    srs = [sched_plan(5, "20", rt_treatment_technique="SRS VMAT")]
    assert rules.course_objective(None, srs, maps).source == "none"
    one_srs = [sched_plan(10, "30"), sched_plan(10, "30", ctr_plan_setup_ser=2, rt_treatment_technique="srs static")]
    assert rules.course_objective(None, one_srs, maps).source == "none"
    assert rules.course_objective(None, [], maps) == rules.ObjectiveResult(None, "none")
    not_srs = [sched_plan(10, "30", rt_treatment_technique="ARC VMAT")]
    assert rules.course_objective(None, not_srs, maps).source == "schedule"


# ---------------------------------------------------------------- plan class, modality

def test_classify_plan(maps):
    assert rules.classify_plan(plan(), [rec()], maps) == "ebrt"
    assert rules.classify_plan(plan(treatment_type="Brachy"), [rec()], maps) == "brachy"
    assert rules.classify_plan(plan(treatment_type="brachy"), [], maps) == "brachy"
    assert rules.classify_plan(plan(), [rec(machine="Y-90", key=9)], maps) == "radpharm"
    assert rules.classify_plan(plan(treatment_type="Proton"), [rec(rtype="P")], maps) == "ebrt"
    # the machine override is tested before the Brachy treatment type
    assert rules.classify_plan(plan(treatment_type="Brachy"), [rec(machine="Y-90", key=9)], maps) == "radpharm"


def test_modality_machine_override_first(maps):
    assert rules.plan_modality(plan(), [rec(machine="Y-90", key=9)], [], maps) == "RADPHARM"
    # the override wins over the brachy rule too
    p = plan(treatment_type="Brachy")
    assert rules.plan_modality(p, [rec(machine="Y-90", key=9)], [BrachyRecord(1, "Ir-192", 1)], maps) == "RADPHARM"


@pytest.mark.parametrize("isotope, pulses, technique, expected", [
    ("Ir-192", 1, "INTERSTITIAL", "HDR"),
    ("Ir-192", 0, "INTERSTITIAL", "HDR"),
    ("Ir-192", None, "INTERSTITIAL", "HDR"),
    ("Ir-192", 2, "INTERSTITIAL", "PDR"),
    ("IR192", 50, None, "PDR"),
    ("Co-60", 1, "INTRACAVITARY", "HDR"),
    ("co 60", 3, "INTRACAVITARY", "PDR"),
    ("I-125", 1, "PERMANENT", "LDR-PERM"),
    ("I-125", 1, "permanent", "LDR-PERM"),
    ("I-125", 1, "INTERSTITIAL", "LDR-TEMP"),
    ("Pd-103", 1, "PERMANENT", "LDR-PERM"),
    ("Pd-103", 1, None, "LDR-TEMP"),
    ("Cs-131", 1, "PERMANENT", "LDR-PERM"),
    ("Cs-131", 5, "CONTACT", "LDR-TEMP"),     # pulses do not matter for LDR isotopes
    ("Sr-90", 1, "CONTACT", None),
    (None, 1, "PERMANENT", None),
])
def test_brachy_modality_isotope_rule(maps, isotope, pulses, technique, expected):
    p = plan(treatment_type="Brachy", treatment_technique=technique)
    assert rules.plan_modality(p, [rec(machine="H64A067", key=7)], [BrachyRecord(1, isotope, pulses)], maps) \
        == expected


def test_brachy_modality_uses_most_frequent_isotope_and_any_multi_pulse_record(maps):
    p = plan(treatment_type="Brachy")
    rows = [BrachyRecord(1, "Ir-192", 1), BrachyRecord(1, "Ir-192", 4), BrachyRecord(1, "I-125", 1),
            BrachyRecord(1, "ir-192", 1)]
    assert rules.plan_modality(p, [rec()], rows, maps) == "PDR"
    assert rules.dominant_brachy_isotope(rows, maps).name == "Ir-192"
    assert rules.dominant_brachy_isotope([], maps) is None
    assert rules.dominant_brachy_isotope([BrachyRecord(1, "  ", 1), BrachyRecord(1, None, 1)], maps) is None


@pytest.mark.parametrize("types, expected", [
    (["X"], "Photon"), (["E"], "Electron"), (["P"], "Proton"), (["x"], "Photon"),
    (["X", "X", "X"], "Photon"),
    (["X", "E"], None), (["X", "P"], None), (["E", "P"], None),
    (["X", "Z"], None), (["Z"], None), ([None], None), ([], None),
    (["X", None], "Photon"), ([None, "X"], "Photon"), (["X", " "], "Photon"), ([None, None], None),   # #167
    (["E", None], "Electron"), ([" ", None], None),
])
def test_ebrt_modality_from_radiation_types(maps, types, expected):
    rs = [rec(rtype=t, t=T0 + timedelta(days=i)) for i, t in enumerate(types)]
    assert rules.plan_modality(plan(), rs, [], maps) == expected


def test_ebrt_modality_ignores_non_treatment_records(maps):
    rs = [rec(rtype="X"), rec(rtype="E", dtype="PORT_FILM"), rec(rtype="P", status="Active")]
    assert rules.plan_modality(plan(), rs, [], maps) == "Photon"


# ---------------------------------------------------------------- energy

@pytest.mark.parametrize("rows, mode, expected", [
    ([("X", 6000)], None, "X06"),
    ([("X", 2500)], None, "X03"),                                              # 2.5 MV rounds half up
    ([("X", 6000), ("X", 10000), ("X", 15000)], None, "X06, X10, X15"),
    ([("X", 15000), ("X", 6000), ("X", 6000)], None, "X06, X15"),              # ascending, distinct
    ([("X", 100)], None, "100kV"),
    ([("X", 120)], None, "120kV"),
    ([("X", 999)], None, "999kV"),
    ([("X", 1000)], None, "X01"),
    ([("X", 150), ("X", 6000)], None, "150kV, X06"),
    ([("X", 80), ("X", 120), ("X", 6000)], None, "80kV, 120kV, X06"),         # kV ascending, numeric
    ([("X", 6500)], None, "X07"),                                              # half up
    ([("X", 6400)], None, "X06"),
    ([("X", 6500)], "6X-FFF", "X07"),                                          # EnergyMode energies round to whole MV too
    ([("X", 6500)], "6.5X-FFF", "X07FFF"),
    ([("X", 6000)], "6X-FFF", "X06FFF"),
    ([("X", 10000)], "10X-FFF", "X10FFF"),
    ([("X", 15000)], None, "X15"),
    ([("X", 2500)], "2.5X FFF", "X03FFF"),
    ([("X", 6000)], "6X", "X06"),
    ([("X", 6000)], "16X-FFF", "X06"),                                         # whole tokens only
    ([("X", 6000)], "6X-FFFx", "X06"),
    ([("X", 6000), ("X", 10000)], "6X, 10X-FFF", "X06, X10FFF"),
    ([("X", 6000), ("X", 10000)], "6X-FFF, 10X", "X06FFF, X10"),
    ([("X", 6000), ("X", 10000)], "FFF", "X06FFF, X10FFF"),                    # unqualified FFF names every energy
    ([("X", 5800), ("X", 6000)], "5.8X-FFF, 6X", "X06FFF"),                    # one MV, one text (rounded matching)
    ([("X", 6000), ("X", 5800)], "5.8X-FFF, 6X", "X06FFF"),
    ([("X", 5800), ("X", 6000)], None, "X06"),                                 # same text after rounding, once
    ([("X", 15000), ("X", 100000)], None, "X15, X100"),                        # numeric order, 100+ keeps its digits
    ([("X", 100000), ("X", 15000)], None, "X15, X100"),
    ([("X", 6000), ("E", 9000)], None, "X06, E09"),
    ([("X", 6000), ("X", 10000), ("E", 6000)], "10X-FFF", "X06, X10FFF, E06"),
    ([("E", 12000), ("E", 6000), ("X", 6000)], None, "X06, E06, E12"),         # photons before electrons
    ([("E", 6000)], None, "E06"),
    ([("E", 12000)], None, "E12"),
    ([("E", 6500)], None, "E07"),
    ([("E", 20000), ("E", 6000)], None, "E06, E20"),
    ([("E", 9000)], "9X-FFF", "E09"),                                          # FFF is for photons only
    ([("P", 70000), ("P", 226000)], None, "P070-226"),
    ([("P", 70000)], None, "P070"),
    ([("P", 150000)], None, "P150"),
    ([("P", 70000), ("P", 70040)], None, "P070"),                              # both ends round to 70
    ([("P", 70500)], None, "P071"),
    ([("P", 70040), ("P", 226950), ("P", 100000)], None, "P070-227"),
    ([("P", 100000), ("P", 150000)], None, "P100-150"),
    ([("X", 6000), ("E", 9000), ("P", 70000), ("P", 226000)], None, "X06, E09, P070-226"),
    ([("X", None), ("Z", 6000)], None, None),
    ([], None, None),
    # electrons and protons below 500 keV round to 0 whole MeV and are dropped (#174)
    ([("E", 300)], None, None),
    ([("E", 300), ("E", 6000)], None, "E06"),
    ([("E", 499)], None, None),
    ([("E", 500)], None, "E01"),
    ([("P", 200), ("P", 226000)], None, "P226"),                               # no pull-down of the proton range
    ([("P", 200)], None, None),
    ([("P", 499), ("P", 70000)], None, "P070"),
    ([("P", 500), ("P", 226000)], None, "P001-226"),
    ([("E", 300), ("X", 6000)], None, "X06"),
    ([("E", 300), ("E", 6000), ("P", 200), ("P", 150000)], None, "E06, P150"),
])
def test_xrt_energy(maps, rows, mode, expected):
    rs = [rec(rtype=r, energy=e, t=T0 + timedelta(days=i)) for i, (r, e) in enumerate(rows)]
    assert rules.xrt_energy(plan(energy_mode=mode), rs, maps) == expected


@pytest.mark.parametrize("rows, expected", [
    ([("E", 300)], True),
    ([("E", 300), ("E", 6000)], True),                  # a partial drop still has a dropped record
    ([("P", 200), ("P", 226000)], True),
    ([("P", 499)], True),
    ([("E", 499)], True),
    ([("E", 500)], False),
    ([("E", 6000), ("P", 70000), ("X", 6000)], False),
    ([("X", 300)], False),                              # photons below 1 MeV are kV, not dropped
    ([("X", 100), ("X", 6000)], False),
    ([("E", 0)], False),                                # zero or missing energy is skipped, not dropped
    ([("E", None)], False),
    ([("Z", 300)], False),
    ([("E", 300), ("X", 6000)], True),
    ([], False),
])
def test_has_dropped_energy(rows, expected):
    rs = [rec(rtype=r, energy=e, t=T0 + timedelta(days=i)) for i, (r, e) in enumerate(rows)]
    assert rules.has_dropped_energy(rs) is expected


def test_has_dropped_energy_reads_treatment_records_and_stripped_types():
    assert rules.has_dropped_energy([rec(rtype=" e ", energy=300)]) is True
    assert rules.has_dropped_energy([rec(rtype="E", energy=300, dtype="PORT_FILM")]) is False
    assert rules.has_dropped_energy([rec(rtype="E", energy=300, status="Active")]) is False


# the DimAddOn PrimaryFluenceMode flag (is_fff) and the EnergyMode keV tokens (#182)

def _fff_plan_energy(maps, rows, mode=None):
    """rows: (radiation type, keV, fluence[, delivery type]) -> xrt_energy text.

    ``fluence`` is True (FFF add-on), False (no fluence add-on) or "other" (a non-FFF PrimaryFluenceMode add-on).
    """
    rs = [rec(rtype=r, energy=e, fff=f is True, fluence=f == "other", dtype=(d[0] if d else "TREATMENT"),
              t=T0 + timedelta(days=i))
          for i, (r, e, f, *d) in enumerate(rows)]
    return rules.xrt_energy(plan(energy_mode=mode), rs, maps)


@pytest.mark.parametrize("rows, expected", [
    ([("X", 6000, True)], "X06FFF"),
    ([("X", 6000, True), ("X", 10000, False)], "X06FFF, X10"),                 # AC6
    ([("X", 6000, True), ("X", 6000, False)], "X06FFF"),                      # FFF wins, either order
    ([("X", 6000, False), ("X", 6000, True)], "X06FFF"),
    ([("X", 6000, False)], "X06"),
    ([("X", 6000, True), ("X", 6000, True), ("X", 15000, True)], "X06FFF, X15FFF"),
    ([("X", 6000, True, "CONTINUATION")], "X06FFF"),                          # a continuation record counts
    ([("X", 6000, False), ("X", 6000, True, "PORTFILM")], "X06"),             # a non-treatment record does not
    ([("X", 6000, False), ("X", 10000, True, "SETUP")], "X06"),
    ([("E", 9000, True)], "E09"),                                              # electrons, kV, NULL and zero ignore it
    ([("X", 120, True)], "120kV"),
    ([("X", 999, True)], "999kV"),
    ([("X", None, True)], None),
    ([("X", 0, True)], None),
    ([("P", 150000, True)], "P150"),
    ([("X", 6000, False), ("E", 6000, True), ("X", None, True)], "X06, E06"),
    ([("X", 6500, True)], "X07FFF"),                                          # rounding comes after the flag
    ([("X", 6500, True), ("X", 6400, False)], "X06, X07FFF"),                 # different whole MVs stay separate
    ([("X", 1000, True)], "X01FFF"),
])
def test_xrt_energy_fff_from_the_addon_flag(maps, rows, expected):
    assert _fff_plan_energy(maps, rows) == expected


@pytest.mark.parametrize("rows, mode, expected", [
    ([("X", 6000, False)], "6000X-FFF", "X06FFF"),                             # AC7: keV token, fallback
    ([("X", 6000, False)], "6X-FFF", "X06FFF"),
    ([("X", 6000, False)], "6MV-FFF", "X06FFF"),
    ([("X", 6000, False)], "6MeV FFF", "X06FFF"),
    ([("X", 6000, False)], "10000X-FFF", "X06"),                               # 10000 is keV: 10 MV, not 6 MV
    ([("X", 10000, False)], "10000X-FFF", "X10FFF"),
    ([("X", 6000, False), ("X", 10000, False)], "6000X, 10000X-FFF", "X06, X10FFF"),
    ([("X", 6000, False), ("X", 10000, False)], "6000X-FFF / 10000X", "X06FFF, X10"),
    ([("X", 6000, False)], "6FFF", "X06"),                                     # the single token stays unmatched
    ([("X", 6000, False)], "6000X", "X06"),
    ([("X", 6000, False), ("X", 10000, True)], "6000X-FFF", "X06FFF, X10FFF"),  # fallback and flag combine per energy
    ([("X", 6000, True)], "10000X-FFF", "X06FFF"),
])
def test_xrt_energy_energy_mode_fallback(maps, rows, mode, expected):
    assert _fff_plan_energy(maps, rows, mode) == expected


def test_a_record_flag_is_per_rounded_mv(maps):
    # AC2: 6000 flagged and 6400 plain both round to 6 MV: one text, FFF wins
    assert _fff_plan_energy(maps, [("X", 6000, True), ("X", 6400, False)]) == "X06FFF"
    assert _fff_plan_energy(maps, [("X", 6400, False), ("X", 6000, True)]) == "X06FFF"


def test_treatment_record_is_fff_defaults_to_false():
    assert TreatmentRecord(ctr_plan_setup_ser=1).is_fff is False


def test_treatment_record_has_fluence_mode_defaults_to_false_and_comes_last():
    assert TreatmentRecord(ctr_plan_setup_ser=1).has_fluence_mode is False
    assert list(TreatmentRecord.__dataclass_fields__)[-2:] == ["is_fff", "has_fluence_mode"]
    # no coercion: the two flags are stored as given
    assert TreatmentRecord(ctr_plan_setup_ser=1, is_fff=True).has_fluence_mode is False


def test_rec_helper_fff_still_means_fff():
    assert rec(fff=True).is_fff is True and rec(fff=True).has_fluence_mode is False
    assert rec(fluence=True).is_fff is False and rec(fluence=True).has_fluence_mode is True


# the three-state fluence rule and rounded-MV matching (#188)

@pytest.mark.parametrize("rows, mode, expected", [
    # AC1
    ([("X", 6000, True), ("X", 6000, "other")], None, "X06FFF"),               # FFF wins over other
    ([("X", 6000, "other"), ("X", 6000, True)], None, "X06FFF"),
    ([("X", 6000, "other")], "6X-FFF", "X06"),                                 # other vetoes the EnergyMode FFF
    ([("X", 6000, False)], "6X-FFF", "X06FFF"),                                # none: EnergyMode decides
    ([("X", 6000, "other")], "FFF", "X06"),                                    # an FFF part naming no energy cannot override
    ([("X", 6000, "other")], "6X, FFF", "X06"),
    ([("X", 6000, False)], "FFF", "X06FFF"),
    ([("X", 6000, "other"), ("X", 10000, False)], "FFF", "X06, X10FFF"),       # the veto is per MV
    ([("X", 6000, "other"), ("X", 6400, False)], "6X-FFF", "X06"),             # other at the MV vetoes the 6400 record too
    ([("X", 6000, False), ("X", 6000, "other")], "6X-FFF", "X06"),
    # AC2
    ([("X", 6000, True), ("X", 6400, False)], None, "X06FFF"),
    ([("X", 6400, False)], "6X FFF", "X06FFF"),
    ([("X", 6400, False)], "6.4X FFF", "X06FFF"),                              # 6.4 rounds to 6
    ([("X", 6400, False)], "6.5X FFF", "X06"),                                 # 6.5 rounds to 7
    ([("X", 6500, False)], "6.5X FFF", "X07FFF"),
    ([("X", 6500, False)], "6.4X FFF", "X07"),
    ([("X", 1000, False)], "1000X FFF", "X01FFF"),
    ([("X", 1000, False)], "1X FFF", "X01FFF"),
    ([("X", 6000, False)], "6400X FFF", "X06FFF"),                             # keV token rounds too
    ([("X", 6400, "other"), ("X", 6000, True)], None, "X06FFF"),
    ([("X", 900, False), ("X", 1000, False)], None, "900kV, X01"),
    ([("X", 900, True), ("X", 1000, False)], "1000X FFF", "900kV, X01FFF"),    # a kV record never joins X01
    ([("X", 900, False), ("X", 1000, False)], "1000X FFF", "900kV, X01FFF"),   # AC2 pin: a kV record never joins X01
    ([("X", 900, "other"), ("X", 1000, False)], "1000X FFF", "900kV, X01FFF"),
    ([("X", 6000, True), ("X", 10000, "other")], "10X FFF", "X06FFF, X10"),
    # non-photons and kV ignore the other state
    ([("E", 9000, "other")], "9X-FFF", "E09"),
    ([("X", 120, "other")], None, "120kV"),
    ([("X", 6000, "other", "PORTFILM"), ("X", 6000, False)], "6X-FFF", "X06FFF"),  # only treatment records count
])
def test_xrt_energy_three_state_fluence_and_rounded_mv(maps, rows, mode, expected):
    assert _fff_plan_energy(maps, rows, mode) == expected


def test_fluence_state_follows_is_fff_whatever_has_fluence_mode_is(maps):
    only_fff = [rec(energy=6000, fff=True, fluence=False)]
    both = [rec(energy=6000, fff=True, fluence=True)]
    other = [rec(energy=6000, fff=False, fluence=True)]
    assert rules.xrt_energy(plan(energy_mode=None), only_fff, maps) == "X06FFF"
    assert rules.xrt_energy(plan(energy_mode=None), both, maps) == "X06FFF"
    assert rules.xrt_energy(plan(energy_mode="6X-FFF"), other, maps) == "X06"


def test_energy_uses_treatment_records_only(maps):
    rs = [rec(energy=6000), rec(energy=18000, dtype="PORT_FILM"), rec(energy=10000, status="Active")]
    assert rules.xrt_energy(plan(), rs, maps) == "X06"


def test_energy_machine_override_wins(maps):
    rs = [rec(machine="Gamma Knife", key=5, rtype="X", energy=1250)]
    assert rules.xrt_energy(plan(), rs, maps) == "Co-60"
    assert rules.xrt_energy(plan(), [rec(machine="Gamma Knife", key=5, energy=None)], maps) == "Co-60"
    assert rules.xrt_energy(plan(), [rec(machine="Mobetron", key=6, rtype="E", energy=9000)], maps) == "E09"


# ---------------------------------------------------------------- techniques

@pytest.mark.parametrize("technique, expected", [
    ("ARC VMAT", "VMAT"), ("SRS VMAT", "VMAT"), ("STATIC IMRT", "IMRT"), ("static", "3D"),
    ("MODULAT_SCANNING", None), ("Mixed", None), ("FAKE_TECH", None), (None, None),
])
def test_xrt_technique_map(maps, technique, expected):
    assert rules.xrt_technique(plan(rt_treatment_technique=technique), [rec()], maps) == expected


def test_xrt_technique_machine_override_wins(maps):
    p = plan(rt_treatment_technique="STATIC")
    assert rules.xrt_technique(p, [rec(machine="Mobetron", key=6)], maps) == "IORT"
    assert rules.xrt_technique(p, [rec(machine="Gamma Knife", key=5)], maps) == "3D"   # no technique override


@pytest.mark.parametrize("technique, expected", [
    ("INTRACAVITARY", "CAV"), ("INTERSTITIAL", "INSTIT"), ("PERMANENT", "INSTIT"), ("INTRALUMENARY", "LUM"),
    ("CONTACT", "SURF"), ("INTRAVASCULAR", "VASC"), ("FAKE", None), (None, None),
])
def test_brachy_technique_map(maps, technique, expected):
    assert rules.brachy_technique(plan(treatment_technique=technique), maps) == expected


# ---------------------------------------------------------------- site resolution

@pytest.mark.parametrize("dx, icd, vol, expected", [
    ("Brain", None, None, ("brain", "dx_site")),
    ("Nervous System (Misc)", "C50.9", None, ("brain", "dx_site")),
    ("Bone - Spine", None, None, ("bone", "dx_site")),
    ("Bone", "C71.1", "brain", ("bone", "dx_site")),
    ("Lung", "C71.1", "brain", ("other", "dx_site")),             # a named site resolves; later sources unused
    ("NA", "C71.1", None, ("brain", "icd")),                      # NA is unknown: the next source
    ("Other Sites", "C79.51", None, ("bone", "icd")),
    (None, "198.3", None, ("brain", "icd")),
    (None, "C50.9", "brain", ("other", "icd")),                   # any other code is a resolved "other"
    (None, "C41.2", None, ("bone", "icd")),
    (None, "", "GTV_met", ("brain", "target")),
    (None, None, "PTV_L3", ("bone", "target")),                   # spine keyword is bone
    (None, None, "spine", ("bone", "target")),
    (None, None, "brain_spine", ("brain", "target")),             # brain wins
    ("NA", None, "SYNTHETIC_PTV_T12", ("bone", "target")),        # source 3: level with a context token
    ("Other Sites", None, "PTV1_L3", ("bone", "target")),
    ("NA", None, "GTV_mets", ("brain", "target")),
    ("NA", None, "SYNTHETIC_Breast_L1", ("unknown", None)),       # no context token: unknown
    ("NA", None, "PTV_Ring_T12", ("unknown", None)),              # vetoed
    ("NA", None, "T1+C", ("unknown", None)),
    (None, None, "C1", ("unknown", None)),                        # a level alone is not spine
    (None, None, "Spine_avoid", ("unknown", None)),
    ("NA", None, "PTV_Lung", ("other", "target")),                # lung is a known site, not bone
    ("NA", None, "PTV_RUL", ("other", "target")),
    (None, None, "R hip", ("bone", "target")),                    # bone group is bone
    (None, None, "PTV_Femur_L", ("bone", "target")),
    (None, None, "PTV_Frontal", ("brain", "target")),
    (None, None, "PTV_S3", ("bone", "target")),
    (None, None, "PTV_rib_LUL", ("other", "target")),             # lobe vetoes bone, lung wins
    (None, None, "Lung_ring", ("unknown", None)),
    ("Lung", None, "R hip", ("other", "dx_site")),                # earlier sources still win
    (None, None, None, ("unknown", None)),
])
def test_resolve_site(maps, dx, icd, vol, expected):
    got = rules.resolve_site(course(dx_site_label=dx, primary_icd_code=icd), plan(volume_id=vol), maps)
    assert (got.site_class, got.source) == expected


def _only_groups(*names: str) -> AriaMaps:
    kw = TargetSiteKeywords({n: {"tokens": (n,)} for n in names})
    return dataclasses.replace(load_maps(), target_site_keywords=kw)


def test_resolve_site_maps_each_group_name():
    m = _only_groups("brain", "spine", "bone", "lung")
    got = {n: rules.resolve_site(course(), plan(volume_id=n), m) for n in ("brain", "spine", "bone", "lung")}
    assert {n: (r.site_class, r.source) for n, r in got.items()} == {
        "brain": ("brain", "target"), "spine": ("bone", "target"), "bone": ("bone", "target"),
        "lung": ("other", "target")}


def test_resolve_site_unlisted_group_is_unknown_without_fall_through():
    m = _only_groups("liver")
    assert rules.resolve_site(course(), plan(volume_id="liver"), m) == rules.SiteResult("unknown", None)
    # a hand-built map whose first group is unlisted: a name triggering both gives unknown, not brain
    m = _only_groups("liver", "brain")
    assert rules.resolve_site(course(), plan(volume_id="liver_brain"), m) == rules.SiteResult("unknown", None)
    assert rules.resolve_site(course(), plan(volume_id="brain"), m) == rules.SiteResult("brain", "target")


def test_hand_built_maps_with_unlisted_or_unordered_groups_construct():
    kw = TargetSiteKeywords({"liver": {"tokens": ("liver",)}, "brain": {"tokens": ("brain",)}})
    assert list(kw.groups) == ["liver", "brain"]
    kw = TargetSiteKeywords({n: {"tokens": (n,)} for n in ("lung", "bone", "spine", "brain")})
    assert list(kw.groups) == ["lung", "bone", "spine", "brain"]


def test_every_loader_group_name_has_a_site_class():
    # a group the loader accepts but resolve_site does not map would silently resolve to unknown. A deliberate
    # white-box pin on the private _TARGET_SITE_CLASS: the mapping is internal to resolve_site and gets no public
    # accessor only for this test (#223).
    assert TARGET_GROUP_NAMES == ("brain", "spine", "bone", "lung")
    assert set(rules._TARGET_SITE_CLASS) == set(TARGET_GROUP_NAMES)


# ---------------------------------------------------------------- dose delivery category

def bill(*codes, any_charge=True, day=D1):
    return BillingDay(day, frozenset(codes), any_charge)


def cat(maps, p=None, c=None, records=None, billing=(), res=False):
    p = p or plan()
    c = c or course(dx_site_label="Lung")
    records = [rec(t=T0)] if records is None else records
    out = rules.dose_delivery_category(p, c, records, billing, maps)
    return out if res else out.category


@pytest.mark.parametrize("fx, gy", [(None, "30"), (10, None), (0, "30"), (10, "0"), (10, "-5")])
def test_category_missing_or_zero_inputs(maps, fx, gy):
    p = plan(no_fractions=fx, primary_ref_point_planned=None if gy is None else D(gy))
    assert cat(maps, p) is None


@pytest.mark.parametrize("fx, gy, expected", [
    (30, "44.7", None),                       # 1.49 -> NULL
    (100, "149", None),                       # exactly 1.49
    (100, "149.4", None),                     # 1.494 -> 1.49
    (100, "149.5", "Conventional"),           # 1.495 -> 1.50 (half up)
    (30, "45", "Conventional"),               # 1.50
    (10, "20", "Conventional"),               # 2.00
    (10, "22", "Conventional"),             # 2.20
    (10, "22.04", "Conventional"),           # 2.204 -> 2.20
    (10, "22.05", "Moderately Hypofractionated"),   # 2.205 -> 2.21 (half up)
    (10, "22.1", "Moderately Hypofractionated"),     # 2.21
    (20, "60", "Moderately Hypofractionated"),       # 3.00
    (10, "49.9", "Moderately Hypofractionated"),     # 4.99
    (10, "49.95", "Ultrahypofractionated"),         # 4.995 -> 5.00
    (20, "100", "Ultrahypofractionated"),            # 5.00
    (10, "70", "Ultrahypofractionated"),             # 7.00
])
def test_category_fractionation_boundaries(maps, fx, gy, expected):
    assert cat(maps, plan(no_fractions=fx, primary_ref_point_planned=D(gy))) == expected


@pytest.mark.parametrize("fx, gy, category, path", [
    (30, "-0.01", None, "dose_implausible"),
    (30, "0", None, "unclassified"),
    (100, "200", "Conventional", "fractionation"),
    (100, "200.01", None, "dose_implausible"),
    (30, "6000", None, "dose_implausible"),              # cGy labelled Gy
    (None, "6000", None, "dose_implausible"),
])
def test_category_implausible_dose(maps, fx, gy, category, path):
    out = cat(maps, plan(no_fractions=fx, primary_ref_point_planned=D(gy)), res=True)
    assert (out.category, out.path, out.site_unknown) == (category, path, False)


def test_an_implausible_dose_does_not_undo_an_override_or_a_stereotactic_charge(maps):
    p = plan(no_fractions=3, primary_ref_point_planned=D("2400"))
    assert cat(maps, p, records=[rec(machine="Mobetron", key=6)]) == "IORT"
    assert cat(maps, p, billing=[bill("77373")]) == "SBRT"


def _shared_day_category(maps, *, gy="20", fx=5, technique="ARC VMAT", days=(T0,), srs_days=frozenset({D1})):
    """The category of a plan charged with 77373 on each of its ``days``; ``srs_days`` as from ``other_srs_days``."""
    p = plan(no_fractions=fx, primary_ref_point_planned=None if gy is None else D(gy), rt_treatment_technique=technique)
    return rules.dose_delivery_category(
        p, course(dx_site_label="Lung"), [rec(t=t, fx=i) for i, t in enumerate(days, 1)],
        [bill("77373", day=t.date()) for t in days], maps, srs_days).category


def test_another_srs_plans_charge_is_ignored_below_5_gy_per_fraction(maps):
    # spec 5.7, #308: 4 Gy per fraction, no SRS technique, an SRS plan delivered on the only charge day
    assert _shared_day_category(maps) == "Moderately Hypofractionated"
    assert _shared_day_category(maps, gy="10") == "Conventional"
    assert _shared_day_category(maps, gy="5") is None                       # 1 Gy per fraction: no category


@pytest.mark.parametrize("change", [
    {"srs_days": frozenset()},                                              # no SRS plan that day
    {"technique": "SRS VMAT"},                                              # the plan has an SRS technique itself
    {"days": (T0, T0 + timedelta(days=1))},                                 # one charge day is the plan's own
    {"gy": None}, {"gy": "0"}, {"gy": "2000"},                              # dose unknown or implausible
    {"gy": "25"},                                                           # 5.00 Gy per fraction
    {"gy": "24.975"},                                                       # 4.995 -> 5.00 (half up)
])
def test_the_charge_still_counts_when_one_condition_fails(maps, change):
    assert _shared_day_category(maps, **change) == "SBRT"


def test_just_below_5_gy_per_fraction_ignores_the_shared_charge(maps):
    assert _shared_day_category(maps, gy="24.97") == "Moderately Hypofractionated"   # 4.994 -> 4.99


def test_a_day_without_a_stereotactic_charge_need_not_be_shared(maps):
    # delivered on two days, charged on the first only: that one charge day is shared
    p = plan(no_fractions=5, primary_ref_point_planned=D("20"), rt_treatment_technique="ARC VMAT")
    recs = [rec(t=T0), rec(t=T0 + timedelta(days=1), fx=2)]
    billing = [bill("77373"), bill(day=D1 + timedelta(days=1))]
    out = rules.dose_delivery_category(p, course(dx_site_label="Lung"), recs, billing, maps, frozenset({D1}))
    assert (out.category, out.path) == ("Moderately Hypofractionated", "fractionation")


def test_other_srs_days_reads_only_delivered_days_of_other_srs_plans():
    own = plan(ctr_plan_setup_ser=1, rt_treatment_technique="SRS ARC")
    srs = plan(ctr_plan_setup_ser=2, rt_treatment_technique=" srs static")
    vmat = plan(ctr_plan_setup_ser=3, rt_treatment_technique="ARC VMAT")
    day = timedelta(days=1)
    records = (rec(plan=1, t=T0), rec(plan=2, t=T0 + day), rec(plan=2, t=T0 + 2 * day, status="Active"),
               rec(plan=3, t=T0 + 3 * day))
    b = PatientBundle(patient(), (course(),), (own, srs, vmat), records)
    assert rules.other_srs_days(b, own) == {D1 + day}
    assert rules.other_srs_days(b, vmat) == {D1, D1 + day}


def test_six_fractions_are_never_stereotactic(maps):
    p = plan(no_fractions=6, primary_ref_point_planned=D("42"))     # d 7.00
    out = cat(maps, p, c=course(dx_site_label="Brain"), billing=[bill("77373")], res=True)
    assert (out.category, out.path) == ("Ultrahypofractionated", "fractionation")


def test_category_brachy_and_radpharm_are_none(maps):
    brachy = plan(treatment_type="Brachy", no_fractions=1, primary_ref_point_planned=D("20"))
    assert cat(maps, brachy) is None
    assert cat(maps, plan(no_fractions=1), records=[rec(machine="Y-90", key=9)]) is None
    assert cat(maps, brachy, res=True).path == "excluded"
    # excluded wins over the machine override
    assert cat(maps, brachy, records=[rec(machine="Mobetron", key=6)]) is None


def test_category_machine_override(maps):
    assert cat(maps, plan(no_fractions=30), records=[rec(machine="Mobetron", key=6)]) == "IORT"
    out = cat(maps, plan(no_fractions=30), records=[rec(machine="Gamma Knife", key=5)], res=True)
    assert (out.category, out.path) == ("SRS", "machine_override")


@pytest.mark.parametrize("fx, stereo", [(1, True), (2, True), (5, True), (6, False), (None, False)])
def test_stereotactic_fraction_window(maps, fx, stereo):
    p = plan(no_fractions=fx, primary_ref_point_planned=D("30"))
    out = cat(maps, p, c=course(dx_site_label="Brain"), billing=[bill("77373")], res=True)
    assert (out.path == "stereotactic") is stereo


@pytest.mark.parametrize("codes, dx, fx, expected", [
    (("77373",), "Brain", 3, "SRS"),             # brain site -> SRS (covers fractionated SRT)
    (("77371",), "Lung", 3, "SRS"),              # 77371 charge -> SRS whatever the site
    (("77372",), "Lung", 3, "SRS"),
    (("G0173",), "Lung", 3, "SRS"),
    (("77373",), "Lung", 3, "SBRT"),             # other known site
    (("G0251",), "Lung", 3, "SBRT"),
    (("77373",), "Bone - Spine", 1, "SRS"),      # 1 fraction, bone
    (("77373",), "Bone", 1, "SRS"),
    (("77373",), "Bone", 3, "SBRT"),             # bone with 2-5 fractions
    (("77373",), "Brain", 1, "SRS"),
    (("77373",), "NA", 3, None),                 # unknown site -> NULL
    (("77371",), "NA", 3, "SRS"),                # the charge decides before the site is looked at
])
def test_stereotactic_classification(maps, codes, dx, fx, expected):
    p = plan(no_fractions=fx, primary_ref_point_planned=D("24"))
    assert cat(maps, p, c=course(dx_site_label=dx), billing=[bill(*codes)]) == expected


def test_stereotactic_unknown_site_is_flagged_not_fractionation(maps):
    p = plan(no_fractions=3, primary_ref_point_planned=D("24"))     # d 8 would be Ultrahypofractionated
    out = cat(maps, p, c=course(dx_site_label="NA"), billing=[bill("77373")], res=True)
    assert out == rules.DoseCategoryResult(None, "site_unknown", True)


def test_stereotactic_site_sources_in_order(maps):
    p = plan(no_fractions=1, primary_ref_point_planned=D("24"), volume_id="PTV_L3")
    b = [bill("77373")]
    assert cat(maps, p, c=course(dx_site_label="NA", primary_icd_code="C79.51"), billing=b) == "SRS"      # icd bone
    assert cat(maps, p, c=course(dx_site_label="NA", primary_icd_code="C34.1"), billing=b) == "SBRT"     # icd other
    assert cat(maps, p, c=course(dx_site_label="NA"), billing=b) == "SRS"                                # spine kw
    assert cat(maps, plan(no_fractions=1, primary_ref_point_planned=D("24"), volume_id="GTV_met"),
               c=course(dx_site_label="NA"), billing=b) == "SRS"                                         # brain kw
    assert cat(maps, plan(no_fractions=3, primary_ref_point_planned=D("24"), volume_id="PTV_L3"),
               c=course(dx_site_label="NA"), billing=b) == "SBRT"                                        # bone, 3 fx


def test_stereotactic_plan_with_a_lung_or_bone_volume_name(maps):
    b = [bill("77373")]
    c = course(dx_site_label="NA")

    def stx(fx, vol):
        return cat(maps, plan(no_fractions=fx, primary_ref_point_planned=D("24"), volume_id=vol), c=c, billing=b)
    assert stx(3, "PTV_RUL") == "SBRT"                  # lung is a known other site
    assert stx(1, "PTV_RUL") == "SBRT"
    assert stx(1, "R hip") == "SRS"                     # bone at one fraction
    assert stx(3, "R hip") == "SBRT"


def test_billing_must_fall_on_a_delivered_day(maps):
    p = plan(no_fractions=3, primary_ref_point_planned=D("24"), rt_treatment_technique="SRS VMAT")
    c = course(dx_site_label="Lung")
    other_day = bill("77373", day=D1 + timedelta(days=1))
    # a charge on another day does not count; no billing at all falls on the delivered day, so the
    # no-billing fallback applies (SRS technique) and the plan is still stereotactic
    assert cat(maps, p, c, billing=[other_day]) == "SBRT"
    # a non-stereotactic charge on a delivered day blocks the fallback -> fractionation (d = 8)
    assert cat(maps, p, c, billing=[bill()]) == "Ultrahypofractionated"
    # a charge on the second of two delivered days
    recs = [rec(t=T0), rec(t=T0 + timedelta(days=1), fx=2)]
    assert cat(maps, plan(no_fractions=3, primary_ref_point_planned=D("24")), c, records=recs,
               billing=[bill("77373", day=D1 + timedelta(days=1))]) == "SBRT"


def test_billing_ignores_undelivered_record_days(maps):
    p = plan(no_fractions=3, primary_ref_point_planned=D("24"))
    recs = [rec(t=T0), rec(t=T0 + timedelta(days=3), status="Active")]
    out = cat(maps, p, c=course(dx_site_label="Lung"), records=recs,
              billing=[bill("77373", day=D1 + timedelta(days=3))])
    assert out == "Ultrahypofractionated"


@pytest.mark.parametrize("technique, billing, expected", [
    ("SRS VMAT", [], "SBRT"),                                         # no billing rows at all, SRS technique
    ("srs static", [bill(any_charge=False)], "SBRT"),
    ("SRS VMAT", [bill()], "Ultrahypofractionated"),           # other billing that day
    ("ARC VMAT", [], "Ultrahypofractionated"),                        # no SRS technique, not gamma knife
    (None, [], "Ultrahypofractionated"),
    ("ARC VMAT", [bill()], "Ultrahypofractionated"),
])
def test_no_billing_fallback(maps, technique, billing, expected):
    p = plan(no_fractions=3, primary_ref_point_planned=D("24"), rt_treatment_technique=technique)
    assert cat(maps, p, c=course(dx_site_label="Lung"), billing=billing) == expected


def test_no_billing_fallback_gamma_knife_without_machine_override(maps):
    no_override = dataclasses.replace(maps, machines=MachineMap({"Y-90": MachineOverride(modality="RADPHARM")}))
    gk = [rec(machine="Gamma Knife", key=5)]
    p = plan(no_fractions=1, primary_ref_point_planned=D("24"))
    out = cat(no_override, p, c=course(dx_site_label="Lung"), records=gk, res=True)
    assert (out.category, out.path) == ("SRS", "stereotactic")      # gamma knife -> SRS
    p6 = plan(no_fractions=6, primary_ref_point_planned=D("24"))    # d 4.00
    assert cat(no_override, p6, records=gk) == "Moderately Hypofractionated"


def test_category_result_paths(maps):
    assert cat(maps, plan(no_fractions=30, primary_ref_point_planned=D("60")), res=True) \
        == rules.DoseCategoryResult("Conventional", "fractionation", False)
    assert cat(maps, plan(no_fractions=30, primary_ref_point_planned=D("10")), res=True) \
        == rules.DoseCategoryResult(None, "unclassified", False)


# ---------------------------------------------------------------- fractions delivered, vital status, trial

def test_n_fractions_delivered():
    rs = [rec(fx=1), rec(fx=1, t=T0 + timedelta(minutes=5)), rec(fx=2, t=T0 + timedelta(days=1)),
          rec(fx=None, t=T0 + timedelta(days=2)), rec(fx=9, dtype="PORT_FILM"), rec(fx=8, status="Active")]
    assert rules.n_fractions_delivered(plan(no_fractions_treated=7), rs) == 7
    assert rules.n_fractions_delivered(plan(no_fractions_treated=0), rs) == 0
    assert rules.n_fractions_delivered(plan(no_fractions_treated=None), rs) == 2
    assert rules.n_fractions_delivered(plan(no_fractions_treated=None), []) == 0


@pytest.mark.parametrize("status, death, expected", [
    ("Dead", None, "Dead"), ("dead", None, "Dead"), ("Alive", None, "Alive"), ("ALIVE", None, "Alive"),
    ("Alive", datetime(2025, 1, 1), "Dead"),
    (None, date(2025, 1, 1), "Dead"),
    ("Unknown", date(2025, 1, 1), "Dead"),
    (None, None, None), ("", None, None), ("Unknown", None, None), ("NA", None, None),
])
def test_vital_status(status, death, expected):
    assert rules.vital_status(patient(death_status=status, death_date=death)) == expected


@pytest.mark.parametrize("value, expected", [("Yes", 1), ("yes", 1), (" YES ", 1), ("No", None), (None, None),
                                             ("", None), ("Unknown", None)])
def test_clinical_trial(value, expected):
    assert rules.has_been_on_clinical_trial(patient(clinical_trial=value)) == expected


def test_billing_day_with_a_datetime_service_date_still_matches(maps):
    # FactActivityBilling.FromDateOfService arrives as a datetime; a 3 fx x 24 Gy lung plan billed 77373 is SBRT
    p = plan(no_fractions=3, primary_ref_point_planned=D("24"))
    noon = datetime.combine(D1, datetime.min.time()).replace(hour=12)
    assert BillingDay(noon).service_date == D1
    assert cat(maps, p, c=course(dx_site_label="Lung"), billing=[bill("77373", day=noon)]) == "SBRT"


def test_plan_without_delivered_records_is_never_stereotactic(maps):
    p = plan(no_fractions=1, primary_ref_point_planned=D("18"), rt_treatment_technique="SRS VMAT")
    assert cat(maps, p, c=course(dx_site_label="Brain"), records=[]) != "SRS"


# ------------------------------------------------------------------ brachy isotope resolution (#166, spec AC1-AC3)

@pytest.mark.parametrize("spelling, expected", [
    ("Pd-103 Model 200", "Pd-103"),
    ("I-125 Model: 2301", "I-125"),
    ("Ir 192", "Ir-192"),
    ("IR-192", "Ir-192"),
    ("Iridium-192", "Ir-192"),
    ("  iridium 192", "Ir-192"),
    ("Iodine125", "I-125"),
    ("Palladium-103 seed", "Pd-103"),
    ("Co-60", "Co-60"),
    ("Cobalt 60", "Co-60"),
    ("Cs 131", "Cs-131"),
    ("Cesium-131", "Cs-131"),
    ("Caesium-131", "Cs-131"),
    ("GammaMed Plus HDR source 0.9 mm", "Ir-192"),
    ("GammaMed Plus HDR source 0.9mm (2012)", "Ir-192"),
    ("Ir-125", None),
    ("I-1251", None),
    ("192Ir", None),
    ("SYNTHETIC_SOURCE", None),
    ("", None),
    ("  ", None),
    (None, None),
])
def test_resolve_brachy_isotope(maps, spelling, expected):
    assert rules.resolve_brachy_isotope(spelling, maps) == expected


@pytest.mark.parametrize("spelling, pulses, technique, expected", [
    ("Ir 192", 1, "INTERSTITIAL", "HDR"),
    ("Iridium-192", 2, "INTERSTITIAL", "PDR"),
    ("GammaMed Plus HDR source 0.9 mm", 1, "INTERSTITIAL", "HDR"),
    ("Pd-103 Model 200", 1, "PERMANENT", "LDR-PERM"),
    ("Pd-103 Model 200", 1, "INTERSTITIAL", "LDR-TEMP"),
    ("I-125 Model: 2301", 1, "PERMANENT", "LDR-PERM"),
    ("I-125 Model: 2301", 1, None, "LDR-TEMP"),
    ("Ir-125", 1, "PERMANENT", None),
    ("SYNTHETIC_SOURCE", 1, "INTERSTITIAL", None),
])
def test_brachy_modality_follows_the_canonical_isotope(maps, spelling, pulses, technique, expected):
    p = plan(treatment_type="Brachy", treatment_technique=technique)
    assert rules.plan_modality(p, [rec()], [BrachyRecord(1, spelling, pulses)], maps) == expected


@pytest.fixture(scope="module")
def hdr_maps(maps):
    """The shipped maps with a short source-model key ``hdr`` -> Ir-192 (the #189 hazard)."""
    return dataclasses.replace(maps, brachy_sources=BrachySources({"hdr": "Ir-192", "gammamed plus hdr": "Ir-192"}))


@pytest.mark.parametrize("spelling", [
    "Ir_192", "Ir  192", "Ir - 192", "Ir.192", "Ir\u2013192", "Ir\u2014192", "Ir192", "Ir\u00a0192",
    "Ir \u2013 192", "Ir_ _192", "Iridium_192", "  Ir.192 seed",
])
def test_resolve_brachy_isotope_accepts_any_separator_run(maps, spelling):
    assert rules.resolve_brachy_isotope(spelling, maps) == "Ir-192"


@pytest.mark.parametrize("spelling, expected", [
    ("I_125", "I-125"), ("Pd.103", "Pd-103"), ("Co\u201360", "Co-60"), ("Cs\u00a0131", "Cs-131"),
    ("Ir 192", "Ir-192"), ("I-125", "I-125"), ("Pd-103 Model 200", "Pd-103"), ("I-125 Model: 2301", "I-125"),
    ("GammaMed Plus HDR source 0.9 mm", "Ir-192"), ("GammaMed Plus HDR source 0.9mm (2012)", "Ir-192"),
])
def test_resolve_brachy_isotope_keeps_the_r25_spellings(maps, spelling, expected):
    assert rules.resolve_brachy_isotope(spelling, maps) == expected


@pytest.mark.parametrize("spelling", ["Ir-125", "I-1251", "Ir-1920", "Co-192", "I\u00a0126"])
def test_resolve_brachy_isotope_wrong_mass_is_none_when_the_map_has_no_key(hdr_maps, spelling):
    assert rules.resolve_brachy_isotope(spelling, hdr_maps) is None


def test_resolve_brachy_isotope_without_a_token_is_none_when_the_map_has_no_key(hdr_maps):
    # #199: a leading mass is no element-plus-mass token at all, so this is not a wrong-mass case
    assert rules.resolve_brachy_isotope("192Ir", hdr_maps) is None


@pytest.fixture(scope="module")
def broad_maps(maps):
    """Broad source-model keys that would relabel any wrong-mass spelling containing them (#199)."""
    return dataclasses.replace(maps, brachy_sources=BrachySources({"ldr": "Cs-131", "hdr": "Ir-192", "seed": "I-125"}))


@pytest.mark.parametrize("spelling", [
    "Cs-137 LDR", "Cesium-137 LDR", "Caesium 137 LDR", "CS_137 LDR", "Ra-226 LDR", "Radium-226 LDR",
    "Au-198 seed", "Gold-198 seed", "Sr-90 LDR", "Strontium-90 LDR", "Ru-106 LDR", "Ruthenium-106 LDR",
    "Yb-169 HDR", "Ytterbium-169 HDR", "Se-75 HDR", "Selenium-75 HDR", "I-131 seed", "Iodine-131 seed",
    "Y-90 LDR", "Yttrium-90 LDR", "Am-241 LDR", "Americium-241 LDR",
])
def test_a_non_canonical_isotope_never_reads_the_map(broad_maps, spelling):
    # #199: a broad key must not relabel a real, different isotope (Cs-137 is not Cs-131)
    assert rules.resolve_brachy_isotope(spelling, broad_maps) is None


def test_a_non_canonical_isotope_ignores_even_its_own_map_key(maps):
    assert rules.resolve_brachy_isotope("Cs-137", _map_with(maps, {"cs-137": "Cs-131"})) is None


def test_a_non_canonical_isotope_is_stored_as_an_unresolved_spelling(broad_maps):
    top = rules.dominant_brachy_isotope([BrachyRecord(1, " Cs-137 LDR ", 1)], broad_maps)
    assert (top.name, top.resolved) == ("Cs-137 LDR", False)


@pytest.mark.parametrize("spelling, expected", [
    ("Cs-1370 LDR", "Cs-131"),   # mass 1370, not 137: a wrong mass, so the map is read
    ("Co0.A86 seed", "I-125"),   # wrong-mass vendor names still reach the map
    ("Ir-125 HDR", "Ir-192"),
])
def test_wrong_masses_outside_the_non_canonical_list_still_read_the_map(broad_maps, spelling, expected):
    assert rules.resolve_brachy_isotope(spelling, broad_maps) == expected


@pytest.mark.parametrize("separator", [
    chr(0x3000), chr(0x2009), chr(0x202F), chr(0x200B), chr(0xFEFF), chr(0x00A0) + chr(0x200B) + "-",
    " " + chr(0x3000) + "_",
])
def test_unicode_blanks_between_element_and_mass_are_separators(maps, separator):
    # #199: the separator class is the stripped set (Unicode whitespace, U+200B, U+FEFF) plus _ . - en/em dash
    assert rules.resolve_brachy_isotope(f"Ir{separator}192", maps) == "Ir-192"
    assert rules.resolve_brachy_isotope(f"Cs{separator}137 LDR", _map_with(maps, {"ldr": "Cs-131"})) is None


def test_the_mass_digits_stay_ascii(maps):
    # #199: \d is no longer used; Arabic-Indic digits are no mass number
    arabic_192 = chr(0x0661) + chr(0x0669) + chr(0x0662)
    assert rules.resolve_brachy_isotope(f"Ir-{arabic_192}", maps) is None


@pytest.mark.parametrize("spelling, expected", [
    ("Co-60 HDR", "Co-60"),
    ("SYNTHETIC HDR", "Ir-192"),
    ("SYNTHETIC 2012 HDR", "Ir-192"),
    ("Flexisource 192", None),          # not an element: falls to the map, which has no matching key
    ("Flexisource HDR", "Ir-192"),
    ("Xx 60 HDR", "Ir-192"),
])
def test_unknown_leading_letters_fall_through_to_the_map(hdr_maps, spelling, expected):
    assert rules.resolve_brachy_isotope(spelling, hdr_maps) == expected


def test_a_wrong_mass_falls_back_to_the_map_and_the_map_is_trusted(hdr_maps):
    # #193 decision 5: the short key `hdr` now resolves wrong-mass spellings, the second across elements
    assert rules.resolve_brachy_isotope("Ir-125 HDR", hdr_maps) == "Ir-192"
    assert rules.resolve_brachy_isotope("Co-192 HDR", hdr_maps) == "Ir-192"


def _map_with(maps, entries):
    return dataclasses.replace(maps, brachy_sources=BrachySources(entries))


@pytest.mark.parametrize("spelling, key, isotope", [
    ("Co0.A86", "co0.a86", "Co-60"),
    ("Ir2.A85-2", "ir2.a85", "Ir-192"),
    ("Ir-125", "ir-125", "I-125"),   # the map is trusted: another element than the parsed one
])
def test_a_wrong_mass_name_is_mapped_by_its_key(maps, spelling, key, isotope):
    assert rules.resolve_brachy_isotope(spelling, _map_with(maps, {key: isotope})) == isotope
    assert rules.resolve_brachy_isotope(spelling, maps) is None


def test_a_right_mass_never_consults_the_map(maps):
    clash = _map_with(maps, {"ir 192": "Co-60"})
    assert rules.resolve_brachy_isotope("Ir 192", clash) == "Ir-192"


@pytest.mark.parametrize("spelling, expected", [
    ("\u00a0Ir-192", "Ir-192"),                 # no-break space
    ("\u3000I-125", "I-125"),                   # ideographic space
    ("\u200bCo-60", "Co-60"),                   # zero-width space (not str.isspace)
    ("\ufeffCs-131", "Cs-131"),                 # byte order mark (not str.isspace)
    (" \t Pd-103 ", "Pd-103"),
    ("\u200b \ufeffIr-192", "Ir-192"),          # a mixed run is removed as one set
    ("\ufeff\u00a0\u200b\u3000I-125\u200b", "I-125"),
])
def test_resolve_brachy_isotope_strips_surrounding_whitespace_zero_width_and_bom(maps, spelling, expected):
    assert rules.resolve_brachy_isotope(spelling, maps) == expected


def test_a_stripped_name_still_finds_its_map_key(maps):
    assert rules.resolve_brachy_isotope("\ufeffCo0.A86", _map_with(maps, {"co0.a86": "Co-60"})) == "Co-60"


def test_element_plus_mass_runs_before_the_map(maps):
    clash = dataclasses.replace(maps, brachy_sources=BrachySources({"hdr": "Pd-103"}))
    assert rules.resolve_brachy_isotope("Ir-192 HDR", clash) == "Ir-192"
    assert rules.resolve_brachy_isotope("SYNTHETIC HDR", clash) == "Pd-103"


def test_dominant_isotope_skips_rows_with_an_empty_key(maps):
    rows = [BrachyRecord(1, "-", 1), BrachyRecord(1, "-", 1), BrachyRecord(1, "-", 1), BrachyRecord(1, "I-125", 1)]
    top = rules.dominant_brachy_isotope(rows, maps)
    assert (top.name, top.resolved) == ("I-125", True)


@pytest.mark.parametrize("names", [["-", "?", "  --  "], ["\u00e9\u00e8", "\u2013"], ["-", None, "  "]])
def test_dominant_isotope_is_none_for_punctuation_or_non_ascii_only_rows(maps, names):
    assert rules.dominant_brachy_isotope([BrachyRecord(1, n, 1) for n in names], maps) is None


def test_an_unresolved_spelling_is_stored_without_zero_width_or_bom_edges(maps):
    # #193 review: stored trimmed with the same set the parse strips (written with chr() to keep the file ASCII)
    zwsp, bom = chr(0x200B), chr(0xFEFF)
    top = rules.dominant_brachy_isotope([BrachyRecord(1, f"{bom} SYNTHETIC SOURCE {zwsp}", 1)], maps)
    assert (top.name, top.resolved) == ("SYNTHETIC SOURCE", False)


def test_dominant_isotope_counts_the_canonical_name(maps):
    rows = [BrachyRecord(1, "I-125", 1), BrachyRecord(1, "I-125 Model: 2301", 1), BrachyRecord(1, "Pd-103", 1)]
    assert rules.dominant_brachy_isotope(rows, maps).name == "I-125"
    p = plan(treatment_type="Brachy", treatment_technique="PERMANENT")
    assert rules.plan_modality(p, [rec()], rows, maps) == "LDR-PERM"


def test_dominant_isotope_tie_goes_to_the_first_row(maps):
    rows = [BrachyRecord(1, "I-125", 1), BrachyRecord(1, "Pd-103 Model 200", 1)]
    assert rules.dominant_brachy_isotope(rows, maps).name == "I-125"
    assert rules.dominant_brachy_isotope(list(reversed(rows)), maps).name == "Pd-103"


def test_unresolved_dominant_spelling_is_the_raw_trimmed_text(maps):
    rows = [BrachyRecord(1, "  SYNTHETIC_SOURCE ", 1), BrachyRecord(1, "synthetic_source", 1),
            BrachyRecord(1, "I-125", 1)]
    top = rules.dominant_brachy_isotope(rows, maps)
    assert (top.name, top.resolved) == ("SYNTHETIC_SOURCE", False)
    top = rules.dominant_brachy_isotope([BrachyRecord(1, "Ir 192", 1)], maps)
    assert (top.name, top.resolved) == ("Ir-192", True)
    assert rules.dominant_brachy_isotope([], maps) is None


# ---------------------------------------------------------------- prescription stage (spec 2026-12-09, 3, 4, 5)

def rx(ser=100, courses=(1,), name="SYNTHETIC_RX", status="Approved", fx=5, technique=None,
       approved=datetime(2026, 3, 1, 9, 30), dim_id=None):
    return PrescriptionRecord(
        dim_prescription_id=ser if dim_id is None else dim_id, ctr_prescription_ser=ser, ctr_course_sers=tuple(courses),
        prescription_name=name, status=status, number_of_fractions=fx, technique=technique, approved_on=approved)


def anat(ser=100, anatomy=500, item=900, role=2, name="SYNTHETIC_PTV", item_type="TOTAL DOSE", value="60",
         unit="Gy"):
    return PrescriptionAnatomyRecord(
        ctr_prescription_ser=ser, ctr_prescription_anatomy_ser=anatomy, ctr_prescription_anatomy_item_ser=item,
        anatomy_role=role, anatomy_name=name, item_type=item_type, item_value=value, item_value_unit=unit)


def bundle_of(plans=(), records=(), courses=(), prescriptions=(), anatomies=(), brachy=()):
    return PatientBundle(patient=patient(), courses=tuple(courses) or (course(),), plans=tuple(plans),
                         treatment_records=tuple(records), brachy_records=tuple(brachy),
                         prescriptions=tuple(prescriptions), anatomies=tuple(anatomies))


def rrec(rx_ser, plan_ser=1, **kw):
    r = rec(plan=plan_ser, **kw)
    return dataclasses.replace(r, ctr_prescription_ser=rx_ser)


# status ------------------------------------------------------------------

@pytest.mark.parametrize("status, label", [
    ("Approved", "Approved"), ("  approved ", "Approved"), ("APPROVED", "Approved"),
    ("Retired", "Retired"), (" retired", "Retired"), ("Draft", "Draft"), ("draft", "Draft"),
    ("ErrorOut", "ErrorOut"), ("ERROROUT", "ErrorOut"), ("Reviewed", "Reviewed"), ("reviewed ", "Reviewed"),
    (None, "<null>"), ("", "<null>"), ("   ", "<null>"),
    ("SYNTHETIC_STATUS", "<other>"), ("Approved2", "<other>"),
])
def test_status_label(status, label):
    assert rules.status_label(status) == label


def test_select_prescriptions_splits_approved_and_counts_the_rest():
    a, b, c = rx(1, status=" approved"), rx(2, status="Retired"), rx(3, status="Retired")
    d, e, f = rx(4, status=None), rx(5, status="SYNTHETIC_STATUS"), rx(6, status="Draft")
    sel = rules.select_prescriptions(bundle_of(prescriptions=[c, a, f, b, d, e]))
    assert sel.approved == (a,)
    assert sel.status_counts == (("<null>", 1), ("<other>", 1), ("Draft", 1), ("Retired", 2))
    assert sel.unapproved == (("<null>", 4), ("<other>", 5), ("Draft", 6), ("Retired", 2), ("Retired", 3))


def test_select_prescriptions_without_prescriptions_is_empty():
    sel = rules.select_prescriptions(bundle_of())
    assert (sel.approved, sel.status_counts, sel.unapproved) == ((), (), ())


def test_selection_keeps_input_order_of_approved():
    a, b = rx(9), rx(3)
    assert rules.select_prescriptions(bundle_of(prescriptions=[a, b])).approved == (a, b)


# duplicate sources (spec 3.1 and the group-1 review W2) -----------------------

def test_unambiguous_bundle_passes():
    b = bundle_of(prescriptions=[rx(1), rx(2)], anatomies=[anat(1, 10, 20), anat(1, 10, 21, item_type="FX DOSE"),
                                                           anat(2, 11, 22)])
    rules.check_unambiguous_sources(b)


def test_exact_repeat_rows_are_not_ambiguous():
    rules.check_unambiguous_sources(bundle_of(prescriptions=[rx(1), rx(1)], anatomies=[anat(), anat()]))


def test_an_exact_repeat_prescription_is_selected_once():
    selection = rules.select_prescriptions(bundle_of(prescriptions=[rx(1), rx(1), rx(2, status="Draft"),
                                                                    rx(2, status="Draft")]))
    assert selection.approved == (rx(1),)
    assert selection.status_counts == (("Draft", 1),)
    assert selection.unapproved == (("Draft", 2),)


@pytest.mark.parametrize("other", [anat(value="66"), anat(unit="cGy"), anat(name="SYNTHETIC_PTV_B")])
def test_target_doses_refuses_one_item_with_differing_rows(other):
    with pytest.raises(rules.AmbiguousSourceRow):
        rules.target_doses([anat(), other])


def test_target_doses_keeps_an_exact_repeat_item():
    assert rules.target_doses([anat(), anat()]) == rules.target_doses([anat()])


def test_two_prescription_rows_for_one_serial_are_ambiguous():
    b = bundle_of(prescriptions=[rx(1, dim_id=10), rx(1, dim_id=11)])
    with pytest.raises(rules.AmbiguousSourceRow):
        rules.check_unambiguous_sources(b)


def test_one_anatomy_under_two_prescriptions_is_ambiguous():
    b = bundle_of(prescriptions=[rx(1), rx(2)], anatomies=[anat(ser=1, anatomy=7), anat(ser=2, anatomy=7, item=901)])
    with pytest.raises(rules.AmbiguousSourceRow):
        rules.check_unambiguous_sources(b)


@pytest.mark.parametrize("change", [
    dict(value="61"), dict(unit="cGy"), dict(name="SYNTHETIC_OTHER"), dict(unit=None), dict(value=None),
    dict(item_type="FX DOSE"), dict(role=3),
])
def test_one_item_with_differing_fields_is_ambiguous(change):
    b = bundle_of(prescriptions=[rx(1, dim_id=1)], anatomies=[anat(), anat(**change)])
    with pytest.raises(rules.AmbiguousSourceRow):
        rules.check_unambiguous_sources(b)


def test_ambiguous_source_row_is_a_value_error_without_a_value():
    b = bundle_of(prescriptions=[rx(123456, dim_id=1), rx(123456, dim_id=2, name="SYNTHETIC_SECRET")])
    with pytest.raises(rules.AmbiguousSourceRow) as info:
        rules.check_unambiguous_sources(b)
    assert isinstance(info.value, ValueError)
    text = f"{info.value} {info.value!r} {info.value.args}"
    assert "123456" not in text and "SYNTHETIC_SECRET" not in text


def test_ambiguous_anatomy_message_carries_no_value():
    b = bundle_of(prescriptions=[rx(1)], anatomies=[anat(value="77.7", name="SYNTHETIC_SECRET"),
                                                    anat(value="88.8", name="SYNTHETIC_SECRET")])
    with pytest.raises(rules.AmbiguousSourceRow) as info:
        rules.check_unambiguous_sources(b)
    text = f"{info.value} {info.value!r} {info.value.args}"
    assert not any(v in text for v in ("77.7", "88.8", "SYNTHETIC_SECRET", "500", "900"))


def test_distinct_items_of_one_anatomy_are_fine_even_with_other_values():
    b = bundle_of(prescriptions=[rx(1)], anatomies=[anat(item=1, value="60"), anat(item=2, value="2", item_type="X")])
    rules.check_unambiguous_sources(b)


# linked plans (spec 4) -----------------------------------------------------

T1, T2, T3 = T0, T0 + timedelta(days=1), T0 + timedelta(days=2)


def test_linked_plans_are_ordered_by_first_delivered_record_then_serial():
    plans = [plan(ctr_plan_setup_ser=1), plan(ctr_plan_setup_ser=2), plan(ctr_plan_setup_ser=3),
             plan(ctr_plan_setup_ser=4)]
    records = [rrec(100, 1, t=T3), rrec(100, 2, t=T1), rrec(100, 3, t=T1), rrec(7, 4, t=T1)]
    p = rx(100)
    got = rules.linked_plans(bundle_of(plans, records), p)
    assert [x.ctr_plan_setup_ser for x in got] == [2, 3, 1]


def test_linked_plans_need_a_delivered_record_with_the_prescription():
    plans = [plan(ctr_plan_setup_ser=1), plan(ctr_plan_setup_ser=2), plan(ctr_plan_setup_ser=3)]
    records = [rrec(100, 1, status="Scheduled"), rrec(100, 2, t=None), rrec(100, 3, status="pt. treated")]
    got = rules.linked_plans(bundle_of(plans, records), rx(100))
    assert [x.ctr_plan_setup_ser for x in got] == [3]


def test_linked_plans_use_the_records_own_prescription_not_the_plans():
    plans = [plan(ctr_plan_setup_ser=1)]
    records = [rrec(55, 1)]
    assert rules.linked_plans(bundle_of(plans, records), rx(100)) == ()


def test_course_only_prescription_has_no_linked_plans():
    plans = [plan()]
    assert rules.linked_plans(bundle_of(plans, [rec()]), rx(100)) == ()


def test_plan_order_uses_the_plans_first_delivered_record():
    # plan 1 has an earlier delivered record of another prescription, plan 2 an earlier one of this prescription
    plans = [plan(ctr_plan_setup_ser=1), plan(ctr_plan_setup_ser=2)]
    records = [rrec(7, 1, t=T1), rrec(100, 1, t=T3), rrec(100, 2, t=T2)]
    got = rules.linked_plans(bundle_of(plans, records), rx(100))
    assert [x.ctr_plan_setup_ser for x in got] == [1, 2]


# course choice (spec 3.3) ----------------------------------------------------

def _two_courses():
    cs = [course(ctr_course_ser=5), course(ctr_course_ser=3)]
    ps = [plan(ctr_plan_setup_ser=1, ctr_course_ser=5), plan(ctr_plan_setup_ser=2, ctr_course_ser=3)]
    return cs, ps


def test_single_course():
    cs, ps = _two_courses()
    b = bundle_of(ps, [rec(plan=1), rec(plan=2)], cs)
    assert [c.ctr_course_ser for c in rules.placed_courses(b, rx(1, courses=(3,)))] == [3]


def test_earliest_first_delivered_course_is_chosen():
    cs, ps = _two_courses()
    b = bundle_of(ps, [rec(plan=1, t=T1), rec(plan=2, t=T2)], cs)
    assert [c.ctr_course_ser for c in rules.placed_courses(b, rx(1, courses=(3, 5)))] == [5, 3]


def test_course_tie_takes_lowest_course_serial():
    cs, ps = _two_courses()
    b = bundle_of(ps, [rec(plan=1, t=T1), rec(plan=2, t=T1)], cs)
    assert [c.ctr_course_ser for c in rules.placed_courses(b, rx(1, courses=(5, 3)))] == [3, 5]


def test_course_choice_uses_delivered_records_only():
    cs, ps = _two_courses()
    b = bundle_of(ps, [rec(plan=1, t=T1, status="Scheduled"), rec(plan=1, t=T3), rec(plan=2, t=T2)], cs)
    assert [c.ctr_course_ser for c in rules.placed_courses(b, rx(1, courses=(3, 5)))] == [3, 5]


def test_course_without_delivered_record_sorts_last_then_by_serial():
    cs, ps = _two_courses()
    b = bundle_of(ps, [rec(plan=2, t=T2)], cs)
    assert [c.ctr_course_ser for c in rules.placed_courses(b, rx(1, courses=(3, 5)))] == [3, 5]
    b = bundle_of(ps, [rec(plan=1, t=T2)], cs)
    assert [c.ctr_course_ser for c in rules.placed_courses(b, rx(1, courses=(3, 5)))] == [5, 3]


def test_course_of_the_linked_plans_wins_over_earliest_delivery():
    # #230: plan 1 (course 5) delivered first for another prescription; the prescription's records are on plan 2
    cs, ps = _two_courses()
    b = bundle_of(ps, [rrec(7, 1, t=T1), rrec(100, 2, t=T2)], cs)
    assert [c.ctr_course_ser for c in rules.placed_courses(b, rx(100, courses=(3, 5)))] == [3, 5]


def test_linked_plans_in_several_courses_fall_back_to_earliest_delivery():
    cs, ps = _two_courses()
    b = bundle_of(ps, [rrec(100, 1, t=T1), rrec(100, 2, t=T2)], cs)
    assert [c.ctr_course_ser for c in rules.placed_courses(b, rx(100, courses=(3, 5)))] == [5, 3]


def test_linked_plans_outside_the_tied_courses_fall_back_to_earliest_delivery():
    cs = [course(ctr_course_ser=5), course(ctr_course_ser=3), course(ctr_course_ser=9)]
    ps = [plan(ctr_plan_setup_ser=1, ctr_course_ser=5), plan(ctr_plan_setup_ser=2, ctr_course_ser=3),
          plan(ctr_plan_setup_ser=3, ctr_course_ser=9)]
    b = bundle_of(ps, [rrec(7, 1, t=T1), rrec(7, 2, t=T2), rrec(100, 3, t=T3)], cs)
    assert [c.ctr_course_ser for c in rules.placed_courses(b, rx(100, courses=(3, 5)))] == [5, 3]


def test_course_only_prescription_keeps_earliest_delivery():
    cs, ps = _two_courses()
    b = bundle_of(ps, [rec(plan=1, t=T1), rec(plan=2, t=T2)], cs)
    assert rules.linked_plans(b, rx(100, courses=(3, 5))) == ()
    assert [c.ctr_course_ser for c in rules.placed_courses(b, rx(100, courses=(3, 5)))] == [5, 3]


def test_courses_outside_the_bundle_are_ignored():
    assert rules.placed_courses(bundle_of([plan()], [rec()]), rx(1, courses=(99,))) == ()
    assert [c.ctr_course_ser for c in rules.placed_courses(bundle_of([plan()], [rec()]), rx(1, courses=(99, 1)))] == [1]


# name, approval date, prescription-level skips (spec 3.4, 5) ------------------

def test_name_is_the_trimmed_prescription_name():
    assert rules.prescription_name(rx(name="  SYNTHETIC_RX "), [plan()]) == "SYNTHETIC_RX"


def test_name_falls_back_to_the_first_nonblank_plan_id_in_order():
    plans = [plan(plan_setup_id="   "), plan(plan_setup_id=" SYNTHETIC_P2 "), plan(plan_setup_id="SYNTHETIC_P3")]
    assert rules.prescription_name(rx(name="  "), plans) == "SYNTHETIC_P2"
    assert rules.prescription_name(rx(name=None), plans) == "SYNTHETIC_P2"


def test_no_name_is_none():
    assert rules.prescription_name(rx(name=" "), []) is None
    assert rules.prescription_name(rx(name=None), [plan(plan_setup_id=" ")]) is None


def test_approval_date_is_a_date():
    assert rules.approval_date(rx(approved=datetime(2026, 3, 1, 23, 59))) == date(2026, 3, 1)
    assert rules.approval_date(rx(approved=date(2026, 3, 1))) == date(2026, 3, 1)
    assert type(rules.approval_date(rx(approved=datetime(2026, 3, 1)))) is date
    assert rules.approval_date(rx(approved=None)) is None


def test_prescription_skip_reasons_are_the_spec_strings():
    assert rules.SKIP_NO_FRACTIONS == "prescription without fraction count"
    assert rules.SKIP_NO_APPROVAL_DATE == "prescription without approval date"
    assert rules.SKIP_NO_NAME == "prescription without name"
    assert rules.SKIP_SEVERAL_TOTAL_DOSES == "anatomy with several total doses"
    assert rules.SKIP_NO_DOSE_UNIT == "dose item without unit"
    assert rules.SKIP_DOSE_NOT_NUMERIC == "dose item not numeric"
    assert rules.SKIP_DOSE_OUT_OF_RANGE == "dose item out of range"
    assert rules.SKIP_DOSE_IMPLAUSIBLE == "dose item implausible"


@pytest.mark.parametrize("fx", [None, 0, -1])
def test_skip_without_fraction_count(fx):
    assert rules.prescription_skip_reason(rx(fx=fx), []) == rules.SKIP_NO_FRACTIONS


def test_skip_without_approval_date():
    assert rules.prescription_skip_reason(rx(approved=None), []) == rules.SKIP_NO_APPROVAL_DATE


def test_skip_without_name():
    assert rules.prescription_skip_reason(rx(name=" "), [plan(plan_setup_id="")]) == rules.SKIP_NO_NAME
    assert rules.prescription_skip_reason(rx(name=" "), [plan()]) is None


def test_no_skip_for_a_complete_prescription():
    assert rules.prescription_skip_reason(rx(), []) is None
    assert rules.prescription_skip_reason(rx(fx=1), []) is None


def test_prescription_skip_order_is_fractions_then_date_then_name():
    assert rules.prescription_skip_reason(rx(fx=0, approved=None, name=None), []) == rules.SKIP_NO_FRACTIONS
    assert rules.prescription_skip_reason(rx(approved=None, name=None), []) == rules.SKIP_NO_APPROVAL_DATE


# target doses (spec 3.4, 5) ------------------------------------------------------

def doses(*rows):
    return rules.target_doses(rows)


def test_total_dose_in_gy():
    (d,) = doses(anat(value="60"))
    assert (d.ctr_prescription_anatomy_ser, d.volume_name, d.dose, d.skip_reason) == (500, "SYNTHETIC_PTV", D("60"), None)
    assert isinstance(d.dose, Decimal)


def test_cgy_is_divided_by_100_exactly():
    (d,) = doses(anat(value="6000", unit="cGy"))
    assert d.dose == D("60") and isinstance(d.dose, Decimal)
    (d,) = doses(anat(value="5040.5", unit=" cGy "))
    assert d.dose == D("50.405")
    (d,) = doses(anat(value="0.1", unit="cGy"))
    assert d.dose == D("0.001")


def test_gy_value_keeps_its_digits():
    (d,) = doses(anat(value=" 50.4 "))
    assert d.dose == D("50.4")
    (d,) = doses(anat(value="0"))
    assert d.dose == D("0") and d.skip_reason is None


@pytest.mark.parametrize("value", ["abc", "", "  ", None, "50,4", "1e2", "1E+2", "-5", "-0", "5 0", "NaN", "Infinity",
                                   "+5", "0x10", ".", "5.5.5", "\u0665"])
def test_value_not_plain_nonnegative_decimal_skips(value):
    (d,) = doses(anat(value=value))
    assert (d.dose, d.skip_reason) == (None, rules.SKIP_DOSE_NOT_NUMERIC)


@pytest.mark.parametrize("value", ["60", "60.", ".5", "0.5", "00060", "60.000"])
def test_plain_decimals_parse(value):
    (d,) = doses(anat(value=value))
    assert d.skip_reason is None and d.dose == D(value)


# #230: VolumeDose is decimal(19,9) and a dose above DOSE_MAX_GY is implausible -------------------------------

_NINES = "9" * 13   # float residue digits, built here so no long digit run sits in the source


@pytest.mark.parametrize("value, unit, expected", [
    ("59." + _NINES, "Gy", "60"),                      # float residue as the real DWH holds it (13 decimals)
    ("33." + "3" * 13, "Gy", "33." + "3" * 9),
    ("0.0000000005", "Gy", "0.000000001"),            # half up, not half even
    ("0.0000000004", "Gy", "0"),
    ("60.0000000001", "Gy", "60"),
    ("1.23456789", "cGy", "0.012345679"),             # 0.0123456789 Gy after the shift
    ("59" + _NINES[:2] + "." + _NINES[:11], "cGy", "60"),   # the carry reaches the integer part
])
def test_dose_beyond_nine_decimals_rounds_half_up_to_nine(value, unit, expected):
    (d,) = doses(anat(value=value, unit=unit))
    assert d.skip_reason is None and d.dose == D(expected)
    assert -d.dose.as_tuple().exponent <= 9


def test_rounding_comes_before_the_implausible_bound():
    (d,) = doses(anat(value="200.0000000004", unit="Gy"))
    assert d.skip_reason is None and d.dose == D("200")
    (d,) = doses(anat(value="200.0000000005", unit="Gy"))
    assert (d.dose, d.skip_reason) == (None, rules.SKIP_DOSE_IMPLAUSIBLE)


def test_rounding_ignores_the_global_decimal_context():
    import decimal
    with decimal.localcontext(decimal.Context(prec=3, rounding=decimal.ROUND_DOWN)):
        (d,) = doses(anat(value="33." + "3" * 13, unit="Gy"))
    assert d.dose == D("33." + "3" * 9)


@pytest.mark.parametrize("value, unit", [
    ("12345678901", "Gy"),            # 11 integer digits: also above the bound, the range check comes first
    ("123456789012345678901234567890.123", "cGy"),
])
def test_dose_beyond_ten_integer_digits_skips_as_out_of_range(value, unit):
    (d,) = doses(anat(value=value, unit=unit))
    assert (d.dose, d.skip_reason) == (None, rules.SKIP_DOSE_OUT_OF_RANGE)


@pytest.mark.parametrize("value, unit, expected", [
    ("60.000000000000", "Gy", "60"),  # trailing zeros do not count as decimals
    ("0.000000000000", "Gy", "0"),
    ("0.000000001", "Gy", "0.000000001"),
    ("0.0000001", "cGy", "0.000000001"),
    ("200", "Gy", "200"),             # the bound itself loads
    ("20000", "cGy", "200"),
])
def test_dose_within_decimal_19_9_and_the_bound_loads(value, unit, expected):
    (d,) = doses(anat(value=value, unit=unit))
    assert d.skip_reason is None and d.dose == D(expected)


@pytest.mark.parametrize("value, unit", [("200.000000001", "Gy"), ("6000", "Gy"), ("20001", "cGy"), ("9999999999", "Gy")])
def test_dose_above_the_bound_skips_as_implausible(value, unit):
    (d,) = doses(anat(value=value, unit=unit))
    assert (d.dose, d.skip_reason) == (None, rules.SKIP_DOSE_IMPLAUSIBLE)


def test_dose_bound_is_200_gy():
    assert D("200") == rules.DOSE_MAX_GY


@pytest.mark.parametrize("unit", [None, "", "  ", "gy", "GY", "CGY", "cgy", "Gy2", "mGy", "SYNTHETIC_UNIT", "G y"])
def test_unit_not_exactly_gy_or_cgy_skips(unit):
    (d,) = doses(anat(unit=unit))
    assert (d.dose, d.skip_reason) == (None, rules.SKIP_NO_DOSE_UNIT)


def test_unit_is_checked_before_the_value():
    (d,) = doses(anat(unit=None, value="abc"))
    assert d.skip_reason == rules.SKIP_NO_DOSE_UNIT


@pytest.mark.parametrize("item_type", ["TOTAL DOSE", "total dose", " Total Dose  "])
def test_item_type_matches_trimmed_and_case_insensitive(item_type):
    (d,) = doses(anat(item_type=item_type))
    assert d.dose == D("60")


def test_anatomy_without_total_dose_item_yields_nothing():
    assert doses(anat(item_type="DOSE PER FRACTION")) == ()
    assert doses(anat(item_type=None)) == ()
    assert doses(anat(item_type="TOTAL DOSE X")) == ()


def test_only_role_2_anatomies_count():
    assert doses(anat(role=1), anat(anatomy=501, item=901, role=3), anat(anatomy=502, item=902, role=None)) == ()
    got = doses(anat(role=1), anat(anatomy=501, item=901, role=2))
    assert [x.ctr_prescription_anatomy_ser for x in got] == [501]


def test_other_items_of_a_role_2_anatomy_are_ignored():
    got = doses(anat(item=1, item_type="DOSE PER FRACTION", value="2"), anat(item=2), anat(item=3, item_type="NOTE"))
    assert [(d.dose, d.skip_reason) for d in got] == [(D("60"), None)]


def test_several_total_doses_skip_the_anatomy_only():
    got = doses(anat(anatomy=500, item=1, value="60"), anat(anatomy=500, item=2, value="62"),
                anat(anatomy=501, item=3, value="10"))
    by = {d.ctr_prescription_anatomy_ser: d for d in got}
    assert (by[500].dose, by[500].skip_reason) == (None, rules.SKIP_SEVERAL_TOTAL_DOSES)
    assert (by[501].dose, by[501].skip_reason) == (D("10"), None)


def test_several_total_doses_win_over_unit_and_value():
    got = doses(anat(item=1, unit=None), anat(item=2, value="abc"))
    assert got[0].skip_reason == rules.SKIP_SEVERAL_TOTAL_DOSES


def test_repeated_item_serial_counts_once():
    got = doses(anat(item=1), anat(item=1))
    assert [(d.dose, d.skip_reason) for d in got] == [(D("60"), None)]


def test_total_dose_items_without_a_serial_are_distinct_unless_identical():
    got = doses(anat(item=None, value="60"), anat(item=None, value="62"))
    assert got[0].skip_reason == rules.SKIP_SEVERAL_TOTAL_DOSES
    got = doses(anat(item=None), anat(item=None))
    assert got[0].skip_reason is None


def test_target_doses_come_in_anatomy_serial_order():
    got = doses(anat(anatomy=9, item=1), anat(anatomy=2, item=2), anat(anatomy=5, item=3))
    assert [d.ctr_prescription_anatomy_ser for d in got] == [2, 5, 9]


def test_volume_name_is_trimmed():
    (d,) = doses(anat(name="  SYNTHETIC_PTV "))
    assert (d.volume_name, d.skip_reason) == ("SYNTHETIC_PTV", None)


@pytest.mark.parametrize("name", [None, "", "   "])
def test_a_target_without_a_name_is_skipped(name):
    (d,) = doses(anat(name=name))
    assert (d.volume_name, d.dose, d.skip_reason) == (None, None, rules.SKIP_NO_TARGET_NAME)
    assert rules.SKIP_NO_TARGET_NAME == "target without name"


def test_several_total_doses_wins_over_a_missing_name():
    (d,) = doses(anat(item=1, name=None), anat(item=2, name=None))
    assert d.skip_reason == rules.SKIP_SEVERAL_TOTAL_DOSES


def test_unit_is_always_gy_constant():
    assert rules.TARGET_DOSE_UNIT == "Gy"


def test_target_doses_of_a_prescription_through_the_bundle():
    b = bundle_of(prescriptions=[rx(1), rx(2)], anatomies=[anat(1, 10, 20), anat(2, 11, 21)])
    got = rules.target_doses(b.anatomies_of(b.prescriptions[0]))
    assert [d.ctr_prescription_anatomy_ser for d in got] == [10]


# modality and technique (spec 5) -----------------------------------------------

def _linked(*specs):
    """specs: (plan kwargs, record kwargs). Returns the bundle and the linked plans."""
    plans, records = [], []
    for i, (pk, rk) in enumerate(specs, start=1):
        plans.append(plan(ctr_plan_setup_ser=i, **pk))
        records.append(rrec(100, i, **rk))
    b = bundle_of(plans, records)
    return b, rules.linked_plans(b, rx(100))


def test_modality_shared_when_every_plan_agrees(maps):
    b, linked = _linked(({}, {}), ({}, {}))
    assert rules.phase_modality(b, linked, maps) == "Photon"


def test_modality_differing_is_none(maps):
    b, linked = _linked(({}, {}), ({}, dict(rtype="E")))
    assert rules.phase_modality(b, linked, maps) is None


def test_modality_null_breaks_sharing(maps):
    b, linked = _linked(({}, {}), ({}, dict(rtype=None)))
    assert rules.phase_modality(b, linked, maps) is None


def test_modality_without_linked_plans_is_none(maps):
    assert rules.phase_modality(bundle_of(), [], maps) is None


def test_modality_uses_the_plan_stage_function_incl_machine_override_and_brachy(maps):
    b, linked = _linked(({}, dict(machine="Y-90", key=9)), ({}, dict(machine="Y-90", key=9)))
    assert rules.phase_modality(b, linked, maps) == "RADPHARM"
    b, linked = _linked(({}, {}), ({}, dict(machine="Y-90", key=9)))
    assert rules.phase_modality(b, linked, maps) is None
    b, linked = _linked(({}, dict(rtype="P")))
    assert rules.phase_modality(b, linked, maps) == "Proton"
    plans = [plan(ctr_plan_setup_ser=1, treatment_type="Brachy")]
    b = bundle_of(plans, [rrec(100, 1)], brachy=[BrachyRecord(1, "Ir-192", 1)])
    assert rules.phase_modality(b, rules.linked_plans(b, rx(100)), maps) == rules.plan_modality(
        plans[0], b.records_of(plans[0]), b.brachy_of(plans[0]), maps) == "HDR"


def test_technique_shared_by_ebrt_plans(maps):
    b, linked = _linked(({"rt_treatment_technique": "ARC VMAT"}, {}), ({"rt_treatment_technique": "SRS VMAT"}, {}))
    got = rules.phase_technique(b, linked, rx(100, technique="IMRT"), maps)
    assert (got.technique, got.rx_unmapped) == ("VMAT", False)


def test_technique_differing_plans_fall_back_to_the_rx_map(maps):
    b, linked = _linked(({"rt_treatment_technique": "ARC VMAT"}, {}), ({"rt_treatment_technique": "STATIC IMRT"}, {}))
    got = rules.phase_technique(b, linked, rx(100, technique="3D Conformal"), maps)
    assert (got.technique, got.rx_unmapped) == ("3D", False)


def test_technique_null_plan_breaks_sharing(maps):
    b, linked = _linked(({"rt_treatment_technique": "ARC VMAT"}, {}), ({"rt_treatment_technique": "Mixed"}, {}))
    got = rules.phase_technique(b, linked, rx(100, technique="IMRT"), maps)
    assert got.technique == "IMRT"


def test_technique_without_plans_uses_the_rx_map(maps):
    got = rules.phase_technique(bundle_of(), [], rx(100, technique=" imrt "), maps)
    assert (got.technique, got.rx_unmapped) == ("IMRT", False)
    for label, out in (("conformal", "3D"), ("AP:PA", "2D"), ("2D Conformal", "2D")):
        assert rules.phase_technique(bundle_of(), [], rx(100, technique=label), maps).technique == out


def test_brachy_and_radpharm_plans_take_no_part_in_the_technique(maps):
    plans = [plan(ctr_plan_setup_ser=1, rt_treatment_technique="ARC VMAT"),
             plan(ctr_plan_setup_ser=2, treatment_type="Brachy", rt_treatment_technique="STATIC"),
             plan(ctr_plan_setup_ser=3, rt_treatment_technique="STATIC")]
    records = [rrec(100, 1), rrec(100, 2), rrec(100, 3, machine="Y-90", key=9)]
    b = bundle_of(plans, records)
    got = rules.phase_technique(b, rules.linked_plans(b, rx(100)), rx(100, technique="IMRT"), maps)
    assert got.technique == "VMAT"


def test_only_brachy_or_radpharm_plans_fall_back_to_the_rx_map(maps):
    plans = [plan(ctr_plan_setup_ser=1, treatment_type="Brachy")]
    b = bundle_of(plans, [rrec(100, 1)])
    got = rules.phase_technique(b, rules.linked_plans(b, rx(100)), rx(100, technique="IMRT"), maps)
    assert got.technique == "IMRT"


def test_technique_machine_override_is_the_plan_stage_result(maps):
    b, linked = _linked(({"rt_treatment_technique": "STATIC"}, dict(machine="Mobetron", key=6)))
    got = rules.phase_technique(b, linked, rx(100, technique="IMRT"), maps)
    assert got.technique == "IORT"


def test_rx_label_on_the_map_with_null_output_is_not_unmapped(maps):
    got = rules.phase_technique(bundle_of(), [], rx(100, technique="Stereotactic"), maps)
    assert (got.technique, got.rx_unmapped) == (None, False)
    got = rules.phase_technique(bundle_of(), [], rx(100, technique="TANGENTS"), maps)
    assert (got.technique, got.rx_unmapped) == (None, False)


def test_rx_label_off_the_map_is_unmapped(maps):
    got = rules.phase_technique(bundle_of(), [], rx(100, technique="SYNTHETIC_TECH"), maps)
    assert (got.technique, got.rx_unmapped) == (None, True)


@pytest.mark.parametrize("label", [None, "", "   "])
def test_blank_rx_label_is_not_unmapped(maps, label):
    got = rules.phase_technique(bundle_of(), [], rx(100, technique=label), maps)
    assert (got.technique, got.rx_unmapped) == (None, False)


def test_unmapped_not_reported_when_the_plans_give_the_technique(maps):
    b, linked = _linked(({"rt_treatment_technique": "ARC VMAT"}, {}))
    got = rules.phase_technique(b, linked, rx(100, technique="SYNTHETIC_TECH"), maps)
    assert (got.technique, got.rx_unmapped) == ("VMAT", False)


def test_unmapped_reported_when_plans_disagree_and_rx_label_is_off_the_map(maps):
    b, linked = _linked(({"rt_treatment_technique": "ARC VMAT"}, {}), ({"rt_treatment_technique": "STATIC"}, {}))
    got = rules.phase_technique(b, linked, rx(100, technique="SYNTHETIC_TECH"), maps)
    assert (got.technique, got.rx_unmapped) == (None, True)
