"""The required-column check (spec 2026-12-04-aria-load.md 7.2): every NOT NULL column of a table the loader writes
must have a non-null source in ``aria_load.rows``. The ColumnSpecs come from ``O3DataModel`` the way the DDL builds
them; the negative cases revert each rule-6 relaxation and expect the check to fail."""
from __future__ import annotations

import copy
import sys
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from api.data_model import O3DataModel
from aria_load import rows
from aria_load.maps import load_maps
from aria_load.models import (
    BrachyRecord,
    CourseRecord,
    PatientBundle,
    PatientRecord,
    PlanRecord,
    PrescriptionAnatomyRecord,
    PrescriptionRecord,
    TreatmentRecord,
)
from aria_load.rows import RowSchema
from helpers.enums import SupportedSQLServers
from sql.column_spec import render_column
from sql.dialects import get_dialect

ROOT = Path(__file__).resolve().parent.parent.parent
FIXED_SCHEMA = ROOT / "src" / "Resources" / "O3_20261106_Fixed.json"

sys.path.insert(0, str(ROOT / "tools"))
import fix_o3_schema as fx  # noqa: E402

RELAXED_ON_WRITTEN_TABLES = [(ke, attr) for ke, attr, _name, _why in fx.NULLABLE_RELAXATIONS
                             if ke in rows.WRITTEN_TABLES]
RELAXED_ELSEWHERE = [(ke, attr) for ke, attr, _name, _why in fx.NULLABLE_RELAXATIONS
                     if ke not in rows.WRITTEN_TABLES]


@pytest.fixture(scope="module")
def model():
    return O3DataModel(str(FIXED_SCHEMA))


@pytest.fixture(scope="module")
def schema(model):
    return RowSchema(model)


def _model_without_relaxation(model: O3DataModel, key_element: str, attribute: str) -> O3DataModel:
    """The Fixed schema with one rule-6 relaxation reverted (AllowNullValues back to No)."""
    data = copy.deepcopy(model.json_obj)
    hits = [a for ke in data if ke["keyelementdetail"]["StringCode"] == key_element
            for a in ke["list_attributes"] if a["StringCode"] == attribute]
    assert len(hits) == 1
    assert hits[0]["AllowNullValues"] == "Yes"
    hits[0]["AllowNullValues"] = "No"
    return O3DataModel.from_dict(data)


def test_the_loader_writes_exactly_the_stage_one_and_prescription_tables():
    assert rows.WRITTEN_TABLES == (
        "Patient", "PatientInformation", "RTCourse", "RTTreatedPlan",
        "RTTreatedPlanDetailsXRT", "RTTreatedPlanDetailsBrachytherapy", "RTTreatedPlanTargetDose",
        "RTPrescription", "RTPhase", "RTPrescriptionTargetDose", "RTPhaseTargetDose")


def test_every_relaxation_is_on_a_written_table():
    """RTPhase Technique and Modality are on written tables now, so no relaxation is irrelevant to the loader."""
    assert len(RELAXED_ON_WRITTEN_TABLES) == 21
    assert RELAXED_ELSEWHERE == []
    assert {ke for ke, _ in RELAXED_ON_WRITTEN_TABLES} >= {"RTPhase"}


def test_column_specs_are_the_ones_the_ddl_renders(model, schema):
    """The check reads the same ColumnSpecs the CREATE TABLE text is rendered from."""
    from api.workflow import create_tables

    ddl = create_tables(model, SupportedSQLServers.MSSQL, True)
    dialect = get_dialect(SupportedSQLServers.MSSQL)
    for table in rows.WRITTEN_TABLES:
        text = ddl[model.key_elements_by_string_code[table].key_element_name]
        specs = schema.specs(table)
        assert specs
        lines = {line.strip().rstrip(",") for line in text.splitlines()}
        for spec in specs:
            rendered = render_column(spec, dialect)
            # exact line, not a substring ("Name varchar(max) NULL" is inside a longer column's line)
            assert rendered in lines, (table, spec.name)
        assert f"{schema.identity_column(table)} INT IDENTITY" in text


def test_clean_and_unclean_models_give_the_same_row_schema(model):
    """The loader targets DDL built with --clean; the written tables' columns must not depend on cleaning."""
    clean = RowSchema(O3DataModel(str(FIXED_SCHEMA), clean=True))
    plain = RowSchema(model)
    for table in rows.WRITTEN_TABLES:
        assert [(s.name, s.sql_type, s.nullable) for s in clean.specs(table)] == [
            (s.name, s.sql_type, s.nullable) for s in plain.specs(table)], table


def test_every_not_null_column_has_a_non_null_source(schema):
    assert rows.required_column_gaps(schema) == []


def test_the_not_null_columns_the_check_relies_on(schema):
    """Pin the NOT NULL columns of the written tables (parent FK columns excluded), so a schema change shows here."""
    required = {table: sorted(schema.required_columns(table)) for table in rows.WRITTEN_TABLES}
    assert required == {
        "Patient": ["MRN", "PatIDS"],
        "PatientInformation": ["DateOfRecord"],
        "RTCourse": ["DateOfRecord", "NSessionsInCourse"],
        "RTTreatedPlan": ["IsPlanRepCumulativeCourse", "IsPlanRepCumulativePhase", "IsPlanSum",
                          "NFractionsDelivered", "Name"],
        "RTTreatedPlanDetailsXRT": [],
        "RTTreatedPlanDetailsBrachytherapy": [],
        "RTTreatedPlanTargetDose": ["DoseUnitId", "VolumeDose", "VolumeName"],
        "RTPrescription": ["DateOfRecord", "NTxSessions", "Name"],
        "RTPhase": ["DateOfRecord", "Name", "NumberOfFractions"],
        "RTPrescriptionTargetDose": [],
        "RTPhaseTargetDose": ["DoseUnitId", "VolumeDose", "VolumeName"],
    }


@pytest.mark.parametrize("key_element, attribute", RELAXED_ON_WRITTEN_TABLES)
def test_reverting_a_rule_6_relaxation_fails_the_check(model, key_element, attribute):
    """Without rule 6 the column is NOT NULL again, and the loader can not always fill it."""
    reverted = RowSchema(_model_without_relaxation(model, key_element, attribute))
    column = reverted.column(key_element, attribute)
    gaps = rows.required_column_gaps(reverted)
    assert (key_element, column) in gaps
    assert len(gaps) == 1


def test_a_relaxation_on_a_table_the_loader_does_not_write_is_irrelevant():
    """No relaxation is left on a table the loader does not write (the parametrised check has no cases)."""
    assert RELAXED_ELSEWHERE == []


def test_a_source_dropped_from_rows_fails_the_check(schema):
    sources = {t: tuple(c) for t, c in rows.NON_NULL_SOURCES.items()}
    sources["Patient"] = tuple(c for c in sources["Patient"] if c != "Patient_MRN")
    assert rows.required_column_gaps(schema, sources) == [("Patient", "MRN")]


# --------------------------------------------------------------- the declared sources really are non-null

def _complete_bundle() -> PatientBundle:
    t0 = datetime(2026, 3, 2, 8, 0)

    def rec(plan, rtype="X"):
        return TreatmentRecord(
            ctr_plan_setup_ser=plan, record_time=t0, record_status="Treated", treatment_delivery_type="TREATMENT",
            radiation_type=rtype, nominal_energy=Decimal(6000), fraction_number=1, dim_actual_machine_id=7,
            actual_machine_id="TB_SD_2022", machine_hospital_name="OSUCCC - James",
            ctr_prescription_ser=31 if plan == 11 else None)

    patient = PatientRecord(
        dim_patient_id=1, ctr_patient_ser=101, patient_id="SYNTHETIC_MRN", date_of_birth=date(2000, 1, 1),
        hstry_datetime=datetime(2026, 3, 1))
    plans = (
        PlanRecord(ctr_plan_setup_ser=11, ctr_course_ser=21, plan_setup_id="SYNTHETIC_PLAN", plan_uid="FAKE_UID",
                   treatment_type="Linac", volume_id="SYNTHETIC_PTV", primary_ref_point_planned=Decimal(30),
                   no_fractions=10, no_fractions_treated=10),
        PlanRecord(ctr_plan_setup_ser=12, ctr_course_ser=21, plan_setup_id="SYNTHETIC_BRACHY", plan_uid="FAKE_UID_2",
                   treatment_type="Brachy"))
    prescription = PrescriptionRecord(
        dim_prescription_id=41, ctr_prescription_ser=31, ctr_course_sers=(21,), prescription_name="SYNTHETIC_RX",
        status="Approved", number_of_fractions=10, technique="IMRT", approved_on=datetime(2026, 3, 1, 9, 0))
    anatomy = PrescriptionAnatomyRecord(
        ctr_prescription_ser=31, ctr_prescription_anatomy_ser=51, ctr_prescription_anatomy_item_ser=61,
        anatomy_role=2, anatomy_name="SYNTHETIC_PTV", item_type="TOTAL DOSE", item_value="30", item_value_unit="Gy")
    return PatientBundle(patient, (CourseRecord(ctr_course_ser=21, course_id="SYNTHETIC_COURSE"),), plans,
                         (rec(11), rec(12, None)), (BrachyRecord(12, "Ir-192", 1),),
                         prescriptions=(prescription,), anatomies=(anatomy,))


def test_declared_non_null_sources_are_non_null_in_built_rows(schema):
    built = rows.build_bundle_rows(_complete_bundle(), load_maps(), schema)
    assert {r.table for r in built} == set(rows.WRITTEN_TABLES)
    for r in built:
        values = {**r.owned, **r.shared}
        for code in rows.NON_NULL_SOURCES[r.table]:
            assert values[schema.column(r.table, code)] is not None, (r.table, code)
        assert rows.missing_required_values(r, schema) == ()
