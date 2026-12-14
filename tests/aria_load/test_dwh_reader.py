"""Tests for the DWH reader (spec 2026-12-04-aria-load.md, 3, 4, 7.3, 8). Mocked cursors, synthetic data only."""
from __future__ import annotations

import csv
import dataclasses
import inspect
import re
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from aria_load import dwh_reader, queries
from aria_load.dwh_reader import Cohort, DwhReader, DwhReadError, ExcludedPatient, ExclusionSummary
from aria_load.exclusions import Exclusions
from aria_load.models import BillingDay
from aria_load.patient_class import (
    EXCLUDING_RULE_LABELS,
    load_patient_class_rules,
)

SCHEMA_COLUMNS = Path(__file__).resolve().parents[2] / "docs" / "resources" / "schema_columns.csv"
ALIASES = {
    "p": "DimPatient", "fp": "FactPatient", "loc": "DimLocation", "gl": "DimLookup", "rl": "DimLookup",
    "il": "DimLookup", "ds": "DimLookup", "c": "DimCourse", "s": "DimDxSite", "cd": "FactCourseDiagnosis", "dd": "DimDiagnosisCode",
    "pl": "DimPlan", "th": "FactTreatmentHistory", "pm": "DimMachine", "m": "DimMachine",
    "b": "FactBrachyTreatment", "fab": "FactActivityBilling", "pc": "DimProcedureCode", "r": "DimResource",
    "rdh": "DimResourceDepartmentHospital", "hd": "DimHospitalDepartment",
    "ao": "DimAddOn", "fpp": "FactPatientPrescription", "rx": "DimPrescription", "a": "DimPrescriptionAnatomy",
}
DERIVED_ALIASES = {"link", "bd", "dx", "rch"}
T0 = datetime(2026, 3, 2, 8, 0)


# ------------------------------------------------------------------------------------------ fake connection
def _kind(sql: str) -> str:
    if sql.startswith("SELECT DISTINCT c.DimPatientID, c.ctrCourseSer, rx."):
        return "prescriptions"
    if sql.startswith("SELECT DISTINCT rch.DimPatientID, a."):
        return "anatomy"
    if "gl.LookupDescriptionENU" in sql:
        return "patients"
    if "il.LookupDescriptionENU" in sql:
        return "courses"
    if "link.ctrPrescriptionSer" in sql:
        return "plans"
    if "FROM DWH.FactTreatmentHistory th\nJOIN" in sql:
        return "records"
    if "FROM DWH.FactBrachyTreatment b" in sql:
        return "brachy"
    if "FROM DWH.FactActivityBilling fab" in sql:
        return "billing"
    if "MIN(hd.HospitalName)" in sql:
        return "machines"
    if sql.startswith("SELECT p.DimPatientID, p.ctrPatientSer, ") and "\nFROM DWH.DimPatient p\nWHERE ISNULL(" in sql:
        return "cohort"
    raise AssertionError("unknown query")


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self.rows: list = []
        self.closed = False

    def execute(self, sql, params=()):
        self.conn.executed.append((sql, tuple(params)))
        self.rows = self.conn.respond(_kind(sql), sql, tuple(params))
        return self

    def fetchall(self):
        return self.rows

    def close(self):
        self.closed = True
        self.conn.closed_cursors += 1


class FakeConnection:
    """Answers by query kind: ``responses[kind]`` is a list of rows or a callable (sql, params) -> rows."""

    def __init__(self, **responses):
        self.responses = responses
        self.executed: list[tuple[str, tuple]] = []
        self.cursors = 0
        self.closed_cursors = 0

    def cursor(self):
        self.cursors += 1
        return FakeCursor(self)

    def respond(self, kind, sql, params):
        value = self.responses.get(kind, [])
        return value(sql, params) if callable(value) else value

    def of(self, kind):
        return [(s, p) for s, p in self.executed if _kind(s) == kind]


def patient_row(pid=101, ser=5001, mrn="SYNTHETIC_MRN_A", **kw):
    base = dict(dob=datetime(1960, 5, 4), death=None, status="Alive", cause=None, lang="English", trial="No",
                hstry=T0, gender="Male", race="White", postal="43210")
    base.update(kw)
    return (pid, ser, mrn, base["dob"], base["death"], base["status"], base["cause"], base["lang"], base["trial"],
            base["hstry"], base["gender"], base["race"], base["postal"])


def course_row(pid=101, ser=7001, cid="SYNTHETIC_COURSE", intent="Curative", site="Brain", icd="C71.1", scheme=20):
    return (pid, ser, cid, intent, site, icd, scheme)


def plan_row(pid=101, ser=9001, course=7001, **kw):
    base = dict(sid="SYNTHETIC_PLAN", uid="1.2.SYNTHETIC", intent="CURATIVE", ttype="Linac", tech="", rtt="STATIC",
                emode="6X", vol="PTV", dose=24.0, nfx=3, nfx_t=3, orient="HFS", hstry=T0, pmach=301, rx=8001)
    base.update(kw)
    return (pid, ser, course, base["sid"], base["uid"], base["intent"], base["ttype"], base["tech"], base["rtt"],
            base["emode"], base["vol"], base["dose"], base["nfx"], base["nfx_t"], base["orient"], base["hstry"],
            base["pmach"], base["rx"])


def record_row(pid=101, plan=9001, t=T0, status="Treated", dtype="TREATMENT", rtype="X", energy=6000.0, fx=1,
               mach=301, fff=0, rx=None):
    return (pid, plan, t, status, dtype, rtype, energy, fx, mach, fff, rx)


def prescription_row(pid=101, course=7001, rx_id=5001, ser=8001, name="SYNTHETIC_RX", status="Approved", nfx=10,
                     tech="IMRT", approved=T0):
    return (pid, course, rx_id, ser, name, status, nfx, tech, approved)


def anatomy_row(pid=101, ser=8001, anatomy=6001, item=6101, role=2, name="SYNTHETIC_PTV", item_type="TOTAL DOSE",
                value="30", unit="Gy"):
    return (pid, ser, anatomy, item, role, name, item_type, value, unit)


MACHINE_ROWS = [(301, "TB_SD_2022", "SYNTHETIC_HOSPITAL"), (302, "NA", None)]


RULES = load_patient_class_rules()
REAL_LAST, REAL_FIRST = "Hartwell", "Fionn"   # a plain name that passes the person-style test (the rule tests use it)


def mrn_for(pid: int) -> str:
    """A valid-MRN-shaped ID built at runtime (9 digits, first 9, second 0-8), so no such literal is committed."""
    return "9" + f"{pid % 10 ** 8:08d}"


def cohort_row(pid, mrn=None, last="", first="", ptype="Real Patient", user="SYNTHETIC_USER", ser=None):
    """One cohort row of the seven columns. The defaults (SYNTHETIC_ ID, no names) classify as qa, R10."""
    return (pid, 5000 + pid if ser is None else ser, f"SYNTHETIC_MRN_{pid}" if mrn is None else mrn, last, first,
            ptype, user)


def real_row(pid, **kw):
    """A row the rules load (R4: valid MRN, plain name)."""
    kw.setdefault("mrn", mrn_for(pid))
    kw.setdefault("last", REAL_LAST)
    kw.setdefault("first", REAL_FIRST)
    return cohort_row(pid, **kw)


def archived_row(pid, **kw):
    """A row the rules exclude as archived (R2a: DeletedPatient with a person-style name)."""
    kw.setdefault("last", REAL_LAST)
    kw.setdefault("first", REAL_FIRST)
    kw.setdefault("ptype", "DeletedPatient")
    return cohort_row(pid, **kw)


def reader_for(conn, chunk=1000):
    return DwhReader(conn, chunk_size=chunk)


def select(conn, **kw):
    """``select_cohort`` with the committed rules unless a test passes its own."""
    kw.setdefault("rules", RULES)
    return reader_for(conn).select_cohort(**kw)


# ------------------------------------------------------------------------------------------- SQL structure
def _all_sql() -> dict[str, str]:
    ids = (1, 2)
    return {
        "cohort": queries.cohort_query(ids=ids, mrns=("X",), since_cutoff=T0)[0],
        "patients": queries.patients_query(2),
        "courses": queries.courses_query(2),
        "plans": queries.plans_query(2),
        "records": queries.treatment_records_query(2),
        "brachy": queries.brachy_records_query(2),
        "billing": queries.billing_query(2),
        "machines": queries.machines_query(2),
        "prescriptions": queries.prescriptions_query(2),
        "anatomy": queries.prescription_anatomy_query(2),
    }


def _column_refs(sql: str) -> set[tuple[str, str]]:
    """(table, column) pairs of every ``alias.Column`` reference of a query; aliases come from ALIASES."""
    stripped = re.sub(r"'[^']*'", "''", sql)
    refs = set()
    for alias, column in re.findall(r"\b([a-z]+)\.([A-Za-z_][A-Za-z0-9_]*)\b", stripped):
        if alias in DERIVED_ALIASES or alias == "dwh":
            continue
        assert alias in ALIASES, f"unknown alias {alias!r}"
        refs.add((ALIASES[alias], column))
    return refs


class TestColumnsConstant:
    def test_every_table_in_the_sql_is_declared_with_its_alias(self):
        for sql in _all_sql().values():
            for table, alias in re.findall(r"(?:FROM|JOIN) DWH\.(\w+) (\w+)", sql):
                assert ALIASES[alias] == table, (table, alias)

    def test_dwh_columns_equals_the_columns_the_queries_read(self):
        used: dict[str, set[str]] = {}
        for sql in _all_sql().values():
            for table, column in _column_refs(sql):
                used.setdefault(table, set()).add(column)
        declared = {t: set(c) for t, c in queries.DWH_COLUMNS.items()}
        assert used == declared

    def test_every_declared_column_exists_in_the_dwh_schema_export(self):
        with SCHEMA_COLUMNS.open(encoding="utf-8-sig", newline="") as handle:
            schema = {(r["TableName"], r["ColumnName"]) for r in csv.DictReader(handle) if r["SchemaName"] == "DWH"}
        missing = [(t, c) for t, cols in queries.DWH_COLUMNS.items() for c in cols if (t, c) not in schema]
        assert missing == []

    def test_columns_have_no_duplicates(self):
        for cols in queries.DWH_COLUMNS.values():
            assert len(cols) == len(set(cols))


class TestSqlText:
    def test_patient_joins_use_dim_patient_id_never_the_serial(self):
        for name, sql in _all_sql().items():
            for condition in re.findall(r"\bON\b([^\n]*)", sql):
                assert "ctrPatientSer" not in condition, name
            assert not re.search(r"=\s*\w+\.ctrPatientSer|ctrPatientSer\s*=", sql), name
        assert "fp.DimPatientID = p.DimPatientID" in queries.patients_query(1)
        assert "c.DimPatientID IN" in queries.courses_query(1)
        assert "fab.DimPatientID IN" in queries.billing_query(1)

    def test_cohort_is_ro_on_own_id_not_test_patient_not_placeholder(self):
        sql = queries.cohort_query()[0]
        assert "fp.DimPatientID = p.DimPatientID AND fp.MOROIndicator = 'RO'" in sql
        assert "ISNULL(p.IsMOTestPatient, 0) <> 1" in sql
        assert "NOT IN ('', 'NA')" in sql
        assert "ORDER BY p.DimPatientID" in sql
        assert "RO'" in queries.patients_query(1)  # demographics come from the RO FactPatient row

    def test_placeholder_course_and_plan_are_excluded_everywhere(self):
        for name in ("courses", "plans", "records", "brachy"):
            sql = _all_sql()[name]
            assert "c.CourseId <> 'NA'" in sql, name
        for name in ("plans", "records", "brachy"):
            assert "pl.PlanSetupId <> 'NA'" in _all_sql()[name], name

    def test_treated_plans_exclude_the_non_clinical_intents(self):
        for name in ("cohort", "courses", "plans", "records", "brachy"):
            sql = _all_sql()[name]
            assert "NOT IN ('VERIFICATION', 'MACHINE_QA', 'SERVICE')" in sql, name

    def test_delivered_record_predicate(self):
        predicate = "th.TreatmentRecordDateTime IS NOT NULL AND th.RecordStatus IN ('Treated', 'Pt. Treated')"
        for name in ("cohort", "courses", "plans", "records", "brachy"):
            assert predicate in _all_sql()[name], name
        # an Active status is never a delivered one; the only use of the word is the diagnosis status ordering,
        # so strip exactly that clause from the courses query and Active must be absent from every query
        active_order = "ORDER BY CASE WHEN LTRIM(RTRIM(ds.LookupDescriptionENU)) = 'Active' THEN 0 ELSE 1 END"
        all_sql = _all_sql()
        assert all_sql["courses"].count(active_order) == 1
        all_sql["courses"] = all_sql["courses"].replace(active_order, "")
        for name, sql in all_sql.items():
            assert "Active" not in sql, name
        assert "th.RecordStatus IN ('Treated', 'Pt. Treated')" in queries.courses_query(1)

    def test_brachy_rows_are_of_brachy_plans(self):
        assert "pl.TreatmentType = 'Brachy'" in queries.brachy_records_query(1)
        sql = queries.brachy_records_query(1)
        assert "SourceIsotopeName" in sql and "DeliveredNumberOfPulses" in sql

    def test_billing_codes_match_procedure_code_then_billing_code(self):
        sql = queries.billing_query(1)
        assert "('77371', '77372', '77373', 'G0173', 'G0251')" in sql
        assert "COALESCE(NULLIF(LTRIM(RTRIM(pc.ProcedureCode)), ''), LTRIM(RTRIM(pc.ProcedureBillingCode)))" in sql
        assert "CAST(fab.FromDateOfService AS date)" in sql
        assert "GROUP BY bd.DimPatientID, bd.ServiceDate" in sql

    def test_machine_hospital_goes_through_resource_and_department(self):
        sql = queries.machines_query(1)
        assert "r.ctrResourceSer = m.ctrResourceSer" in sql
        assert "rdh.DimResourceID = r.DimResourceID" in sql
        assert "hd.DimHospitalDepartmentID = rdh.DimHospitalDepartmentID" in sql

    def test_course_reads_site_intent_and_primary_diagnosis(self):
        sql = queries.courses_query(1)
        assert "s.SiteDescENU" in sql and "il.LookupDescriptionENU" in sql
        assert "cd.IsPrimary = 1" in sql
        assert "dd.DiagnosisCode, dd.DiagnosisCodeClsSchemeId" in sql

    def test_plan_and_record_fields_the_rules_need(self):
        plans = queries.plans_query(1)
        for column in ("EnergyMode", "VolumeId", "PrimaryRefPointPlanned", "NoFractions", "NoFractionsTreated",
                       "TreatmentOrientation", "ctrPrescriptionSer", "DimPlanMachineID"):
            assert column in plans, column
        records = queries.treatment_records_query(1)
        for column in ("NominalEnergy", "RadiationType", "FractionNumber", "TreatmentDeliveryType", "RecordStatus"):
            assert column in records, column
        assert "PostalCode" in queries.patients_query(1) and "fp.DimLocationID" in queries.patients_query(1)
        assert "ClinicalTrial" in queries.patients_query(1) and "PatientLanguage" in queries.patients_query(1)

    def test_the_fluence_column_is_one_subquery_over_the_actual_addon_slots(self):
        sql = queries.treatment_records_query(1)
        slots = ", ".join(f"th.DimActualAddOnID{n}" for n in range(1, 11))
        assert "FROM DWH.DimAddOn ao WHERE ao.DimAddOnID IN (" + slots + ")" in sql
        assert "UPPER(LTRIM(RTRIM(ao.AddOnType))) = 'PRIMARYFLUENCEMODE'" in sql
        assert "UPPER(LTRIM(RTRIM(ao.AddOnId))) = 'FFF' THEN 2 ELSE 1 END" in sql  # FFF is 2, other fluence 1
        assert "ISNULL((SELECT MAX(" in sql and ", 0)" in sql                # no add-on at all: 0
        assert "COALESCE" not in sql and "ELSE 0 END" not in sql
        assert sql.count("DWH.DimAddOn ") == 1 and sql.count("SELECT MAX(") == 1
        assert "DimPlannedAddOnID" not in sql
        assert sql.count("PRIMARYFLUENCEMODE") == 1 and sql.count("'FFF'") == 1
        assert (queries.FLUENCE_ADDON_TYPE, queries.FLUENCE_ADDON_FFF) == ("PrimaryFluenceMode", "FFF")

    def test_every_fluence_code_comparison_is_upper_cased(self):
        """A code compared as written would follow the DWH collation: a lowercase 'fff' on a case-sensitive DWH
        would become 'other' and veto an EnergyMode FFF (PR #191 review)."""
        import re
        sql = queries.treatment_records_query(1)
        fluence = sql[sql.index("ISNULL((SELECT MAX("):sql.index("FROM DWH.FactTreatmentHistory")]
        compared = re.findall(r"(\S+)\s*=\s*'", fluence)
        assert len(compared) == 2, compared
        assert all(c.startswith("UPPER(") for c in compared), compared
        assert all(lit == lit.upper() for lit in re.findall(r"=\s*'([^']*)'", fluence))

    def test_dwh_columns_list_the_addon_table_and_slots(self):
        assert queries.DWH_COLUMNS["DimAddOn"] == ("DimAddOnID", "AddOnType", "AddOnId")
        slots = [f"DimActualAddOnID{n}" for n in range(1, 11)]
        assert set(slots) <= set(queries.DWH_COLUMNS["FactTreatmentHistory"])

    def test_markers_match_parameter_counts(self):
        sql, params = queries.cohort_query(ids=(1, 2), mrns=("A", "B", "C"), since_cutoff=T0)
        assert sql.count("?") == len(params) == 2 + 3 + 4
        assert params[:2] == (1, 2)

    def test_cohort_query_takes_no_limit_and_has_no_top(self):
        with pytest.raises(TypeError):
            queries.cohort_query(limit=3)
        for kwargs in ({}, {"ids": (1,)}, {"mrns": ("A",)}, {"since_cutoff": T0}):
            assert "TOP" not in queries.cohort_query(**kwargs)[0], kwargs

    def test_empty_in_list_is_rejected(self):
        with pytest.raises(ValueError):
            queries.marks(0)


# ------------------------------------------------------------------------------------------- parameters
class TestParameters:
    def test_no_input_value_is_formatted_into_any_sql(self):
        ids = [918273645, 918273646]
        mrns = ["SYNTHETIC_MRN_X1", "SYNTHETIC_MRN_X2"]
        conn = FakeConnection(
            cohort=[real_row(i) for i in ids],
            patients=[patient_row(918273645), patient_row(918273646, 5002, "SYNTHETIC_MRN_X2")],
        )
        reader = reader_for(conn)
        cohort = reader.select_cohort(limit=4177, since=date(2031, 5, 6), mrns=mrns, rules=RULES)
        list(reader.read_bundles(ids))
        list(reader.select_cohort(limit=4177, since=date(2031, 5, 6), rules=RULES).dim_patient_ids)
        assert cohort.dim_patient_ids
        for sql, params in conn.executed:
            assert sql.count("?") == len(params)
            for value in params:
                assert str(value) not in sql, "a parameter value appears in the SQL text"
        assert any(m in {p for _, params in conn.executed for p in params} for m in mrns)

    def test_every_chunk_query_carries_only_the_chunk_ids(self):
        conn = FakeConnection(patients=lambda s, p: [patient_row(i, i) for i in p])
        ids = list(range(1, 11))
        list(reader_for(conn, chunk=4).read_bundles(ids))
        for kind in ("patients", "courses", "plans", "records", "brachy", "billing", "prescriptions", "anatomy"):
            assert [p for _, p in conn.of(kind)] == [(1, 2, 3, 4), (5, 6, 7, 8), (9, 10)], kind

    def test_cursors_are_closed(self):
        conn = FakeConnection(patients=[patient_row()])
        list(reader_for(conn).read_bundles([101]))
        assert conn.cursors == conn.closed_cursors > 0


class TestChunking:
    def test_five_thousand_patients_stay_under_the_parameter_limit(self):
        conn = FakeConnection()
        ids = list(range(1, 5001))
        assert list(reader_for(conn, chunk=dwh_reader.MAX_CHUNK_SIZE).read_bundles(ids)) == []
        assert all(len(p) < 2100 for _, p in conn.executed)
        seen = [i for _, p in conn.of("patients") for i in p]
        assert seen == ids

    def test_default_chunk_is_well_under_the_limit(self):
        assert dwh_reader.DEFAULT_CHUNK_SIZE < 2100
        conn = FakeConnection()
        list(DwhReader(conn).read_bundles(range(1, 2501)))
        assert max(len(p) for _, p in conn.executed) == dwh_reader.DEFAULT_CHUNK_SIZE

    def test_chunk_size_out_of_range_is_rejected(self):
        for bad in (0, -1, dwh_reader.MAX_CHUNK_SIZE + 1):
            with pytest.raises(ValueError):
                DwhReader(FakeConnection(), chunk_size=bad)

    def test_mrn_lookups_are_chunked_too(self):
        conn = FakeConnection()
        mrns = [f"SYNTHETIC_MRN_{i}" for i in range(4500)]
        reader_for(conn, chunk=2000).select_cohort(mrns=mrns, rules=RULES)
        sizes = [len(p) for _, p in conn.of("cohort")]
        assert sizes == [2000, 2000, 500]
        assert max(sizes) < 2100

    def test_a_statement_over_the_limit_is_refused_before_it_runs(self):
        reader = reader_for(FakeConnection())
        with pytest.raises(ValueError):
            reader._fetch("x", "SELECT ?", [0] * 2101)


# ------------------------------------------------------------------------------------------ cohort options
class TestCohort:
    def test_default_is_the_whole_cohort_ordered_by_id(self):
        conn = FakeConnection(cohort=[real_row(11), real_row(12), real_row(15)])
        cohort = select(conn)
        assert (cohort.dim_patient_ids, cohort.unknown_mrn_count, cohort.excluded) == ((11, 12, 15), 0, ())
        (sql, params), = conn.of("cohort")
        assert params == () and "TOP" not in sql and sql.rstrip().endswith("ORDER BY p.DimPatientID")

    def test_the_cohort_select_returns_the_seven_cohort_columns(self):
        conn = FakeConnection(cohort=[real_row(11)])
        select(conn)
        (sql, _), = conn.of("cohort")
        assert sql.split("\nFROM ", 1)[0] == "SELECT " + ", ".join(f"p.{c}" for c in queries.COHORT_COLUMNS)

    def test_limit_is_not_sent_to_sql(self):
        conn = FakeConnection(cohort=[real_row(11), real_row(12)])
        cohort = select(conn, limit=2)
        (sql, params), = conn.of("cohort")
        assert "TOP" not in sql and params == () and cohort.dim_patient_ids == (11, 12)

    @pytest.mark.parametrize("bad", [0, -3, True, "5", 2.5])
    def test_limit_must_be_a_positive_integer(self, bad):
        with pytest.raises(ValueError):
            select(FakeConnection(), limit=bad)

    def test_since_applies_seven_days_overlap_to_delivery_and_hstry_dates(self):
        conn = FakeConnection(cohort=[real_row(11)])
        select(conn, since=date(2026, 6, 15))
        (sql, params), = conn.of("cohort")
        cutoff = datetime(2026, 6, 8)
        assert params == (cutoff, cutoff, cutoff, cutoff)  # the prescription branch is the fourth, spec 7
        assert "th.TreatmentRecordDateTime >= ?" in sql
        assert "p.HstryDateTime >= ?" in sql
        assert "pl.HstryDateTime >= ?" in sql
        assert "rx.HstryDateTime >= ?" in sql
        assert dwh_reader.since_cutoff(datetime(2026, 6, 15, 13, 30)) == cutoff

    def test_since_without_mrns_is_one_query_and_limit_is_not_a_parameter(self):
        conn = FakeConnection(cohort=[real_row(11)])
        select(conn, since=date(2026, 6, 15), limit=5)
        assert len(conn.of("cohort")) == 1
        assert 5 not in conn.of("cohort")[0][1]

    def test_mrn_file_counts_unknown_mrns_without_echoing_them(self):
        conn = FakeConnection(cohort=[real_row(21), real_row(23)])
        mrns = ["SYNTHETIC_MRN_1", "SYNTHETIC_MRN_2", "SYNTHETIC_MRN_3", "SYNTHETIC_MRN_4"]
        cohort = select(conn, mrns=mrns)
        assert (cohort.dim_patient_ids, cohort.unknown_mrn_count) == ((21, 23), 2)
        assert "SYNTHETIC_MRN" not in repr(cohort)
        (sql, params), = conn.of("cohort")
        assert params == tuple(mrns) and "p.PatientId IN (?, ?, ?, ?)" in sql
        assert "SYNTHETIC_MRN" not in sql

    def test_mrns_are_stripped_deduplicated_and_blanks_skipped(self):
        conn = FakeConnection(cohort=[real_row(21)])
        cohort = select(conn, mrns=[" SYNTHETIC_A ", "synthetic_a", "", "  ", "SYNTHETIC_B"])
        (_, params), = conn.of("cohort")
        assert params == ("SYNTHETIC_A", "SYNTHETIC_B")
        assert cohort.unknown_mrn_count == 1

    def test_one_mrn_on_two_cohort_rows_is_one_found_mrn(self):
        # SYNTHETIC_MRN_B matches two DimPatient rows (two DimPatientIDs); SYNTHETIC_MRN_C matches none
        conn = FakeConnection(cohort=[real_row(21, mrn="SYNTHETIC_MRN_A"), real_row(22, mrn="SYNTHETIC_MRN_B"),
                                      real_row(23, mrn="synthetic_mrn_b ")])
        cohort = select(conn, mrns=["SYNTHETIC_MRN_A", "SYNTHETIC_MRN_B", "SYNTHETIC_MRN_C"])
        assert cohort.unknown_mrn_count == 1

    def test_empty_mrn_list_selects_nobody_without_a_query(self):
        conn = FakeConnection()
        cohort = select(conn, mrns=[])
        assert (cohort.dim_patient_ids, cohort.unknown_mrn_count, cohort.excluded) == ((), 0, ())
        assert cohort.exclusion_summary == ExclusionSummary(
            by_group={"qa": 0, "archived": 0, "unsure": 0},
            by_rule=dict.fromkeys(EXCLUDING_RULE_LABELS, 0),
            excluded_valid_mrn=dict.fromkeys(EXCLUDING_RULE_LABELS, 0),
            overrides={"exclude": 0, "include": 0, "include_unneeded": 0, "not_in_cohort": 0},
            rules_version=RULES.rules_version, override_file=False,
            loaded_by_rule={"R4": 0, "R11": 0, "include": 0})
        assert conn.executed == []

    def test_an_empty_mrn_list_still_counts_override_mrns_as_not_in_cohort(self):
        cohort = select(FakeConnection(), mrns=[], overrides=Exclusions(include=frozenset({"synthetic_x"})))
        assert cohort.exclusion_summary.overrides["not_in_cohort"] == 1
        assert cohort.exclusion_summary.override_file is True

    def test_mrn_and_limit_intersect_after_ordering(self):
        conn = FakeConnection(cohort=[real_row(35), real_row(31), real_row(33)])
        cohort = select(conn, mrns=["SYNTHETIC_1", "SYNTHETIC_2", "SYNTHETIC_3"], limit=2)
        assert cohort.dim_patient_ids == (31, 33)

    def test_mrn_and_since_intersect_and_unknown_ignores_the_window(self):
        def respond(sql, params):
            if "PatientId IN" in sql:
                return [real_row(31), real_row(33), real_row(35)]
            return [real_row(33)] if all(i in (31, 33, 35) for i in params[:3]) else []

        conn = FakeConnection(cohort=respond)
        cohort = select(conn, mrns=["SYNTHETIC_1", "SYNTHETIC_2", "SYNTHETIC_3", "SYNTHETIC_4"],
                        since=date(2026, 6, 15))
        assert (cohort.dim_patient_ids, cohort.unknown_mrn_count) == ((33,), 1)
        stage2 = conn.of("cohort")[1]
        assert stage2[1][:3] == (31, 33, 35) and "p.DimPatientID IN (?, ?, ?)" in stage2[0]

    def test_driver_error_message_never_surfaces(self):
        class SyntheticDriverError(Exception):
            pass

        def boom(sql, params):
            raise SyntheticDriverError("SYNTHETIC_MRN_SECRET value 'SYNTHETIC_MRN_SECRET' could not be converted")

        conn = FakeConnection(cohort=boom)
        with pytest.raises(DwhReadError) as info:
            select(conn, mrns=["SYNTHETIC_MRN_SECRET"])
        text = str(info.value)
        assert "SYNTHETIC" not in text and "SyntheticDriverError" in text and "cohort_mrn" in text
        assert info.value.__cause__ is None and info.value.__context__ is None
        assert conn.cursors == conn.closed_cursors


# ------------------------------------------------------------------------------------ classification (#162)
def _summary(cohort):
    return cohort.exclusion_summary


MIXED_ROWS = [
    real_row(11),                                        # R4 real
    cohort_row(12),                                      # no names: qa, R10
    archived_row(13),                                    # DeletedPatient, person-style: archived, R2a
    real_row(14),                                        # R4 real
    real_row(15, first="Fake"),                          # valid MRN, QA term in the first name: qa, R3
    archived_row(16, mrn=mrn_for(16)),                   # archived, R2a, valid MRN
]


class TestClassification:
    def test_full_mode_returns_only_the_real_patients_and_lists_the_rest(self):
        cohort = select(FakeConnection(cohort=MIXED_ROWS))
        assert cohort.dim_patient_ids == (11, 14)
        assert cohort.excluded == (
            ExcludedPatient("SYNTHETIC_MRN_12", "5012", "qa", "R10", False),
            ExcludedPatient("SYNTHETIC_MRN_13", "5013", "archived", "R2a", False),
            ExcludedPatient(mrn_for(15), "5015", "qa", "R3", True),
            ExcludedPatient(mrn_for(16), "5016", "archived", "R2a", True),
        )

    def test_the_summary_counts_groups_rules_and_valid_mrn_review_aid(self):
        summary = _summary(select(FakeConnection(cohort=MIXED_ROWS)))
        assert summary.by_group == {"qa": 2, "archived": 2, "unsure": 0}
        assert summary.by_rule == {**dict.fromkeys(EXCLUDING_RULE_LABELS, 0), "R10": 1, "R2a": 2, "R3": 1}
        assert summary.excluded_valid_mrn == {**dict.fromkeys(EXCLUDING_RULE_LABELS, 0), "R2a": 1, "R3": 1}
        assert summary.overrides == {"exclude": 0, "include": 0, "include_unneeded": 0, "not_in_cohort": 0}
        assert summary.rules_version == RULES.rules_version == "v5"
        assert summary.override_file is False
        assert summary.loaded_by_rule == {"R4": 2, "R11": 0, "include": 0}

    def test_loaded_by_rule_counts_r11_file_includes_and_skips_file_exclusions(self):
        legacy = "1" + "2" * 8  # a legacy 9-digit ID (not a valid MRN): real at R11 with a person-style name
        rows = [real_row(11), real_row(12), cohort_row(13, mrn=legacy, last=REAL_LAST, first=REAL_FIRST),
                cohort_row(14), real_row(15)]
        lifted = Exclusions(include=frozenset({"synthetic_mrn_14", mrn_for(12).casefold()}),
                            exclude=frozenset({mrn_for(15).casefold()}))
        summary = _summary(select(FakeConnection(cohort=rows), overrides=lifted))
        # 11 R4; 12 R4 (an unneeded include counts under its rule); 13 R11; 14 lifted by the file; 15 file-excluded
        assert summary.loaded_by_rule == {"R4": 2, "R11": 1, "include": 1}
        assert list(summary.loaded_by_rule) == ["R4", "R11", "include"]

    def test_by_group_and_by_rule_keys_are_the_documented_ones(self):
        summary = _summary(select(FakeConnection(cohort=[])))
        assert list(summary.by_group) == ["qa", "archived", "unsure"]
        assert tuple(summary.by_rule) == EXCLUDING_RULE_LABELS == tuple(summary.excluded_valid_mrn)
        assert "R4" not in summary.by_rule and "R11" not in summary.by_rule and "unsure" in summary.by_rule

    def test_ctr_patient_ser_is_kept_as_text_and_the_mrn_is_stripped(self):
        cohort = select(FakeConnection(cohort=[cohort_row(12, mrn="  SYNTHETIC_MRN_12 ", ser=7)]))
        assert cohort.excluded == (ExcludedPatient("SYNTHETIC_MRN_12", "7", "qa", "R10", False),)
        assert isinstance(cohort.excluded[0].ctr_patient_ser, str)

    def test_ctr_patient_ser_key_matches_the_sidecar_form_for_a_decimal_serial(self):
        # PatientSourceKey is str(int(ctrPatientSer)); a driver Decimal must not become '7.0' or 'Decimal(...)'
        from decimal import Decimal
        cohort = select(FakeConnection(cohort=[cohort_row(12, ser=Decimal("7.0"))]))
        assert cohort.excluded[0].ctr_patient_ser == "7"

    def test_null_columns_classify_without_error(self):
        cohort = select(FakeConnection(cohort=[cohort_row(12, last=None, first=None, ptype=None, user=None)]))
        assert [(p.group, p.rule) for p in cohort.excluded] == [("qa", "R10")]

    def test_rows_are_ordered_by_id_and_a_repeated_id_counts_once(self):
        rows = [real_row(35), cohort_row(33), cohort_row(31), real_row(34), cohort_row(33)]
        cohort = select(FakeConnection(cohort=rows))
        assert cohort.dim_patient_ids == (34, 35)
        assert [p.ctr_patient_ser for p in cohort.excluded] == ["5031", "5033"]
        assert _summary(cohort).by_rule["R10"] == 2

    def test_a_group_unsure_result_is_counted_under_unsure(self, monkeypatch):
        monkeypatch.setattr(dwh_reader.patient_class, "classify",
                            lambda record, rules: dwh_reader.patient_class.Classification("unsure", "unsure"))
        cohort = select(FakeConnection(cohort=[real_row(11)]))
        assert cohort.dim_patient_ids == ()
        assert _summary(cohort).by_group == {"qa": 0, "archived": 0, "unsure": 1}
        assert _summary(cohort).by_rule["unsure"] == 1
        assert cohort.excluded[0].group == "unsure" and cohort.excluded[0].rule == "unsure"

    def test_rules_is_a_required_keyword(self):
        parameter = inspect.signature(DwhReader.select_cohort).parameters["rules"]
        assert parameter.kind is inspect.Parameter.KEYWORD_ONLY and parameter.default is inspect.Parameter.empty
        with pytest.raises(TypeError):
            reader_for(FakeConnection(cohort=[real_row(11)])).select_cohort()
        with pytest.raises(TypeError):
            reader_for(FakeConnection(cohort=[real_row(11)])).select_cohort(overrides=None)

    def test_since_mode_excludes_and_counts_the_rows_the_query_returned(self):
        conn = FakeConnection(cohort=MIXED_ROWS)
        cohort = select(conn, since=date(2026, 6, 15))
        assert len(conn.of("cohort")) == 1
        assert cohort.dim_patient_ids == (11, 14) and len(cohort.excluded) == 4
        assert _summary(cohort).by_group == {"qa": 2, "archived": 2, "unsure": 0}

    def test_mrn_file_mode_excludes_and_counts_the_excluded_patient_as_found(self):
        conn = FakeConnection(cohort=[real_row(31), cohort_row(33), real_row(35)])
        cohort = select(conn, mrns=["SYNTHETIC_A", "SYNTHETIC_B", "SYNTHETIC_C"])
        assert cohort.dim_patient_ids == (31, 35)
        assert cohort.unknown_mrn_count == 0
        assert [(p.ctr_patient_ser, p.rule) for p in cohort.excluded] == [("5033", "R10")]

    def test_mrn_file_mode_still_counts_a_missing_mrn_as_unknown(self):
        conn = FakeConnection(cohort=[real_row(31), cohort_row(33)])
        cohort = select(conn, mrns=["SYNTHETIC_A", "SYNTHETIC_B", "SYNTHETIC_C"])
        assert cohort.unknown_mrn_count == 1 and cohort.dim_patient_ids == (31,)

    def test_mrn_file_with_since_counts_the_rows_inside_the_window_only(self):
        def respond(sql, params):
            if "PatientId IN" in sql:
                return [real_row(31), cohort_row(32), cohort_row(33), real_row(35)]
            assert "p.DimPatientID IN (?, ?, ?, ?)" in sql
            return [cohort_row(33), real_row(35)]  # 31 and 32 changed before the window

        cohort = select(FakeConnection(cohort=respond), mrns=["SYNTHETIC_A", "SYNTHETIC_B", "SYNTHETIC_C",
                                                              "SYNTHETIC_D", "SYNTHETIC_E"],
                        since=date(2026, 6, 15))
        assert cohort.dim_patient_ids == (35,)
        assert cohort.unknown_mrn_count == 1  # five requested, four found before the window
        assert [p.ctr_patient_ser for p in cohort.excluded] == ["5033"]
        assert _summary(cohort).by_rule["R10"] == 1

    def test_limit_takes_the_first_n_included_and_counts_every_fetched_row(self):
        rows = [cohort_row(11), real_row(12), real_row(13), cohort_row(14), real_row(15)]
        cohort = select(FakeConnection(cohort=rows), limit=2)
        assert cohort.dim_patient_ids == (12, 13)
        assert [p.ctr_patient_ser for p in cohort.excluded] == ["5011", "5014"]  # 14 is past the slice, still listed
        assert _summary(cohort).by_rule["R10"] == 2

    def test_limit_returns_n_included_when_at_least_n_exist(self):
        rows = [cohort_row(i) for i in range(1, 6)] + [real_row(i) for i in range(6, 12)]
        cohort = select(FakeConnection(cohort=rows), limit=4)
        assert cohort.dim_patient_ids == (6, 7, 8, 9)
        assert len(cohort.excluded) == 5

    def test_limit_larger_than_the_included_returns_all_of_them(self):
        cohort = select(FakeConnection(cohort=[cohort_row(1), real_row(2)]), limit=50)
        assert cohort.dim_patient_ids == (2,)

    def test_limit_with_the_mrn_file_counts_before_the_slice(self):
        conn = FakeConnection(cohort=[real_row(35), cohort_row(31), real_row(33)])
        cohort = select(conn, mrns=["SYNTHETIC_1", "SYNTHETIC_2", "SYNTHETIC_3"], limit=1)
        assert cohort.dim_patient_ids == (33,)
        assert [p.ctr_patient_ser for p in cohort.excluded] == ["5031"]
        assert cohort.unknown_mrn_count == 0


class TestOverrides:
    ROWS = [real_row(11), cohort_row(12), real_row(13)]  # real, qa (R10), real

    @staticmethod
    def over(exclude=(), include=()):
        return Exclusions(exclude=frozenset(s.casefold() for s in exclude),
                          include=frozenset(s.casefold() for s in include))

    def test_exclude_removes_a_real_patient_and_counts_overrides_exclude(self):
        cohort = select(FakeConnection(cohort=self.ROWS), overrides=self.over(exclude=[mrn_for(11)]))
        assert cohort.dim_patient_ids == (13,)
        assert cohort.excluded == (
            ExcludedPatient(mrn_for(11), "5011", "real", "override", True),
            ExcludedPatient("SYNTHETIC_MRN_12", "5012", "qa", "R10", False),
        )
        summary = _summary(cohort)
        assert summary.overrides == {"exclude": 1, "include": 0, "include_unneeded": 0, "not_in_cohort": 0}
        assert summary.by_group == {"qa": 1, "archived": 0, "unsure": 0}
        assert summary.by_rule["R10"] == 1 and sum(summary.by_rule.values()) == 1
        assert summary.override_file is True

    def test_include_loads_a_rule_excluded_patient_and_counts_overrides_include(self):
        cohort = select(FakeConnection(cohort=self.ROWS), overrides=self.over(include=["SYNTHETIC_MRN_12"]))
        assert cohort.dim_patient_ids == (11, 12, 13)
        assert cohort.excluded == ()
        summary = _summary(cohort)
        assert summary.overrides == {"exclude": 0, "include": 1, "include_unneeded": 0, "not_in_cohort": 0}
        assert sum(summary.by_group.values()) == 0 and sum(summary.by_rule.values()) == 0
        assert sum(summary.excluded_valid_mrn.values()) == 0

    def test_an_included_valid_mrn_patient_is_not_in_excluded_valid_mrn(self):
        rows = [real_row(15, first="Fake")]  # valid MRN, qa R3
        plain = select(FakeConnection(cohort=rows))
        assert _summary(plain).excluded_valid_mrn["R3"] == 1
        lifted = select(FakeConnection(cohort=rows), overrides=self.over(include=[mrn_for(15)]))
        assert lifted.dim_patient_ids == (15,)
        assert _summary(lifted).excluded_valid_mrn["R3"] == 0 and _summary(lifted).overrides["include"] == 1

    def test_include_of_a_real_patient_is_include_unneeded(self):
        cohort = select(FakeConnection(cohort=self.ROWS), overrides=self.over(include=[mrn_for(11)]))
        assert cohort.dim_patient_ids == (11, 13)
        assert [p.ctr_patient_ser for p in cohort.excluded] == ["5012"]
        assert _summary(cohort).overrides == {"exclude": 0, "include": 0, "include_unneeded": 1, "not_in_cohort": 0}

    def test_exclude_of_a_rule_excluded_patient_counts_as_a_rule_exclusion_not_an_override(self):
        cohort = select(FakeConnection(cohort=self.ROWS), overrides=self.over(exclude=["SYNTHETIC_MRN_12"]))
        assert cohort.dim_patient_ids == (11, 13)
        assert cohort.excluded == (ExcludedPatient("SYNTHETIC_MRN_12", "5012", "qa", "override", False, "R10"),)
        summary = _summary(cohort)
        assert summary.overrides["exclude"] == 0
        assert summary.by_group["qa"] == 1 and summary.by_rule["R10"] == 1

    def test_valid_mrn_review_aid_still_counts_a_rule_exclusion_the_file_also_excludes(self):
        rows = [real_row(15, first="Fake")]
        cohort = select(FakeConnection(cohort=rows), overrides=self.over(exclude=[mrn_for(15)]))
        assert cohort.excluded == (ExcludedPatient(mrn_for(15), "5015", "qa", "override", True, "R3"),)
        assert _summary(cohort).excluded_valid_mrn["R3"] == 1 and _summary(cohort).by_rule["R3"] == 1

    def test_override_key_is_nfc_trimmed_and_case_folded(self):
        assert dwh_reader.override_key(" SYNTHETIC_E\u0301_1 ") == "synthetic_\u00e9_1"
        assert dwh_reader.override_key("SYNTHETIC_\u00c9_1") == "synthetic_\u00e9_1"
        assert dwh_reader.override_key(None) == ""

    @pytest.mark.parametrize(("row_mrn", "file_mrn"), [
        ("SYNTHETIC_E\u0301_12", "SYNTHETIC_\u00c9_12"),   # decomposed in the DWH, composed in the file
        ("SYNTHETIC_\u00c9_12", "SYNTHETIC_E\u0301_12"),   # composed in the DWH, decomposed in the file
    ])
    def test_an_override_matches_across_normalization_forms(self, row_mrn, file_mrn):
        overrides = Exclusions(include=frozenset({dwh_reader.override_key(file_mrn)}))
        cohort = select(FakeConnection(cohort=[real_row(11), cohort_row(12, mrn=row_mrn)]), overrides=overrides)
        assert cohort.dim_patient_ids == (11, 12)
        assert _summary(cohort).overrides == {"exclude": 0, "include": 1, "include_unneeded": 0, "not_in_cohort": 0}

    def test_file_mrns_matching_no_fetched_row_are_not_in_cohort(self):
        overrides = self.over(exclude=["SYNTHETIC_MRN_NOPE_1"], include=["SYNTHETIC_MRN_NOPE_2", mrn_for(11)])
        cohort = select(FakeConnection(cohort=self.ROWS), overrides=overrides)
        assert cohort.dim_patient_ids == (11, 13)
        summary = _summary(cohort)
        assert summary.overrides["not_in_cohort"] == 2 and summary.overrides["include_unneeded"] == 1
        assert "NOPE" not in repr(cohort) and all("NOPE" not in p.mrn for p in cohort.excluded)

    def test_not_in_cohort_is_relative_to_the_rows_the_query_returned(self):
        def respond(sql, params):
            return [real_row(35)] if "DimPatientID IN" in sql else [real_row(31), real_row(35)]

        cohort = select(FakeConnection(cohort=respond), mrns=["SYNTHETIC_A", "SYNTHETIC_B"], since=date(2026, 6, 15),
                        overrides=self.over(include=[mrn_for(31)]))
        assert cohort.dim_patient_ids == (35,)
        assert _summary(cohort).overrides["not_in_cohort"] == 1  # 31 was found by MRN but is outside the window

    def test_not_in_cohort_is_not_cut_by_limit(self):
        cohort = select(FakeConnection(cohort=self.ROWS), limit=1, overrides=self.over(include=[mrn_for(13)]))
        assert cohort.dim_patient_ids == (11,)
        assert _summary(cohort).overrides["not_in_cohort"] == 0 and _summary(cohort).overrides["include_unneeded"] == 1

    def test_override_mrns_match_patient_id_trimmed_and_case_insensitively(self):
        rows = [cohort_row(12, mrn="  Synthetic_Mrn_12 "), real_row(13, mrn=f"  {mrn_for(13)}\t")]
        overrides = self.over(include=["synthetic_mrn_12"], exclude=[mrn_for(13)])
        cohort = select(FakeConnection(cohort=rows), overrides=overrides)
        assert cohort.dim_patient_ids == (12,)
        assert cohort.excluded == (ExcludedPatient(mrn_for(13), "5013", "real", "override", True),)
        assert _summary(cohort).overrides == {"exclude": 1, "include": 1, "include_unneeded": 0, "not_in_cohort": 0}

    def test_an_mrn_applies_to_every_cohort_row_with_that_patient_id(self):
        rows = [cohort_row(12, mrn="SYNTHETIC_SHARED"), cohort_row(14, mrn="synthetic_shared ")]
        cohort = select(FakeConnection(cohort=rows), overrides=self.over(include=["SYNTHETIC_SHARED"]))
        assert cohort.dim_patient_ids == (12, 14)
        assert _summary(cohort).overrides == {"exclude": 0, "include": 2, "include_unneeded": 0, "not_in_cohort": 0}

    def test_every_counter_in_one_run(self):
        rows = [
            real_row(1), real_row(2), real_row(3),                     # real: 1 excluded by file, 2 include_unneeded
            cohort_row(4), cohort_row(5), cohort_row(6),               # qa R10: 4 included, 5 excluded by file, 6 plain
            archived_row(7),                                           # archived R2a, plain
        ]
        overrides = self.over(
            exclude=[mrn_for(1), "SYNTHETIC_MRN_5", "SYNTHETIC_GONE_A"],
            include=[mrn_for(2), "SYNTHETIC_MRN_4", "SYNTHETIC_GONE_B"])
        cohort = select(FakeConnection(cohort=rows), overrides=overrides)
        assert cohort.dim_patient_ids == (2, 3, 4)
        assert [(p.ctr_patient_ser, p.rule) for p in cohort.excluded] == [
            ("5001", "override"), ("5005", "override"), ("5006", "R10"), ("5007", "R2a")]
        summary = _summary(cohort)
        assert summary.overrides == {"exclude": 1, "include": 1, "include_unneeded": 1, "not_in_cohort": 2}
        assert summary.by_group == {"qa": 2, "archived": 1, "unsure": 0}  # 5 and 6 are rule exclusions the file keeps
        assert summary.by_rule["R10"] == 2 and summary.by_rule["R2a"] == 1
        assert summary.override_file is True

    def test_an_empty_override_file_is_still_an_override_file(self):
        cohort = select(FakeConnection(cohort=self.ROWS), overrides=Exclusions())
        assert _summary(cohort).override_file is True
        assert cohort.dim_patient_ids == (11, 13)

    def test_no_overrides_means_override_file_false(self):
        assert _summary(select(FakeConnection(cohort=self.ROWS), overrides=None)).override_file is False


class TestPhi:
    def test_excluded_holds_mrns_but_repr_of_the_cohort_shows_none(self):
        cohort = select(FakeConnection(cohort=MIXED_ROWS))
        assert cohort.excluded and any(p.mrn == "SYNTHETIC_MRN_12" for p in cohort.excluded)
        text = repr(cohort)
        assert "SYNTHETIC_MRN" not in text and mrn_for(15) not in text and "excluded=" not in text
        assert "dim_patient_ids=(11, 14)" in text
        assert not [p for p in cohort.excluded if p.mrn in repr(p)]  # the MRN is out of the entry's repr too

    def test_the_excluded_field_is_repr_false_and_documented_as_phi(self):
        field = {f.name: f for f in dataclasses.fields(Cohort)}["excluded"]
        assert field.repr is False
        doc = " ".join((Cohort.__doc__ or "").split())
        assert "excluded" in doc and "MRN" in doc and "PHI" in doc and "private report" in doc

    def test_no_name_is_kept_anywhere(self):
        for cls in (Cohort, ExcludedPatient, ExclusionSummary):
            names = {f.name for f in dataclasses.fields(cls)}
            assert not {n for n in names if "name" in n or "last" in n or "first" in n}, cls
        assert {f.name for f in dataclasses.fields(ExcludedPatient)} == {
            "mrn", "ctr_patient_ser", "group", "rule", "valid_mrn", "rules_rule"}
        cohort = select(FakeConnection(cohort=[real_row(11, last="Zzqxlast", first="Zzqxfirst"),
                                               cohort_row(12, last="Zzqxlast", first="Zzqxfirst")]))
        assert "Zzqx" not in repr(cohort) and "Zzqx" not in repr(cohort.excluded)
        assert "Zzqx" not in repr(_summary(cohort))

    def test_the_module_docstring_names_excluded_as_the_only_mrn_holder(self):
        doc = " ".join((dwh_reader.__doc__ or "").split())
        assert "never returned" not in doc
        assert "excluded" in doc and "only" in doc

    def test_override_mrns_never_reach_the_cohort_repr(self):
        overrides = Exclusions(exclude=frozenset({"synthetic_override_secret"}))
        cohort = select(FakeConnection(cohort=[real_row(11)]), overrides=overrides)
        assert "secret" not in repr(cohort).lower() and "secret" not in repr(_summary(cohort)).lower()


# ---------------------------------------------------------------------------------------- bundle grouping
class TestBundles:
    def _conn(self, **extra):
        responses = dict(
            patients=[patient_row(101), patient_row(102, 5002, "SYNTHETIC_MRN_B", gender=None, postal="  ",
                                                    cause="", race="Asian")],
            courses=[course_row(101, 7001), course_row(101, 7002, "SYNTHETIC_C2", intent=None, site=None, icd=None,
                                                       scheme=None), course_row(102, 7003)],
            plans=[plan_row(101, 9001, 7001), plan_row(101, 9002, 7002, pmach=None, rx=None, dose=None, nfx=None,
                                                       nfx_t=None, ttype="Brachy"),
                   plan_row(102, 9003, 7003, pmach=302, dose=Decimal("30.00"), nfx=10, nfx_t=10)],
            records=[record_row(101, 9001, T0, fx=1), record_row(101, 9001, T0 + timedelta(days=1), fx=2, mach=302),
                     record_row(101, 9001, T0 + timedelta(days=2), fx=3, status="Pt. Treated", dtype="PORTFILM",
                                energy=None, rtype=None),
                     record_row(102, 9003, T0, mach=None)],
            brachy=[(101, 9002, "Ir-192", 4), (101, 9002, "  ", None)],
            billing=[(101, date(2026, 3, 2), None), (101, date(2026, 3, 2), "77373"), (101, date(2026, 3, 3), None),
                     (102, datetime(2026, 3, 2, 0, 0), "g0173"), (102, datetime(2026, 3, 2, 0, 0), None)],
            machines=MACHINE_ROWS,
        )
        responses.update(extra)
        return FakeConnection(**responses)

    def test_rows_are_grouped_into_task_04_models_by_patient(self):
        bundles = list(reader_for(self._conn()).read_bundles([101, 102]))
        assert [b.patient.dim_patient_id for b in bundles] == [101, 102]
        first, second = bundles
        assert [c.ctr_course_ser for c in first.courses] == [7001, 7002]
        assert [p.ctr_plan_setup_ser for p in first.plans] == [9001, 9002]
        assert [c.ctr_course_ser for c in second.courses] == [7003]
        assert len(first.treatment_records) == 3 and len(second.treatment_records) == 1
        assert [b.ctr_plan_setup_ser for b in first.brachy_records] == [9002, 9002]
        assert second.brachy_records == ()
        assert first.plans_of(first.courses[0])[0].plan_setup_id == "SYNTHETIC_PLAN"
        assert len(first.records_of(first.plans[0])) == 3

    def test_patient_fields(self):
        first, second = list(reader_for(self._conn()).read_bundles([101, 102]))
        patient = first.patient
        assert (patient.dim_patient_id, patient.ctr_patient_ser, patient.patient_id) == (101, 5001, "SYNTHETIC_MRN_A")
        assert patient.date_of_birth == datetime(1960, 5, 4)
        assert (patient.gender, patient.race, patient.language, patient.clinical_trial) == (
            "Male", "White", "English", "No")
        assert (patient.death_status, patient.postal_code, patient.hstry_datetime) == ("Alive", "43210", T0)
        assert second.patient.gender is None and second.patient.race == "Asian"
        assert second.patient.postal_code is None and second.patient.death_cause is None  # blank text is NULL

    def test_course_fields(self):
        first = next(iter(reader_for(self._conn()).read_bundles([101])))
        course, bare = first.courses
        assert (course.course_id, course.intent_label, course.dx_site_label) == ("SYNTHETIC_COURSE", "Curative", "Brain")
        assert (course.primary_icd_code, course.primary_icd_scheme) == ("C71.1", 20)
        assert (bare.intent_label, bare.dx_site_label, bare.primary_icd_code, bare.primary_icd_scheme) == (
            None, None, None, None)

    def test_plan_fields_decimal_and_prescription_link_and_planned_machine(self):
        first, second = list(reader_for(self._conn()).read_bundles([101, 102]))
        plan, brachy = first.plans
        assert plan.primary_ref_point_planned == Decimal("24.0") and isinstance(plan.primary_ref_point_planned, Decimal)
        assert (plan.no_fractions, plan.no_fractions_treated, plan.ctr_prescription_ser) == (3, 3, 8001)
        assert (plan.volume_id, plan.energy_mode, plan.treatment_orientation, plan.rt_treatment_technique) == (
            "PTV", "6X", "HFS", "STATIC")
        assert plan.treatment_technique is None  # blank text
        assert (plan.planned_machine_id, plan.planned_machine_hospital_name) == ("TB_SD_2022", "SYNTHETIC_HOSPITAL")
        assert brachy.treatment_type == "Brachy" and brachy.primary_ref_point_planned is None
        assert (brachy.planned_machine_id, brachy.ctr_prescription_ser, brachy.no_fractions) == (None, None, None)
        assert second.plans[0].primary_ref_point_planned == Decimal("30.00")
        assert second.plans[0].planned_machine_id == "NA"  # the placeholder machine is passed through for the rules

    def test_treatment_record_fields_and_machine_resolution(self):
        first, second = list(reader_for(self._conn()).read_bundles([101, 102]))
        r1, r2, r3 = first.treatment_records
        assert r1.nominal_energy == Decimal("6000.0") and isinstance(r1.nominal_energy, Decimal)
        assert (r1.actual_machine_id, r1.machine_hospital_name, r1.dim_actual_machine_id) == (
            "TB_SD_2022", "SYNTHETIC_HOSPITAL", 301)
        assert (r2.actual_machine_id, r2.machine_hospital_name) == ("NA", None)
        assert (r3.record_status, r3.treatment_delivery_type, r3.radiation_type, r3.nominal_energy) == (
            "Pt. Treated", "PORTFILM", None, None)
        assert r1.fraction_number == 1 and r1.record_time == T0
        assert second.treatment_records[0].actual_machine_id is None

    def test_the_fluence_column_is_read_into_is_fff_and_has_fluence_mode(self):
        conn = FakeConnection(
            patients=[patient_row(101)],
            records=[record_row(101, 9001, T0, fff=2), record_row(101, 9001, T0 + timedelta(days=1), fx=2, fff=1),
                     record_row(101, 9001, T0 + timedelta(days=2), fx=3, fff=0),
                     record_row(101, 9001, T0 + timedelta(days=3), fx=4, fff=None)],
            machines=MACHINE_ROWS)
        bundle = next(iter(reader_for(conn).read_bundles([101])))
        got = [(r.is_fff, r.has_fluence_mode) for r in bundle.treatment_records]
        assert got == [(True, True), (False, True), (False, False), (False, False)]
        assert all(isinstance(v, bool) for pair in got for v in pair)

    def test_brachy_fields(self):
        first = next(iter(reader_for(self._conn()).read_bundles([101])))
        isotope, blank = first.brachy_records
        assert (isotope.source_isotope_name, isotope.delivered_number_of_pulses) == ("Ir-192", 4)
        assert blank.source_isotope_name is None and blank.delivered_number_of_pulses is None

    def test_billing_is_one_day_record_per_patient_and_calendar_day(self):
        first, second = list(reader_for(self._conn()).read_bundles([101, 102]))
        assert first.billing_days == (
            BillingDay(date(2026, 3, 2), frozenset({"77373"}), True),
            BillingDay(date(2026, 3, 3), frozenset(), True),
        )
        assert second.billing_days == (BillingDay(date(2026, 3, 2), frozenset({"G0173"}), True),)
        assert all(isinstance(b.service_date, date) and not isinstance(b.service_date, datetime)
                   for b in first.billing_days + second.billing_days)

    def test_a_patient_without_a_row_is_skipped_and_one_without_plans_has_empty_tuples(self):
        conn = FakeConnection(patients=[patient_row(101)])
        bundles = list(reader_for(conn).read_bundles([100, 101]))
        assert [b.patient.dim_patient_id for b in bundles] == [101]
        assert bundles[0].courses == bundles[0].plans == bundles[0].treatment_records == ()
        assert bundles[0].brachy_records == bundles[0].billing_days == ()

    def test_duplicate_demographic_rows_keep_the_first(self):
        conn = FakeConnection(patients=[patient_row(101), patient_row(101, mrn="SYNTHETIC_OTHER")])
        bundles = list(reader_for(conn).read_bundles([101]))
        assert len(bundles) == 1 and bundles[0].patient.patient_id == "SYNTHETIC_MRN_A"

    def test_machines_are_read_once_across_chunks_and_by_key(self):
        conn = FakeConnection(
            patients=lambda s, p: [patient_row(i, i, f"SYNTHETIC_MRN_{i}") for i in p],
            records=lambda s, p: [record_row(i, 9000 + i, mach=301) for i in p],
            machines=MACHINE_ROWS,
        )
        list(reader_for(conn, chunk=2).read_bundles([1, 2, 3, 4]))
        assert [p for _, p in conn.of("machines")] == [(301,)]

    def test_a_machine_key_without_a_dimension_row_resolves_to_none(self):
        conn = FakeConnection(patients=[patient_row(101)], records=[record_row(101, mach=999)], machines=[])
        bundle = next(iter(reader_for(conn).read_bundles([101])))
        record = bundle.treatment_records[0]
        assert (record.actual_machine_id, record.machine_hospital_name, record.dim_actual_machine_id) == (
            None, None, 999)

    def test_query_failure_names_the_query_and_class_only(self):
        class SyntheticDriverError(Exception):
            pass

        def boom(sql, params):
            raise SyntheticDriverError("SYNTHETIC_MRN_A at row 1")

        conn = FakeConnection(patients=[patient_row(101)], records=boom)
        with pytest.raises(DwhReadError) as info:
            list(reader_for(conn).read_bundles([101]))
        assert str(info.value) == "DWH query failed: treatment_records (SyntheticDriverError)"

    def test_module_never_logs(self):
        source = Path(dwh_reader.__file__).read_text(encoding="utf-8") + Path(queries.__file__).read_text(
            encoding="utf-8")
        assert "logging" not in source and "print(" not in source


class TestReviewFilters:
    """Wave-3 review: placeholder ICD codes and reversed charges must not drive a clinical decision."""

    def test_primary_icd_excludes_blank_and_placeholder_codes(self):
        sql = queries.courses_query(1)
        assert "dd.DiagnosisCode IS NOT NULL" in sql
        assert "NOT IN ('', 'NA')" in sql

    def test_primary_icd_ignores_a_deleted_diagnosis_and_keeps_unknown_statuses(self):
        sql = queries.courses_query(1)
        # the status is looked up with a LEFT JOIN: a NULL status, or an id with no DimLookup row, stays a candidate
        assert "LEFT JOIN DWH.DimLookup ds ON ds.DimLookupID = cd.DimLookupID_DiagnosisObjectStatus" in sql
        assert "ISNULL(LTRIM(RTRIM(ds.LookupDescriptionENU)), '') <> 'Deleted'" in sql

    def test_primary_icd_prefers_active_then_the_lowest_diagnosis_id(self):
        sql = " ".join(queries.courses_query(1).split())
        assert ("ORDER BY CASE WHEN LTRIM(RTRIM(ds.LookupDescriptionENU)) = 'Active' THEN 0 ELSE 1 END, "
                "cd.FactCourseDiagnosisID") in sql

    def test_status_literals_are_module_constants_shared_with_billing(self):
        assert (queries.DELETED_STATUS, queries.ACTIVE_STATUS) == ("Deleted", "Active")
        assert f"ISNULL(fab.ObjectStatus, '') <> '{queries.DELETED_STATUS}'" in queries.billing_query(1)
        assert f"<> '{queries.DELETED_STATUS}'" in queries.courses_query(1)
        source = Path(queries.__file__).read_text(encoding="utf-8")
        assert source.count("'Deleted'") == 0 and source.count('"Deleted"') == 1  # the constant's definition only

    def test_dwh_columns_list_the_diagnosis_status(self):
        assert "DimLookupID_DiagnosisObjectStatus" in queries.DWH_COLUMNS["FactCourseDiagnosis"]

    def test_billing_excludes_credited_and_deleted_charges(self):
        sql = queries.billing_query(1)
        assert "fab.CreditedDateTime IS NULL" in sql
        assert "ISNULL(fab.ObjectStatus, '') <> 'Deleted'" in sql


# ------------------------------------------------------------------- prescriptions and anatomy (spec 3.1, 4, 7)
class TestPrescriptionSql:
    def test_reach_is_the_course_link_deduplicated_over_the_fact_grain(self):
        sql = queries.prescriptions_query(2)
        assert sql.startswith("SELECT DISTINCT c.DimPatientID, c.ctrCourseSer, rx.DimPrescriptionID, rx.ctrPrescriptionSer")
        assert "FROM DWH.FactPatientPrescription fpp" in sql
        assert "JOIN DWH.DimPrescription rx ON rx.DimPrescriptionID = fpp.DimPrescriptionID" in sql
        assert "JOIN DWH.DimCourse c ON c.DimCourseID = fpp.DimCourseID" in sql
        assert "c.DimPatientID IN (?, ?)" in sql

    def test_reach_reads_the_fields_the_builder_needs_and_no_status_filter(self):
        sql = queries.prescriptions_query(1)
        for column in ("PrescriptionName", "Status", "NumberOfFractions", "Technique", "ApprovedOn"):
            assert f"rx.{column}" in sql, column
        assert "rx.Status" not in sql.split("WHERE", 1)[1]  # every status is read; the policy filter is the builder's

    def test_reach_excludes_the_placeholder_trimmed_and_case_insensitively(self):
        sql = queries.prescriptions_query(1)
        assert f"UPPER({queries._RX_NAME_TRIMMED}) <> 'NA'" in sql
        assert "rx.PrescriptionName IS NOT NULL" not in sql  # a NULL name is not the placeholder (name fallback)

    def test_reach_is_limited_to_loaded_courses(self):
        sql = queries.prescriptions_query(1)
        assert "EXISTS (SELECT 1 FROM DWH.DimPlan pl WHERE pl.DimCourseID = c.DimCourseID AND " in sql
        assert queries.TREATED_PLAN in sql

    def test_reach_and_courses_share_the_loaded_course_predicate(self):
        assert queries.LOADED_COURSE == "c.CourseId IS NOT NULL AND c.CourseId <> 'NA'"
        for sql in (queries.courses_query(1), queries.prescriptions_query(1), queries.prescription_anatomy_query(1),
                    queries.cohort_query(since_cutoff=T0)[0]):
            assert queries.LOADED_COURSE in sql

    def test_reach_trims_tabs_and_line_breaks_off_the_placeholder(self):
        sql = queries.prescriptions_query(1)
        for char in ("CHAR(9)", "CHAR(10)", "CHAR(13)"):
            assert f"{char}, ' ')" in sql, char
        assert "UPPER(LTRIM(RTRIM(REPLACE(REPLACE(REPLACE(ISNULL(rx.PrescriptionName, ''), " in sql

    def test_anatomy_rows_are_those_of_the_reached_prescriptions(self):
        sql = queries.prescription_anatomy_query(2)
        assert " ".join(sql.split()).startswith("SELECT DISTINCT rch.DimPatientID, a.ctrPrescriptionSer, a.ctrPrescriptionAnatomySer, "
                              "a.ctrPrescriptionAnatomyItemSer, a.AnatomyRole")
        for column in ("AnatomyName", "ItemType", "ItemValue", "ItemValueUnit"):
            assert f"a.{column}" in sql, column
        assert "FROM DWH.DimPrescriptionAnatomy a" in sql
        assert "rch.ctrPrescriptionSer = a.ctrPrescriptionSer" in sql
        assert "c.DimPatientID IN (?, ?)" in sql and sql.count("?") == 2
        assert queries.TREATED_PLAN in sql
        assert f"UPPER({queries._RX_NAME_TRIMMED}) <> 'NA'" in sql

    def test_anatomy_has_no_role_filter_all_roles_are_read(self):
        assert "AnatomyRole =" not in queries.prescription_anatomy_query(1)

    def test_dwh_columns_list_every_new_column(self):
        cols = queries.DWH_COLUMNS
        assert set(cols["DimPrescription"]) == {
            "DimPrescriptionID", "ctrPrescriptionSer", "PrescriptionName", "Status", "NumberOfFractions", "Technique",
            "ApprovedOn", "HstryDateTime"}
        assert set(cols["FactPatientPrescription"]) == {"DimPrescriptionID", "DimCourseID"}
        assert set(cols["DimPrescriptionAnatomy"]) == {
            "ctrPrescriptionSer", "ctrPrescriptionAnatomySer", "ctrPrescriptionAnatomyItemSer", "AnatomyRole",
            "AnatomyName", "ItemType", "ItemValue", "ItemValueUnit"}
        assert "ctrPrescriptionSer" in cols["FactTreatmentHistory"]

    def test_since_adds_the_prescription_branch_only_with_a_cutoff(self):
        plain = queries.cohort_query()[0]
        assert "Prescription" not in plain
        sql, params = queries.cohort_query(since_cutoff=T0)
        assert "FROM DWH.FactPatientPrescription fpp" in sql and "rx.HstryDateTime >= ?" in sql
        assert sql.count("?") == len(params) == 4 and set(params) == {T0}
        assert f"UPPER({queries._RX_NAME_TRIMMED}) <> 'NA'" in sql
        assert "c.DimPatientID = p.DimPatientID" in sql

    def test_existing_since_branches_are_unchanged_and_keep_their_parameter_positions(self):
        sql, params = queries.cohort_query(since_cutoff=T0)
        first = sql.index("th.TreatmentRecordDateTime >= ?")
        second = sql.index("p.HstryDateTime >= ?")
        third = sql.index("pl.HstryDateTime >= ?")
        fourth = sql.index("rx.HstryDateTime >= ?")
        assert first < second < third < fourth

    def test_since_filter_is_one_uncorrelated_set_of_changed_patients(self):
        """#238: the four branches are one UNION of patient ids, built once, not an OR evaluated per patient."""
        sql, params = queries.cohort_query(since_cutoff=T0)
        start = sql.index("AND p.DimPatientID IN (SELECT ")
        since = sql[start:sql.index("ORDER BY", start)]
        assert since.count("\n    UNION SELECT ") == 3  # delivered record, patient, plan, prescription
        assert " OR " not in since  # no per-patient OR
        assert "= p.DimPatientID" not in since  # no branch is correlated on the outer patient
        # Each branch has its own FROM; the patient branch re-declares p, so it cannot bind to the outer row.
        assert since.count(" FROM DWH.") == 4 + since.count("EXISTS (SELECT 1 FROM DWH.")
        assert "\n    UNION SELECT p.DimPatientID FROM DWH.DimPatient p WHERE p.HstryDateTime >= ?" in since
        assert params == (T0, T0, T0, T0)

    def test_since_disables_the_optimizer_row_goal(self):
        """#238: with --since (with or without --limit, and in the MRN id chunks) no row goal may turn the set back
        into a per-patient loop; without --since the query is unchanged."""
        hint = "ORDER BY p.DimPatientID\nOPTION (USE HINT('DISABLE_OPTIMIZER_ROWGOAL'))"
        for kwargs in ({}, {"ids": (1, 2)}):
            assert queries.cohort_query(since_cutoff=T0, **kwargs)[0].endswith(hint), kwargs
            assert "OPTION" not in queries.cohort_query(**kwargs)[0], kwargs

    def test_new_queries_use_only_parameters_for_ids(self):
        for sql in (queries.prescriptions_query(3), queries.prescription_anatomy_query(3)):
            assert sql.count("?") == 3
            assert re.search(r"IN \(\?, \?, \?\)", sql)


class TestPrescriptionBundles:
    def _bundle(self, **responses):
        conn = FakeConnection(patients=[patient_row(101)], **responses)
        return next(iter(reader_for(conn).read_bundles([101])))

    def test_an_empty_bundle_has_empty_tuples(self):
        bundle = self._bundle()
        assert bundle.prescriptions == () and bundle.anatomies == ()

    def test_every_reached_prescription_is_a_frozen_record_with_all_statuses(self):
        bundle = self._bundle(prescriptions=[
            prescription_row(ser=8001, rx_id=5001, status="Approved"),
            prescription_row(ser=8002, rx_id=5002, status="Retired", name="SYNTHETIC_RX_2", nfx=0, tech=None,
                             approved=None),
            prescription_row(ser=8003, rx_id=5003, status=None, name=None, nfx=None, approved=None),
        ])
        first, second, third = bundle.prescriptions
        assert (first.ctr_prescription_ser, first.dim_prescription_id, first.prescription_name, first.status) == (
            8001, 5001, "SYNTHETIC_RX", "Approved")
        assert (first.number_of_fractions, first.technique, first.approved_on) == (10, "IMRT", T0)
        assert (second.status, second.number_of_fractions, second.technique, second.approved_on) == (
            "Retired", 0, None, None)
        assert (third.status, third.prescription_name, third.number_of_fractions) == (None, None, None)
        with pytest.raises(AttributeError):
            first.status = "Draft"  # frozen

    def test_the_serial_of_every_linked_loaded_course_is_carried(self):
        bundle = self._bundle(prescriptions=[
            prescription_row(course=7002), prescription_row(course=7001), prescription_row(ser=8002, rx_id=5002,
                                                                                            course=7001)])
        first, second = bundle.prescriptions
        assert first.ctr_course_sers == (7001, 7002) and second.ctr_course_sers == (7001,)

    def test_repeated_rows_from_the_fact_grain_are_collapsed(self):
        bundle = self._bundle(prescriptions=[prescription_row(), prescription_row(), prescription_row(course=7002),
                                             prescription_row(course=7002)],
                              anatomy=[anatomy_row(), anatomy_row(), anatomy_row(anatomy=6002, item=6102)])
        assert len(bundle.prescriptions) == 1 and bundle.prescriptions[0].ctr_course_sers == (7001, 7002)
        assert [a.ctr_prescription_anatomy_ser for a in bundle.anatomies] == [6001, 6002]

    def test_two_distinct_prescription_rows_for_one_serial_are_both_kept(self):
        bundle = self._bundle(prescriptions=[prescription_row(rx_id=5001, ser=8001),
                                             prescription_row(rx_id=5009, ser=8001, status="Retired")])
        assert [(p.dim_prescription_id, p.ctr_prescription_ser) for p in bundle.prescriptions] == [
            (5001, 8001), (5009, 8001)]

    def test_one_anatomy_serial_under_two_prescriptions_is_kept_twice(self):
        bundle = self._bundle(anatomy=[anatomy_row(ser=8001, anatomy=6001), anatomy_row(ser=8002, anatomy=6001)])
        assert [(a.ctr_prescription_ser, a.ctr_prescription_anatomy_ser) for a in bundle.anatomies] == [
            (8001, 6001), (8002, 6001)]

    def test_anatomy_fields(self):
        bundle = self._bundle(anatomy=[
            anatomy_row(),
            anatomy_row(anatomy=6002, item=None, role=1, name="SYNTHETIC_OAR", item_type=None, value="  ", unit=None),
        ])
        total, objective = bundle.anatomies
        assert (total.ctr_prescription_ser, total.ctr_prescription_anatomy_ser,
                total.ctr_prescription_anatomy_item_ser) == (8001, 6001, 6101)
        assert (total.anatomy_role, total.anatomy_name, total.item_type, total.item_value, total.item_value_unit) == (
            2, "SYNTHETIC_PTV", "TOTAL DOSE", "30", "Gy")
        assert (objective.ctr_prescription_anatomy_item_ser, objective.anatomy_role, objective.item_type,
                objective.item_value, objective.item_value_unit) == (None, 1, None, None, None)

    @pytest.mark.parametrize("raw", [2, "2", " 2 ", "02", Decimal(2), 2.0, "2E0", "20E-1"])
    def test_anatomy_role_two_compares_equal_whatever_the_driver_returns(self, raw):
        bundle = self._bundle(anatomy=[anatomy_row(role=raw)])
        assert bundle.anatomies[0].anatomy_role == 2
        assert type(bundle.anatomies[0].anatomy_role) is int

    @pytest.mark.parametrize("raw", [None, "", "  ", "Target"])
    def test_a_missing_or_non_numeric_role_is_none_never_two(self, raw):
        assert self._bundle(anatomy=[anatomy_row(role=raw)]).anatomies[0].anatomy_role is None

    @pytest.mark.parametrize("raw", ["Infinity", "-Infinity", "inf", "NaN", "sNaN", Decimal("Infinity"),
                                     Decimal("sNaN"), float("inf"), float("nan"), "1E+" + "9" * 12,
                                     "1" + "0" * 18])
    def test_a_non_finite_or_huge_role_is_none_and_the_read_goes_on(self, raw):
        bundle = self._bundle(anatomy=[anatomy_row(role=raw)])
        assert bundle.anatomies[0].anatomy_role is None

    def test_prescriptions_and_anatomy_are_grouped_by_patient_and_anatomies_of_selects_by_serial(self):
        conn = FakeConnection(
            patients=[patient_row(101), patient_row(102, 5002, "SYNTHETIC_MRN_B")],
            prescriptions=[prescription_row(101, ser=8001), prescription_row(102, 7003, 5002, 8002),
                           prescription_row(101, ser=8003, rx_id=5003)],
            anatomy=[anatomy_row(101, ser=8001), anatomy_row(101, ser=8003, anatomy=6003, item=6103),
                     anatomy_row(102, ser=8002, anatomy=6002, item=6102)])
        first, second = list(reader_for(conn).read_bundles([101, 102]))
        assert [p.ctr_prescription_ser for p in first.prescriptions] == [8001, 8003]
        assert [p.ctr_prescription_ser for p in second.prescriptions] == [8002]
        assert [a.ctr_prescription_anatomy_ser for a in first.anatomies_of(first.prescriptions[1])] == [6003]
        assert [a.ctr_prescription_anatomy_ser for a in second.anatomies_of(second.prescriptions[0])] == [6002]

    def test_prescription_chunks_follow_the_reader_pattern(self):
        conn = FakeConnection(patients=lambda s, p: [patient_row(i, i) for i in p])
        list(reader_for(conn, chunk=2).read_bundles([1, 2, 3]))
        assert [p for _, p in conn.of("prescriptions")] == [(1, 2), (3,)]
        assert [p for _, p in conn.of("anatomy")] == [(1, 2), (3,)]

    def test_a_failing_prescription_query_names_only_the_query_and_class(self):
        class SyntheticDriverError(Exception):
            pass

        def boom(sql, params):
            raise SyntheticDriverError("SYNTHETIC_RX_NAME")

        conn = FakeConnection(patients=[patient_row(101)], prescriptions=boom)
        with pytest.raises(DwhReadError) as info:
            list(reader_for(conn).read_bundles([101]))
        assert str(info.value) == "DWH query failed: prescriptions (SyntheticDriverError)"

    def test_treatment_records_carry_their_own_prescription_serial(self):
        conn = FakeConnection(
            patients=[patient_row(101)],
            records=[record_row(101, 9001, T0, rx=8001), record_row(101, 9001, T0 + timedelta(days=1), fx=2, rx=8002),
                     record_row(101, 9002, T0, rx=None)],
            machines=MACHINE_ROWS)
        bundle = next(iter(reader_for(conn).read_bundles([101])))
        assert [r.ctr_prescription_ser for r in bundle.treatment_records] == [8001, 8002, None]

    def test_the_record_query_selects_the_prescription_serial_per_record(self):
        sql = queries.treatment_records_query(1)
        assert "th.ctrPrescriptionSer" in sql.split("FROM DWH.FactTreatmentHistory th\nJOIN")[0]
