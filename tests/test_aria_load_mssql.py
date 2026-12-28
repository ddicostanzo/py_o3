"""Integration test of ``py-o3 load-aria`` against a synthetic Aria DWH in a real SQL Server (spec
docs/specs/2026-12-04-aria-load.md section 9).

A throwaway database holds the ``DWH`` schema subset generated from ``docs/resources/schema_columns.csv``
(``tests/fixtures/aria_dwh/dwh_schema.sql``) and the synthetic seed (``seed_synthetic.sql``); a second database is the
O3 target, built from the CLI DDL (``--phi-allowed --clean``). ``aria_load.cli.main`` runs in-process twice, with
``MSSQLConnection.create_connection`` patched per ``ServerToConnect`` (O3 and Aura both point at the container; no
``.env`` file exists). Then the loaded rows, the second run's counts, the temporal history tables and ingest-dicom's
patient + DicomPlanUID lookup are checked. The Prescription and Phase stage (seed header) is checked per table, with its
skip and status counts, and a prescription that left Approved after the load (spec 6) is run last.

A coded attribute that allows several values lives in a value table (#270): Patient Race, the XRT and Brachytherapy
Technique and the Delivery Device are read from ``Patient_Race`` and the like, never from a column of the parent. The
module checks the set round trips (a changed Race replaces the set and the temporal history names the remover; an
ingest-dicom Delivery Device replaces the shared set), that a stored Race code spelled differently from the wanted one
only in case or by a trailing space (equal under the database collation) is replaced, not a primary key violation
(#272 CR-2), and the restricted-login probes, including ``Patient_Race``.

Patient classification (#162): patients A to G carry SYNTHETIC_ placeholder names, which the classifier excludes at R10,
so every run passes an owner-only ``--exclusions`` file whose ``include`` lists their MRNs (the override path); the
synthetic QA patient Q (seed header) is classified qa / R5, is not in that list and is never loaded.

Skipped unless PY_O3_IT_MSSQL_HOST / PY_O3_IT_MSSQL_PASSWORD are set; ``scripts/mssql_integration.sh`` sets them for an
ephemeral SQL Server container and fails the job on any skip. Synthetic data only.
"""
import contextlib
import csv
import functools
import io
import json
import os
import re
import uuid
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

pyodbc = pytest.importorskip("pyodbc", exc_type=ImportError)  # no libodbc on the host: skip, not error

from api.workflow import create_model, ddl_commands  # noqa: E402
from aria_load import cli as aria_cli  # noqa: E402
from aria_load import preflight  # noqa: E402
from aria_load.o3_writer import REFUSAL_PATIDS  # noqa: E402
from aria_load.rows import HISTORY_USER as ARIA_HISTORY_USER  # noqa: E402
from aria_load.rows import RowSchema  # noqa: E402
from dicom_ingest import coded_values  # noqa: E402
from dicom_ingest.models import PlanFacts, PlanStatus  # noqa: E402
from dicom_ingest.o3_writer import O3Writer  # noqa: E402
from dicom_ingest.private_output import open_private  # noqa: E402
from helpers.enums import ServerToConnect, SupportedSQLServers  # noqa: E402
from sql import o3_probes  # noqa: E402
from sql.connection.mssql import MSSQLConnection  # noqa: E402
from sql.data_model_to_sql.foreign_keys import coded_foreign_key_name  # noqa: E402
from tests.aria_load.sql_script import run_script  # noqa: E402
from tests.mssql_logins import _drop_login  # noqa: E402

HOST = os.environ.get("PY_O3_IT_MSSQL_HOST")
pytestmark = pytest.mark.skipif(not HOST, reason="needs PY_O3_IT_MSSQL_HOST (scripts/mssql_integration.sh)")

REPO = Path(__file__).resolve().parents[1]
O3_SCHEMA = REPO / "src" / "Resources" / "O3_20261106_Fixed.json"
DWH_SCHEMA_SQL = REPO / "tests" / "fixtures" / "aria_dwh" / "dwh_schema.sql"
DWH_SEED_SQL = REPO / "tests" / "fixtures" / "aria_dwh" / "seed_synthetic.sql"

WRITTEN = ("Patient", "PatientInformation", "RTCourse", "RTTreatedPlan", "RTTreatedPlanDetailsXRT",
           "RTTreatedPlanDetailsBrachytherapy", "RTTreatedPlanTargetDose",
           "RTPrescription", "RTPhase", "RTPrescriptionTargetDose", "RTPhaseTargetDose")
PRESCRIPTION_TABLES = WRITTEN[-4:]
# rows the seed's cohort (patients A to G) must produce, per table: 7 patients, 7 snapshots, 14 courses and 14 plans
# (A to G, the cases H to N on patient E (five primary-diagnosis cases, L with no primary left, and N, the Deleted
# filter alone), and the Pd-103 brachy plan M in a second course of patient C), 12 EBRT/proton details, 2 brachy
# details (C and M), 12 target doses (every EBRT plan has a volume and a dose; a brachy plan has none); then the
# Prescription and Phase stage (seed header): 5 Approved prescriptions with a name, a fraction count and an approval
# date give 5 RTPrescription and 5 RTPhase rows and 6 + 6 target doses (3008's other anatomy has no unit)
LOADED = dict(zip(WRITTEN, (7, 7, 14, 14, 12, 2, 12, 5, 5, 6, 6), strict=True))
# builder-decided skips per O3 row, on every run: the prescriptions 3006 (zero fractions) and 3007 (no ApprovedOn)
# skip their RTPrescription, RTPhase and target-dose rows, and 3008's unitless anatomy its two target-dose rows
SKIPPED = {"RTPrescription": 2, "RTPhase": 2, "RTPrescriptionTargetDose": 3, "RTPhaseTargetDose": 3}
SKIPS_BY_REASON = {"prescription without fraction count": 4, "prescription without approval date": 4,
                   "dose item without unit": 2}
NOT_LOADED_BY_STATUS = {"Draft": 1, "Retired": 1}  # 3005 Draft, 3003 Retired (3004 is its Approved successor)
# the sidecar identity of every prescription row written; target-dose rows are keyed by the anatomy serial. A skipped
# prescription or anatomy (3006/4006, 3007/4007, 4008) has none.
RX_KEYS = {"3001", "3002", "3004", "3008", "3009"}
ANATOMY_KEYS = {"4001", "4002", "4004", "4009", "4010", "4011"}
# Name -> (course, MRN, NTxSessions, DateOfRecord); 3002 has no PrescriptionName, so the plan id is the name
PRESCRIPTIONS = {
    "SYNTHETIC_RX_A": ("SYNTHETIC_C1", "SYNTHETIC_MRN_A", 30, "2024-02-20"),  # 3001 Approved, course-only
    "SYNTHETIC_PLAN_B": ("SYNTHETIC_C2", "SYNTHETIC_MRN_B", 27, "2024-03-25"),  # 3002 record-linked, name fallback
    "SYNTHETIC_RX_F": ("SYNTHETIC_C6", "SYNTHETIC_MRN_F", 3, "2024-05-30"),  # 3004 successor of the Retired 3003
    "SYNTHETIC_RX_C": ("SYNTHETIC_C3", "SYNTHETIC_MRN_C", 1, "2024-07-01"),  # 3008 record-linked brachy
    "SYNTHETIC_RX_E": ("SYNTHETIC_C5", "SYNTHETIC_MRN_E", 3, "2024-04-29"),  # 3009 record-linked, two targets
}
# RTPhase Name -> (NumberOfFractions, ModalityId, TechniqueId): modality and technique come from the linked plans (B
# proton, C HDR brachy, E photon VMAT); a course-only prescription has none, so the Aria Technique label is the
# fallback (A: IMRT; F's Stereotactic and B's IMPT are on the map's allowed list but have no O3 value)
PHASES = {
    "SYNTHETIC_RX_A": (30, None, "IMRT"),
    "SYNTHETIC_PLAN_B": (27, "Proton", None),
    "SYNTHETIC_RX_F": (3, None, None),
    "SYNTHETIC_RX_C": (1, "HDR", None),
    "SYNTHETIC_RX_E": (3, "Photon", "VMAT"),
}
# (prescription Name, VolumeName, VolumeDose in Gy, DoseUnitId), the same set in both target-dose tables; 3002 is
# 5400 cGy in the DWH
TARGET_DOSES = {
    ("SYNTHETIC_RX_A", "SYNTHETIC_PTV_RX_A", Decimal("60"), "Gy"),
    ("SYNTHETIC_PLAN_B", "SYNTHETIC_PTV_RX_B", Decimal("54"), "Gy"),
    ("SYNTHETIC_RX_F", "SYNTHETIC_PTV_RX_F", Decimal("54"), "Gy"),
    ("SYNTHETIC_RX_C", "SYNTHETIC_CTV_RX_C", Decimal("7"), "Gy"),
    ("SYNTHETIC_RX_E", "SYNTHETIC_PTV_RX_E1", Decimal("18"), "Gy"),
    ("SYNTHETIC_RX_E", "SYNTHETIC_PTV_RX_E2", Decimal("24.5"), "Gy"),
}
# names of rows that must not exist: the Retired and Draft prescriptions, the skipped ones, and the unitless and
# role-1 anatomies
NOT_WRITTEN_NAMES = {"SYNTHETIC_RX_F_OLD", "SYNTHETIC_RX_G_DRAFT", "SYNTHETIC_RX_D_ZERO", "SYNTHETIC_RX_E_NOAPPR"}
NOT_WRITTEN_VOLUMES = {"SYNTHETIC_PTV_RX_F_OLD", "SYNTHETIC_PTV_RX_G_DRAFT", "SYNTHETIC_PTV_RX_D_ZERO",
                       "SYNTHETIC_PTV_RX_E_NOAPPR", "SYNTHETIC_PTV_RX_C_NOUNIT", "SYNTHETIC_OAR_RX_E"}
# what the private report lists for the first run's skips: (MRN, reason, O3 table, source table, source key)
PRIVATE_SKIPS = (
    {("SYNTHETIC_MRN_D", "prescription without fraction count", table, source, key)
     for table, source, key in (("RTPrescription", "DimPrescription", "3006"), ("RTPhase", "DimPrescription", "3006"),
                                ("RTPrescriptionTargetDose", "DimPrescriptionAnatomy", "4006"),
                                ("RTPhaseTargetDose", "DimPrescriptionAnatomy", "4006"))}
    | {("SYNTHETIC_MRN_E", "prescription without approval date", table, source, key)
       for table, source, key in (("RTPrescription", "DimPrescription", "3007"), ("RTPhase", "DimPrescription", "3007"),
                                  ("RTPrescriptionTargetDose", "DimPrescriptionAnatomy", "4007"),
                                  ("RTPhaseTargetDose", "DimPrescriptionAnatomy", "4007"))}
    | {("SYNTHETIC_MRN_C", "dose item without unit", table, "DimPrescriptionAnatomy", "4008")
       for table in ("RTPrescriptionTargetDose", "RTPhaseTargetDose")})
PLAN_LETTERS = "ABCDEFGHIJKLMN"
MRNS = {f"SYNTHETIC_MRN_{s}" for s in "ABCDEFG"}
QA_MRN = "SYNTHETIC_MRN_Q"  # the synthetic QA patient: in the SQL cohort, qa / R5, not in the include list
NOT_LOADED_MRNS = {"SYNTHETIC_MRN_MO", "SYNTHETIC_MRN_TEST", QA_MRN}
NOT_LOADED_PLANS = {"SYNTHETIC_PLAN_QA", "SYNTHETIC_PLAN_MO", "SYNTHETIC_PLAN_T", "SYNTHETIC_PLAN_U", "SYNTHETIC_PLAN_Q"}
O3_CODE = re.compile(r"O3_\d{7}_\d{5}\Z")  # what a coded ...Id column stores (#253)
UNMAPPED_NOTHING = {"inserted": 0, "adopted": 0, "updated": 0, "skipped": 0, "refused": 0}
EXCLUSIONS_FILE = "include_fixture_patients.json"
SEED_USER = "FAKE_seed_user"  # the HistoryUser a test stamps on a stored value-table row, to tell the remover apart
# Patient A's race in the DWH: DimLookup 3 is White (seed), 4 Asian, 0 the NA placeholder (no race)
RACE_WHITE, RACE_ASIAN, RACE_NONE = 3, 4, 0


@functools.cache
def _row_schema():
    """The loader's own resolver (built lazily: nothing is parsed when the container tests are skipped)."""
    return RowSchema(create_model(str(O3_SCHEMA), clean=True))


def _code(table, column, name):
    """The O3 code a coded ``column`` of ``table`` stores for the value ``name`` (None for None): the loader's own
    ``RowSchema.coded_value``, which looks the name up under the column's own attribute."""
    code = _row_schema().coded_value(table, column, name)
    assert name is None or O3_CODE.match(code), (table, column, name)
    return code


def _config(database):
    return {"DRIVER": "{ODBC Driver 18 for SQL Server}", "SERVER": HOST, "DATABASE": database, "SCHEMA": "dbo",
            "AUTH": "SQL", "USERID": "sa", "PASSWORD": os.environ.get("PY_O3_IT_MSSQL_PASSWORD", ""),
            "ENCRYPT": "yes", "TRUSTSERVERCERTIFICATE": "yes"}  # self-signed cert in the throwaway container


def _connect(database):
    return MSSQLConnection(_config(database)).connection()


def _run_script(database, path):
    """Run one SQL file as a single batch (the DWH fixture and seed have no GO)."""
    conn = _connect(database)
    try:
        run_script(conn, path.read_text(encoding="utf-8"))
    finally:
        conn.close()


@pytest.fixture(scope="module")
def databases():
    """A DWH database (fixture DDL plus seed) and an O3 database (CLI DDL, phi_allowed), both fresh."""
    suffix = uuid.uuid4().hex[:8]
    names = SimpleNamespace(dwh=f"py_o3_it_aria_dwh_{suffix}", o3=f"py_o3_it_aria_o3_{suffix}")
    master = _connect("master")
    master.autocommit = True
    for name in (names.dwh, names.o3):
        master.cursor().execute(f"CREATE DATABASE {name}")
    master.close()
    _run_script(names.dwh, DWH_SCHEMA_SQL)
    _run_script(names.dwh, DWH_SEED_SQL)
    model = create_model(str(O3_SCHEMA), clean=True)
    commands = ddl_commands(model, SupportedSQLServers.MSSQL, str(O3_SCHEMA), clean=True, phi_allowed=True)
    conn = _connect(names.o3)
    cur = conn.cursor()
    for command in commands:
        if command.strip():  # the DDL has a bare newline separator between two statements
            cur.execute(command)
    conn.commit()
    conn.close()
    yield names
    master = _connect("master")  # best effort: the container is thrown away anyway
    master.autocommit = True
    for name in (names.dwh, names.o3):
        with contextlib.suppress(pyodbc.Error):
            master.cursor().execute(f"ALTER DATABASE {name} SET SINGLE_USER WITH ROLLBACK IMMEDIATE")
            master.cursor().execute(f"DROP DATABASE {name}")
    master.close()


@pytest.fixture
def o3(databases, runs):  # every check below reads what the two load-aria runs left behind
    conn = _connect(databases.o3)
    yield conn.cursor()
    conn.close()


@pytest.fixture
def dwh(databases):
    conn = _connect(databases.dwh)
    conn.autocommit = True
    yield conn.cursor()
    conn.close()


def _scalar(cur, sql, *params):
    return cur.execute(sql, *params).fetchone()[0]


def _vt(table, column):
    """The value table of a multi-coded column of a written table, as the loader's own ``RowSchema`` names it."""
    return _row_schema().value_table(table, column)


def _set_by_plan(cur, table, column):
    """``{plan name: sorted codes}`` of a multi-coded column of a plan details table, read from its value table."""
    vt = _vt(table, column)
    found = {}
    for name, code in cur.execute(
            f"SELECT p.Name, v.{vt.column} FROM {table} x "
            "JOIN RTTreatedPlan p ON p.RTTreatedPlanId = x.RTTreatedPlanId "
            f"JOIN {vt.name} v ON v.{vt.parent_column} = x.{vt.parent_column}").fetchall():
        found.setdefault(name, []).append(code)
    return {name: sorted(codes) for name, codes in found.items()}


def _codes(cur, vt, parent_id):
    """The current set of one parent row, sorted."""
    return sorted(r[0] for r in cur.execute(
        f"SELECT {vt.column} FROM {vt.name} WHERE {vt.parent_column} = ?", parent_id).fetchall())


def _history_of_set(cur, vt, parent_id):
    """``(code, HistoryUser, ValidFrom, ValidTo)`` of every history row of one parent row's value table, oldest period
    end first. A stamp and DELETE in one transaction share the transaction's begin time, so the stamped row has
    ValidFrom = ValidTo: every ``FOR SYSTEM_TIME`` form, ``ALL`` included, skips it, and only a direct read of
    ``<value table>History`` shows it (spec D5)."""
    return [tuple(r) for r in cur.execute(
        f"SELECT {vt.column}, HistoryUser, ValidFrom, ValidTo FROM {vt.name}History WHERE {vt.parent_column} = ? "
        "ORDER BY ValidTo, ValidFrom", parent_id).fetchall()]


def _restamp(cur, vt, parent_id, code, user):
    """Set the stored row's HistoryUser to a FAKE_ user (autocommit), so a later remover's stamp is not the same
    text."""
    cur.execute(f"UPDATE {vt.name} SET HistoryUser = ? WHERE {vt.parent_column} = ? AND {vt.column} = ?",
                user, parent_id, code)


def _assert_removed_by(history, code, user):
    """The last history row of ``code`` is the remover's stamp (``user``, ValidFrom = ValidTo); an earlier row holds the
    FAKE_ user the test stamped on the stored code before the change."""
    rows = [row for row in history if row[0] == code]
    assert len(rows) >= 2, f"the history of the removed code has {len(rows)} row(s)"
    _, stamped_user, valid_from, valid_to = rows[-1]
    assert stamped_user == user and valid_from == valid_to, "the remover's HistoryUser is not in the history"
    assert SEED_USER in {row[1] for row in rows[:-1]}, "the stamped test user is not in the history"


def _assert_all_skips_the_remover(cur, vt, parent_id, code):
    """``FOR SYSTEM_TIME ALL`` returns exactly the history rows of ``code`` with a non-empty period: SQL Server skips
    the remover's zero-length stamp row in every ``FOR SYSTEM_TIME`` form, so only ``<value table>History`` shows it.
    The removed code itself stays readable through ``ALL`` (its earlier versions)."""
    seen = {tuple(r) for r in cur.execute(
        f"SELECT HistoryUser, ValidFrom, ValidTo FROM {vt.name} FOR SYSTEM_TIME ALL "
        f"WHERE {vt.parent_column} = ? AND {vt.column} = ?", parent_id, code).fetchall()}
    history = [row for row in _history_of_set(cur, vt, parent_id) if row[0] == code]
    assert seen == {(user, start, end) for _, user, start, end in history if start < end}
    assert SEED_USER in {user for user, _, _ in seen}
    assert any(start == end for _, _, start, end in history)  # the remover's row exists, in History only


@contextlib.contextmanager
def _o3_autocommit(databases):
    """A cursor on the O3 database that commits every statement, so a test's UPDATE is visible to the writer."""
    conn = _connect(databases.o3)
    conn.autocommit = True
    try:
        yield conn.cursor()
    finally:
        conn.close()


def _history_rows(cur):
    """Row count of every temporal history table, by the current table's name."""
    pairs = cur.execute(
        "SELECT t.name, QUOTENAME(SCHEMA_NAME(h.schema_id)) + '.' + QUOTENAME(h.name) FROM sys.tables t "
        "JOIN sys.tables h ON h.object_id = t.history_table_id WHERE t.temporal_type = 2").fetchall()
    return {name: _scalar(cur, f"SELECT COUNT(*) FROM {history}") for name, history in pairs}


def _history_of(databases):
    conn = _connect(databases.o3)
    try:
        return _history_rows(conn.cursor())
    finally:
        conn.close()


def _sidecar(cur):
    return [tuple(r) for r in cur.execute(
        "SELECT SourceTable, SourceKey, O3Table, O3RowId, PatientSourceKey FROM AriaSourceKey "
        "ORDER BY O3Table, O3RowId").fetchall()]


def _write_exclusions(tmp_path):
    """The owner-only override file every run passes: ``include`` lists the fixture patients A to G (the classifier
    excludes their placeholder names at R10; the QA patient Q is deliberately not listed). Returns its path."""
    path = tmp_path / EXCLUSIONS_FILE
    with open_private(path) as handle:
        json.dump({"include": sorted(MRNS)}, handle)
    return path


def _load_aria(databases, tmp_path, tag, *extra):
    """Run ``py-o3 load-aria --yes`` in-process with both connections patched; returns (exit code, report, stdout)."""
    def create_connection(cls, server):
        return cls(_config({ServerToConnect.O3: databases.o3, ServerToConnect.Aura: databases.dwh}[server]))

    report = tmp_path / f"{tag}.json"
    exclusions = _write_exclusions(tmp_path)
    out = io.StringIO()
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(MSSQLConnection, "create_connection", classmethod(create_connection))
        mp.chdir(tmp_path)  # no .env here, and none is created
        with contextlib.redirect_stdout(out):
            code = aria_cli.main(["--yes", "--report", str(report), "--exclusions", str(exclusions), *extra])
    assert not list(tmp_path.glob(".env*"))
    return code, json.loads(report.read_text(encoding="utf-8")), out.getvalue()


@pytest.fixture(scope="module")
def runs(databases, tmp_path_factory):
    """Two full load-aria runs on the seeded DWH, with the O3 state captured after each."""
    tmp_path = tmp_path_factory.mktemp("load_aria")
    conn = _connect(databases.o3)
    cur = conn.cursor()

    def snapshot():
        conn.rollback()  # a fresh read of what the run committed
        return SimpleNamespace(
            history=_history_rows(cur), sidecar=_sidecar(cur),
            rows={table: _scalar(cur, f"SELECT COUNT(*) FROM {table}") for table in WRITTEN})

    private = tmp_path / "first_private.csv"  # the first run's private report: the entity skips, with their MRNs
    first = _load_aria(databases, tmp_path, "first", "--private-report", str(private))
    after_first = snapshot()
    second = _load_aria(databases, tmp_path, "second")
    after_second = snapshot()
    conn.close()
    return SimpleNamespace(first=first, second=second, after_first=after_first, after_second=after_second,
                           tmp_path=tmp_path, first_private_report=private)


# --- the first run -----------------------------------------------------------------------------------------------

def test_first_run_loads_the_cohort(runs):
    code, report, _ = runs.first
    assert code == 0 and report["aborted"] is None
    assert report["mode"] == "write" and report["full_run"] is True
    assert report["cohort_size"] == 7  # H to L and N are courses of patient E, not patients
    assert report["patients"] == {"read": 7, "committed": 7, "refused": 0}
    assert report["refusals"] == {}
    for table, rows in LOADED.items():
        assert report["tables"][table] == {
            **UNMAPPED_NOTHING, "inserted": rows, "unchanged": 0, "skipped": SKIPPED.get(table, 0)}, table
    assert runs.after_first.rows == LOADED
    assert all(n == 0 for n in report["orphans"].values())


def test_only_the_cohort_is_loaded(o3):
    assert {r[0] for r in o3.execute("SELECT MRN FROM Patient").fetchall()} == MRNS  # not the MO or test patient
    assert not NOT_LOADED_MRNS & MRNS
    assert QA_MRN not in {r[0] for r in o3.execute("SELECT MRN FROM Patient").fetchall()}  # classified qa, not included
    names = {r[0] for r in o3.execute("SELECT Name FROM RTTreatedPlan").fetchall()}
    assert names == {f"SYNTHETIC_PLAN_{s}" for s in PLAN_LETTERS}
    assert not NOT_LOADED_PLANS & names  # QA plan, MO plan, test patient's plan, untreated plan
    assert not o3.execute("SELECT 1 FROM RTCourse WHERE Name = 'SYNTHETIC_C10'").fetchall()  # no treated plan
    assert not o3.execute("SELECT 1 FROM RTCourse WHERE Name = 'SYNTHETIC_C18'").fetchall()  # the QA patient's course
    assert not o3.execute("SELECT 1 FROM RTTreatedPlan WHERE DicomPlanUID = 'SYNTHETIC_UID_Q'").fetchall()


def test_the_synthetic_qa_patient_is_excluded_at_r5_and_the_fixture_patients_are_included_by_the_file(runs):
    """#162: patient Q (a QA term in its name, treated plan, in the SQL cohort) is qa / R5 and never loaded, while the
    include file lifts patients A to G (qa / R10 by their placeholder names); the same counts on the second run."""
    for _, report, out in (runs.first, runs.second):
        exclusions = report["exclusions"]
        assert exclusions["by_rule"]["R5"] == 1
        assert sum(exclusions["by_rule"].values()) == 1  # no other rule excluded anyone: A to G are lifted
        assert exclusions["by_group"] == {"qa": 1, "archived": 0, "unsure": 0}
        assert sum(exclusions["excluded_valid_mrn"].values()) == 0  # SYNTHETIC_ IDs are not valid-shaped MRNs
        assert exclusions["overrides"] == {"exclude": 0, "include": 7, "include_unneeded": 0, "not_in_cohort": 0}
        assert exclusions["loaded_by_rule"]["include"] == 7  # A to G load through the include file
        assert exclusions["override_file"] is True
        assert exclusions["already_in_o3"]["patients"] == 0  # Q has never been written
        assert set(exclusions["already_in_o3"]["rows"].values()) == {0}
        assert "SYNTHETIC_" not in out and "SYNTHETIC_" not in json.dumps(report)


def test_every_plan_has_its_ingest_key(o3):
    uids = {r[0] for r in o3.execute("SELECT DicomPlanUID FROM RTTreatedPlan").fetchall()}
    assert uids == {f"SYNTHETIC_UID_{s}" for s in PLAN_LETTERS}


def test_dose_delivery_category_per_plan(o3):
    category = dict(o3.execute("SELECT Name, DoseDeliveryCategoryId FROM RTTreatedPlan").fetchall())
    def code(name):
        return _code("RTTreatedPlan", "DoseDeliveryCategoryId", name)

    assert category["SYNTHETIC_PLAN_E"] == code("SBRT")  # 3 fx, 77373 charge, course site Lung
    assert category["SYNTHETIC_PLAN_F"] == code("SRS")  # 3 fx, charge only in ProcedureBillingCode, ICD C71.9 -> brain
    assert category["SYNTHETIC_PLAN_A"] == code("Conventional")  # 60 Gy / 30 fx; the QA plan is not read
    assert category["SYNTHETIC_PLAN_G"] == code("Moderately Hypofractionated")  # 3 Gy / fx
    assert category["SYNTHETIC_PLAN_C"] is None  # brachytherapy
    assert category["SYNTHETIC_PLAN_M"] is None  # brachytherapy


def test_primary_diagnosis_picks_the_active_non_deleted_code(o3):
    """#166: every case is a course of patient E with a treated 3-fraction plan, a 77373 charge and no DxSite; the
    winning primary carries C71.9 (brain -> SRS), the loser C34.9 (other -> SBRT), except in N, where the Deleted
    C71.9 is dropped and C34.9 wins; a course left with no primary falls through to the plan's VolumeId (no keyword ->
    unknown site -> no category)."""
    category = dict(o3.execute("SELECT Name, DoseDeliveryCategoryId FROM RTTreatedPlan").fetchall())
    srs = _code("RTTreatedPlan", "DoseDeliveryCategoryId", "SRS")
    assert category["SYNTHETIC_PLAN_H"] == srs  # Deleted C34.9 at the lower id is ignored, Active C71.9 wins
    assert category["SYNTHETIC_PLAN_I"] == srs  # NULL-status C34.9 at the lower id loses to Active C71.9
    assert category["SYNTHETIC_PLAN_J"] == srs  # a NULL-status primary alone is kept
    assert category["SYNTHETIC_PLAN_K"] == srs  # a status id with no DimLookup row is kept
    assert category["SYNTHETIC_PLAN_L"] is None  # only a Deleted primary: source 3, VolumeId has no keyword
    # Deleted C71.9 at the lower id, NULL-status C34.9 at the higher: without the Deleted filter the lowest id would
    # give C71.9 -> SRS (#190)
    assert category["SYNTHETIC_PLAN_N"] == _code("RTTreatedPlan", "DoseDeliveryCategoryId", "SBRT")


def test_course_objective_and_dates(o3):
    course = {r[0]: r for r in o3.execute(
        "SELECT Name, ObjectiveId, NSessionsInCourse, Facility, FacilityPostalCode, DateOfRecord FROM RTCourse"
    ).fetchall()}
    assert course["SYNTHETIC_C7"].ObjectiveId == _code("RTCourse", "ObjectiveId", "Palliative")  # intent NA, 10 x 30 Gy
    assert course["SYNTHETIC_C1"].ObjectiveId == _code("RTCourse", "ObjectiveId", "Definitive")
    assert course["SYNTHETIC_C7"].NSessionsInCourse == 3  # plan G's #188 decoy record adds the third session
    assert course["SYNTHETIC_C4"].NSessionsInCourse == 4  # BID: two sessions on each of two days
    assert course["SYNTHETIC_C4"].Facility == "OSUCCC - James"  # the placeholder machine's record is skipped
    assert course["SYNTHETIC_C4"].FacilityPostalCode == "43210"
    assert course["SYNTHETIC_C2"].Facility == "The James Outpatient Care"
    assert str(course["SYNTHETIC_C1"].DateOfRecord)[:10] == "2024-03-04"  # the QA plan's earlier record is not used


def test_modality_energy_and_details(o3):
    modality = dict(o3.execute("SELECT Name, ModalityId FROM RTTreatedPlan").fetchall())
    assert (modality["SYNTHETIC_PLAN_A"], modality["SYNTHETIC_PLAN_B"], modality["SYNTHETIC_PLAN_C"]) == tuple(
        _code("RTTreatedPlan", "ModalityId", name) for name in ("Photon", "Proton", "HDR"))
    # 'Pd-103 Model 200' resolves to Pd-103; PERMANENT technique
    assert modality["SYNTHETIC_PLAN_M"] == _code("RTTreatedPlan", "ModalityId", "LDR-PERM")
    xrt = {r[0]: r[1] for r in o3.execute(
        "SELECT p.Name, x.Energy FROM RTTreatedPlanDetailsXRT x "
        "JOIN RTTreatedPlan p ON p.RTTreatedPlanId = x.RTTreatedPlanId").fetchall()}
    assert set(xrt) == {f"SYNTHETIC_PLAN_{s}" for s in PLAN_LETTERS if s not in "CM"}
    # the Technique allows several values (#270): it is read from its value table, one code for plan A
    xrt_technique = _set_by_plan(o3, "RTTreatedPlanDetailsXRT", "TechniqueId")
    assert xrt_technique["SYNTHETIC_PLAN_A"] == [_code("RTTreatedPlanDetailsXRT", "TechniqueId", "VMAT")]
    assert xrt["SYNTHETIC_PLAN_A"] == "X06"
    # plan G: a 6000 keV record with the FFF fluence add-on (DimActualAddOnID3), a 10000 keV record with an add-on of
    # another type (#182), and a 15000 keV record with a PrimaryFluenceMode / SYNTHETIC_FLUENCE add-on while EnergyMode
    # '15X FFF' names FFF for 15 MV: the other delivered fluence mode vetoes EnergyMode (#188), so FFF only on 6 MV
    assert xrt["SYNTHETIC_PLAN_G"] == "X06FFF, X10, X15"
    assert xrt["SYNTHETIC_PLAN_B"] == "P070-100"
    brachy = {r[0]: r[1] for r in o3.execute(
        "SELECT p.Name, b.Energy FROM RTTreatedPlanDetailsBrachytherapy b "
        "JOIN RTTreatedPlan p ON p.RTTreatedPlanId = b.RTTreatedPlanId").fetchall()}
    assert set(brachy) == {"SYNTHETIC_PLAN_C", "SYNTHETIC_PLAN_M"}
    brachy_technique = _set_by_plan(o3, "RTTreatedPlanDetailsBrachytherapy", "TechniqueId")
    assert brachy_technique["SYNTHETIC_PLAN_C"] == [_code("RTTreatedPlanDetailsBrachytherapy", "TechniqueId", "CAV")]
    assert brachy["SYNTHETIC_PLAN_C"] == "Ir-192"
    # #166: the spelling 'Pd-103 Model 200' stores the canonical isotope; PERMANENT maps to INSTIT
    assert brachy_technique["SYNTHETIC_PLAN_M"] == [
        _code("RTTreatedPlanDetailsBrachytherapy", "TechniqueId", "INSTIT")]
    assert brachy["SYNTHETIC_PLAN_M"] == "Pd-103"


def test_brachy_isotopes_and_techniques_are_all_mapped(runs):
    """Both brachy plans resolve their isotope and technique, so neither map reports an unmapped value."""
    for _, report, _ in (runs.first, runs.second):
        assert not [u for u in report["unmapped"] if u["map"] in ("brachy_sources", "brachy_technique")]


def test_patient_demographics(o3):
    (row,) = o3.execute("SELECT SexAtBirthId FROM Patient WHERE MRN = 'SYNTHETIC_MRN_A'").fetchall()
    assert row[0] == _code("Patient", "SexAtBirthId", "Male")
    # Race allows several values (#270): one row per code in Patient_Race, no RaceId column on Patient
    race = _vt("Patient", "RaceId")
    assert _scalar(o3, "SELECT COL_LENGTH('Patient', 'RaceId')") is None
    assert {mrn: code for mrn, code in o3.execute(
        f"SELECT p.MRN, v.{race.column} FROM Patient p JOIN {race.name} v ON v.{race.parent_column} = p.PatientId"
    ).fetchall()} == {f"SYNTHETIC_MRN_{letter}": _code("Patient", "RaceId", label) for letter, label in zip(
        "ABCDEFG", ("White", "Asian", "White", "White", "Asian", "White", "White"), strict=True)}
    assert _scalar(o3, f"SELECT COUNT(*) FROM {race.name}") == 7  # one code each, none for a patient without a race
    (row,) = o3.execute(
        "SELECT i.PostalCodeDomicile, i.LanguageSpokenAtHomeId FROM PatientInformation i "
        "JOIN Patient p ON p.PatientId = i.PatientId WHERE p.MRN = 'SYNTHETIC_MRN_D'").fetchall()
    assert tuple(row) == ("FAKE_ZIP1", _code("PatientInformation", "LanguageSpokenAtHomeId", "Mandarin"))
    # Patient A (seeded with a birth date): 23435 days between birth and the record date / 365.25 = 64.1615 years
    (age,) = o3.execute(
        "SELECT i.AgeAtRecord FROM PatientInformation i "
        "JOIN Patient p ON p.PatientId = i.PatientId WHERE p.MRN = 'SYNTHETIC_MRN_A'").fetchone()
    assert age is not None and abs(float(age) - 64.1615) < 0.0005


def _written_coded_columns(cur):
    """(table, column, foreign key name, parent table) of every coded column of a table the loader writes: a coded
    column of a written table, or of the value table of one of its multi-coded attributes (#270, where the parent table
    is the written table that owns the attribute)."""
    parents = {vt.name: vt.table for table in WRITTEN for vt in _row_schema().value_tables(table)}
    return [(r[0], r[1], r[2], parents.get(r[0], r[0])) for r in cur.execute(
        "SELECT pt.name, pc.name, fk.name FROM sys.foreign_keys fk "
        "JOIN sys.tables pt ON pt.object_id = fk.parent_object_id "
        "JOIN sys.foreign_key_columns k ON k.constraint_object_id = fk.object_id "
        "JOIN sys.columns pc ON pc.object_id = k.parent_object_id AND pc.column_id = k.parent_column_id "
        "WHERE fk.referenced_object_id = OBJECT_ID('StandardValuesLookup') ORDER BY pt.name, pc.name").fetchall()
        if r[0] in WRITTEN or r[0] in parents]


def test_every_stored_coded_value_is_a_lookup_code_of_its_own_attribute(o3):
    """#253: each coded column the loader writes holds O3 codes that join the lookup under the column's own attribute."""
    columns = _written_coded_columns(o3)
    assert ("Patient", "SexAtBirthId", coded_foreign_key_name("Patient", "SexAtBirthId", SupportedSQLServers.MSSQL),
            "Patient") in columns
    # the multi-coded attributes the loader writes are checked on their value tables, under the parent's attribute
    for table, column in (("Patient", "RaceId"), ("RTTreatedPlanDetailsXRT", "TechniqueId"),
                          ("RTTreatedPlanDetailsXRT", "DeliveryDeviceId"),
                          ("RTTreatedPlanDetailsBrachytherapy", "TechniqueId")):
        name = _vt(table, column).name
        assert (name, column, coded_foreign_key_name(name, column, SupportedSQLServers.MSSQL), table) in columns
    assert all(table not in WRITTEN or not _row_schema().is_multi(table, column) for table, column, *_ in columns)
    stored = 0
    for table, column, _, parent in columns:
        values = [r[0] for r in o3.execute(f"SELECT {column} FROM {table} WHERE {column} IS NOT NULL").fetchall()]
        assert all(O3_CODE.match(v) for v in values), (table, column)
        attribute = _row_schema().attribute_of(parent, column)
        joined = _scalar(o3, f"SELECT COUNT(*) FROM {table} t JOIN StandardValuesLookup l ON l.NumericCode = t.{column} "
                             f"WHERE l.Attribute = ?", attribute)
        assert joined == len(values), (table, column)  # no value belongs to another attribute's list
        stored += len(values)
    assert stored > 40  # the load stores many coded values (sex, race, modality, technique, units, ...)


def test_a_value_name_in_a_coded_column_is_rejected_by_the_foreign_key(databases):
    """#253: Patient.SexAtBirthId refuses the value name 'Male' on the rebuilt database; its code is accepted."""
    conn = _connect(databases.o3)
    try:
        cur = conn.cursor()
        insert = "INSERT INTO Patient (MRN, PatIDS, SexAtBirthId, HistoryUser) VALUES (?, ?, ?, ?)"
        cur.execute(insert, "SYNTHETIC_FK_TEST", "FAKE", _code("Patient", "SexAtBirthId", "Male"), "FAKE")
        conn.rollback()
        with pytest.raises(pyodbc.IntegrityError):
            cur.execute(insert, "SYNTHETIC_FK_TEST", "FAKE", "Male", "FAKE")
    finally:
        conn.rollback()
        conn.close()


def test_the_preflight_coded_foreign_key_probe_passes_on_the_rebuilt_database(databases):
    """The probe load-aria's preflight runs (MSG_CODED_FK) finds the foreign key of Patient.SexAtBirthId to
    StandardValuesLookup.NumericCode, and only a column that has one."""
    conn = _connect(databases.o3)
    try:
        cur = conn.cursor()
        column = _row_schema().column(preflight.CODED_FK_PARENT_TABLE, preflight.CODED_FK_ATTRIBUTE)
        assert column == "SexAtBirthId"
        assert o3_probes.check_coded_fk(cur, column) is None
        assert o3_probes.check_coded_fk(cur, "MRN") == o3_probes.MSG_CODED_FK  # no FK on a plain column
        # the probe's statement itself: an FK on the column that references another column of the lookup is no match
        # (argument order of CODED_FK_SQL: parent table, lookup table, column, referenced key column)
        args = (preflight.CODED_FK_PARENT_TABLE, o3_probes.LOOKUP_TABLE_NAME, column)
        assert _scalar(cur, o3_probes.CODED_FK_SQL, *args, o3_probes.LOOKUP_KEY_COLUMN) == 1
        assert _scalar(cur, o3_probes.CODED_FK_SQL, *args, "FAKE_NotACol") == 0
        assert o3_probes.check_visible(cur) is None
        # the Patient Race sentinel (#270 D10): Patient has no RaceId column, Patient_Race has it (a varchar(32)) and
        # the foreign key to the lookup, and nothing is refused
        assert _scalar(cur, o3_probes.RACE_COLUMN_SQL, preflight.CODED_FK_PARENT_TABLE, o3_probes.RACE_COLUMN) is None
        assert _scalar(cur, o3_probes.RACE_COLUMN_SQL, o3_probes.RACE_VALUE_TABLE, o3_probes.RACE_COLUMN) == 32
        race_args = (o3_probes.RACE_VALUE_TABLE, o3_probes.LOOKUP_TABLE_NAME, o3_probes.RACE_COLUMN)
        assert _scalar(cur, o3_probes.CODED_FK_SQL, *race_args, o3_probes.LOOKUP_KEY_COLUMN) == 1
        assert _scalar(cur, o3_probes.CODED_FK_SQL, *race_args, "FAKE_NotACol") == 0
        assert o3_probes.check_race_value_table(cur) is None
    finally:
        conn.close()


def test_a_login_with_no_permission_on_the_lookup_gets_the_not_visible_message(databases):
    """#258: a SQL login that can read O3SchemaVersion, Patient and AriaSourceKey but has nothing on
    StandardValuesLookup gets OBJECT_ID NULL for the lookup. The preflight says so, naming the table, and not that the
    database was built before coded columns stored O3 codes. Once the lookup is granted, Patient and the lookup are
    visible and Patient_Race is not (#270 AC15): the message names Patient_Race. It passes once the login is granted
    SELECT on Patient_Race too."""
    login = f"FAKE_py_o3_it_{uuid.uuid4().hex[:8]}"
    password = f"FAKE_{uuid.uuid4().hex}Aa1!"
    master = _connect("master")
    master.autocommit = True
    admin = None
    login_created = user_created = False
    try:
        master.cursor().execute(f"CREATE LOGIN [{login}] WITH PASSWORD = N'{password}', CHECK_POLICY = OFF")
        login_created = True
        admin = _connect(databases.o3)
        admin.autocommit = True
        admin.cursor().execute(f"CREATE USER [{login}] FOR LOGIN [{login}]")
        user_created = True
        admin.cursor().execute(f"GRANT SELECT ON dbo.O3SchemaVersion TO [{login}]")
        admin.cursor().execute(f"GRANT SELECT ON dbo.Patient TO [{login}]")
        admin.cursor().execute(f"GRANT SELECT ON dbo.AriaSourceKey TO [{login}]")  # no role, nothing on the lookup

        def run_preflight_checks():
            restricted = MSSQLConnection(_config(databases.o3) | {"USERID": login, "PASSWORD": password}).connection()
            try:
                return preflight._o3_checks(restricted, preflight.expected_schema_sha256(), "SexAtBirthId")
            finally:
                restricted.close()

        with pytest.raises(preflight.PreflightError) as refused:
            run_preflight_checks()
        assert str(refused.value) == preflight.MSG_NOT_VISIBLE.format(table="StandardValuesLookup")
        assert str(refused.value) != preflight.MSG_CODED_FK

        admin.cursor().execute(f"GRANT SELECT ON dbo.StandardValuesLookup TO [{login}]")
        with pytest.raises(preflight.PreflightError) as race_refused:  # AC15: only the value table is not visible
            run_preflight_checks()
        assert str(race_refused.value) == preflight.MSG_NOT_VISIBLE.format(table=o3_probes.RACE_VALUE_TABLE)
        assert str(race_refused.value) != preflight.MSG_PRE_270  # a missing grant is not "rebuild the database"

        admin.cursor().execute(f"GRANT SELECT ON dbo.{o3_probes.RACE_VALUE_TABLE} TO [{login}]")  # positive control
        assert run_preflight_checks().tzinfo is None  # passes: the server time comes back
    finally:
        try:
            if admin is not None:
                if user_created:
                    with contextlib.suppress(pyodbc.Error):
                        admin.cursor().execute(f"DROP USER [{login}]")
                admin.close()
        finally:
            try:
                if login_created:
                    _drop_login(master, login)
            finally:
                master.close()


def test_output_carries_no_synthetic_value(runs):
    for _, report, out in (runs.first, runs.second):
        assert "SYNTHETIC_" not in out and "SYNTHETIC_" not in json.dumps(report) and "FAKE_" not in out


# --- prescriptions and phases (Prescription and Phase stage; the scenarios are in the seed header) -----------------

def test_prescriptions_hang_from_their_course_and_patient(o3):
    rows = o3.execute(
        "SELECT x.Name, c.Name, p.MRN, x.NTxSessions, x.DateOfRecord, x.IsPlanPrescription, x.IsPhasePrescription, "
        "x.IsCourseCumulativePrescription, x.NSessionsPerDay, x.NSessionsPerWeek "
        "FROM RTPrescription x JOIN RTCourse c ON c.RTCourseId = x.RTCourseId AND c.PatientId = x.PatientId "
        "JOIN Patient p ON p.PatientId = x.PatientId").fetchall()
    assert len(rows) == len(PRESCRIPTIONS)
    assert {r[0]: (r[1], r[2], r[3], str(r[4])[:10]) for r in rows} == PRESCRIPTIONS
    assert all(tuple(r)[5:] == (False, True, False, None, None) for r in rows)  # a phase prescription only


def test_phases_hang_from_their_course_with_the_linked_plans_modality_and_technique(o3):
    rows = o3.execute(
        "SELECT x.Name, x.NumberOfFractions, x.ModalityId, x.TechniqueId, c.Name, x.DateOfRecord "
        "FROM RTPhase x JOIN RTCourse c ON c.RTCourseId = x.RTCourseId").fetchall()
    assert len(rows) == len(PHASES)
    assert {r[0]: (r[1], r[2], r[3]) for r in rows} == {
        name: (fractions, _code("RTPhase", "ModalityId", modality), _code("RTPhase", "TechniqueId", technique))
        for name, (fractions, modality, technique) in PHASES.items()}
    assert {r[0]: (r[4], str(r[5])[:10]) for r in rows} == {n: (v[0], v[3]) for n, v in PRESCRIPTIONS.items()}


@pytest.mark.parametrize("table, parent", [("RTPrescriptionTargetDose", "RTPrescription"),
                                           ("RTPhaseTargetDose", "RTPhase")])
def test_target_doses_are_the_role_2_total_doses_in_gy(o3, table, parent):
    key = f"{parent}Id"
    rows = o3.execute(
        f"SELECT p.Name, t.VolumeName, t.VolumeDose, t.DoseUnitId FROM {table} t "
        f"JOIN {parent} p ON p.{key} = t.{key}").fetchall()
    assert len(rows) == len(TARGET_DOSES)
    # 5400 cGy is 54 Gy; the proton plan's dose is Gy too. The unit is the code of this table's own DoseUnit attribute.
    assert {tuple(r) for r in rows} == {(name, volume, dose, _code(table, "DoseUnitId", unit))
                                        for name, volume, dose, unit in TARGET_DOSES}


def test_retired_draft_and_skipped_prescriptions_write_nothing(o3):
    for table in ("RTPrescription", "RTPhase"):
        assert not NOT_WRITTEN_NAMES & {r[0] for r in o3.execute(f"SELECT Name FROM {table}").fetchall()}, table
    for table in ("RTPrescriptionTargetDose", "RTPhaseTargetDose"):
        volumes = {r[0] for r in o3.execute(f"SELECT VolumeName FROM {table}").fetchall()}
        assert not NOT_WRITTEN_VOLUMES & volumes, table  # no unit, role 1, and the skipped or unapproved prescriptions


def test_prescription_rows_have_sidecar_rows_and_skipped_ones_have_none(runs):
    found = {(r[2], r[0], r[1]) for r in runs.after_first.sidecar if r[2] in PRESCRIPTION_TABLES}
    assert found == (
        {(t, "DimPrescription", k) for t in ("RTPrescription", "RTPhase") for k in RX_KEYS}
        | {(t, "DimPrescriptionAnatomy", k) for t in ("RTPrescriptionTargetDose", "RTPhaseTargetDose")
           for k in ANATOMY_KEYS})


def test_prescription_skip_and_status_counts_are_reported(runs):
    for _, report, _ in (runs.first, runs.second):
        assert report["skips"] == SKIPS_BY_REASON
        assert report["prescriptions_not_loaded_by_status"] == NOT_LOADED_BY_STATUS
        assert report["prescriptions_linked_from_several_courses"] == 0
        assert report["loaded_prescriptions_no_longer_approved"] == {}  # nothing loaded has left Approved yet
        # IMRT, IMPT, Stereotactic and Intracavitary are all on the rx_technique map's allowed list
        assert not [u for u in report["unmapped"] if u["map"] == "rx_technique"]


def test_first_runs_private_report_lists_the_entity_skips(runs):
    with open(runs.first_private_report, newline="", encoding="utf-8") as handle:
        rows = list(csv.reader(handle))
    assert rows[0] == ["mrn", "reason", "table", "source_table", "source_key", "valid_mrn"]
    excluded = [r for r in rows[1:] if r[1].startswith("excluded")]
    skips = [r for r in rows[1:] if not r[1].startswith("excluded")]
    assert len(skips) == len(PRIVATE_SKIPS)
    assert all(r[5] == "" for r in skips)  # valid_mrn is for excluded-patient rows only
    assert {tuple(r[:5]) for r in skips} == PRIVATE_SKIPS  # the Retired and Draft prescriptions are not entity skips
    # the QA patient is the one excluded patient (A to G are lifted by the include file): its rule, no table columns,
    # and valid_mrn "no" (a SYNTHETIC_ ID is not a valid-shaped MRN)
    assert excluded == [[QA_MRN, "excluded: qa (R5)", "", "", "", "no"]]


# --- the second run ----------------------------------------------------------------------------------------------

def test_second_run_inserts_and_updates_nothing(runs):
    code, report, _ = runs.second
    assert code == 0 and report["aborted"] is None
    assert report["patients"] == {"read": 7, "committed": 7, "refused": 0}
    assert report["refusals"] == {}
    for table, rows in LOADED.items():  # the prescription skips are counted again, nothing else changes
        assert report["tables"][table] == {
            **UNMAPPED_NOTHING, "unchanged": rows, "skipped": SKIPPED.get(table, 0)}, table
    assert all(n == 0 for n in report["orphans"].values())
    assert runs.after_second.rows == runs.after_first.rows == LOADED


def test_second_run_reports_every_prescription_row_unchanged(runs):
    _, report, _ = runs.second
    for table in PRESCRIPTION_TABLES:
        counts = report["tables"][table]
        assert counts["unchanged"] == LOADED[table], table
        assert counts["inserted"] == counts["updated"] == counts["adopted"] == counts["refused"] == 0, table
        assert counts["skipped"] == SKIPPED[table], table  # skip rows are decided afresh each run
    assert runs.after_second.rows == runs.after_first.rows  # no duplicate prescription rows


def test_second_run_adds_no_duplicate_or_new_sidecar_rows(runs, o3):
    assert runs.after_second.sidecar == runs.after_first.sidecar
    assert len(runs.after_second.sidecar) == sum(LOADED.values())
    assert _scalar(o3, "SELECT COUNT(*) FROM (SELECT 1 AS n FROM AriaSourceKey "
                       "GROUP BY SourceTable, SourceKey, O3Table HAVING COUNT(*) > 1) d") == 0
    assert _scalar(o3, "SELECT COUNT(*) FROM (SELECT 1 AS n FROM AriaSourceKey "
                       "GROUP BY O3Table, O3RowId HAVING COUNT(*) > 1) d") == 0


def test_second_run_adds_no_history_rows(runs):
    assert set(WRITTEN) <= set(runs.after_first.history)  # the written tables are all system-versioned
    assert runs.after_second.history == runs.after_first.history


# --- a changed Race: the set is replaced and the history names the remover (#270 AC8) -------------------------------

def _set_race(dwh, lookup_id):
    dwh.execute("UPDATE DWH.FactPatient SET DimLookupID_Race = ? WHERE DimPatientID = 1", lookup_id)  # patient A


def test_a_changed_race_replaces_the_set_and_the_history_names_the_remover(runs, databases, dwh, tmp_path):
    """Spec AC8 on SQL Server, patient A alone (``--mrn-file``). Each load follows a change in the DWH, and the O3 set
    ends where it began ({White}), so the sections below read the state the two runs left:

    1. the same value: nothing is written (the HistoryUser the test stamped on the stored code is still there, and
       there is no history row), and the Patient row is ``unchanged``;
    2. another value (Asian): the old code is stamped and DELETEd, then the new one is INSERTed; the old code's
       history ends with the stamp row (ValidFrom = ValidTo) that holds the loader's HistoryUser, after a row that
       holds the FAKE_ user the test stamped before the load; the Patient row counts ``updated`` (D7);
    3. no value (the NA lookup row): the set is emptied and stamped the same way;
    4. the value back: White is INSERTed again (its earlier row was deleted, so the primary key is free).
    """
    vt = _vt("Patient", "RaceId")
    white, asian = (_code("Patient", "RaceId", name) for name in ("White", "Asian"))
    mrn_file = tmp_path / "race_mrns.txt"
    mrn_file.write_text("SYNTHETIC_MRN_A\n", encoding="utf-8")

    def load(tag):
        code, report, out = _load_aria(databases, tmp_path, tag, "--mrn-file", str(mrn_file))
        assert code == 0 and report["aborted"] is None and report["refusals"] == {}
        assert report["patients"] == {"read": 1, "committed": 1, "refused": 0}
        assert "SYNTHETIC_" not in out and "SYNTHETIC_" not in json.dumps(report)
        return report["tables"]["Patient"]

    unchanged = {**UNMAPPED_NOTHING, "unchanged": 1}
    updated = {**UNMAPPED_NOTHING, "updated": 1, "unchanged": 0}
    with _o3_autocommit(databases) as cur:
        patient_id = _scalar(cur, "SELECT PatientId FROM Patient WHERE MRN = 'SYNTHETIC_MRN_A'")
        assert _codes(cur, vt, patient_id) == [white]
        try:
            _restamp(cur, vt, patient_id, white, SEED_USER)
            before = _history_of_set(cur, vt, patient_id)
            assert load("race_same") == unchanged  # 1
            assert _history_of_set(cur, vt, patient_id) == before
            assert _scalar(cur, f"SELECT HistoryUser FROM {vt.name} WHERE {vt.parent_column} = ?", patient_id
                           ) == SEED_USER

            _set_race(dwh, RACE_ASIAN)  # 2
            assert load("race_asian") == updated
            assert _codes(cur, vt, patient_id) == [asian]
            _assert_removed_by(_history_of_set(cur, vt, patient_id), white, ARIA_HISTORY_USER)
            _assert_all_skips_the_remover(cur, vt, patient_id, white)

            _restamp(cur, vt, patient_id, asian, SEED_USER)  # 3
            _set_race(dwh, RACE_NONE)
            assert load("race_none") == updated
            assert _codes(cur, vt, patient_id) == []
            _assert_removed_by(_history_of_set(cur, vt, patient_id), asian, ARIA_HISTORY_USER)

            _set_race(dwh, RACE_WHITE)  # 4
            assert load("race_back") == updated
            assert _codes(cur, vt, patient_id) == [white]
            history = _history_of_set(cur, vt, patient_id)
            assert load("race_again") == unchanged  # the restored set is stable: nothing more is written
            assert _history_of_set(cur, vt, patient_id) == history
        finally:
            _set_race(dwh, RACE_WHITE)  # the later sections read the seed


# --- a collation-equal stored Race code is replaced, not a primary key violation (#272 CR-2, AC3) ------------------

# Spellings the database collation treats as the canonical code (case-insensitive; varchar '=' also ignores trailing
# spaces), which the loader's byte-for-byte comparison tells apart from it
COLLATION_EQUAL_SPELLINGS = {"lower": str.lower, "space": lambda code: code + " "}


def _assert_case_insensitive(cur):
    """The precondition: without a case-insensitive collation the seeded row would not collide with the wanted code,
    and the test below would prove nothing."""
    collation = _scalar(cur, "SELECT CONVERT(varchar(128), DATABASEPROPERTYEX(DB_NAME(), 'Collation'))")
    assert collation is not None and "_CI_" in collation, "the database collation is not case-insensitive"


@pytest.mark.parametrize("spelling", COLLATION_EQUAL_SPELLINGS)
def test_a_collation_equal_stored_race_code_is_replaced(runs, databases, tmp_path, spelling):
    """#272 CR-2 on SQL Server, patient A alone (``--mrn-file``): the owned set ``Patient_Race`` holds the code the DWH
    wants (White) spelled lower-cased (or with one trailing space), seeded by a direct INSERT under a FAKE_ user. The
    database collation equates it with the canonical code, so an INSERT of the canonical code before the removal would
    hit ``PK_Patient_Race`` and refuse the patient on every run. The patient loads and counts ``updated``; the stored
    set is then the canonical code byte for byte (compared in Python and by DATALENGTH, never by a SQL ``=``); the
    seeded spelling is in ``Patient_RaceHistory`` with the loader as its remover (ValidFrom = ValidTo, read directly:
    ``FOR SYSTEM_TIME`` skips that row); a second run counts ``unchanged`` and writes nothing. The set is canonical
    afterwards, as the later sections expect. It runs after the changed-Race test, which reads the history of the
    canonical code. A ``finally`` from the seeding DELETE on restores the canonical code (DELETE, then INSERT under
    SEED_USER) when the stored set is not exactly it, so a failed run leaves the set as the later sections expect; a
    passing run writes nothing extra."""
    vt = _vt("Patient", "RaceId")
    white = _code("Patient", "RaceId", "White")
    seeded = COLLATION_EQUAL_SPELLINGS[spelling](white)
    assert seeded != white and seeded.strip().lower() == white.lower()  # differs byte for byte, equal to the collation
    mrn_file = tmp_path / "race_ci_mrns.txt"
    mrn_file.write_text("SYNTHETIC_MRN_A\n", encoding="utf-8")

    def load(tag):
        code, report, out = _load_aria(databases, tmp_path, f"{tag}_{spelling}", "--mrn-file", str(mrn_file))
        assert code == 0 and report["aborted"] is None and report["refusals"] == {}
        assert report["patients"] == {"read": 1, "committed": 1, "refused": 0}  # not refused
        assert "SYNTHETIC_" not in out and "SYNTHETIC_" not in json.dumps(report)
        return report["tables"]["Patient"]

    with _o3_autocommit(databases) as cur:
        _assert_case_insensitive(cur)
        patient_id = _scalar(cur, "SELECT PatientId FROM Patient WHERE MRN = 'SYNTHETIC_MRN_A'")
        try:
            cur.execute(f"DELETE FROM {vt.name} WHERE {vt.parent_column} = ?", patient_id)  # replace the whole set
            cur.execute(f"INSERT INTO {vt.name} ({vt.parent_column}, {vt.column}, HistoryUser) VALUES (?, ?, ?)",
                        patient_id, seeded, SEED_USER)  # the lookup FK accepts it: collation-equal to the code
            assert _codes(cur, vt, patient_id) == [seeded]
            assert not [row for row in _history_of_set(cur, vt, patient_id) if row[0] == seeded]  # no history yet

            assert load("race_ci_first") == {**UNMAPPED_NOTHING, "updated": 1, "unchanged": 0}
            assert _codes(cur, vt, patient_id) == [white]  # byte for byte, as fetched into Python
            assert _scalar(cur, f"SELECT DATALENGTH({vt.column}) FROM {vt.name} WHERE {vt.parent_column} = ?",
                           patient_id) == len(white)
            assert _scalar(cur, f"SELECT HistoryUser FROM {vt.name} WHERE {vt.parent_column} = ?", patient_id
                           ) == ARIA_HISTORY_USER
            history = _history_of_set(cur, vt, patient_id)
            _assert_removed_by(history, seeded, ARIA_HISTORY_USER)

            assert load("race_ci_second") == {**UNMAPPED_NOTHING, "unchanged": 1}  # the converged set is left alone
            assert _codes(cur, vt, patient_id) == [white]
            assert _history_of_set(cur, vt, patient_id) == history
        finally:  # a failed assertion must not leave patient A with a non-canonical race for the later sections
            if _codes(cur, vt, patient_id) != [white]:  # Python, byte for byte: a SQL = would equate the spellings
                cur.execute(f"DELETE FROM {vt.name} WHERE {vt.parent_column} = ?", patient_id)
                cur.execute(f"INSERT INTO {vt.name} ({vt.parent_column}, {vt.column}, HistoryUser) VALUES (?, ?, ?)",
                            patient_id, white, SEED_USER)


# --- ingest-dicom -----------------------------------------------------------------------------------------------

def _ingest_plan(databases, ordinal, mrn, plan_uid, device="Linac"):
    writer = O3Writer(lambda: _connect(databases.o3), "SYNTHETIC_TEMPLATE", {"TB_SD_2022": device})
    facts = PlanFacts(ordinal, mrn, plan_uid, patient_position="HFS", machine_name="TB_SD_2022", dvh_status="skipped")
    return writer.write_plan(facts, [])


def test_ingest_dicom_finds_the_loaded_plan_by_patient_and_plan_uid(runs, databases, o3):
    outcome = _ingest_plan(databases, 1, "SYNTHETIC_MRN_A", "SYNTHETIC_UID_A")
    assert outcome.status is PlanStatus.PARTIAL  # matched and updated; only the missing structure set and DVH skip
    assert outcome.reasons == ["no structure set read", "dvh not written"]
    # the Delivery Device is a set in its value table (#270); ingest-dicom replaced it with {Linac}
    assert _set_by_plan(o3, "RTTreatedPlanDetailsXRT", "DeliveryDeviceId")["SYNTHETIC_PLAN_A"] == [
        _code("RTTreatedPlanDetailsXRT", "DeliveryDeviceId", "Linac")]
    assert _scalar(o3, "SELECT PatientPositionId FROM RTTreatedPlan WHERE DicomPlanUID = 'SYNTHETIC_UID_A'"
                   ) == _code("RTTreatedPlan", "PatientPositionId", "Supine")


def test_ingest_dicom_replaces_the_delivery_device_set_and_leaves_an_equal_set_alone(runs, databases):
    """Spec AC11 on SQL Server: the XRT Delivery Device set of plan A is replaced with the one code ingest-dicom has
    (stamp ``HistoryUser`` on every other code and DELETE it, then INSERT it), the history names ingest-dicom as the
    remover, and an equal set is not written at all (no stamp, no history row). The set ends as it began, {Linac}."""
    vt = _vt("RTTreatedPlanDetailsXRT", "DeliveryDeviceId")
    linac, ring = (_code("RTTreatedPlanDetailsXRT", "DeliveryDeviceId", name) for name in ("Linac", "Ring Linac"))
    with _o3_autocommit(databases) as cur:
        (xrt_id,) = [r[0] for r in cur.execute(
            f"SELECT x.{vt.parent_column} FROM RTTreatedPlanDetailsXRT x JOIN RTTreatedPlan p "
            "ON p.RTTreatedPlanId = x.RTTreatedPlanId WHERE p.DicomPlanUID = 'SYNTHETIC_UID_A'").fetchall()]
        assert _codes(cur, vt, xrt_id) == [linac]  # the test above left it
        _restamp(cur, vt, xrt_id, linac, SEED_USER)
        before = _history_of_set(cur, vt, xrt_id)

        same = _ingest_plan(databases, 5, "SYNTHETIC_MRN_A", "SYNTHETIC_UID_A")  # the same device: an equal set
        assert (same.status, same.reasons) == (PlanStatus.PARTIAL, ["no structure set read", "dvh not written"])
        assert _codes(cur, vt, xrt_id) == [linac]
        assert _history_of_set(cur, vt, xrt_id) == before  # nothing was written
        assert _scalar(cur, f"SELECT HistoryUser FROM {vt.name} WHERE {vt.parent_column} = ?", xrt_id) == SEED_USER

        other = _ingest_plan(databases, 6, "SYNTHETIC_MRN_A", "SYNTHETIC_UID_A", device="Ring Linac")
        assert (other.status, other.reasons) == (PlanStatus.PARTIAL, ["no structure set read", "dvh not written"])
        assert _codes(cur, vt, xrt_id) == [ring]
        history = _history_of_set(cur, vt, xrt_id)
        _assert_removed_by(history, linac, coded_values.HISTORY_USER)
        _assert_all_skips_the_remover(cur, vt, xrt_id, linac)

        back = _ingest_plan(databases, 7, "SYNTHETIC_MRN_A", "SYNTHETIC_UID_A")
        assert back.status is PlanStatus.PARTIAL and _codes(cur, vt, xrt_id) == [linac]


def test_ingest_dicom_checks_the_patient_and_does_not_match_unloaded_plans(runs, databases):
    wrong_patient = _ingest_plan(databases, 2, "SYNTHETIC_MRN_B", "SYNTHETIC_UID_A")
    assert (wrong_patient.status, wrong_patient.reasons) == (PlanStatus.REFUSED, ["plan belongs to another patient"])
    qa_plan = _ingest_plan(databases, 3, "SYNTHETIC_MRN_A", "SYNTHETIC_UID_QA")
    assert (qa_plan.status, qa_plan.reasons) == (PlanStatus.REFUSED, ["plan not matched"])
    mo_patient = _ingest_plan(databases, 4, "SYNTHETIC_MRN_MO", "SYNTHETIC_UID_MO")
    assert (mo_patient.status, mo_patient.reasons) == (PlanStatus.REFUSED, ["patient not matched"])


# --- a PatIDS refusal (after the ingest-dicom tests, before the changed-DWH-row sections, which stay last) ---------

def _o3_state(databases):
    """History row counts, the AriaSourceKey sidecar and the row count of every written table, read fresh."""
    conn = _connect(databases.o3)
    try:
        cur = conn.cursor()
        return SimpleNamespace(
            history=_history_rows(cur), sidecar=_sidecar(cur),
            rows={table: _scalar(cur, f"SELECT COUNT(*) FROM {table}") for table in WRITTEN})
    finally:
        conn.close()


def test_patids_refusal_on_sql_server_writes_nothing(runs, databases, tmp_path):
    """#175-3: O3 holds PatIDS 'Aria' for patient A from the first run; the exact compare refuses the lowercase
    ``--patids aria``, so the patient is refused with nothing inserted or updated and no history or sidecar change."""
    mrn_file = tmp_path / "patids_mrns.txt"
    mrn_file.write_text("SYNTHETIC_MRN_A\n", encoding="utf-8")
    before = _o3_state(databases)
    code, report, out = _load_aria(databases, tmp_path, "patids", "--mrn-file", str(mrn_file), "--patids", "aria")
    after = _o3_state(databases)
    assert code == 0 and report["aborted"] is None
    assert report["full_run"] is False and report["cohort_size"] == 1
    assert report["patients"] == {"read": 1, "committed": 0, "refused": 1}
    assert report["refusals"] == {REFUSAL_PATIDS: 1}
    assert report["tables"]["Patient"] == {**UNMAPPED_NOTHING, "unchanged": 0, "refused": 1}
    for table in WRITTEN:
        if table != "Patient":
            assert report["tables"][table] == {**UNMAPPED_NOTHING, "unchanged": 0}, table
    assert after.history == before.history
    assert after.sidecar == before.sidecar
    assert after.rows == before.rows == LOADED
    assert "SYNTHETIC_" not in out and "SYNTHETIC_" not in json.dumps(report)


def test_since_reaches_a_patient_through_a_changed_prescription_alone(runs, databases, dwh, tmp_path):
    """#233: the ``--since`` prescription branch on SQL Server. Every seed date is in 2024, so ``--since 2025-01-01``
    (cutoff 2024-12-25) selects nobody; a ``DimPrescription.HstryDateTime`` after the cutoff on prescription 3001
    (patient A, course 1) then selects patient A alone, through that branch only. Patient A is already loaded, so
    nothing is inserted or updated. The date is restored afterwards: the sections below read the seed."""
    code, report, _ = _load_aria(databases, tmp_path, "since_none", "--since", "2025-01-01")
    assert code == 0 and report["aborted"] is None
    assert report["full_run"] is False and report["cohort_size"] == 0
    dwh.execute("UPDATE DWH.DimPrescription SET HstryDateTime = '2025-01-02T00:00:00' WHERE ctrPrescriptionSer = 3001")
    try:
        before = _o3_state(databases)
        code, report, out = _load_aria(databases, tmp_path, "since_rx", "--since", "2025-01-01")
        after = _o3_state(databases)
    finally:
        dwh.execute(
            "UPDATE DWH.DimPrescription SET HstryDateTime = '2024-02-20T00:00:00' WHERE ctrPrescriptionSer = 3001")
    assert code == 0 and report["aborted"] is None
    assert report["full_run"] is False and report["cohort_size"] == 1
    assert report["patients"] == {"read": 1, "committed": 1, "refused": 0}
    assert report["tables"]["RTPrescription"]["unchanged"] == 1
    assert all(c["inserted"] == c["updated"] == c["refused"] == 0 for c in report["tables"].values())
    assert report["orphans"] is None  # not a full run
    assert after == before
    assert "SYNTHETIC_" not in out and "SYNTHETIC_" not in json.dumps(report)


# (table, date column, key column, key) of one seed row whose date a --since test moves past the cutoff (#238)
_SINCE_ROWS = {
    "patient": ("DWH.DimPatient", "HstryDateTime", "DimPatientID", 1),
    "treated_plan": ("DWH.DimPlan", "HstryDateTime", "DimPlanID", 1),  # patient A's treated plan
    "delivered_record": ("DWH.FactTreatmentHistory", "TreatmentRecordDateTime", "FactTreatmentHistoryID", 3),
    "qa_plan": ("DWH.DimPlan", "HstryDateTime", "DimPlanID", 2),  # patient A's MACHINE_QA plan: never loaded
    "active_record": ("DWH.FactTreatmentHistory", "TreatmentRecordDateTime", "FactTreatmentHistoryID", 5),  # Active
    "patient_c": ("DWH.DimPatient", "HstryDateTime", "DimPatientID", 3),  # the brachy patient
}


@contextlib.contextmanager
def _moved_past_cutoff(dwh, *names):
    """Move the dates of the named ``_SINCE_ROWS`` to 2025-01-02 (after the 2024 seed) and restore the read values."""
    saved = []
    try:
        for name in names:
            table, column, key, value = _SINCE_ROWS[name]
            old = _scalar(dwh, f"SELECT {column} FROM {table} WHERE {key} = ?", value)
            saved.append((table, column, key, value, old))
            dwh.execute(f"UPDATE {table} SET {column} = '2025-01-02T00:00:00' WHERE {key} = ?", value)
        yield
    finally:
        for table, column, key, value, old in reversed(saved):
            dwh.execute(f"UPDATE {table} SET {column} = ? WHERE {key} = ?", old, value)


@pytest.mark.parametrize(("moved", "cohort"), [
    ("patient", 1), ("treated_plan", 1), ("delivered_record", 1),
    ("qa_plan", 0), ("active_record", 0),
])
def test_since_reaches_a_patient_through_each_branch_alone(runs, databases, dwh, tmp_path, moved, cohort):
    """#238: the --since set on SQL Server. Each branch alone selects patient A: its DimPatient row, its treated plan,
    or one delivered record changed after the cutoff. A MACHINE_QA plan or an Active (not delivered) record selects
    nobody. A dry run: nothing is written."""
    with _moved_past_cutoff(dwh, moved):
        code, report, out = _load_aria(databases, tmp_path, f"since_{moved}", "--dry-run", "--since", "2025-01-01")
    assert code == 0 and report["aborted"] is None
    assert report["mode"] == "dry-run" and report["cohort_size"] == cohort
    assert "SYNTHETIC_" not in out and "SYNTHETIC_" not in json.dumps(report)


def test_since_with_limit_takes_the_lowest_changed_patient(runs, databases, dwh, tmp_path):
    """#238: --since and --limit intersect, lowest DimPatientID first, with the row-goal hint in place. Patients A
    (EBRT) and C (brachy) changed; --limit 1 reads A alone, so the run has an XRT plan and no brachy plan."""
    with _moved_past_cutoff(dwh, "patient", "patient_c"):
        code, both, _ = _load_aria(databases, tmp_path, "since_two", "--dry-run", "--since", "2025-01-01")
        code_one, one, _ = _load_aria(
            databases, tmp_path, "since_limit", "--dry-run", "--since", "2025-01-01", "--limit", "1")
    assert code == code_one == 0 and both["aborted"] is None and one["aborted"] is None
    assert both["cohort_size"] == 2
    assert one["cohort_size"] == 1 and one["patients"]["read"] == 1
    assert one["tables"]["RTTreatedPlanDetailsXRT"]["inserted"] > 0
    assert one["tables"]["RTTreatedPlanDetailsBrachytherapy"]["inserted"] == 0


# --- a prescription that left Approved (spec 6; after the PatIDS refusal, before the last section: it changes the
# seed) ----------------------------------------------------------------------------------------------------------

def _read_private_report(path):
    with open(path, newline="", encoding="utf-8") as handle:
        rows = list(csv.reader(handle))
    assert rows[0] == ["mrn", "reason", "table", "source_table", "source_key", "valid_mrn"]
    skips = [r for r in rows[1:] if not r[1].startswith("excluded")]
    assert all(r[5] == "" for r in skips)  # valid_mrn is for excluded-patient rows only
    excluded = [r for r in rows[1:] if r[1].startswith("excluded")]
    assert all(r[2:5] == ["", "", ""] and r[5] in ("yes", "no") for r in excluded)  # the QA patient's row, as above
    assert [r[:2] for r in excluded] == [[QA_MRN, "excluded: qa (R5)"]]
    return {tuple(r[:5]) for r in skips}


def test_a_loaded_prescription_that_was_revised_is_reported_and_its_new_head_loaded(runs, databases, dwh, o3, tmp_path):
    """Spec 6 on SQL Server: prescription 3001 (patient A, course 1) was loaded Approved by the first run. The DWH row
    is now Retired and a new Approved head 3101 sits in the same course. The writer's AriaSourceKey lookup finds the
    old head's RTPrescription sidecar row, so the run reports it (count and private-report row) and still inserts the
    new head; the old rows stay (the loader never deletes), count as orphans, and a further run changes nothing."""
    dwh.execute("UPDATE DWH.DimPrescription SET Status = 'Retired' WHERE ctrPrescriptionSer = 3001")
    dwh.execute(
        "INSERT INTO DWH.DimPrescription (PrescriptionName, Status, HstryDateTime, NumberOfFractions, Technique, "
        "ApprovedOn, ctrPrescriptionSer) VALUES "
        "('SYNTHETIC_RX_A_REV', 'Approved', '2024-03-10T00:00:00', 30, 'IMRT', '2024-03-10T00:00:00', 3101)")
    dwh.execute(
        "INSERT INTO DWH.DimPrescriptionAnatomy (AnatomyRole, AnatomyName, ItemType, ItemValue, ItemValueUnit, "
        "ctrPrescriptionAnatomySer, ctrPrescriptionAnatomyItemSer, ctrPrescriptionSer) VALUES "
        "(2, 'SYNTHETIC_PTV_RX_A_REV', 'TOTAL DOSE', '66', 'Gy', 4201, 4301, 3101)")
    dwh.execute(
        "INSERT INTO DWH.FactPatientPrescription (DimPrescriptionID, DimCourseID) "
        "SELECT DimPrescriptionID, 1 FROM DWH.DimPrescription WHERE ctrPrescriptionSer = 3101")
    before = _o3_state(databases)

    private = tmp_path / "revision_private.csv"
    code, report, out = _load_aria(databases, tmp_path, "revision", "--private-report", str(private))
    after = _o3_state(databases)
    assert code == 0 and report["aborted"] is None
    assert report["patients"] == {"read": 7, "committed": 7, "refused": 0}
    assert report["refusals"] == {}
    assert report["loaded_prescriptions_no_longer_approved"] == {"Retired": 1}  # 3001; 3003 was never loaded
    assert report["prescriptions_not_loaded_by_status"] == {"Draft": 1, "Retired": 2}  # 3005; 3003 and now 3001
    assert report["prescriptions_linked_from_several_courses"] == 0
    assert report["skips"] == SKIPS_BY_REASON
    # the new head is inserted (a prescription, a phase and one target dose in each table); 3001's rows are no longer
    # built, so the others (LOADED minus the old head's row) are unchanged
    for table in PRESCRIPTION_TABLES:
        assert report["tables"][table] == {
            **UNMAPPED_NOTHING, "inserted": 1, "unchanged": LOADED[table] - 1, "skipped": SKIPPED[table]}, table
    # the old head's rows are left in place and are orphans (spec 6 says so); nothing else is
    assert {t: n for t, n in report["orphans"].items() if n} == dict.fromkeys(PRESCRIPTION_TABLES, 1)
    assert after.rows == {**before.rows, **{t: before.rows[t] + 1 for t in PRESCRIPTION_TABLES}}
    assert len(after.sidecar) == len(before.sidecar) + len(PRESCRIPTION_TABLES)
    assert set(before.sidecar) <= set(after.sidecar)
    assert after.history == before.history  # inserts only: no history row
    assert [r[0] for r in o3.execute(
        "SELECT x.Name FROM RTPhase x JOIN RTCourse c ON c.RTCourseId = x.RTCourseId WHERE c.Name = 'SYNTHETIC_C1' "
        "ORDER BY x.Name").fetchall()] == ["SYNTHETIC_RX_A", "SYNTHETIC_RX_A_REV"]  # the course holds both phases
    (head,) = o3.execute("SELECT t.VolumeName, t.VolumeDose, t.DoseUnitId FROM RTPhaseTargetDose t "
                         "JOIN RTPhase x ON x.RTPhaseId = t.RTPhaseId WHERE x.Name = 'SYNTHETIC_RX_A_REV'").fetchall()
    assert tuple(head) == ("SYNTHETIC_PTV_RX_A_REV", Decimal("66"), _code("RTPhaseTargetDose", "DoseUnitId", "Gy"))
    # the private report adds the no-longer-approved row to the entity skips of the first run
    assert _read_private_report(private) == PRIVATE_SKIPS | {
        ("SYNTHETIC_MRN_A", "prescription no longer approved", "RTPrescription", "DimPrescription", "3001")}
    assert "SYNTHETIC_" not in out and "SYNTHETIC_" not in json.dumps(report)

    code, report, _ = _load_aria(databases, tmp_path, "revision_again")
    assert code == 0 and report["aborted"] is None
    assert report["loaded_prescriptions_no_longer_approved"] == {"Retired": 1}  # still listed on every write run
    for table in PRESCRIPTION_TABLES:
        assert report["tables"][table] == {**UNMAPPED_NOTHING, "unchanged": LOADED[table], "skipped": SKIPPED[table]}
    assert _o3_state(databases).rows == after.rows


# --- a changed DWH row (last: it changes the seed) ------------------------------------------------------------

def test_a_changed_dwh_value_is_updated_once_with_one_history_row(runs, databases, dwh, tmp_path):
    """The counters above are not vacuous: a real change gives one UPDATE and one history row, and a rerun none."""
    dwh.execute("UPDATE DWH.DimPatient SET PatientLanguage = 'Spanish' WHERE PatientId = 'SYNTHETIC_MRN_D'")
    before = _history_of(databases)
    code, report, _ = _load_aria(databases, tmp_path, "third")
    assert code == 0
    assert report["tables"]["PatientInformation"]["updated"] == 1
    assert report["tables"]["PatientInformation"]["unchanged"] == LOADED["PatientInformation"] - 1
    assert all(report["tables"][t]["updated"] == 0 for t in WRITTEN if t != "PatientInformation")
    after = _history_of(databases)
    assert {t: after[t] - before[t] for t in after} == {**dict.fromkeys(after, 0), "PatientInformation": 1}
    code, report, _ = _load_aria(databases, tmp_path, "fourth")
    assert code == 0 and all(c["updated"] == 0 and c["inserted"] == 0 for c in report["tables"].values())
    assert _history_of(databases) == after
