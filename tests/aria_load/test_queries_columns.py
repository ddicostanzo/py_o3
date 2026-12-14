"""The synthetic DWH of the load-aria integration test, checked without a database.

``queries.DWH_COLUMNS`` (the columns the reader touches), the committed schema export, the generated fixture DDL
(``tests/fixtures/aria_dwh/dwh_schema.sql``) and the seed (``seed_synthetic.sql``) must agree: the fixture holds exactly
those tables and columns, the seed inserts only into them, supplies every NOT NULL column, and carries only invented
(SYNTHETIC_ / FAKE_) values besides the vocabulary the loader's maps and rules key on. The container test itself is
``tests/test_aria_load_mssql.py``.
"""
import csv
import re
from pathlib import Path

import pytest

from aria_load import patient_class, queries

ROOT = Path(__file__).resolve().parents[2]
FIXTURE_DIR = ROOT / "tests" / "fixtures" / "aria_dwh"
SCHEMA_SQL = FIXTURE_DIR / "dwh_schema.sql"
SEED_SQL = FIXTURE_DIR / "seed_synthetic.sql"
COLUMNS_CSV = ROOT / "docs" / "resources" / "schema_columns.csv"

# Strings the seed may hold that are not SYNTHETIC_ / FAKE_: the DWH's placeholder member, the labels, codes and
# statuses the loader's maps, rules and queries compare against. None is patient data.
VOCABULARY = frozenset({
    "NA", "No", "Yes", "Alive", "Dead", "English", "Spanish", "CHINESE - MANDAR", "UNDEFINED",
    "RO", "MO", "Male", "Female", "White", "Asian", "Curative", "Palliative", "Lung",
    "OSUCCC - James", "The James Outpatient Care",
    "TB_SD_2022", "PB360_TR1", "H64A067",
    "CURATIVE", "MACHINE_QA", "Linac", "Proton", "Brachy", "INTRACAVITARY",
    "ARC VMAT", "STATIC", "MODULAT_SCANNING", "SRS STATIC", "HFS",
    "Treated", "Pt. Treated", "Active", "Deleted", "TREATMENT", "X", "P", "Ir-192",
    "C71.9", "C34.9", "77373", "77371", "77300", "",
    "PrimaryFluenceMode", "FFF", "15X FFF",
    "Pd-103 Model 200", "PERMANENT",
    "Approved", "IMRT", "TOTAL DOSE", "Gy", "60",
    "Retired", "Draft", "IMPT", "Stereotactic", "Intracavitary", "cGy",
    "5400", "45", "54", "30", "7", "18", "24.5", "20",
})
DATETIME_LITERAL = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}$")
SYNTHETIC_PREFIXES = ("SYNTHETIC_", "FAKE_")
EXPECTED_MRNS = {f"SYNTHETIC_MRN_{s}" for s in ("A", "B", "C", "D", "E", "F", "G", "MO", "TEST", "Q")}

_TOKEN = re.compile(r"'(?:[^']|'')*'|NULL|-?\d+(?:\.\d+)?|[(),]")
_CREATE = re.compile(r"CREATE TABLE DWH\.(\w+) \(\n(.*?)\n\);", re.DOTALL)
_INSERT = re.compile(r"INSERT INTO DWH\.(\w+)\s*\(([^)]*)\)\s*VALUES(.*?);", re.DOTALL)
_IDENTITY = re.compile(r"SET IDENTITY_INSERT DWH\.(\w+) (ON|OFF);")


def parse_schema(text: str) -> dict[str, dict[str, dict]]:
    """Table -> column -> {nullable, identity, default} from the generated fixture DDL."""
    tables = {}
    for table, body in _CREATE.findall(text):
        columns = {}
        for line in body.splitlines():
            line = line.strip().rstrip(",")
            if line.startswith("CONSTRAINT "):
                continue
            name = line.split()[0]
            columns[name] = {"nullable": " NOT NULL" not in line, "identity": "IDENTITY(" in line,
                             "default": "DEFAULT" in line}
        tables[table] = columns
    return tables


def _literal(token: str):
    if token == "NULL":
        return None
    if token.startswith("'"):
        return token[1:-1].replace("''", "'")
    return float(token) if "." in token else int(token)


def parse_seed(text: str):
    """The seed's INSERT statements as [(table, [columns], [[value, ...], ...])] and its SET IDENTITY_INSERT calls.

    Only the seed's own shape is understood: comments on lines of their own, one INSERT ... VALUES per table, values
    that are NULL, numbers or quoted strings. Anything else left over after those is returned as ``rest``.
    """
    code = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("--"))
    inserts = []
    for table, columns, values in _INSERT.findall(code):
        tokens = _TOKEN.findall(values)
        rows, row, depth = [], [], 0
        for token in tokens:
            if token == "(":
                depth, row = depth + 1, []
            elif token == ")":
                depth -= 1
                rows.append(row)
            elif token != ",":
                row.append(_literal(token))
        assert depth == 0
        inserts.append((table, [c.strip() for c in columns.split(",")], rows))
    toggles = [(m.group(1), m.group(2)) for m in _IDENTITY.finditer(code)]
    rest = _IDENTITY.sub("", _INSERT.sub("", code)).strip()
    return inserts, toggles, rest


@pytest.fixture(scope="module")
def schema():
    return parse_schema(SCHEMA_SQL.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def seed():
    return parse_seed(SEED_SQL.read_text(encoding="utf-8"))


def test_dwh_columns_exist_in_the_committed_schema_export():
    with open(COLUMNS_CSV, newline="", encoding="utf-8") as handle:
        exported = {(r["TableName"], r["ColumnName"]) for r in csv.DictReader(handle) if r["SchemaName"] == "DWH"}
    assert {(t, c) for t, cols in queries.DWH_COLUMNS.items() for c in cols} <= exported


COHORT_COLUMNS = ("DimPatientID", "ctrPatientSer", "PatientId", "PatientLastName", "PatientFirstName", "PatientType",
                  "HstryUserName")


def test_dwh_columns_list_the_patient_class_columns_of_dim_patient():
    """The classifier's inputs (#162) are read, so DWH_COLUMNS and the fixture DDL carry them."""
    assert set(COHORT_COLUMNS) <= set(queries.DWH_COLUMNS["DimPatient"])


def test_the_cohort_select_returns_the_cohort_columns_in_order():
    sql, _ = queries.cohort_query()
    select = sql.split("\nFROM ", 1)[0]
    assert select == "SELECT " + ", ".join(f"p.{c}" for c in COHORT_COLUMNS)
    assert "TOP" not in select
    assert tuple(queries.COHORT_COLUMNS) == COHORT_COLUMNS


def test_the_cohort_select_columns_are_all_declared_in_dwh_columns():
    select = queries.cohort_query()[0].split("\nFROM ", 1)[0]
    read = {c.strip().removeprefix("p.") for c in select.removeprefix("SELECT ").split(",")}
    assert read <= set(queries.DWH_COLUMNS["DimPatient"])


def test_the_fixture_ddl_types_the_patient_class_columns(schema):
    """PatientLastName, PatientType and HstryUserName are NOT NULL in the export; the seed must fill them."""
    patient = schema["DimPatient"]
    assert {c: patient[c]["nullable"] for c in COHORT_COLUMNS[3:]} == {
        "PatientLastName": False, "PatientFirstName": True, "PatientType": False, "HstryUserName": False}
    ddl = SCHEMA_SQL.read_text(encoding="utf-8")
    assert re.search(r"^\s*HstryUserName nvarchar\(64\) NOT NULL", ddl, re.MULTILINE)


def test_fixture_holds_exactly_the_tables_and_columns_of_dwh_columns(schema):
    assert {t: set(cols) for t, cols in schema.items()} == {t: set(c) for t, c in queries.DWH_COLUMNS.items()}
    assert list(schema) == list(queries.DWH_COLUMNS)


def test_the_seed_has_nothing_but_inserts_and_identity_toggles(seed):
    _, _, rest = seed
    assert rest == ""


def test_the_seed_inserts_only_into_fixture_tables_and_columns(schema, seed):
    inserts, _, _ = seed
    assert inserts
    for table, columns, rows in inserts:
        assert table in schema, table
        assert len(set(columns)) == len(columns), f"{table}: a column is listed twice"
        unknown = [c for c in columns if c not in schema[table]]
        assert not unknown, f"{table}: {unknown} are not in the fixture DDL"
        assert all(len(row) == len(columns) for row in rows), f"{table}: a row has the wrong number of values"


def test_every_fixture_table_gets_rows(schema, seed):
    inserts, _, _ = seed
    assert {t for t, _, rows in inserts if rows} == set(schema)


def test_the_seed_supplies_every_required_column(schema, seed):
    """NOT NULL columns without a default must be listed and never NULL (identity ids are explicit)."""
    inserts, _, _ = seed
    for table, columns, rows in inserts:
        required = [c for c, spec in schema[table].items() if not spec["nullable"] and not spec["default"]]
        missing = [c for c in required if c not in columns]
        assert not missing, f"{table}: required columns {missing} are not inserted"
        for column in required:
            index = columns.index(column)
            assert all(row[index] is not None for row in rows), f"{table}.{column} is NULL in a row"
        for column in columns:  # a NOT NULL column with a default is never given NULL either
            if not schema[table][column]["nullable"]:
                index = columns.index(column)
                assert all(row[index] is not None for row in rows), f"{table}.{column} is NULL in a row"


def test_the_seed_patients_classify_as_the_container_test_expects(seed):
    """#162: patients A to G (placeholder SYNTHETIC_ names) are qa / R10, which the container test lifts with an include
    file; the synthetic QA patient is qa / R5 (a phantom-style term in the name) and is not lifted."""
    inserts, _, _ = seed
    columns, rows = next((c, r) for t, c, r in inserts if t == "DimPatient")
    rules = patient_class.load_patient_class_rules()
    got = {}
    for row in rows:
        values = dict(zip(columns, row, strict=True))
        if values["DimPatientID"] == 0:
            continue
        record = patient_class.PatientRecord(
            values["DimPatientID"], values["PatientId"], values["PatientLastName"], values["PatientFirstName"],
            values["PatientType"], values["HstryUserName"])
        verdict = patient_class.classify(record, rules)
        got[values["PatientId"]] = (verdict.group, verdict.rule)
    for letter in "ABCDEFG":
        assert got[f"SYNTHETIC_MRN_{letter}"] == (patient_class.GROUP_QA, patient_class.RULE_R10)
    assert got["SYNTHETIC_MRN_Q"] == (patient_class.GROUP_QA, patient_class.RULE_R5)


def test_identity_insert_brackets_every_identity_table_and_only_those(schema, seed):
    """Identity tables get SET IDENTITY_INSERT ON, one INSERT, OFF; a table without an identity column gets neither
    toggle (SQL Server refuses it)."""
    code = "\n".join(line for line in SEED_SQL.read_text(encoding="utf-8").splitlines()
                     if not line.lstrip().startswith("--"))
    sequence: dict[str, list[str]] = {}
    for match in re.finditer(r"SET IDENTITY_INSERT DWH\.(\w+) (ON|OFF);|INSERT INTO DWH\.(\w+)", code):
        table, what = (match.group(1), match.group(2)) if match.group(1) else (match.group(3), "INSERT")
        sequence.setdefault(table, []).append(what)
    for table, columns in schema.items():
        has_identity = any(c["identity"] for c in columns.values())
        assert sequence[table] == (["ON", "INSERT", "OFF"] if has_identity else ["INSERT"]), table


def test_identity_ids_are_unique_per_table(schema, seed):
    inserts, _, _ = seed
    for table, columns, rows in inserts:
        for column, spec in schema[table].items():
            if spec["identity"]:
                ids = [row[columns.index(column)] for row in rows]
                assert len(ids) == len(set(ids)), f"{table}.{column} has a duplicate id"


def test_the_seed_holds_only_synthetic_values_and_known_vocabulary(seed):
    inserts, _, _ = seed
    stray = set()
    for _, _, rows in inserts:
        for row in rows:
            for value in row:
                if not isinstance(value, str):
                    continue
                if value.startswith(SYNTHETIC_PREFIXES) or value in VOCABULARY or DATETIME_LITERAL.match(value):
                    continue
                stray.add(value)
    assert not stray, f"strings that are neither SYNTHETIC_/FAKE_ nor listed vocabulary: {sorted(stray)}"


def test_free_text_columns_are_synthetic(seed):
    """MRNs, ids, UIDs, causes and postal codes are never real-looking: each carries the SYNTHETIC_/FAKE_ prefix
    (the placeholder row's NA aside)."""
    inserts, _, _ = seed
    free = {"PatientId", "CourseId", "PlanSetupId", "PlanUID", "PatientDeathCause", "PostalCode"}
    for table, columns, rows in inserts:
        for column in free & set(columns):
            for row in rows:
                value = row[columns.index(column)]
                assert value is None or value == "NA" or value.startswith(SYNTHETIC_PREFIXES), (table, column)


def test_the_seed_covers_the_required_scenarios(seed):
    """EBRT, proton, brachy and QA plans, the placeholder machine, an MO collision, a BID course, a 77373 charge and
    a palliative 10 x 30 course with NA intent are all present (the container test asserts what the loader does)."""
    inserts, _, _ = seed
    by_table = {t: (cols, rows) for t, cols, rows in inserts}

    def column(table, name):
        cols, rows = by_table[table]
        return [row[cols.index(name)] for row in rows]

    assert {"Linac", "Proton", "Brachy"} <= set(column("DimPlan", "TreatmentType"))
    assert "MACHINE_QA" in column("DimPlan", "PlanIntent")
    assert "NA" in column("DimMachine", "MachineId")
    assert 0 in column("FactTreatmentHistory", "DimActualMachineID")
    assert set(column("FactPatient", "MOROIndicator")) == {"RO", "MO"}
    ctr = column("DimPatient", "ctrPatientSer")
    assert len(ctr) != len(set(ctr)), "an MO patient must share a ctrPatientSer with an RO patient"
    assert "77373" in column("DimProcedureCode", "ProcedureCode")
    palliative = [(f, d) for f, d in zip(column("DimPlan", "NoFractions"), column("DimPlan", "PrimaryRefPointPlanned"),
                                         strict=True) if (f, d) == (10, 30.0)]
    assert palliative
    courses = dict(zip(column("DimCourse", "DimCourseID"), column("DimCourse", "DimLookupID_TreatmentIntentType"),
                       strict=True))
    lookups = dict(zip(column("DimLookup", "DimLookupID"), column("DimLookup", "LookupDescriptionENU"), strict=True))
    assert "NA" in {lookups[v] for k, v in courses.items() if k != 0}, "a real course with NA intent"
    assert {r for r in column("DimPatient", "PatientId")} - {"NA"} == EXPECTED_MRNS


def test_the_seed_covers_the_prescription_scenarios(seed):
    """Prescription and Phase stage: an Approved record-linked and an Approved course-only prescription, a Retired
    predecessor with an Approved successor on one course, a Draft, zero fractions, no ApprovedOn, a total-dose item
    without a unit and two role-2 anatomies; every link points at a row that exists (the container test asserts what
    the loader does with them)."""
    inserts, _, _ = seed
    by_table = {t: [dict(zip(cols, row, strict=True)) for row in rows] for t, cols, rows in inserts}
    rx = {r["ctrPrescriptionSer"]: r for r in by_table["DimPrescription"]}
    anatomy = by_table["DimPrescriptionAnatomy"]
    fact_ids = {f["DimPrescriptionID"] for f in by_table["FactPatientPrescription"]}
    assert {r["DimPrescriptionID"] for r in rx.values()} == fact_ids, "every prescription is linked to a course"
    course_ids = {c["DimCourseID"] for c in by_table["DimCourse"]}
    assert {f["DimCourseID"] for f in by_table["FactPatientPrescription"]} <= course_ids
    assert {a["ctrPrescriptionSer"] for a in anatomy} <= set(rx), "an anatomy names a prescription that exists"
    named = {r["ctrPrescriptionSer"] for r in by_table["FactTreatmentHistory"] if r["ctrPrescriptionSer"] is not None}
    assert named <= set(rx), "a delivered record names a prescription that exists"
    statuses = {r["Status"] for r in rx.values()}
    assert {"Approved", "Retired", "Draft"} <= statuses
    approved = [r for r in rx.values() if r["Status"] == "Approved"]
    assert any(r["ctrPrescriptionSer"] in named for r in approved), "an Approved record-linked prescription"
    assert any(r["ctrPrescriptionSer"] not in named for r in approved), "an Approved course-only prescription"
    assert any(r["Status"] == "Approved" and r["NumberOfFractions"] == 0 for r in rx.values())
    assert any(r["Status"] == "Approved" and r["ApprovedOn"] is None for r in rx.values())
    assert any(r["Status"] == "Approved" and r["PrescriptionName"] is None for r in rx.values())
    course_of = {}
    for fact in by_table["FactPatientPrescription"]:
        course_of.setdefault(fact["DimPrescriptionID"], set()).add(fact["DimCourseID"])
    retired_courses = {c for r in rx.values() if r["Status"] == "Retired" for c in course_of[r["DimPrescriptionID"]]}
    approved_courses = {c for r in approved for c in course_of[r["DimPrescriptionID"]]}
    assert retired_courses & approved_courses, "a Retired predecessor and an Approved successor share a course"
    totals = [a for a in anatomy if a["AnatomyRole"] == 2 and a["ItemType"] == "TOTAL DOSE"]
    assert any(a["ItemValueUnit"] is None for a in totals), "a total-dose item without a unit"
    assert any(a["ItemValueUnit"] == "cGy" for a in totals), "a cGy total dose"
    per_rx: dict[int, set[int]] = {}
    for a in totals:
        per_rx.setdefault(a["ctrPrescriptionSer"], set()).add(a["ctrPrescriptionAnatomySer"])
    assert any(len(sers) == 2 and rx[ser]["Status"] == "Approved" for ser, sers in per_rx.items()), \
        "an Approved prescription with two role-2 anatomies"
    assert any(a["AnatomyRole"] != 2 for a in anatomy), "an anatomy of another role, which is not a target"
