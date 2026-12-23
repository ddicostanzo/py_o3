"""AC5, AC5a, AC6, AC7, AC8 (real-file part) and AC9: DDL generated from the 2026-11-06 schema.

DDL comes from ``cli.main`` in-process, so the tests cover the same path the CLI takes.
"""
import contextlib
import io
import os
import re
import warnings

import pytest

from api.data_model import O3DataModel
from base.o3_standard_value import is_coded, is_multi_coded
from cli import main
from helpers.enums import SupportedSQLServers
from migrations.diff import snapshot_model
from sql.data_model_to_sql.attribute_to_column import column_name_for
from sql.data_model_to_sql.foreign_keys import value_table_name
from sql.data_model_to_sql.table_generator import KeyElementTableCreator
from sql.dialects import get_dialect

_RES = os.path.join(os.path.dirname(__file__), "..", "src", "Resources")
_RAW = os.path.join(_RES, "O3_20261106.json")
_FIXED = os.path.join(_RES, "O3_20261106_Fixed.json")

_SERVERS = ["mssql", "psql"]

# the 3 rule-1 relationship edits, as exact raw text (the raw file uses CRLF)
_REMOVED_REL = (
    ',\r\n      {\r\n        "SubjectElement": "O3Measurement",\r\n        "RelationshipCategory": "ChildElement-Of",'
    '\r\n        "PredicateElement": "An O3 Key Element",\r\n        "Cardinality": "Many to One"\r\n      }'
)
_OLD_PRED = '"PredicateElement": "DiagnosisAndStaging"'
_NEW_PRED = '"PredicateElement": "DiagStaging"'


@pytest.fixture(scope="module")
def gen(tmp_path_factory):
    """Return ``gen(schema, server, clean) -> (ddl, warning messages, stderr)``, cached per argument set."""
    out_dir = tmp_path_factory.mktemp("ddl")
    cache: dict = {}

    def _gen(schema: str, server: str, clean: bool):
        key = (schema, server, clean)
        if key not in cache:
            out = out_dir / f"{len(cache)}.sql"
            err = io.StringIO()
            argv = ["-i", schema, "-o", str(out), "-s", server] + (["--clean"] if clean else [])
            with warnings.catch_warnings(record=True) as caught, contextlib.redirect_stderr(err), \
                    contextlib.redirect_stdout(io.StringIO()):
                warnings.simplefilter("always")
                rc = main(argv)
            assert rc == 0, err.getvalue()
            with open(out, encoding="utf-8", newline="") as f:
                cache[key] = (f.read(), [str(w.message) for w in caught], err.getvalue())
        return cache[key]

    return _gen


@pytest.fixture(scope="module")
def raw_plus_edits(tmp_path_factory) -> str:
    """The raw schema with only the 3 relationship edits, written with the raw text (CRLF, ``\\u002B``) preserved."""
    with open(_RAW, newline="") as f:
        text = f.read()
    assert text.count(_REMOVED_REL) == 1
    assert text.count(_OLD_PRED) == 2
    text = text.replace(_REMOVED_REL, "").replace(_OLD_PRED, _NEW_PRED)
    path = tmp_path_factory.mktemp("raw_edited") / "O3_20261106_raw_edited.json"
    with open(path, "w", newline="") as f:
        f.write(text)
    return str(path)


def _columns(ddl: str) -> dict[str, dict[str, str]]:
    """Map table -> column -> definition for every multi-line CREATE TABLE (history/period lines excluded)."""
    tables: dict[str, dict[str, str]] = {}
    current = None
    for line in ddl.splitlines():
        m = re.fullmatch(r"CREATE TABLE (\S+) \(", line)
        if m:
            current = tables.setdefault(m.group(1), {})
        elif current is not None and line.startswith(")"):
            current = None
        elif current is not None and not line.startswith("PERIOD FOR"):
            name, _, rest = line.partition(" ")
            current[name] = rest.rstrip(",")
    return tables


# (table, column, MSSQL definition, PSQL definition) of the 30 columns that change from ``<name>Id`` to a plain column;
# the Energy rows of XRT and Brachytherapy are also made nullable by rule 6
_CHANGED = [
    ("DiagStaging", "ICDCode", "varchar(max) NOT NULL", "text NOT NULL"),
    ("DiagStaging", "HistologyICDOSystem", "varchar(max) NOT NULL", "text NOT NULL"),
    ("DiagStaging", "HistologyICDOCode", "varchar(max) NOT NULL", "text NOT NULL"),
    ("DiagStaging", "HistologyICDODescription", "varchar(max) NOT NULL", "text NOT NULL"),
    ("DiagStaging", "PrimaryICDCodesWhenTreatingSecondary", "varchar(max) NULL", "text NULL"),
    ("DiagStagingBreast", "HER2", "int NULL", "integer NULL"),
    ("DiagStagingBreast", "G", "int NULL", "integer NULL"),
    ("DiagStagingBreast", "ODXRS", "int NOT NULL", "integer NOT NULL"),
    *[
        (t, "DistanceToPatientPrimaryResidenceDriving", "decimal(19,9) NULL", "numeric(19,9) NULL")
        for t in ("RTCourse", "SysTherCourse", "InterventionalProcedure", "PatientEncounter")
    ],
    ("RTTreatedPlan", "UsedFiducialsInIGRT", "bit NULL", "boolean NULL"),
    *[  # XRT and Brachytherapy Energy are relaxed to NULL by rule 6 (_RULE6)
        (t, "Energy", "varchar(max) NULL" if t != "RTTreatedPlanDetailsRadiopharmaceutical" else "varchar(max) NOT NULL",
         "text NULL" if t != "RTTreatedPlanDetailsRadiopharmaceutical" else "text NOT NULL")
        for t in ("RTTreatedPlanDetailsXRT", "RTTreatedPlanDetailsBrachytherapy",
                  "RTTreatedPlanDetailsRadiopharmaceutical")
    ],
    ("HCO_SiteImgTrtUnitQA", "SiteImgTrtUnitQAEnergy", "varchar(max) NOT NULL", "text NOT NULL"),
    ("DVHCurve", "StructureName", "varchar(max) NOT NULL", "text NOT NULL"),
    ("DVHMetric", "StructureName", "varchar(max) NOT NULL", "text NOT NULL"),
    ("ReirradiationEvaluation_DVHMetric", "DVHMetricStructureName", "varchar(max) NOT NULL", "text NOT NULL"),
    # rule 5 "None" placeholders (HCO counts): typed columns instead of ...Id lookups
    *[
        (t, c, "int NOT NULL", "integer NOT NULL")
        for t, c in (
            ("HCO_SiteCount", "SiteCountTimePointValue"), ("HCO_SiteCount", "SiteCountValue"),
            ("HCO_SiteUnitCount", "SiteUnitCountTimePointValue"), ("HCO_SiteUnitCount", "SiteUnitCountValue"),
            ("HCO_SiteUnitUtilizationCount", "SiteUnitUtilizationCountTimePointValue"),
            ("HCO_SiteUnitUtilizationCount", "SiteUnitUtilizationCountValue"),
            ("HCO_SiteCapabilities", "SiteCapabilitiesTimePointValue"),
            ("HCO_SiteStaff", "SiteStaffTimePointValue"),
            ("HCO_SiteImgTrtUnitInfo", "SiteImgTrtUnitInfoTimePointValue"),
        )
    ],
    ("HCO_SiteUnitUtilizationCount", "SiteUnitUtilizationCountNameOfUnit", "varchar(max) NOT NULL", "text NOT NULL"),
]


@pytest.mark.parametrize("server", _SERVERS)
def test_fixed_ddl_identical_with_and_without_clean(gen, server):  # AC5
    clean = gen(_FIXED, server, True)[0]
    assert clean.endswith(", 'clean,include_lookup');\n")  # only the recorded BuildFlags value differs
    assert gen(_FIXED, server, False)[0] == clean[:-len("'clean,include_lookup');\n")] + "'include_lookup');\n"


# the value tables (#270) that exist only with the raw schema: its Energy attribute of XRT, Brachytherapy,
# Radiopharmaceutical and HCO_SiteImgTrtUnitQA is multi-coded, and the _Fixed schema makes each a plain column
_RAW_ONLY_VALUE_TABLES = {
    "RTTreatedPlanDetailsXRT_Energy", "RTTreatedPlanDetailsBrachytherapy_Energy",
    "RTTreatedPlanDetailsRadiopharmaceutical_Energy", "HCO_SiteImgTrtUnitQA_SiteImgTrtUnitQAEnergy",
}
# the 5 rule-6 columns that are multi-coded (#270): they are no parent columns, so rule 6 shows only in the value
# table's ``required`` flag (the snapshot's), while the value tables of the two schemas are identical
_RULE6_MULTI = {
    ("RTTreatedPlan", "AdaptationOrRevisionId"),
    ("RTTreatedPlanDetailsXRT", "TechniqueId"), ("RTTreatedPlanDetailsXRT", "DeliveryDeviceId"),
    ("RTTreatedPlanDetailsBrachytherapy", "TechniqueId"), ("RTTreatedPlanDetailsBrachytherapy", "DeliveryDeviceId"),
}

# (table, column) of the 21 columns that rule 6 (tools/fix_o3_schema.py, spec 2026-12-04 section 6.1) makes nullable;
# a coded attribute's column carries the ``Id`` suffix
_RULE6 = [
    *[("Patient", c) for c in ("DateOfBirth", "YearOfBirth", "AgeAtDeath", "SexAtBirthId")],
    ("PatientInformation", "VitalStatusId"),
    *[("RTCourse", c) for c in ("Facility", "FacilityPostalCode", "InvolvesReIrradiation")],
    *[("RTPhase", c) for c in ("TechniqueId", "ModalityId")],
    *[("RTTreatedPlan", c) for c in ("NFractionsIntended", "AdaptationOrRevisionId",
                                     "ReasonForAdaptationOrRevision", "ModalityId", "DoseDeliveryCategoryId")],
    *[(t, c) for t in ("RTTreatedPlanDetailsXRT", "RTTreatedPlanDetailsBrachytherapy")
      for c in ("TechniqueId", "DeliveryDeviceId", "Energy")],
]
# the rule-6 columns that are also in _CHANGED (their raw ``...Id`` column was NOT NULL)
_RULE6_IN_CHANGED = {("RTTreatedPlanDetailsXRT", "Energy"), ("RTTreatedPlanDetailsBrachytherapy", "Energy")}


@pytest.mark.parametrize("server", _SERVERS)
def test_raw_plus_edits_vs_fixed_differ_in_the_30_columns_and_the_21_rule6_columns(gen, raw_plus_edits, server):  # AC5a
    assert len(_CHANGED) == 30
    assert len(_RULE6) == 21 and len(set(_RULE6)) == 21
    raw = _columns(gen(raw_plus_edits, server, False)[0])
    fixed = _columns(gen(_FIXED, server, False)[0])
    # the 4 Energy value tables exist only with the raw schema; the table keys are compared without them
    assert raw.keys() - fixed.keys() == _RAW_ONLY_VALUE_TABLES and not fixed.keys() - raw.keys()
    assert {t: cols for t, cols in raw.items() if t not in _RAW_ONLY_VALUE_TABLES}.keys() == fixed.keys()

    diff = {
        (t, c): (raw[t].get(c), fixed[t].get(c))
        for t in fixed
        for c in raw[t].keys() | fixed[t].keys()
        if raw[t].get(c) != fixed[t].get(c)
    }

    col = 2 if server == "mssql" else 3
    server_type = SupportedSQLServers.MSSQL if server == "mssql" else SupportedSQLServers.PSQL
    dialect = get_dialect(server_type)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        raw_model = O3DataModel(raw_plus_edits, clean=False)
    coded_ids = {(KeyElementTableCreator(server_type, ke).table_name,
                  column_name_for(a.string_code, True))
                 for ke in raw_model.key_elements.values() for a in ke.list_attributes if is_coded(a)}
    multi_ids = {(KeyElementTableCreator(server_type, ke).table_name,
                  column_name_for(a.string_code, True))
                 for ke in raw_model.key_elements.values() for a in ke.list_attributes if is_multi_coded(a)}
    # the former ...Id column: a coded one stores a code (#253), a placeholder-only one keeps the String type (#258)
    coded_type = dialect.string_type_short(32)
    plain_type = dialect.type_map["String"]
    raw_snapshot = snapshot_model(raw_model, phi_allowed=False)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        fixed_snapshot = snapshot_model(O3DataModel(_FIXED, clean=False), phi_allowed=False)
    expected = {}
    multi_former: set[str] = set()
    for row in _CHANGED:
        table, name, typed = row[0], row[1], row[col]
        null = "NOT NULL" if typed.endswith("NOT NULL") or (table, name) in _RULE6_IN_CHANGED else "NULL"
        expected[(table, name)] = (None, typed)  # new typed/plain column
        former_type = coded_type if (table, name + "Id") in coded_ids else plain_type
        if (table, name + "Id") in multi_ids:
            # the former ...Id attribute is multi-coded: it is no parent column but a value table, which exists only in
            # the raw DDL (_RAW_ONLY_VALUE_TABLES). What the former column pinned is asserted on that value table: its
            # value column is the coded type, NOT NULL, and the snapshot's ``required`` keeps the old NOT NULL / NULL
            vt = value_table_name(table, name + "Id")
            multi_former.add(vt)
            assert raw[vt][name + "Id"].strip().rstrip(",") == f"{coded_type} NOT NULL", vt
            entry = {c.name: c for c in raw_snapshot.tables[table].columns}[name + "Id"]
            assert (entry.multi, entry.required) == (True, null == "NOT NULL"), vt
            continue
        expected[(table, name + "Id")] = (f"{former_type} {null}", None)  # the former ...Id column
    assert multi_former == _RAW_ONLY_VALUE_TABLES  # by name: exactly the 4 Energy attributes
    assert multi_ids & {(t, c) for t, c in _RULE6} == _RULE6_MULTI  # exactly the 5 multi rule-6 columns
    for table, name in _RULE6:
        if (table, name) in _RULE6_MULTI:
            # rule 6 made the attribute optional: the snapshot's ``required`` flag shows it (True before, False in
            # _Fixed), the column is on no parent table, and the value tables of the two DDLs are identical
            before = {c.name: c for c in raw_snapshot.tables[table].columns}[name]
            after = {c.name: c for c in fixed_snapshot.tables[table].columns}[name]
            assert (before.multi, before.required) == (True, True), (table, name)
            assert (after.multi, after.required) == (True, False), (table, name)
            assert name not in raw[table] and name not in fixed[table]
            vt = value_table_name(table, name)
            assert raw[vt] == fixed[vt] and vt in raw and vt not in _RAW_ONLY_VALUE_TABLES
            continue
        if (table, name) in _RULE6_IN_CHANGED:
            assert expected[(table, name)][1].endswith(" NULL") and not expected[(table, name)][1].endswith("NOT NULL")
            continue
        before = raw[table][name]
        assert before.endswith("NOT NULL"), (table, name, before)  # newly nullable, not nullable before
        expected[(table, name)] = (before, before[: -len("NOT NULL")] + "NULL")
    assert diff == expected


@pytest.mark.parametrize("clean", [False, True], ids=["plain", "clean"])
@pytest.mark.parametrize("server", _SERVERS)
def test_fixed_generation_has_no_type_or_nullability_warnings(gen, server, clean):  # AC6
    _, messages, stderr = gen(_FIXED, server, clean)  # gen asserts the CLI exit code is 0
    forbidden = ("Could not determine SQL data type", "unrecognized data type")
    for text in [*messages, stderr]:
        assert not any(f in text for f in forbidden)


@pytest.mark.parametrize("clean", [False, True], ids=["plain", "clean"])
@pytest.mark.parametrize("server", _SERVERS)
def test_fixed_real_file_guid_comparison_type_and_reserved_word(gen, server, clean):  # AC7, AC8, AC9
    ddl = gen(_FIXED, server, clean)[0]
    tables = _columns(ddl)
    guid_type = "uniqueidentifier" if server == "mssql" else "uuid"

    guid_columns = {
        ("DiagStagingMeasurement", "KeyElementGUID"),
        ("DiagStagingHNMeasurement", "KeyElementGUID"),
        ("DiagStagingLungMeasurement", "KeyElementGUID"),
        ("DiagStagingBreastMeasurement", "KeyElementGUID"),
        ("DiagStagingProstMeasurement", "KeyElementGUID"),
        ("RTTreatedFieldFraction_LogFile", "LogFileGUID"),
        ("O3Measurement", "KeyElementGUID"),
        ("O3Relationship", "KeyElementGUID1"),
        ("O3Relationship", "KeyElementGUID2"),
    }
    assert len(guid_columns) == 9
    for table, column in guid_columns:
        assert tables[table][column] == f"{guid_type} NOT NULL"
    # and no other column carries the GUID type
    assert sum(d.startswith(f"{guid_type} ") for cols in tables.values() for d in cols.values()) == 9

    string_type = "varchar(max)" if server == "mssql" else "text"
    coded_type = "varchar(32)" if server == "mssql" else "text"
    # the coded column defaults to the code of its own '=' member (#253)
    assert tables["ReirradiationEvaluation_DVHMetric"]["DVHMetricComparisonTypeId"] == (
        f"{coded_type} NOT NULL DEFAULT 'O3_0560040_00011'"
    )

    reserved = "[References]" if server == "mssql" else '"References"'
    assert tables["RTTreatedPlanQAMeasurement"][reserved] == f"{string_type} NOT NULL"
    assert "References" not in tables["RTTreatedPlanQAMeasurement"]
