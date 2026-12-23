"""Preflight of ``py-o3 load-aria`` (spec 2026-12-04-aria-load.md 7.1): every failure is a ``PreflightError`` with a
fixed message and no value, raised before anything is written. Mocked connections; SYNTHETIC_ values only."""
from __future__ import annotations

import hashlib
import json
import re
import shutil
from pathlib import Path

import pytest

from aria_load import patient_class, preflight, queries
from aria_load.maps import MapError
from aria_load.preflight import PreflightError, expected_schema_sha256, run_preflight
from helpers.enums import ServerToConnect
from sql import o3_probes
from sql.connection.mssql import ConfigError
from sql.data_model_to_sql import foreign_keys
from tests.aria_load.aria_fakes import (
    FIXED_SCHEMA,
    RUN_START,
    FakeConfig,
    FakeConnection,
    dwh_answers,
    o3_answers,
    schema_sha,
)

LEAK = "SYNTHETIC_DRIVER_SECRET_VALUE"


class Env:
    """The two fake servers and a ``create_connection`` that records which ones were asked for."""

    def __init__(self, o3_answers_=None, o3_error=None, aura_error=None, dwh_answers_=None) -> None:
        self.o3_conn = FakeConnection(o3_answers_ if o3_answers_ is not None else o3_answers())
        self.aura_conn = FakeConnection(dwh_answers_ if dwh_answers_ is not None else dwh_answers())
        self.o3 = FakeConfig("FAKE_O3_HOST", "FAKE_O3_DB", o3_error or self.o3_conn)
        self.aura = FakeConfig("FAKE_AURA_HOST", "FAKE_AURA_DB", aura_error or self.aura_conn)
        self.requested: list[ServerToConnect] = []

    def create(self, server: ServerToConnect) -> FakeConfig:
        self.requested.append(server)
        return self.o3 if server is ServerToConnect.O3 else self.aura


def _fail(env: Env, **kw) -> PreflightError:
    with pytest.raises(PreflightError) as info:
        run_preflight(dry_run=False, create_connection=env.create, **kw)
    return info.value


class TestHealthyPreflight:
    def test_returns_connections_maps_schema_and_run_start(self):
        env = Env()
        result = run_preflight(dry_run=False, create_connection=env.create)
        assert result.run_start == RUN_START and result.run_start.tzinfo is None
        assert result.o3_server == "FAKE_O3_HOST" and result.o3_database == "FAKE_O3_DB"
        assert result.o3_connection is env.o3_conn and result.aura_connection is env.aura_conn
        assert result.maps.sex is not None
        assert result.schema.column("Patient", "Patient_MRN") == "MRN"
        assert result.patient_class_rules == patient_class.load_patient_class_rules()

    def test_run_start_is_read_from_the_o3_server_clock(self):
        env = Env()
        run_preflight(dry_run=False, create_connection=env.create)
        assert any("SELECT SYSUTCDATETIME()" in sql for sql, _ in env.o3_conn.statements)

    def test_preflight_only_reads(self):
        env = Env()
        run_preflight(dry_run=False, create_connection=env.create)
        for sql, _ in env.o3_conn.statements:
            assert sql.lstrip().upper().startswith("SELECT"), "preflight must not write"

    def test_newest_version_row_is_the_one_checked(self):
        env = Env()
        run_preflight(dry_run=False, create_connection=env.create)
        sql = next(s for s, _ in env.o3_conn.statements if "O3SchemaVersion" in s)
        assert "TOP (1)" in sql and "ORDER BY O3SchemaVersionId DESC" in sql

    def test_close_closes_both_connections(self):
        env = Env()
        result = run_preflight(dry_run=False, create_connection=env.create)
        result.close()
        assert env.o3_conn.closed and env.aura_conn.closed


def _lacks(table: str, column: str, more: int = 0) -> str:
    text = preflight.MSG_DWH.format(table=table, column=column)
    return text + (f" (and {more} more)" if more else "")


class TestDwhColumnProbe:
    def test_message_constants_are_exact(self):
        assert preflight.MSG_DWH == "the DWH lacks {table}.{column}, which load-aria reads"
        assert preflight.MSG_DWH_READ == "the DWH schema cannot be read ({error_class})"

    def test_all_columns_present_passes(self):
        run_preflight(dry_run=False, create_connection=Env().create)

    def test_case_insensitive_compare(self):
        env = Env(dwh_answers_=dwh_answers(lowercase=True))
        run_preflight(dry_run=False, create_connection=env.create)

    def test_extra_tables_and_columns_are_ignored(self):
        answers = dwh_answers()
        answers[0][1].extend([("SYNTHETIC_FAKE_TABLE", "FAKE_COL"), ("DimPatient", "FAKE_EXTRA")])
        run_preflight(dry_run=False, create_connection=Env(dwh_answers_=answers).create)

    def test_probe_is_one_query_with_a_bound_schema_parameter(self):
        env = Env()
        run_preflight(dry_run=False, create_connection=env.create)
        probes = [(sql, params) for sql, params in env.aura_conn.statements if "INFORMATION_SCHEMA" in sql]
        assert len(probes) == 1 and len(env.aura_conn.statements) == 1
        sql, params = probes[0]
        assert "INFORMATION_SCHEMA.COLUMNS" in sql and "TABLE_SCHEMA = ?" in sql
        assert params == ("DWH",)
        assert "DWH'" not in sql and "'DWH" not in sql  # the schema name is bound, never in the text

    def test_probe_ends_its_read_transaction(self):
        # #208: pyodbc autocommit is off; the probe rolls back like the O3 checks, and a failing rollback is ignored
        env = Env()
        run_preflight(dry_run=False, create_connection=env.create)
        assert env.aura_conn.rollbacks == 1

        def broken():
            raise RuntimeError(LEAK)
        env = Env()
        env.aura_conn.rollback = broken
        run_preflight(dry_run=False, create_connection=env.create)

    def test_missing_column_fails_naming_it(self):
        table, column = "DimPlan", queries.DWH_COLUMNS["DimPlan"][3]
        env = Env(dwh_answers_=dwh_answers(drop_columns=[(table, column)]))
        err = _fail(env)
        assert str(err) == _lacks(table, column)
        assert env.aura_conn.closed

    def test_missing_table_names_its_first_column(self):
        env = Env(dwh_answers_=dwh_answers(drop_tables=["DimLocation"]))
        err = _fail(env)
        assert str(err) == _lacks("DimLocation", queries.DWH_COLUMNS["DimLocation"][0], len(queries.DWH_COLUMNS["DimLocation"]) - 1)

    def test_first_missing_column_is_in_dwh_columns_order(self):
        # the later table's column is dropped first in the list; the earlier table's column still wins
        early = ("DimPatient", queries.DWH_COLUMNS["DimPatient"][2])
        late = ("DimPlan", queries.DWH_COLUMNS["DimPlan"][1])
        env = Env(dwh_answers_=dwh_answers(drop_columns=[late, early]))
        assert str(_fail(env)) == _lacks(*early, 1)

    def test_two_missing_columns_add_and_one_more_outside_the_constant(self):
        a, b = ("DimPatient", "PatientId"), ("DimPatient", "PatientDateOfBirth")
        env = Env(dwh_answers_=dwh_answers(drop_columns=[b, a]))
        err = str(_fail(env))
        assert err == _lacks("DimPatient", "PatientId", 1) == preflight.MSG_DWH.format(
            table="DimPatient", column="PatientId") + " (and 1 more)"
        assert "(and" not in preflight.MSG_DWH

    def test_n_counts_every_missing_column_after_the_first(self):
        drops = [("DimPatient", "PatientId"), ("DimPlan", queries.DWH_COLUMNS["DimPlan"][0])]
        env = Env(dwh_answers_=dwh_answers(drop_columns=drops, drop_tables=["DimLookup"]))
        n_lookup = len(queries.DWH_COLUMNS["DimLookup"])
        assert str(_fail(env)) == _lacks("DimPatient", "PatientId", 1 + n_lookup)

    def test_probe_failure_gives_the_class_name_only(self):
        env = Env(dwh_answers_=[("INFORMATION_SCHEMA", RuntimeError(LEAK))])
        err = _fail(env)
        assert str(err) == preflight.MSG_DWH_READ.format(error_class="RuntimeError")
        assert LEAK not in str(err) and err.__cause__ is None and err.__context__ is None
        assert env.aura_conn.closed

    def test_probe_runs_before_any_o3_connection(self):
        env = Env(dwh_answers_=dwh_answers(drop_tables=["DimPatient"]))
        _fail(env)
        assert env.requested == [ServerToConnect.Aura] and env.o3.opened == 0

    def test_failure_closes_the_aura_connection_in_a_dry_run(self):
        env = Env(dwh_answers_=dwh_answers(drop_tables=["DimPatient"]))
        with pytest.raises(PreflightError):
            run_preflight(dry_run=True, create_connection=env.create)
        assert env.aura_conn.closed

    def test_dry_run_runs_the_probe(self):
        env = Env()
        run_preflight(dry_run=True, create_connection=env.create)
        assert any("INFORMATION_SCHEMA.COLUMNS" in sql for sql, _ in env.aura_conn.statements)

    def test_probe_is_documented_in_the_module_docstring(self):
        doc = preflight.__doc__
        assert "INFORMATION_SCHEMA" in doc and "synonym" in doc.lower() and "case-insensitive" in doc
        assert "login" in doc


def _rules_file(tmp_path: Path, mutate=None, raw: str | None = None) -> Path:
    data = json.loads(patient_class.DEFAULT_RULES_PATH.read_text(encoding="utf-8"))
    if mutate is not None:
        mutate(data)
    target = tmp_path / "patient_class_rules.json"
    target.write_text(raw if raw is not None else json.dumps(data), encoding="utf-8")
    return target


class TestPatientClassRules:
    def test_message_constant_is_exact(self):
        assert preflight.MSG_PATIENT_CLASS == "the patient class rules file does not validate: {detail}"

    def test_default_path_is_the_packaged_rules(self):
        result = run_preflight(dry_run=True, create_connection=Env().create)
        assert isinstance(result.patient_class_rules, patient_class.PatientClassRules)
        assert result.patient_class_rules == patient_class.load_patient_class_rules(patient_class.DEFAULT_RULES_PATH)

    def test_rules_path_is_overridable_and_the_rules_are_exposed(self, tmp_path):
        def mutate(data):
            data["rules_version"] = "SYNTHETIC_V"
        path = _rules_file(tmp_path, mutate)
        result = run_preflight(dry_run=True, create_connection=Env().create, patient_class_rules_path=path)
        assert result.patient_class_rules.rules_version == "SYNTHETIC_V"

    def test_exposed_in_a_full_run_too(self):
        result = run_preflight(dry_run=False, create_connection=Env().create)
        assert result.patient_class_rules.rules_version

    @pytest.mark.parametrize("variant", ["missing_key", "not_a_list", "non_string", "not_json", "absent_file"])
    def test_a_bad_rules_file_fails_with_the_fixed_message_naming_file_and_key_only(self, tmp_path, variant):
        key = "strong_terms"
        if variant == "missing_key":
            path = _rules_file(tmp_path, lambda d: d.pop(key))
        elif variant == "not_a_list":
            path = _rules_file(tmp_path, lambda d: d.__setitem__(key, "SYNTHETIC_VALUE_LEAK"))
        elif variant == "non_string":
            path = _rules_file(tmp_path, lambda d: d.__setitem__(key, [7, "SYNTHETIC_VALUE_LEAK"]))
        elif variant == "not_json":
            path = _rules_file(tmp_path, raw="{SYNTHETIC_VALUE_LEAK")
        else:
            path = tmp_path / "patient_class_rules.json"
        env = Env()
        for dry in (True, False):
            with pytest.raises(PreflightError) as info:
                run_preflight(dry_run=dry, create_connection=env.create, patient_class_rules_path=path)
            err = info.value
            text = str(err)
            assert text.startswith("the patient class rules file does not validate: ")
            assert "patient_class_rules.json" in text
            if variant in ("missing_key", "not_a_list", "non_string"):
                assert key in text
            assert "SYNTHETIC_VALUE_LEAK" not in text and str(tmp_path) not in text
            assert err.__cause__ is None and err.__context__ is None
            # the detail starts with the file name: "patient class rules file" is said once
            assert text.startswith("the patient class rules file does not validate: patient_class_rules.json ")
            assert text.count("patient class rules file") == 1

    def test_detail_is_the_map_error_text(self, tmp_path):
        path = _rules_file(tmp_path, lambda d: d.pop("weak_terms"))
        with pytest.raises(MapError) as expected:
            patient_class.load_patient_class_rules(path)
        err = _fail(Env(), patient_class_rules_path=path)
        assert str(err) == preflight.MSG_PATIENT_CLASS.format(detail=str(expected.value))

    def test_a_bad_rules_file_never_reaches_a_connection(self, tmp_path):
        env = Env()
        path = _rules_file(tmp_path, lambda d: d.pop("weak_terms"))
        with pytest.raises(PreflightError):
            run_preflight(dry_run=False, create_connection=env.create, patient_class_rules_path=path)
        assert env.requested == []

    def test_rules_are_loaded_right_after_the_maps(self, tmp_path):
        # a bad maps dir wins over a bad rules file (the maps load first)
        path = _rules_file(tmp_path, lambda d: d.pop("weak_terms"))
        err = _fail(Env(), maps_dir=tmp_path, patient_class_rules_path=path)
        assert str(err).startswith("the Aria map files do not validate")


class TestPatientClassColumns:
    @pytest.mark.parametrize("column", ["ctrPatientSer", "PatientLastName", "PatientFirstName", "PatientType",
                                        "HstryUserName"])
    def test_a_missing_cohort_column_fails_preflight(self, column):
        assert column in queries.DWH_COLUMNS["DimPatient"]
        env = Env(dwh_answers_=dwh_answers(drop_columns=[("DimPatient", column)]))
        err = _fail(env)
        assert str(err) == _lacks("DimPatient", column)
        assert env.requested == [ServerToConnect.Aura]


class TestExpectedSha:
    def test_is_the_sha_of_the_packaged_file_computed_now(self):
        assert expected_schema_sha256() == schema_sha()

    def test_no_hash_is_hard_coded(self, tmp_path):
        """A different schema file with its own hash passes; the packaged hash would fail it."""
        other = tmp_path / "O3_other.json"
        shutil.copy(FIXED_SCHEMA, other)
        other.write_bytes(other.read_bytes() + b" ")  # still valid JSON
        digest = hashlib.sha256(other.read_bytes()).hexdigest()
        assert digest != schema_sha()
        env = Env(o3_answers(sha=digest))
        run_preflight(dry_run=False, create_connection=env.create, schema_file=other)
        with pytest.raises(PreflightError):
            run_preflight(dry_run=False, create_connection=Env().create, schema_file=other)

    def test_source_text_holds_no_64_hex_digest(self):
        text = Path(preflight.__file__).read_text(encoding="utf-8")
        assert not re.search(r"[0-9a-f]{64}", text)


class TestSchemaStringCodeNotUnique:
    """A StandardValueCodes ValueError during the schema build is MSG_SCHEMA: the class name only (D8)."""

    def _schema_with_shared_code(self, tmp_path: Path) -> tuple[Path, str]:
        data = json.loads(FIXED_SCHEMA.read_text(encoding="utf-8"))
        attributes = [a for ke in data for a in ke["list_attributes"]]
        coded = next(a for a in attributes if a.get("StandardValuesList"))
        # Patient_MRN and Patient_AnonPatID are special-cased by code in the column build: leave them alone
        plain = next(a for a in attributes if not a.get("StandardValuesList")
                     and a["StringCode"] not in ("Patient_MRN", "Patient_AnonPatID"))
        plain["StringCode"] = coded["StringCode"]
        other = tmp_path / "SYNTHETIC_O3_shared_code.json"
        other.write_text(json.dumps(data), encoding="utf-8")
        return other, coded["StringCode"]

    def test_the_value_error_becomes_msg_schema_without_the_code_or_a_value(self, tmp_path):
        other, string_code = self._schema_with_shared_code(tmp_path)
        env = Env()
        err = _fail(env, schema_file=other)
        assert str(err) == preflight.MSG_SCHEMA.format(error_class="ValueError")
        assert string_code not in str(err)
        assert "not unique" not in str(err)
        assert env.requested == []  # stopped before any connection
        # the exact fixed text above is the whole output: it names neither the string code nor any value


class TestOneCheckFails:
    def test_wrong_schema_sha(self):
        env = Env(o3_answers(sha="0" * 64))
        err = _fail(env)
        assert "O3_20261106_Fixed.json" in str(err)
        assert "0" * 64 not in str(err) and schema_sha() not in str(err)

    def test_sha_compare_is_case_insensitive_hex(self):
        env = Env(o3_answers(sha=schema_sha().upper()))
        run_preflight(dry_run=False, create_connection=env.create)

    def test_no_version_row(self):
        err = _fail(Env(o3_answers(version_rows=[])))
        assert "O3SchemaVersion" in str(err)

    def test_version_table_missing(self):
        env = Env([("O3SchemaVersion", RuntimeError(LEAK))])
        err = _fail(env)
        assert LEAK not in str(err) and "O3SchemaVersion" in str(err)

    @pytest.mark.parametrize("flags", ["", "clean,include_lookup", "not_phi_allowed", "phi_allowed_x"])
    def test_phi_allowed_missing(self, flags):
        err = _fail(Env(o3_answers(flags=flags)))
        assert "phi-allowed" in str(err)

    def test_phi_allowed_among_other_flags(self):
        run_preflight(dry_run=False, create_connection=Env(o3_answers(flags="phi_allowed")).create)

    def test_aria_source_key_missing(self):
        err = _fail(Env(o3_answers(sidecar=False)))
        assert "AriaSourceKey" in str(err)

    def test_coded_columns_not_foreign_keys_of_the_lookup(self):
        """A database built by the older generator has the same SHA and flags but no coded foreign key (#253)."""
        env = Env(o3_answers(coded_fk=False))
        err = _fail(env)
        assert str(err) == preflight.MSG_CODED_FK
        assert "SexAtBirthId" in str(err) and "StandardValuesLookup" in str(err)
        assert env.o3_conn.closed and env.aura_conn.closed

    def test_coded_fk_probe_is_a_parameterized_select_on_sys_foreign_keys(self):
        env = Env()
        run_preflight(dry_run=False, create_connection=env.create)
        probes = [(sql, params) for sql, params in env.o3_conn.statements
                  if "sys.foreign_keys" in sql and params[0] == "Patient"]
        assert len(probes) == 1  # the Patient_Race statement is the race probe's (TestRaceValueTable)
        sql, params = probes[0]
        assert sql.lstrip().upper().startswith("SELECT") and "?" in sql
        assert sql is o3_probes.CODED_FK_SQL
        assert params == ("Patient", foreign_keys.LOOKUP_TABLE_NAME, "SexAtBirthId", "NumericCode")
        assert params[1] is foreign_keys.LOOKUP_TABLE_NAME
        assert not any(name in sql for name in params), "names are bound, not written into the statement"

    def test_coded_fk_probe_column_comes_from_the_schema(self):
        env = Env()
        result = run_preflight(dry_run=False, create_connection=env.create)
        (_, params), = [s for s in env.o3_conn.statements if "sys.foreign_keys" in s[0] and s[1][0] == "Patient"]
        assert params[2] == result.schema.column("Patient", "Patient_SexAtBirth")

    def test_coded_fk_probe_error_gives_the_fixed_message(self):
        env = Env([("sys.foreign_keys", RuntimeError(LEAK)), *o3_answers()])
        err = _fail(env)
        assert str(err) == preflight.MSG_CODED_FK and LEAK not in str(err)
        assert err.__cause__ is None and err.__context__ is None

    def test_coded_fk_probe_without_a_row_fails(self):
        env = Env([("sys.foreign_keys", []), *o3_answers()])
        assert str(_fail(env)) == preflight.MSG_CODED_FK

    def test_earlier_checks_win_over_the_coded_fk_check(self):
        assert "O3_20261106_Fixed.json" in str(_fail(Env(o3_answers(sha="0" * 64, coded_fk=False))))
        assert "AriaSourceKey" in str(_fail(Env(o3_answers(sidecar=False, coded_fk=False))))

    @pytest.mark.parametrize("table", ["Patient", "StandardValuesLookup"])
    def test_a_table_the_login_cannot_see_is_named(self, table):
        """OBJECT_ID is NULL for a table the login has no permission on; that is not an old database (#258)."""
        env = Env(o3_answers(invisible=table))
        err = _fail(env)
        assert str(err) == preflight.MSG_NOT_VISIBLE.format(table=table) != preflight.MSG_CODED_FK
        assert err.__cause__ is None and err.__context__ is None
        assert env.o3_conn.closed and env.aura_conn.closed

    def test_the_lookup_is_not_asked_for_after_patient_is_not_visible(self):
        env = Env(o3_answers(invisible="Patient"))
        _fail(env)
        visible = [params for sql, params in env.o3_conn.statements if sql is o3_probes.VISIBLE_SQL]
        assert visible == [("Patient",)]
        assert not any("sys.foreign_keys" in sql for sql, _ in env.o3_conn.statements)

    def test_an_invisible_table_does_not_turn_the_sidecar_check_off(self):
        """The fake distinguishes the visibility statement from the AriaSourceKey one by the bound name."""
        env = Env(o3_answers(invisible="Patient"))
        _fail(env)
        assert any(sql == preflight._SIDECAR_SQL for sql, _ in env.o3_conn.statements)
        assert str(_fail(Env(o3_answers(sidecar=False, invisible="Patient")))) == preflight.MSG_SIDECAR

    def test_a_visibility_error_names_the_table_not_the_driver_message(self):
        env = Env([("OBJECT_ID(?", RuntimeError(LEAK)), *o3_answers()])
        err = _fail(env)
        assert str(err) == preflight.MSG_NOT_VISIBLE.format(table="Patient") and LEAK not in str(err)
        assert err.__cause__ is None and err.__context__ is None

    def test_the_checks_run_in_the_order_version_sidecar_visible_coded_fk_race_clock(self):
        env = Env()
        run_preflight(dry_run=False, create_connection=env.create)
        statements = [sql for sql, _ in env.o3_conn.statements]
        assert statements == [o3_probes.VERSION_SQL, preflight._SIDECAR_SQL, o3_probes.VISIBLE_SQL,
                              o3_probes.VISIBLE_SQL, o3_probes.CODED_FK_SQL, o3_probes.RACE_COLUMN_SQL,
                              o3_probes.VISIBLE_SQL, o3_probes.CODED_FK_SQL, preflight._CLOCK_SQL]
        assert [params for _, params in env.o3_conn.statements][5:8] == [
            ("Patient", "RaceId"), ("Patient_Race",),
            ("Patient_Race", foreign_keys.LOOKUP_TABLE_NAME, "RaceId", foreign_keys.LOOKUP_KEY_COLUMN)]

    @pytest.mark.parametrize("answers", [
        dict(race_column=True), dict(race_fk=False), dict(invisible="Patient_Race")], ids=lambda a: next(iter(a)))
    def test_the_race_probe_refuses_before_the_clock_and_any_write(self, answers):
        """#270 AC15: a database whose Patient has RaceId, whose Patient_Race is not visible, or whose Patient_Race
        has no foreign key to the lookup is refused by the preflight, which is before the first write."""
        env = Env(o3_answers(**answers))
        err = _fail(env)
        expected = (preflight.MSG_NOT_VISIBLE.format(table="Patient_Race") if "invisible" in answers
                    else preflight.MSG_PRE_270)
        assert str(err) == expected and err.__cause__ is None and err.__context__ is None
        assert env.o3_conn.closed and env.aura_conn.closed
        statements = [sql for sql, _ in env.o3_conn.statements]
        assert preflight._CLOCK_SQL not in statements
        assert not [s for s in statements if s.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE", "MERGE"))]

    def test_a_race_probe_sql_error_or_missing_row_is_the_rebuild_message_without_the_driver_text(self):
        err = _fail(Env([("COL_LENGTH", RuntimeError(LEAK)), *o3_answers()]))
        assert str(err) == preflight.MSG_PRE_270 and LEAK not in str(err)
        assert err.__cause__ is None and err.__context__ is None
        assert str(_fail(Env([("COL_LENGTH", []), *o3_answers()]))) == preflight.MSG_PRE_270

    def test_earlier_probes_win_over_the_race_probe(self):
        assert str(_fail(Env(o3_answers(coded_fk=False, race_column=True)))) == preflight.MSG_CODED_FK
        assert str(_fail(Env(o3_answers(invisible="Patient", race_column=True)))) == preflight.MSG_NOT_VISIBLE.format(
            table="Patient")

    def test_each_earlier_failure_wins_over_the_later_checks(self):
        everything_wrong = dict(coded_fk=False, invisible="Patient")
        assert str(_fail(Env(o3_answers(sha="0" * 64, **everything_wrong)))) == preflight.MSG_VERSION
        assert str(_fail(Env(o3_answers(flags="clean", **everything_wrong)))) == preflight.MSG_PHI
        assert str(_fail(Env(o3_answers(sidecar=False, **everything_wrong)))) == preflight.MSG_SIDECAR
        assert str(_fail(Env(o3_answers(**everything_wrong)))) == preflight.MSG_NOT_VISIBLE.format(table="Patient")
        assert str(_fail(Env(o3_answers(coded_fk=False)))) == preflight.MSG_CODED_FK

    @pytest.mark.parametrize("answers", [
        [("O3SchemaVersion", RuntimeError(LEAK))],
        [("O3SchemaVersion", [(schema_sha(), "phi_allowed")]), ("OBJECT_ID(?", RuntimeError(LEAK))],
        [("O3SchemaVersion", [(schema_sha(), "phi_allowed")]), ("OBJECT_ID(?", lambda table: [(1,)]),
         ("sys.foreign_keys", RuntimeError(LEAK))],
    ], ids=["version", "visibility", "coded_fk"])
    def test_a_driver_error_in_a_shared_step_never_reaches_the_message(self, answers):
        err = _fail(Env(answers))
        assert LEAK not in str(err) and err.__cause__ is None and err.__context__ is None

    def test_invalid_map(self, tmp_path):
        (tmp_path / "sex.json").write_text("{not json", encoding="utf-8")
        err = _fail(Env(), maps_dir=tmp_path)
        assert "map" in str(err).lower()

    def test_invalid_map_never_reaches_a_connection(self, tmp_path):
        env = Env()
        with pytest.raises(PreflightError):
            run_preflight(dry_run=False, create_connection=env.create, maps_dir=tmp_path)
        assert env.requested == []

    def test_aura_connection_failure_gives_class_name_not_message(self):
        env = Env(aura_error=RuntimeError(LEAK))
        err = _fail(env)
        assert "RuntimeError" in str(err) and LEAK not in str(err)
        assert err.__cause__ is None and err.__context__ is None

    def test_o3_connection_failure_closes_the_aura_connection(self):
        env = Env(o3_error=OSError(LEAK))
        err = _fail(env)
        assert "OSError" in str(err) and LEAK not in str(err)
        assert env.aura_conn.closed

    def test_config_error_from_create_connection(self):
        def boom(_server):
            raise ValueError(LEAK)
        with pytest.raises(PreflightError) as info:
            run_preflight(dry_run=False, create_connection=boom)
        assert LEAK not in str(info.value) and "ValueError" in str(info.value)

    def test_a_failed_check_closes_what_was_opened(self):
        env = Env(o3_answers(sha="1" * 64))
        _fail(env)
        assert env.o3_conn.closed and env.aura_conn.closed

    def test_server_clock_unreadable(self):
        env = Env([("O3SchemaVersion", [(schema_sha(), "phi_allowed")]), ("sys.foreign_keys", [(1,)]),
                   ("COL_LENGTH", [(None,)]), ("OBJECT_ID", [(1,)]), ("SYSUTCDATETIME", [])])
        err = _fail(env)
        assert "time" in str(err).lower()

    def test_messages_are_fixed_text(self):
        """Two runs that differ only in the secret value give the identical message."""
        a = _fail(Env(aura_error=RuntimeError("SYNTHETIC_A")))
        b = _fail(Env(aura_error=RuntimeError("SYNTHETIC_B")))
        assert str(a) == str(b)


class TestDryRun:
    def test_never_asks_for_the_o3_connection(self):
        env = Env()
        result = run_preflight(dry_run=True, create_connection=env.create)
        assert env.requested == [ServerToConnect.Aura]
        assert result.o3_connection is None and result.o3_server is None and result.o3_database is None
        assert env.o3.opened == 0 and env.o3_conn.statements == []

    def test_skips_the_o3_checks_even_when_o3_is_unhealthy(self):
        env = Env(o3_answers(sha="2" * 64, flags="", sidecar=False, coded_fk=False))
        run_preflight(dry_run=True, create_connection=env.create)

    def test_still_validates_maps_and_the_dwh_connection(self, tmp_path):
        with pytest.raises(PreflightError):
            run_preflight(dry_run=True, create_connection=Env().create, maps_dir=tmp_path)
        with pytest.raises(PreflightError):
            run_preflight(dry_run=True, create_connection=Env(aura_error=OSError()).create)

    def test_run_start_is_a_naive_datetime(self):
        result = run_preflight(dry_run=True, create_connection=Env().create)
        assert result.run_start.tzinfo is None


class TestSharedProbes:
    """The preflight composes ``sql.o3_probes``; it keeps no copy of a statement or a message (#258)."""

    def test_the_names_preflight_binds_are_the_probe_objects(self):
        assert preflight.SCHEMA_FILE is o3_probes.PACKAGED_SCHEMA_FILE
        assert preflight.expected_schema_sha256 is o3_probes.expected_schema_sha256
        assert preflight.PHI_FLAG is o3_probes.PHI_FLAG
        assert preflight.CODED_FK_PARENT_TABLE is o3_probes.CODED_FK_PARENT_TABLE
        assert preflight.CODED_FK_ATTRIBUTE == "Patient_SexAtBirth"

    @pytest.mark.parametrize("name", ["MSG_O3", "MSG_VERSION_READ", "MSG_VERSION", "MSG_PHI", "MSG_NOT_VISIBLE",
                                      "MSG_CODED_FK", "MSG_PRE_270"])
    def test_every_shared_message_is_re_exported_by_name(self, name):
        assert getattr(preflight, name) is getattr(o3_probes, name)

    def test_preflight_has_no_statement_or_lookup_name_of_its_own(self):
        for name in ("_CODED_FK_SQL", "CODED_FK_LOOKUP_TABLE", "_VERSION_SQL"):
            assert not hasattr(preflight, name), name

    def test_the_executed_statements_and_names_are_the_probe_objects(self):
        env = Env()
        run_preflight(dry_run=False, create_connection=env.create)
        by_sql = {id(sql): params for sql, params in env.o3_conn.statements}
        assert id(o3_probes.VERSION_SQL) in by_sql and id(o3_probes.CODED_FK_SQL) in by_sql
        assert by_sql[id(o3_probes.CODED_FK_SQL)][1] is foreign_keys.LOOKUP_TABLE_NAME

    def test_the_ingest_schema_path_is_the_same_file(self):
        from dicom_ingest import coded_values
        assert coded_values.O3_SCHEMA_PATH is o3_probes.PACKAGED_SCHEMA_FILE

    def test_the_module_docstring_names_the_visibility_check(self):
        assert "StandardValuesLookup" in preflight.__doc__ and "can see them" in preflight.__doc__


def test_packaged_schema_file_is_the_2026_fixed_file():
    assert preflight.SCHEMA_FILE.name == "O3_20261106_Fixed.json"
    json.loads(preflight.SCHEMA_FILE.read_text(encoding="utf-8"))


# ------------------------------------------------------------------ ConfigError text and settings source (A12, A8)

class RaisingCreate:
    """A ``create_connection`` that raises ``error`` for ``server`` and answers from ``env`` otherwise."""

    def __init__(self, env: Env, server: ServerToConnect, error: Exception) -> None:
        self.env, self.server, self.error = env, server, error

    def __call__(self, server: ServerToConnect) -> FakeConfig:
        if server is self.server:
            raise self.error
        return self.env.create(server)


def _fail_create(create, dry_run: bool = False) -> PreflightError:
    with pytest.raises(PreflightError) as info:
        run_preflight(dry_run=dry_run, create_connection=create)
    return info.value


class TestConfigErrorText:
    @pytest.mark.parametrize(("server", "template"), [(ServerToConnect.Aura, preflight.MSG_AURA),
                                                      (ServerToConnect.O3, preflight.MSG_O3)])
    def test_a_config_error_prints_its_text(self, server, template):
        text = "Missing required config key 'FAKE_KEY' in the environment."
        error = _fail_create(RaisingCreate(Env(), server, ConfigError(text)))
        assert str(error) == template.format(error_class=text)
        assert text in str(error) and "ConfigError" not in str(error)

    def test_the_aura_message_reads_as_documented(self):
        error = _fail_create(RaisingCreate(Env(), ServerToConnect.Aura, ConfigError("FAKE_TEXT")))
        assert str(error) == "cannot open the DWH (Aura) connection (FAKE_TEXT)"

    @pytest.mark.parametrize("server", [ServerToConnect.Aura, ServerToConnect.O3])
    def test_another_exception_still_prints_the_class_name(self, server):
        error = _fail_create(RaisingCreate(Env(), server, RuntimeError("SYNTHETIC_CREATE_VALUE")))
        template = preflight.MSG_AURA if server is ServerToConnect.Aura else preflight.MSG_O3
        assert str(error) == template.format(error_class="RuntimeError")
        assert "SYNTHETIC_CREATE_VALUE" not in str(error)

    @pytest.mark.parametrize("server", [ServerToConnect.Aura, ServerToConnect.O3])
    def test_the_error_is_raised_outside_the_except_block(self, server):
        error = _fail_create(RaisingCreate(Env(), server, ConfigError("FAKE_TEXT")))
        assert error.__cause__ is None and error.__context__ is None and error.__suppress_context__ is False

    @pytest.mark.parametrize("server", [ServerToConnect.Aura, ServerToConnect.O3])
    @pytest.mark.parametrize("kind", ["config", "other", "connect"])
    def test_no_sentinel_value_reaches_stdout_or_stderr(self, server, kind, capsys):
        sentinel = "SYNTHETIC_SENTINEL_VALUE_1"
        if kind == "config":  # a ConfigError names keys and fixed text, never a value
            create = RaisingCreate(Env(), server, ConfigError("Missing required config key 'FAKE_KEY'"))
        elif kind == "other":
            create = RaisingCreate(Env(), server, RuntimeError(sentinel))
        else:
            kw = {"aura_error": RuntimeError(sentinel)} if server is ServerToConnect.Aura else {"o3_error": RuntimeError(sentinel)}
            create = Env(**kw).create
        error = _fail_create(create)
        out, err = capsys.readouterr()
        assert sentinel not in out + err + str(error) + repr(error)

    def test_the_message_constants_are_unchanged(self):
        assert preflight.MSG_AURA == "cannot open the DWH (Aura) connection ({error_class})"
        assert preflight.MSG_O3 == o3_probes.MSG_O3 == "cannot open the O3 connection ({error_class})"


class TestSettingsSource:
    def test_trailing_fields_default_to_none_so_positional_construction_works(self):
        fields = list(preflight.Preflight.__dataclass_fields__)
        assert fields[-3:] == ["patient_class_rules", "aura_settings_source", "o3_settings_source"]
        pre = preflight.Preflight(None, None, None, None, None, None, RUN_START)
        assert pre.aura_settings_source is None and pre.o3_settings_source is None

    @pytest.mark.parametrize(("aura", "o3"), [("environment", ".env"), (".env", "environment"),
                                              ("environment", "environment"), (".env", ".env")])
    def test_a_write_run_carries_both_sources(self, aura, o3):
        env = Env()
        env.aura.settings_source, env.o3.settings_source = aura, o3
        result = run_preflight(dry_run=False, create_connection=env.create)
        assert (result.aura_settings_source, result.o3_settings_source) == (aura, o3)

    @pytest.mark.parametrize("aura", ["environment", ".env"])
    def test_a_dry_run_carries_the_aura_source_only(self, aura):
        env = Env()
        env.aura.settings_source = aura
        result = run_preflight(dry_run=True, create_connection=env.create)
        assert result.aura_settings_source == aura and result.o3_settings_source is None

    def test_a_fake_config_defaults_to_the_dotenv_source(self):
        assert FakeConfig("FAKE_H", "FAKE_D", FakeConnection([])).settings_source == ".env"
        assert FakeConfig("FAKE_H", "FAKE_D", FakeConnection([]), settings_source="environment").settings_source \
            == "environment"
