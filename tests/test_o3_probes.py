"""The shared O3 probes (``sql/o3_probes.py``): driver-free steps that return a fixed message or None.

Mocked cursors; SYNTHETIC_ / FAKE_ values only. A driver error carries a sentinel that must never reach a message.
"""
from __future__ import annotations

import hashlib
import re
import subprocess
import sys
from pathlib import Path

import pytest

from sql import o3_probes
from sql.data_model_to_sql import foreign_keys
from sql.data_model_to_sql.attribute_to_column import column_name_for

SRC = Path(__file__).resolve().parent.parent / "src"
LEAK = "SYNTHETIC_DRIVER_SECRET_VALUE"
SHA = "a" * 64


class ScriptedCursor:
    """Answers each statement from ``answers`` (statement -> rows, exception or callable of the bound params)."""

    def __init__(self, answers: dict[str, object]) -> None:
        self.answers = answers
        self.calls: list[tuple[str, tuple]] = []
        self._rows: list[tuple] = []

    def execute(self, sql: str, *params):
        self.calls.append((sql, params))
        answer = self.answers[sql]
        if isinstance(answer, BaseException):
            raise answer
        self._rows = list(answer(*params) if callable(answer) else answer)
        return self

    def fetchone(self):
        return self._rows.pop(0) if self._rows else None


class TestModuleContents:
    def test_the_packaged_schema_file_is_the_2026_fixed_file(self):
        assert o3_probes.PACKAGED_SCHEMA_FILE.name == "O3_20261106_Fixed.json"
        assert o3_probes.PACKAGED_SCHEMA_FILE.is_file()

    def test_constants(self):
        assert o3_probes.CODED_FK_PARENT_TABLE == "Patient"
        assert o3_probes.PHI_FLAG == "phi_allowed"

    def test_expected_sha_is_computed_from_the_bytes(self, tmp_path):
        other = tmp_path / "O3_other.json"
        other.write_bytes(b"{}")
        assert o3_probes.expected_schema_sha256(other) == hashlib.sha256(b"{}").hexdigest()

    def test_source_text_holds_no_64_hex_digest(self):
        text = Path(o3_probes.__file__).read_text(encoding="utf-8")
        assert not re.search(r"[0-9a-f]{64}", text)

    def test_messages_are_the_fixed_texts(self):
        assert o3_probes.MSG_O3 == "cannot open the O3 connection ({error_class})"
        assert o3_probes.MSG_VERSION_READ == "O3SchemaVersion cannot be read or has no row"
        assert o3_probes.MSG_VERSION == "the O3 database was not built from the packaged O3_20261106_Fixed.json"
        assert o3_probes.MSG_PHI == "the O3 database was not built with --phi-allowed"
        assert o3_probes.MSG_CODED_FK == (
            "the O3 database was built before coded columns stored O3 codes "
            "(Patient.SexAtBirthId is not a foreign key to StandardValuesLookup); rebuild it from the current DDL")
        assert o3_probes.MSG_NOT_VISIBLE == (
            "{table} does not exist or the O3 login cannot see it; grant the login SELECT on {table}, "
            "or rebuild the database from the current DDL")

    def test_the_lookup_name_is_the_ddl_constant(self):
        cursor = ScriptedCursor({o3_probes.VISIBLE_SQL: [(1,)]})
        assert o3_probes.check_visible(cursor) is None
        assert [params for _, params in cursor.calls] == [("Patient",), (foreign_keys.LOOKUP_TABLE_NAME,)]
        assert cursor.calls[1][1][0] is foreign_keys.LOOKUP_TABLE_NAME


def test_importing_the_probes_does_not_import_pyodbc():
    """ingest-dicom imports this module; an ingest dry run must not need the ODBC driver."""
    code = ("import sys; sys.path.insert(0, sys.argv[1]); import sql.o3_probes; "
            "print('pyodbc' in sys.modules)")
    result = subprocess.run([sys.executable, "-I", "-c", code, str(SRC)], capture_output=True, text=True, check=True)
    assert result.stdout.strip() == "False", result.stderr


class TestCheckVersion:
    def _cursor(self, rows):
        return ScriptedCursor({o3_probes.VERSION_SQL: rows})

    def test_a_matching_row_passes(self):
        assert o3_probes.check_version(self._cursor([(SHA, "clean,phi_allowed")]), SHA, require_phi=True) is None

    def test_sha_and_flags_are_compared_as_before(self):
        cursor = self._cursor([(SHA.upper() + " ", " clean , phi_allowed ")])
        assert o3_probes.check_version(cursor, SHA, require_phi=True) is None

    def test_no_row(self):
        assert o3_probes.check_version(self._cursor([]), SHA, require_phi=False) == o3_probes.MSG_VERSION_READ

    def test_another_sha(self):
        cursor = self._cursor([("b" * 64, "phi_allowed")])
        assert o3_probes.check_version(cursor, SHA, require_phi=True) == o3_probes.MSG_VERSION

    @pytest.mark.parametrize("flags", ["", None, "clean,include_lookup", "not_phi_allowed", "phi_allowed_x"])
    def test_phi_is_required_only_when_asked(self, flags):
        assert o3_probes.check_version(self._cursor([(SHA, flags)]), SHA, require_phi=True) == o3_probes.MSG_PHI
        assert o3_probes.check_version(self._cursor([(SHA, flags)]), SHA, require_phi=False) is None

    def test_the_sha_is_checked_before_the_flags(self):
        cursor = self._cursor([("b" * 64, "")])
        assert o3_probes.check_version(cursor, SHA, require_phi=True) == o3_probes.MSG_VERSION

    def test_a_sql_error_is_the_read_failure_without_the_driver_message(self):
        message = o3_probes.check_version(self._cursor(RuntimeError(LEAK)), SHA, require_phi=True)
        assert message == o3_probes.MSG_VERSION_READ and LEAK not in message


class TestCheckVisible:
    def _cursor(self, hidden=(), error=None, rows=None):
        def answer(table):
            if table == error:
                raise RuntimeError(LEAK)
            return [(0 if table in hidden else 1,)] if rows is None else rows
        return ScriptedCursor({o3_probes.VISIBLE_SQL: answer})

    def test_both_visible(self):
        assert o3_probes.check_visible(self._cursor()) is None

    @pytest.mark.parametrize("table", ["Patient", "StandardValuesLookup"])
    def test_a_table_that_returns_0_names_that_table(self, table):
        message = o3_probes.check_visible(self._cursor(hidden=(table,)))
        assert message == o3_probes.MSG_NOT_VISIBLE.format(table=table)

    def test_patient_is_checked_first_and_the_lookup_is_then_not_queried(self):
        cursor = self._cursor(hidden=("Patient", "StandardValuesLookup"))
        assert o3_probes.check_visible(cursor) == o3_probes.MSG_NOT_VISIBLE.format(table="Patient")
        assert [params for _, params in cursor.calls] == [("Patient",)]

    @pytest.mark.parametrize("table", ["Patient", "StandardValuesLookup"])
    def test_an_error_names_that_table_without_the_driver_message(self, table):
        message = o3_probes.check_visible(self._cursor(error=table))
        assert message == o3_probes.MSG_NOT_VISIBLE.format(table=table) and LEAK not in message

    @pytest.mark.parametrize("table", ["Patient", "StandardValuesLookup"])
    def test_no_row_or_a_null_counts_as_not_visible(self, table):
        for rows in ([], [(None,)]):
            cursor = ScriptedCursor({o3_probes.VISIBLE_SQL: lambda name, rows=rows, table=table:
                                     rows if name == table else [(1,)]})
            assert o3_probes.check_visible(cursor) == o3_probes.MSG_NOT_VISIBLE.format(table=table)

    def test_each_name_is_bound_not_written_into_the_statement(self):
        assert "?" in o3_probes.VISIBLE_SQL
        assert "Patient" not in o3_probes.VISIBLE_SQL and "StandardValuesLookup" not in o3_probes.VISIBLE_SQL


class TestCheckCodedFk:
    def _cursor(self, answer):
        return ScriptedCursor({o3_probes.CODED_FK_SQL: answer})

    def test_the_foreign_key_passes_and_binds_the_four_names_in_order(self):
        cursor = self._cursor([(1,)])
        assert o3_probes.check_coded_fk(cursor, "SexAtBirthId") is None
        (sql, params), = cursor.calls
        assert sql is o3_probes.CODED_FK_SQL
        assert params == ("Patient", "StandardValuesLookup", "SexAtBirthId", "NumericCode")

    @pytest.mark.parametrize("answer", [[(0,)], [], [(None,)]])
    def test_no_foreign_key_fails(self, answer):
        assert o3_probes.check_coded_fk(self._cursor(answer), "SexAtBirthId") == o3_probes.MSG_CODED_FK

    def test_a_sql_error_is_the_failure_without_the_driver_message(self):
        message = o3_probes.check_coded_fk(self._cursor(RuntimeError(LEAK)), "SexAtBirthId")
        assert message == o3_probes.MSG_CODED_FK and LEAK not in message

    def test_the_statement_requires_the_referenced_column(self):
        """The referenced column is joined from sys.columns on the referenced ids; its name is the last placeholder."""
        sql = o3_probes.CODED_FK_SQL
        assert "fkc.referenced_object_id" in sql and "fkc.referenced_column_id" in sql
        assert sql.count("?") == 4 and "rc.name = ?" in sql and sql.index("c.name = ?") < sql.index("rc.name = ?")
        assert "NumericCode" not in sql and "Patient" not in sql, "names are bound, not written into the statement"
        assert sql.lstrip().upper().startswith("SELECT")


class TestCheckRaceValueTable:
    """#270 D10: COL_LENGTH of Patient.RaceId, then Patient_Race visible, then its foreign key to the lookup."""

    def _cursor(self, *, column=None, visible=1, fk=1):
        """``column``, ``visible`` and ``fk`` are rows, an exception or a plain scalar; the latter becomes one row."""
        def rows(value):
            if isinstance(value, (BaseException, list)):
                return value
            return [(value,)]

        def visible_answer(table):
            assert table == "Patient_Race"
            if isinstance(visible, BaseException):
                raise visible
            return rows(visible)

        def fk_answer(*params):
            if isinstance(fk, BaseException):
                raise fk
            return rows(fk)

        return ScriptedCursor({o3_probes.RACE_COLUMN_SQL: rows(column), o3_probes.VISIBLE_SQL: visible_answer,
                               o3_probes.CODED_FK_SQL: fk_answer})

    def test_names_come_from_the_ddl_rules(self):
        assert o3_probes.RACE_COLUMN == "RaceId"
        assert o3_probes.RACE_VALUE_TABLE == "Patient_Race"
        assert column_name_for("Patient_Race", True) == o3_probes.RACE_COLUMN
        assert foreign_keys.value_table_name("Patient", "RaceId") == o3_probes.RACE_VALUE_TABLE

    def test_a_healthy_database_passes_and_binds_the_names_in_order(self):
        cursor = self._cursor()
        assert o3_probes.check_race_value_table(cursor) is None
        assert cursor.calls == [
            (o3_probes.RACE_COLUMN_SQL, ("Patient", "RaceId")),
            (o3_probes.VISIBLE_SQL, ("Patient_Race",)),
            (o3_probes.CODED_FK_SQL, ("Patient_Race", foreign_keys.LOOKUP_TABLE_NAME, "RaceId",
                                      foreign_keys.LOOKUP_KEY_COLUMN))]
        assert cursor.calls[1][1][0] is o3_probes.RACE_VALUE_TABLE

    @pytest.mark.parametrize("column", [8, 0, [], RuntimeError(LEAK)])
    def test_a_patient_race_column_no_row_or_an_error_is_the_rebuild_message(self, column):
        cursor = self._cursor(column=column)
        message = o3_probes.check_race_value_table(cursor)
        assert message == o3_probes.MSG_PRE_270 and LEAK not in message
        assert [sql for sql, _ in cursor.calls] == [o3_probes.RACE_COLUMN_SQL]  # the first failure stops the probe

    @pytest.mark.parametrize("visible", [0, None, [], RuntimeError(LEAK)])
    def test_an_invisible_value_table_is_named(self, visible):
        cursor = self._cursor(visible=visible)
        message = o3_probes.check_race_value_table(cursor)
        assert message == o3_probes.MSG_NOT_VISIBLE.format(table="Patient_Race") and LEAK not in message
        assert [sql for sql, _ in cursor.calls] == [o3_probes.RACE_COLUMN_SQL, o3_probes.VISIBLE_SQL]

    @pytest.mark.parametrize("fk", [0, None, [], RuntimeError(LEAK)])
    def test_a_missing_foreign_key_no_row_or_an_error_is_the_rebuild_message(self, fk):
        cursor = self._cursor(fk=fk)
        message = o3_probes.check_race_value_table(cursor)
        assert message == o3_probes.MSG_PRE_270 and LEAK not in message
        assert [sql for sql, _ in cursor.calls][-1] == o3_probes.CODED_FK_SQL

    def test_the_column_check_comes_before_the_others(self):
        cursor = self._cursor(column=4, visible=0, fk=0)
        assert o3_probes.check_race_value_table(cursor) == o3_probes.MSG_PRE_270

    def test_the_visibility_check_comes_before_the_foreign_key(self):
        cursor = self._cursor(visible=0, fk=0)
        assert o3_probes.check_race_value_table(cursor) == o3_probes.MSG_NOT_VISIBLE.format(table="Patient_Race")

    def test_the_statement_binds_both_names(self):
        sql = o3_probes.RACE_COLUMN_SQL
        assert "COL_LENGTH" in sql and sql.count("?") == 2
        assert "Patient" not in sql and "RaceId" not in sql, "names are bound, not written into the statement"

    def test_the_message_names_tables_and_columns_only(self):
        assert o3_probes.MSG_PRE_270 == (
            "the O3 database was built before multi-valued attributes had value tables "
            "(Patient.RaceId is still a column of Patient, or Patient_Race.RaceId is not a foreign key to "
            "StandardValuesLookup); rebuild it from the current DDL")
        assert "{" not in o3_probes.MSG_PRE_270


if __name__ == "__main__":
    pass
