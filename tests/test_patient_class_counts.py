"""Tests for scripts/patient_class_counts.py with a mocked connection: the one SELECT, counts-only output, the
owner-only CSV and the class-name-only error handler. IDs and names here are SYNTHETIC_ / FAKE_ values."""

import csv
import importlib.util
import re
from pathlib import Path

import pytest

from aria_load.patient_class import (
    DEFAULT_RULES_PATH,
    GROUPS,
    RULE_LABELS,
    PatientRecord,
    classify,
    load_patient_class_rules,
)
from dicom_ingest.private_output import PrivateOutputError, is_owner_only

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "patient_class_counts.py"

_spec = importlib.util.spec_from_file_location("patient_class_counts", SCRIPT)
script = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(script)

VALID_MRN = "9" + "0" * 8  # built at runtime: no valid-MRN-shaped literal in a committed file
SECRET_NAME = "FAKE_QZNAME"
SECRET_FIRST = "SYNTHETIC_QZFIRST"
SECRET_ID = "SYNTHETIC_MRN_QZ1"
SECRET_USER = "SYNTHETIC_QZUSER"

# (DimPatientID, PatientId, PatientLastName, PatientFirstName, PatientType, HstryUserName)
ROWS = [
    (101, VALID_MRN, SECRET_NAME, SECRET_FIRST, "Patient", SECRET_USER),
    (102, SECRET_ID, SECRET_NAME, SECRET_FIRST, "Patient", SECRET_USER),
    (103, "NA", None, None, "Patient", SECRET_USER),
    (0, SECRET_ID, SECRET_NAME, None, "Patient", None),
    (105, "QA_" + SECRET_ID, SECRET_NAME, SECRET_FIRST, "DeletedPatient", SECRET_USER),
]


class FakeCursor:
    def __init__(self, rows, executed, fail_with=None):
        self._rows = list(rows)
        self._executed = executed
        self._fail_with = fail_with
        self.fetch_sizes = []
        self.closed = False

    def execute(self, sql, *params):
        self._executed.append((sql, params))
        if self._fail_with is not None:
            raise self._fail_with

    def fetchmany(self, size):
        self.fetch_sizes.append(size)
        batch, self._rows = self._rows[:size], self._rows[size:]
        return batch

    def close(self):
        self.closed = True


class FakeConnection:
    def __init__(self, rows=ROWS, fail_with=None):
        self.executed = []
        self.cursors = []
        self._rows = rows
        self._fail_with = fail_with
        self.rolled_back = False
        self.closed = False

    def cursor(self):
        cursor = FakeCursor(self._rows, self.executed, self._fail_with)
        self.cursors.append(cursor)
        return cursor

    def rollback(self):
        self.rolled_back = True

    def commit(self):  # pragma: no cover - must never be reached
        raise AssertionError("the script must not commit")

    def close(self):
        self.closed = True


def _expected():
    rules = load_patient_class_rules(DEFAULT_RULES_PATH)
    results = [classify(PatientRecord(int(r[0]), *map(lambda v: None if v is None else str(v), r[1:])), rules)
               for r in ROWS]
    return rules, results


def _run(capsys, argv, connection=None):
    connection = connection or FakeConnection()
    code = script.main(argv, connect=lambda: connection)
    out, err = capsys.readouterr()
    return code, out, err, connection


def _assert_no_phi(*streams):
    for text in streams:
        for secret in (SECRET_NAME, SECRET_FIRST, SECRET_ID, SECRET_USER, VALID_MRN):
            assert secret not in text


class TestSql:
    def test_only_one_select_over_dim_patient_is_executed(self, capsys):
        code, _, _, conn = _run(capsys, [])
        assert code == 0
        assert len(conn.executed) == 1
        sql, params = conn.executed[0]
        assert params == ()
        normalized = " ".join(sql.split())
        assert normalized.startswith("SELECT DimPatientID, PatientId, PatientLastName, PatientFirstName, "
                                     "PatientType, HstryUserName FROM DWH.DimPatient")
        assert not re.search(r"\b(INSERT|UPDATE|DELETE|MERGE|DROP|ALTER|CREATE|EXEC|TRUNCATE)\b", sql, re.I)
        assert len(conn.cursors) == 1 and conn.cursors[0].closed

    def test_rows_are_fetched_in_batches_and_the_read_transaction_ends(self, capsys):
        _, out, _, conn = _run(capsys, ["--batch", "2"])
        assert conn.cursors[0].fetch_sizes == [2, 2, 2, 2]  # 5 rows: 2 + 2 + 1, then the empty fetch
        assert "total: 5" in out
        assert conn.rolled_back and conn.closed

    def test_default_batch(self, capsys):
        _, _, _, conn = _run(capsys, [])
        assert set(conn.cursors[0].fetch_sizes) == {script.DEFAULT_BATCH}


class TestOutput:
    def test_counts_match_classify_for_every_group_and_rule(self, capsys):
        rules, results = _expected()
        code, out, err, _ = _run(capsys, [])
        assert code == 0 and err == ""
        lines = out.splitlines()
        assert lines[0] == f"rules_version: {rules.rules_version}"
        assert lines[1] == f"total: {len(ROWS)}"
        for group in GROUPS:
            assert f"group {group}: {sum(r.group == group for r in results)}" in lines
        for rule in RULE_LABELS:
            assert f"rule {rule}: {sum(r.rule == rule for r in results)}" in lines
        assert len(lines) == 2 + len(GROUPS) + len(RULE_LABELS)
        # the sample must exercise more than one rule, or the comparison above would be vacuous
        assert len({r.rule for r in results}) >= 3

    def test_no_id_mrn_or_name_is_printed(self, capsys):
        _, out, err, _ = _run(capsys, [])
        _assert_no_phi(out, err)
        # every output line is a fixed label and a count
        for line in out.splitlines():
            assert re.fullmatch(r"(rules_version: \S+|total: \d+|group \w+: \d+|rule \w+: \d+)", line)

    def test_an_empty_table_prints_zero_counts(self, capsys):
        code, out, _, _ = _run(capsys, [], FakeConnection(rows=[]))
        assert code == 0 and "total: 0" in out.splitlines()


class TestPrivateCsv:
    def test_columns_rows_and_owner_only(self, capsys, tmp_path):
        target = tmp_path / "out.csv"
        code, out, err, _ = _run(capsys, ["--private-csv", str(target)])
        assert code == 0
        _, results = _expected()
        with open(target, encoding="utf-8", newline="") as fh:
            rows = list(csv.reader(fh))
        assert rows[0] == ["DimPatientID", "group", "rule"]
        assert rows[1:] == [[str(r[0]), res.group, res.rule] for r, res in zip(ROWS, results, strict=True)]
        assert all(len(row) == 3 for row in rows)
        content = target.read_text(encoding="utf-8")
        _assert_no_phi(content, out, err)
        assert is_owner_only(target)

    def test_a_refused_file_exits_2_with_the_class_name_only(self, capsys, tmp_path, monkeypatch):
        def refuse(path, **kw):
            raise PrivateOutputError

        monkeypatch.setattr(script, "open_private", refuse)
        code, out, err, conn = _run(capsys, ["--private-csv", str(tmp_path / "o.csv")])
        assert code == 2 and out == ""
        assert "PrivateOutputError" in err
        _assert_no_phi(err)
        assert conn.executed == []  # refused before anything was read


class TestErrors:
    def test_handler_prints_the_class_name_only(self, capsys):
        class SyntheticFailure(Exception):
            pass

        conn = FakeConnection(fail_with=SyntheticFailure(f"bad row {SECRET_NAME} {SECRET_ID}"))
        code, out, err, _ = _run(capsys, [], conn)
        assert code == 2 and out == ""
        assert "SyntheticFailure" in err
        _assert_no_phi(err)
        assert conn.rolled_back and conn.closed

    def test_a_failure_opening_the_connection(self, capsys):
        def connect():
            raise RuntimeError(f"connection string with {SECRET_NAME} {SECRET_ID}")

        code = script.main([], connect=connect)
        out, err = capsys.readouterr()
        assert code == 2 and out == "" and "RuntimeError" in err
        _assert_no_phi(err)

    def test_a_bad_rules_file_does_not_echo_the_path(self, capsys, tmp_path):
        bad = tmp_path / f"{SECRET_NAME}.json"
        bad.write_text("{not json", encoding="utf-8")
        code, out, err, conn = _run(capsys, ["--rules", str(bad)])
        assert code == 2 and out == ""
        _assert_no_phi(err)
        assert SECRET_NAME not in err and conn.executed == []

    @pytest.mark.parametrize("argv", [["--batch", "0"], ["--batch", "x"], ["--nope"], ["stray"], ["--batch"]])
    def test_argument_errors_echo_nothing(self, capsys, argv):
        code, out, err, conn = _run(capsys, argv)
        assert code == 2 and out == ""
        assert err.strip() == "Error: bad arguments (see --help)"
        assert conn.executed == []

    def test_help_mentions_the_activity_assumption(self, capsys):
        with pytest.raises(SystemExit) as exit_info:
            script.main(["--help"])
        assert exit_info.value.code == 0
        assert "activity" in capsys.readouterr().out.lower()


def test_a_failed_csv_close_exits_2(capsys, tmp_path, monkeypatch):
    class FailingClose:
        def __init__(self):
            self.attempts = 0

        def write(self, text):
            return len(text)

        def close(self):
            self.attempts += 1
            raise OSError("flush failed")

    handle = FailingClose()
    monkeypatch.setattr(script, "open_private", lambda path: handle)
    code, out, err, _ = _run(capsys, ["--private-csv", str(tmp_path / "out.csv")])
    assert code == 2 and "counting failed (OSError)" in err and handle.attempts >= 1
