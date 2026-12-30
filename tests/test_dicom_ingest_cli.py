"""End-to-end tests for ``py-o3 ingest-dicom`` on synthetic folders (no real DB, no PHI)."""
import csv
import dataclasses
import json
import logging
import os
import re
import sys
import types
from pathlib import Path

import numpy as np
import pytest
import rt_dvh
from pydicom import dcmread

import cli as top_cli
from dicom_ingest import cli as ingest_cli
from dicom_ingest import coded_values, private_output, run_log, templates
from helpers.enums import ServerToConnect
from sql import o3_probes
from tests.dicom_ingest_fixtures import (
    DoseRef,
    RoiSpec,
    box_contours,
    build_plan_set,
    field_dose,
    plane_centers,
)
from tests.owner_only import assert_owner_only

MRN = "SYNTHETIC_PATIENT_A"
NAME = "SYNTHETIC^PATIENT^A"
ROI_PTV = "SYNTHETIC_PTV_ROI"
# A source file inside the installed rt_dvh package, taken from a public object (not a private submodule attribute).
RT_DVH_FRAME_FILE = rt_dvh.compute_dvh.__code__.co_filename


@pytest.fixture(autouse=True)
def pydicom_state():
    """configure_pydicom is process-global; restore it around every test."""
    import pydicom.config as pc

    logger = logging.getLogger("pydicom")
    saved = (pc.settings.reading_validation_mode, logger.level)
    yield
    pc.settings.reading_validation_mode = saved[0]
    logger.setLevel(saved[1])


def _dose():
    xs = np.arange(-20.0, 20.1, 2.5)
    ys = np.arange(-20.0, 20.1, 2.5)
    zs = np.arange(-5.0, 35.1, 2.5)
    return field_dose(lambda X, Y, Z: 50.0 + 0 * X, xs, ys, zs)


def _rois(with_bladder=True):
    z = plane_centers(5, 25, 4)
    rois = [RoiSpec(1, ROI_PTV, box_contours((0, 0, 15), (20, 20, 20), z_planes=z), interpreted_type="PTV")]
    if with_bladder:
        rois.append(RoiSpec(2, "Bladder", box_contours((0, 0, 15), (10, 10, 10), z_planes=z)))
    return rois


def _good_plan(root, number=1, **kw):
    return build_plan_set(root, layout="dataprep", plan_number=number, rois=_rois(), dose=_dose(),
                          plan_kwargs={"dose_references": [DoseRef(roi_number=1)], **kw.pop("plan_kwargs", {})}, **kw)


class _Cursor:
    def __init__(self, log, db):
        self.log = log
        self.db = db
        self.rowcount = 1
        self._rows = []

    def execute(self, sql, *params):
        self.log.append((sql, params))
        for key, exc in self.db.fail_on:  # a driver error that quotes a value
            if key in sql:
                raise exc
        if sql == o3_probes.VERSION_SQL:
            self._rows = list(self.db.version_rows)
        elif sql == o3_probes.VISIBLE_SQL:
            self._rows = [(0 if params[0] in self.db.invisible else 1,)]
        elif sql == o3_probes.RACE_COLUMN_SQL:  # #270: NULL when Patient has no RaceId column
            self._rows = [(8 if self.db.race_column else None,)]
        elif sql == o3_probes.CODED_FK_SQL:  # bound to the parent table first: Patient, or Patient_Race (#270)
            healthy = self.db.race_fk if params[0] == o3_probes.RACE_VALUE_TABLE else self.db.coded_fk
            self._rows = [(1 if healthy else 0,)]
        elif "OUTPUT INSERTED" in sql or "FROM Patient" in sql:
            self._rows = [(7,)]
        elif "FROM RTTreatedPlan p" in sql:
            self._rows = [(11, 7)]
        else:
            self._rows = []
        return self

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)


class _Conn:
    def __init__(self, log, db):
        self.log = log
        self.db = db
        self.committed = 0
        self.closed = False

    def cursor(self):
        if self.db.cursor_error is not None:
            raise self.db.cursor_error
        return _Cursor(self.log, self.db)

    def commit(self):
        self.committed += 1

    def rollback(self):
        pass

    def close(self):
        self.closed = True


class FakeMSSQL:
    """Stands in for MSSQLConnection; records every statement the writer executes."""

    created: list = []
    log: list = []
    conns: list = []
    fail_from: int | None = None  # 1-based number of the first connection() call that raises; 1 is the probe
    coded_fk = True  # the O3 database has the Patient.SexAtBirthId -> StandardValuesLookup NumericCode foreign key
    # the newest O3SchemaVersion row: the packaged schema's SHA and BuildFlags without phi_allowed (ingest needs none)
    version_rows: list = [(o3_probes.expected_schema_sha256(), "include_lookup")]
    invisible: set = set()  # tables OBJECT_ID cannot see for the login (Patient_Race is the #270 grant case)
    race_column = False  # Patient still has a RaceId column: the database was built before #270
    race_fk = True  # Patient_Race.RaceId is a foreign key to StandardValuesLookup NumericCode
    fail_on: list = []  # (statement substring, exception raised by execute)
    cursor_error: Exception | None = None  # raised by conn.cursor()
    create_error: Exception | None = None  # raised by MSSQLConnection.create_connection

    @classmethod
    def create_connection(cls, server):
        cls.created.append(server)
        if cls.create_error is not None:
            raise cls.create_error
        return cls()

    def connection(self):
        if FakeMSSQL.fail_from is not None and len(FakeMSSQL.conns) + 1 >= FakeMSSQL.fail_from:
            raise RuntimeError(f"cannot reach {MRN} {NAME}")
        conn = _Conn(FakeMSSQL.log, FakeMSSQL)
        FakeMSSQL.conns.append(conn)
        return conn


@pytest.fixture
def fake_db(monkeypatch):
    (FakeMSSQL.created, FakeMSSQL.log, FakeMSSQL.conns, FakeMSSQL.fail_from, FakeMSSQL.coded_fk,
     FakeMSSQL.version_rows, FakeMSSQL.invisible, FakeMSSQL.fail_on, FakeMSSQL.cursor_error,
     FakeMSSQL.create_error, FakeMSSQL.race_column, FakeMSSQL.race_fk) = (
        [], [], [], None, True, [(o3_probes.expected_schema_sha256(), "include_lookup")], set(), [], None, None,
        False, True)
    monkeypatch.setitem(sys.modules, "sql.connection.mssql", types.SimpleNamespace(MSSQLConnection=FakeMSSQL))
    return FakeMSSQL


class Sentinel:
    def __init__(self, *a, **k):
        raise AssertionError("MSSQLConnection constructed")

    @classmethod
    def create_connection(cls, *a, **k):
        raise AssertionError("MSSQLConnection constructed")


@pytest.fixture
def no_db(monkeypatch):
    monkeypatch.setitem(sys.modules, "sql.connection.mssql", types.SimpleNamespace(MSSQLConnection=Sentinel))


def _run(*args):
    return ingest_cli.main([str(a) for a in args])


def _assert_no_phi(caplog, capsys, root, extra=()):
    out = capsys.readouterr()
    text = "\n".join([r.getMessage() for r in caplog.records] + [out.out, out.err])
    forbidden = [MRN, NAME, ROI_PTV, str(root), "SYNTHETIC", *extra]
    for token in forbidden:
        assert token not in text, f"leaked {token!r}"
    assert not re.search(r"\b\d+(\.\d+){5,}\b", text), "a UID-shaped string leaked"
    assert "Traceback" not in text


class TestDryRun:
    def test_never_constructs_connection_and_writes_json(self, tmp_path, no_db, caplog, capsys):
        caplog.set_level(logging.DEBUG)
        _good_plan(tmp_path / "in")
        js = tmp_path / "out.json"
        assert _run(tmp_path / "in", "--template", "Default", "--dry-run", "--json-out", js) == 0
        doc = json.loads(js.read_text())
        assert doc["schema_version"] == 1 and doc["template"] == "Default" and doc["dry_run"] is True
        (plan,) = doc["plans"]
        assert plan["plan_ordinal"] == 1 and plan["dvh_status"] == "ok"
        (slot,) = plan["slots"]
        assert slot["roi_name"] == ROI_PTV and slot["roi_number"] == 1 and slot["group_name"] == "PTV"
        assert slot["in_grid_fraction"] == pytest.approx(1.0)
        assert slot["mean_dose"] == pytest.approx(50.0 * 100, rel=1e-3)
        assert slot["curve"].startswith("0,100.0000")
        assert set(slot["metrics"]) == set(templates.load_shipped_template("Default").target_objectives("PTV"))
        assert isinstance(slot["metrics"]["DMean[cGy]"], float)
        assert not (tmp_path / "in" / "x").exists()
        out = capsys.readouterr().out
        assert "1 plan" in out
        assert any("plan #1: dry-run" in r.getMessage() for r in caplog.records)

    def test_group_slot_from_template(self, tmp_path, no_db):
        _good_plan(tmp_path / "in")
        js = tmp_path / "o.json"
        assert _run(tmp_path / "in", "--template", "pelvis - prostate", "--dry-run", "--json-out", js) == 0
        names = [s["slot_name"] for s in json.loads(js.read_text())["plans"][0]["slots"]]
        assert "Bladder" in names and ROI_PTV in names
        assert json.loads(js.read_text())["template"] == "Pelvis - Prostate"


class TestReal:
    def test_writes_with_template_stem_and_exit_zero(self, tmp_path, fake_db, caplog):
        caplog.set_level(logging.INFO)
        _good_plan(tmp_path / "in")
        assert _run(tmp_path / "in", "--template", "default") == 0
        assert fake_db.created == [ServerToConnect.O3]
        probe, plan = fake_db.conns  # the coded-schema probe opens its own short connection, the plan another
        assert probe.committed == 0 and probe.closed and plan.committed == 1 and plan.closed
        sidecar = [p for sql, p in fake_db.log if sql.startswith("INSERT INTO DVHIngestSource")]
        assert sidecar and sidecar[0][1] == "Default"
        assert any(r.getMessage().startswith("plan #1: written") for r in caplog.records)
        assert sum(1 for r in caplog.records if r.getMessage().startswith("plan #1: written")) == 1

    def test_db_error_refuses_plan_and_exits_nonzero_without_phi(self, tmp_path, fake_db, caplog, capsys):
        caplog.set_level(logging.DEBUG)
        _good_plan(tmp_path / "in")
        _good_plan(tmp_path / "in", number=2)
        fake_db.fail_from = 2  # the coded-schema probe (connection 1) succeeds, each plan's connection fails
        assert _run(tmp_path / "in", "--template", "Default") == 1
        assert len([r for r in caplog.records if "refused (RuntimeError)" in r.getMessage()]) == 2
        _assert_no_phi(caplog, capsys, tmp_path)

    def test_unreachable_database_at_the_probe_aborts_the_run_without_phi(self, tmp_path, fake_db, caplog, capsys):
        caplog.set_level(logging.DEBUG)
        _good_plan(tmp_path / "in")
        fake_db.fail_from = 1
        assert _run(tmp_path / "in", "--template", "Default") == 2
        err = capsys.readouterr().err
        assert err.strip() == ingest_cli.refusal(o3_probes.MSG_O3.format(error_class="RuntimeError"))
        assert not [r for r in caplog.records if r.getMessage().startswith("plan #")]
        _assert_no_phi(caplog, capsys, tmp_path)

    def test_partial_exits_zero(self, tmp_path, fake_db):
        build_plan_set(tmp_path / "in", layout="dataprep", rois=_rois(), dose=None)
        assert _run(tmp_path / "in", "--template", "Default") == 0

    def test_dry_run_labels_match_the_writer(self, tmp_path, fake_db):
        root = tmp_path / "in"
        _good_plan(root)  # written
        build_plan_set(root, layout="dataprep", plan_number=2, rois=_rois(), dose=None)  # no dose: partial
        build_plan_set(root, layout="dataprep", plan_number=3, rois=_rois(), dose=_dose())  # dvh ok, no slots
        dry, real = tmp_path / "dry.json", tmp_path / "real.json"
        assert _run(root, "--template", "Default", "--dry-run", "--json-out", dry) == 0
        assert _run(root, "--template", "Default", "--json-out", real) == 0

        def outcomes(path, prefix=""):
            return [(p["plan_ordinal"], p["outcome"].removeprefix(prefix), p["reasons"])
                    for p in json.loads(path.read_text())["plans"]]

        assert outcomes(dry, "dry-run ") == outcomes(real)
        by = {o: (label, reasons) for o, label, reasons in outcomes(dry, "dry-run ")}
        assert by[1] == ("written", [])
        assert by[2][0] == "partial"
        assert by[3] == ("partial", ["no DVH slots to write"])

    def test_dry_run_refuses_an_incomplete_slot_like_the_writer(self, tmp_path, fake_db, monkeypatch):
        """#72: the writer's pre-DB "slot result incomplete" refusal has a dry-run counterpart."""
        _good_plan(tmp_path / "in")
        real = ingest_cli.dvh.compute_slot
        monkeypatch.setattr(ingest_cli.dvh, "compute_slot", lambda *a, **k: {**real(*a, **k), "median_dose": None})
        dry, out = tmp_path / "dry.json", tmp_path / "real.json"
        assert _run(tmp_path / "in", "--template", "Default", "--dry-run", "--json-out", dry) == 1
        assert _run(tmp_path / "in", "--template", "Default", "--json-out", out) == 1
        d, r = (json.loads(p.read_text())["plans"][0] for p in (dry, out))
        assert r["outcome"] == "refused" and r["reasons"] == ["slot result incomplete"]
        assert d["outcome"] == "dry-run refused" and d["reasons"] == r["reasons"]
        assert len(fake_db.conns) == 1  # only the coded-schema probe: the plan was refused before connecting

    @pytest.mark.parametrize("dose_kw", [dict(orientation=(0.9, 0.1, 0, 0, 1, 0)), dict(dose_units="RELATIVE")],
                             ids=["oblique", "relative"])
    def test_rejected_grid_leaves_dose_columns_untouched(self, tmp_path, fake_db, dose_kw):
        """#13: a grid the dose reader rejects clears DicomDoseUID/DoseCalculationVoxelSize from the plan update."""
        _good_plan(tmp_path / "in", dose_kwargs=dose_kw)
        js = tmp_path / "o.json"
        assert _run(tmp_path / "in", "--template", "Default", "--json-out", js) == 0
        (upd,) = [s for s, _ in fake_db.log if s.startswith("UPDATE RTTreatedPlan SET")]
        assert "DicomDoseUID" not in upd and "DoseCalculationVoxelSize" not in upd
        assert "DicomStructureSetUID" in upd
        assert not [s for s, _ in fake_db.log if "DVH" in s]
        (plan,) = json.loads(js.read_text())["plans"]
        assert plan["outcome"] == "partial" and plan["dvh_status"] == "skipped"

    def test_structure_names_use_group_names_when_dvh_is_skipped(self, tmp_path, fake_db):
        """#22: with no dose, _compute returns the assigned slots early; the writer still names ROIs by group."""
        z = plane_centers(5, 25, 4)
        organ = box_contours((0, 0, 15), (10, 10, 10), z_planes=z)
        build_plan_set(tmp_path / "in", layout="dataprep", dose=None,
                       rois=[*_rois(with_bladder=False), RoiSpec(3, "Rectum1", organ)],
                       plan_kwargs={"dose_references": [DoseRef(roi_number=1)]})
        assert _run(tmp_path / "in", "--template", "Pelvis - Prostate") == 0
        rows = [p for s, p in fake_db.log if s.startswith("INSERT INTO RTPlanningStructure ")]
        assert sorted((p[1], p[2]) for p in rows) == sorted([("Rectum", "Rectum1"), (ROI_PTV, ROI_PTV)])


PROBE_STATEMENTS = [o3_probes.VERSION_SQL, o3_probes.VISIBLE_SQL, o3_probes.VISIBLE_SQL, o3_probes.CODED_FK_SQL,
                    o3_probes.RACE_COLUMN_SQL, o3_probes.VISIBLE_SQL, o3_probes.CODED_FK_SQL]  # the last three: #270
README = Path(__file__).resolve().parent.parent / "README.md"


class TestSchemaProbe:
    def _abort(self, tmp_path, fake_db, caplog, capsys, expected, statements):
        """The run exits 2 printing the one refusal line, with nothing written and no plan connection opened."""
        caplog.set_level(logging.DEBUG)
        _good_plan(tmp_path / "in")
        report = tmp_path / "r.csv"
        report.write_text("old report")
        assert _run(tmp_path / "in", "--template", "Default", "--report", report) == 2
        out = capsys.readouterr()
        assert out.err.strip() == f"Error: {expected}. Nothing was written" == ingest_cli.refusal(expected)
        assert out.out == ""
        assert [sql for sql, _ in fake_db.log] == statements  # the probe, then nothing
        assert [c.committed for c in fake_db.conns] == [0] and fake_db.conns[0].closed
        assert not [r for r in caplog.records if r.getMessage().startswith("plan #")]
        assert report.read_text() == "old report"

    def test_a_database_without_the_coded_foreign_key_aborts_before_any_write(self, tmp_path, fake_db, caplog, capsys):
        fake_db.coded_fk = False
        self._abort(tmp_path, fake_db, caplog, capsys, o3_probes.MSG_CODED_FK, PROBE_STATEMENTS[:4])

    @pytest.mark.parametrize("knob,message,statements", [
        ({"race_column": True}, o3_probes.MSG_PRE_270, 5),
        ({"invisible": {"Patient_Race"}}, o3_probes.MSG_NOT_VISIBLE.format(table="Patient_Race"), 6),
        ({"race_fk": False}, o3_probes.MSG_PRE_270, 7)])
    def test_a_database_without_the_race_value_table_aborts_before_any_write(
            self, tmp_path, fake_db, caplog, capsys, knob, message, statements):
        """#270 AC15: Patient has RaceId, Patient_Race is not visible, or Patient_Race has no foreign key."""
        for name, value in knob.items():
            setattr(fake_db, name, value)
        self._abort(tmp_path, fake_db, caplog, capsys, message, PROBE_STATEMENTS[:statements])

    def test_a_row_with_another_sha_aborts(self, tmp_path, fake_db, caplog, capsys):
        fake_db.version_rows = [("0" * 64, "phi_allowed")]
        self._abort(tmp_path, fake_db, caplog, capsys, o3_probes.MSG_VERSION, PROBE_STATEMENTS[:1])

    @pytest.mark.parametrize("how", ["no row", "unreadable"])
    def test_a_missing_or_unreadable_version_table_aborts(self, tmp_path, fake_db, caplog, capsys, how):
        if how == "no row":
            fake_db.version_rows = []
        else:
            fake_db.fail_on = [("O3SchemaVersion", RuntimeError(f"Invalid object name {MRN}"))]
        self._abort(tmp_path, fake_db, caplog, capsys, o3_probes.MSG_VERSION_READ, PROBE_STATEMENTS[:1])

    @pytest.mark.parametrize("table,statements", [("Patient", 2), ("StandardValuesLookup", 3)])
    def test_an_invisible_table_aborts_naming_it(self, tmp_path, fake_db, caplog, capsys, table, statements):
        fake_db.invisible = {table}
        self._abort(tmp_path, fake_db, caplog, capsys, o3_probes.MSG_NOT_VISIBLE.format(table=table),
                    PROBE_STATEMENTS[:statements])

    def test_a_version_row_without_phi_allowed_passes(self, tmp_path, fake_db):
        _good_plan(tmp_path / "in")
        assert fake_db.version_rows[0][1] == "include_lookup"
        assert _run(tmp_path / "in", "--template", "Default") == 0

    def test_the_refusal_messages_carry_no_dicom_data(self):
        for message in (o3_probes.MSG_VERSION, o3_probes.MSG_VERSION_READ, o3_probes.MSG_CODED_FK,
                        o3_probes.MSG_PRE_270, o3_probes.MSG_NOT_VISIBLE.format(table="Patient"),
                        o3_probes.MSG_O3.format(error_class="RuntimeError")):
            for secret in (MRN, NAME, ROI_PTV, "SYNTHETIC", "UID"):
                assert secret not in ingest_cli.refusal(message)

    def test_the_readme_lists_every_message_ingest_can_print(self):
        readme = README.read_text(encoding="utf-8")
        printed = [o3_probes.MSG_VERSION, o3_probes.MSG_VERSION_READ, o3_probes.MSG_CODED_FK, o3_probes.MSG_PRE_270,
                   o3_probes.MSG_NOT_VISIBLE.format(table="<Table>"),
                   o3_probes.MSG_O3.format(error_class="<ClassName>")]
        for message in printed:
            assert f"`{message}`" in readme, message
        assert "`Error: <message>. Nothing was written`" in readme
        assert not hasattr(ingest_cli, "CODED_SCHEMA_REFUSAL")

    def test_the_probe_runs_once_before_the_first_plan_statement(self, tmp_path, fake_db):
        _good_plan(tmp_path / "in")
        _good_plan(tmp_path / "in", number=2)
        assert _run(tmp_path / "in", "--template", "Default") == 0
        statements = [sql for sql, _ in fake_db.log]
        assert statements[:7] == PROBE_STATEMENTS
        # once each: the version, the race column, and the two foreign key probes (Patient and Patient_Race)
        assert sum(sql in (o3_probes.VERSION_SQL, o3_probes.RACE_COLUMN_SQL, o3_probes.CODED_FK_SQL)
                   for sql in statements) == 4

    def test_a_dry_run_never_probes(self, tmp_path, no_db):
        _good_plan(tmp_path / "in")
        assert _run(tmp_path / "in", "--template", "Default", "--dry-run") == 0


class TestO3ConnectionFailure:
    """The setup try covers only the lazy import and ``create_connection``; ``schema_refusal`` reports an unopenable
    connection or cursor as ``O3Unreachable``.

    Each of those failures prints MSG_O3 with the original exception's class name (never ``O3Unreachable``) and
    exits 2. Anything else is a bug, not an unreachable database: the packaged schema's SHA failing or the writer
    constructor raising falls through to ``main``'s ``Error: ingest failed (<Class>)`` and prints no MSG_O3.
    """

    SENTINEL = "FAKE_DRIVER_SECRET_SENTINEL"

    def _check(self, tmp_path, fake_db, caplog, capsys, error_class):
        _good_plan(tmp_path / "in")
        assert _run(tmp_path / "in", "--template", "Default") == 2
        out = capsys.readouterr()
        assert out.err.strip() == f"Error: cannot open the O3 connection ({error_class}). Nothing was written"
        assert self.SENTINEL not in out.out + out.err + caplog.text and "Traceback" not in out.err
        assert not [sql for sql, _ in fake_db.log if "INSERT" in sql or "UPDATE" in sql or "DELETE" in sql]
        assert len(fake_db.conns) <= 1  # no plan connection

    def test_create_connection_raising(self, tmp_path, fake_db, caplog, capsys):
        caplog.set_level(logging.DEBUG)
        fake_db.create_error = ValueError(f"Data source name not found {self.SENTINEL}")
        self._check(tmp_path, fake_db, caplog, capsys, "ValueError")

    def test_the_connection_factory_raising(self, tmp_path, fake_db, caplog, capsys):
        caplog.set_level(logging.DEBUG)
        fake_db.fail_from = 1  # the factory raises RuntimeError(f"cannot reach <MRN> <name>")
        self._check(tmp_path, fake_db, caplog, capsys, "RuntimeError")

    def test_the_cursor_raising(self, tmp_path, fake_db, caplog, capsys):
        caplog.set_level(logging.DEBUG)
        fake_db.cursor_error = OSError(f"{self.SENTINEL} Login timeout")
        self._check(tmp_path, fake_db, caplog, capsys, "OSError")

    def test_the_lazy_import_raising(self, tmp_path, monkeypatch, caplog, capsys):
        caplog.set_level(logging.DEBUG)
        monkeypatch.setitem(sys.modules, "sql.connection.mssql", None)  # `from ... import` raises ImportError
        _good_plan(tmp_path / "in")
        assert _run(tmp_path / "in", "--template", "Default") == 2
        out = capsys.readouterr()
        assert out.err.strip() == "Error: cannot open the O3 connection (ModuleNotFoundError). Nothing was written"

    def test_the_schema_sha_computation_raising_is_an_ingest_failure(self, tmp_path, fake_db, monkeypatch, capsys):
        def missing(*_):
            raise FileNotFoundError(self.SENTINEL)

        monkeypatch.setattr(o3_probes, "expected_schema_sha256", missing)
        _good_plan(tmp_path / "in")
        assert _run(tmp_path / "in", "--template", "Default") == 2
        out = capsys.readouterr()
        assert out.err.strip() == "Error: ingest failed (FileNotFoundError)"
        assert "cannot open the O3 connection" not in out.err and self.SENTINEL not in out.out + out.err
        assert fake_db.conns == []  # the SHA is computed before the connection opens

    def test_the_writer_constructor_raising_is_an_ingest_failure(self, tmp_path, fake_db, monkeypatch, capsys):
        def broken(*_):
            raise RuntimeError(self.SENTINEL)

        monkeypatch.setattr(ingest_cli, "O3Writer", broken)
        _good_plan(tmp_path / "in")
        assert _run(tmp_path / "in", "--template", "Default") == 2
        out = capsys.readouterr()
        assert out.err.strip() == "Error: ingest failed (RuntimeError)"
        assert "cannot open the O3 connection" not in out.err and self.SENTINEL not in out.out + out.err

    @pytest.mark.parametrize("failure", ["create_error", "factory", "cursor_error"])
    def test_the_message_is_printed_outside_the_except_block(self, tmp_path, fake_db, monkeypatch, failure):
        """No exception context chains onto the print, so no driver text can reach a traceback.

        ``create_error`` ends in the setup ``except``; the factory and the cursor end in the ``O3Unreachable`` branch.
        """
        if failure == "create_error":
            fake_db.create_error = ValueError(self.SENTINEL)
        elif failure == "factory":
            fake_db.fail_from = 1
        else:
            fake_db.cursor_error = OSError(self.SENTINEL)
        seen = []
        monkeypatch.setattr(ingest_cli, "refusal", lambda message: seen.append(sys.exc_info()[1]) or message)
        _good_plan(tmp_path / "in")
        assert _run(tmp_path / "in", "--template", "Default") == 2
        assert seen == [None]


class TestSharedStringCode:
    """A coded attribute that shares its string code makes ``StandardValueCodes`` raise a plain ``ValueError``; it
    reaches ``main``, so a dry run and a write run both end in ``Error: ingest failed (ValueError)`` and exit 2 before
    discovery or any connection. The message and the string code never reach stdout, stderr or the log."""

    CODE = "RTTreatedPlanDetailsXRT_DeliveryDevice"

    @pytest.fixture
    def shared_code_schema(self, tmp_path, monkeypatch):
        """A tmp_path copy of the packaged schema whose plain ``Patient_MRN`` attribute carries the Delivery Device
        string code (a byte patch: no JSON round trip). The packaged file is never touched. The resolver is checked to
        refuse the copy for that code, so the abort the tests see has this cause (#268)."""
        old = b'"StringCode": "Patient_MRN"'
        raw = coded_values.O3_SCHEMA_PATH.read_bytes()
        assert coded_values.DELIVERY_DEVICE_ATTRIBUTE == self.CODE
        assert raw.count(old) == 1
        patched = raw.replace(old, f'"StringCode": "{self.CODE}"'.encode())
        assert patched.count(old) == 0 and patched.count(self.CODE.encode()) == raw.count(self.CODE.encode()) + 1
        # the attribute that now shares the code is the plain one (read only: the copy is written from `patched`)
        plain = [a for key in json.loads(raw) for a in key["list_attributes"] if a["StringCode"] == "Patient_MRN"]
        assert len(plain) == 1 and not plain[0]["StandardValuesList"]
        path = tmp_path / "shared_code_schema.json"
        path.write_bytes(patched)
        coded_values.standard_value_codes.cache_clear()
        monkeypatch.setattr(coded_values, "O3_SCHEMA_PATH", path)
        try:  # a resolver built from the copy (the check failing) must not stay cached for later tests
            with pytest.raises(ValueError, match=f"^Attribute string code {self.CODE} is not unique in the model$"):
                coded_values.standard_value_codes()
            yield path
        finally:
            coded_values.standard_value_codes.cache_clear()

    def _check(self, tmp_path, caplog, capsys, monkeypatch, *flags):
        caplog.set_level(logging.DEBUG)
        monkeypatch.setattr(ingest_cli, "discover", lambda *_: pytest.fail("discover ran"))
        (tmp_path / "in").mkdir()
        assert _run(tmp_path / "in", "--template", "Default", *flags) == 2
        out = capsys.readouterr()
        assert out.err.strip() == "Error: ingest failed (ValueError)"
        assert "Traceback" not in out.err
        for text in (out.out, out.err, caplog.text):
            assert self.CODE not in text and "not unique" not in text

    def test_a_dry_run_aborts_with_the_class_name_only(
            self, tmp_path, no_db, shared_code_schema, caplog, capsys, monkeypatch):
        self._check(tmp_path, caplog, capsys, monkeypatch, "--dry-run")

    def test_a_write_run_aborts_before_any_connection(
            self, tmp_path, fake_db, shared_code_schema, caplog, capsys, monkeypatch):
        self._check(tmp_path, caplog, capsys, monkeypatch)
        assert fake_db.conns == [] and fake_db.created == []


class TestAbort:
    def test_unknown_template_lists_stems_and_reads_nothing(self, tmp_path, no_db, monkeypatch, capsys):
        monkeypatch.setattr(ingest_cli, "discover", lambda *_: pytest.fail("discover ran"))
        assert _run(tmp_path, "--template", "nope", "--dry-run") == 2
        err = capsys.readouterr().err
        assert "Pelvis - Prostate" in err and "Default" in err
        assert "nope" not in err  # the requested name is never echoed (it can be a mistyped patient path)

    def test_phi_outputs_are_owner_only_even_when_overwriting(self, tmp_path, no_db):
        _good_plan(tmp_path / "in")
        report, out = tmp_path / "r.csv", tmp_path / "j.json"
        for p in (report, out):
            p.write_text("old,stale,row\n" * 5000)  # far longer than the new output: leftovers would show
            p.chmod(0o644)
        assert _run(tmp_path / "in", "--template", "Default", "--dry-run", "--report", report, "--json-out", out) == 0
        assert_owner_only(report)
        assert_owner_only(out)
        rows = list(csv.reader(report.open(newline="", encoding="utf-8")))  # truncated, then rewritten
        assert rows[0] == ingest_cli.REPORT_HEADER and len(rows) == 2 and "stale" not in report.read_text()
        assert json.loads(out.read_text(encoding="utf-8"))["schema_version"] == 1

    def test_phi_outputs_are_owner_only_when_new(self, tmp_path, no_db):
        _good_plan(tmp_path / "in")
        report = tmp_path / "new.csv"
        assert _run(tmp_path / "in", "--template", "Default", "--dry-run", "--report", report) == 0
        assert_owner_only(report)

    @pytest.mark.skipif(os.name != "nt", reason="simulates Windows Python < 3.13, where os.fchmod is absent")
    def test_owner_only_without_fchmod(self, tmp_path, no_db, monkeypatch):
        monkeypatch.delattr(os, "fchmod", raising=False)
        _good_plan(tmp_path / "in")
        report = tmp_path / "r.csv"
        report.write_text("old")
        assert _run(tmp_path / "in", "--template", "Default", "--dry-run", "--report", report) == 0
        assert_owner_only(report)

    def test_refuses_output_it_cannot_restrict_and_leaves_it_untouched(self, tmp_path, no_db, monkeypatch, capsys):
        _good_plan(tmp_path / "in")
        report = tmp_path / "r.csv"
        report.write_text("old")

        def denied(*_):
            raise OSError(f"SYNTHETIC access denied {tmp_path}")

        monkeypatch.setattr(private_output, "_restrict", denied)
        assert _run(tmp_path / "in", "--template", "Default", "--dry-run", "--report", report) == 2
        err = capsys.readouterr().err
        assert "owner only" in err and "nothing was written" in err
        assert str(tmp_path) not in err and "SYNTHETIC" not in err and "Traceback" not in err
        assert report.read_text() == "old"  # not truncated, no PHI written

    def test_refuses_when_restriction_does_not_hold(self, tmp_path, no_db, monkeypatch, capsys):
        _good_plan(tmp_path / "in")
        report = tmp_path / "r.csv"
        report.write_text("old")
        report.chmod(0o644)
        monkeypatch.setattr(private_output, "_restrict", lambda *_: None)  # silently ignored by the filesystem
        assert _run(tmp_path / "in", "--template", "Default", "--dry-run", "--report", report) == 2
        assert "owner only" in capsys.readouterr().err
        assert report.read_text() == "old"

    def test_refusal_in_real_mode_happens_before_any_connection(self, tmp_path, no_db, monkeypatch, capsys):
        # no_db's Sentinel fails the test if MSSQLConnection is constructed or connected
        _good_plan(tmp_path / "in")
        out = tmp_path / "j.json"
        out.write_text("old")
        out.chmod(0o644)
        monkeypatch.setattr(private_output, "_restrict", lambda *_: None)
        assert _run(tmp_path / "in", "--template", "Default", "--json-out", out) == 2
        assert "owner only" in capsys.readouterr().err
        assert out.read_text() == "old"

    def test_refusing_one_output_leaves_the_other_unchanged(self, tmp_path, no_db, monkeypatch, capsys):
        _good_plan(tmp_path / "in")
        report, out = tmp_path / "r.csv", tmp_path / "j.json"
        report.write_text("old report")
        out.write_text("old json")
        real_restrict = private_output._restrict

        def restrict_report_only(path, fd):
            if path.endswith("r.csv"):
                real_restrict(path, fd)

        monkeypatch.setattr(private_output, "_restrict", restrict_report_only)
        assert _run(tmp_path / "in", "--template", "Default", "--report", report, "--json-out", out) == 2
        assert "owner only" in capsys.readouterr().err
        assert (report.read_text(), out.read_text()) == ("old report", "old json")

    def test_connection_failure_leaves_existing_outputs_unchanged(self, tmp_path, fake_db, monkeypatch):
        _good_plan(tmp_path / "in")
        report = tmp_path / "r.csv"
        report.write_text("old report")

        def unreachable(*_):
            raise RuntimeError(f"cannot reach {MRN}")

        monkeypatch.setattr(fake_db, "create_connection", unreachable)
        assert _run(tmp_path / "in", "--template", "Default", "--report", report) == 2
        assert report.read_text() == "old report"
        assert_owner_only(report)  # restricted before the connection was attempted

    def test_unwritable_output_path_aborts_before_any_connection(self, tmp_path, no_db, capsys):
        _good_plan(tmp_path / "in")
        missing = tmp_path / "SYNTHETIC_missing" / "r.csv"
        assert _run(tmp_path / "in", "--template", "Default", "--report", missing) == 2
        err = capsys.readouterr().err
        assert "FileNotFoundError" in err and str(tmp_path) not in err and "SYNTHETIC" not in err

    def test_unknown_objective_aborts_before_dicom(self, tmp_path, no_db, monkeypatch, capsys):
        shipped = templates.load_shipped_template("Default")
        bad = templates.Template(shipped.name, shipped.groups, shipped.structures, {"PTV": ("Dbogus[cGy]",)})
        monkeypatch.setattr(ingest_cli.templates, "load_shipped_template", lambda n: bad)
        monkeypatch.setattr(ingest_cli, "discover", lambda *_: pytest.fail("discover ran"))
        assert _run(tmp_path, "--template", "Default", "--dry-run") == 2
        assert "Dbogus" in capsys.readouterr().err

    def test_bad_delivery_map_aborts_in_dry_run(self, tmp_path, no_db, monkeypatch, capsys):
        bad = tmp_path / "map.json"
        bad.write_text('{"SYNTHETIC_LINAC": "Not A Device"}')
        monkeypatch.setattr(ingest_cli.coded_values, "DELIVERY_DEVICE_MAP_PATH", bad)
        monkeypatch.setattr(ingest_cli, "discover", lambda *_: pytest.fail("discover ran"))
        assert _run(tmp_path, "--template", "Default", "--dry-run") == 2
        assert "SYNTHETIC_LINAC" not in capsys.readouterr().err

    def test_zero_rtplans_exits_nonzero_with_message(self, tmp_path, no_db, capsys):
        (tmp_path / "in").mkdir()
        assert _run(tmp_path / "in", "--template", "Default", "--dry-run") == 1
        assert "No RTPLAN" in capsys.readouterr().err

    def test_not_a_directory(self, tmp_path, no_db, capsys):
        assert _run(tmp_path / "missing", "--template", "Default", "--dry-run") == 2
        assert str(tmp_path) not in capsys.readouterr().err


class TestReport:
    def test_csv_columns_and_refused_exit(self, tmp_path, no_db):
        good = _good_plan(tmp_path / "in")
        bad = _good_plan(tmp_path / "in", number=2, dose_kwargs={"patient_id": "SYNTHETIC_OTHER"})
        report = tmp_path / "r.csv"
        assert _run(tmp_path / "in", "--template", "Default", "--dry-run", "--report", report) == 1
        rows = list(csv.reader(report.open(newline="")))
        assert rows[0] == ["plan_ordinal", "rtplan_directory", "outcome", "reason"]
        by = {r[0]: r for r in rows[1:]}
        assert Path(by["1"][1]) == good.directory and by["1"][2].startswith("dry-run")
        assert by["2"][2] == "refused" and Path(by["2"][1]) == bad.directory and by["2"][3]

    def test_refused_row_names_its_own_plan_after_an_unreadable_rtplan(self, tmp_path, no_db):
        # an RTPLAN whose header extraction fails is not a plan for discovery; the refused plan's directory
        # must come from discovery itself, not from a re-scan that would number the broken file too
        broken = _good_plan(tmp_path / "in")
        ds = dcmread(broken.plan.path)
        elem = ds.DoseReferenceSequence[0]["ReferencedROINumber"]
        elem.VR, elem.value = "LO", "abc"
        ds.save_as(broken.plan.path)
        bad = _good_plan(tmp_path / "in", number=2, dose_kwargs={"patient_id": "SYNTHETIC_OTHER"})
        report = tmp_path / "r.csv"
        assert _run(tmp_path / "in", "--template", "Default", "--dry-run", "--report", report) == 1
        rows = [r for r in csv.reader(report.open(newline=""))][1:]
        assert [(r[2], Path(r[1])) for r in rows] == [("refused", bad.directory)]

    def test_rows_are_in_ordinal_order_with_a_refused_plan_in_between(self, tmp_path, no_db):
        _good_plan(tmp_path / "in")
        _good_plan(tmp_path / "in", number=2, dose_kwargs={"patient_id": "SYNTHETIC_OTHER"})
        _good_plan(tmp_path / "in", number=3)
        report, out = tmp_path / "r.csv", tmp_path / "j.json"
        assert _run(tmp_path / "in", "--template", "Default", "--dry-run", "--report", report, "--json-out", out) == 1
        rows = list(csv.reader(report.open(newline="")))[1:]
        assert [(r[0], r[2] == "refused") for r in rows] == [("1", False), ("2", True), ("3", False)]
        assert [p["plan_ordinal"] for p in json.loads(out.read_text(encoding="utf-8"))["plans"]] == [1, 2, 3]

    def test_a_finished_plan_is_on_disk_when_a_later_plan_is_interrupted(self, tmp_path, no_db, monkeypatch):
        for n in (1, 2):
            _good_plan(tmp_path / "in", number=n)
        report = tmp_path / "r.csv"
        real, seen = ingest_cli._compute, []

        def compute(dp, *args):
            if dp.facts.plan_ordinal == 2:
                seen.extend(csv.reader(report.open(newline="")))  # read while the run is still going
                raise KeyboardInterrupt
            return real(dp, *args)

        monkeypatch.setattr(ingest_cli, "_compute", compute)
        with pytest.raises(KeyboardInterrupt):
            _run(tmp_path / "in", "--template", "Default", "--dry-run", "--report", report)
        assert [r[0] for r in seen] == ["plan_ordinal", "1"]

    def test_a_failing_report_write_does_not_stop_the_ingest(self, tmp_path, fake_db, monkeypatch, capsys):
        for n in (1, 2, 3):
            _good_plan(tmp_path / "in", number=n)
        report = tmp_path / "r.csv"
        real = ingest_cli._Report._write

        def write(self, row):
            if row[0] == 2:
                raise OSError(28, "no space", str(tmp_path))
            real(self, row)

        monkeypatch.setattr(ingest_cli._Report, "_write", write)
        assert _run(tmp_path / "in", "--template", "Default", "--report", report) == 1
        out, err = capsys.readouterr()
        assert out.startswith("3 plan(s)") and "0 refused" in out
        assert sum(c.committed for c in fake_db.conns) == 3
        assert err.count(ingest_cli.REPORT_INCOMPLETE) == 1 and str(tmp_path) not in err
        assert [r[0] for r in csv.reader(report.open(newline=""))] == ["plan_ordinal", "1"]

    def test_no_slot_dicts_are_built_without_json_out(self, tmp_path, no_db, monkeypatch):
        _good_plan(tmp_path / "in")

        def asdict(_):
            raise AssertionError("slot dict built")

        # the CLI's own name only: pytest-xdist and others call dataclasses.asdict too
        monkeypatch.setattr(ingest_cli, "dataclasses", types.SimpleNamespace(replace=dataclasses.replace, asdict=asdict))
        assert _run(tmp_path / "in", "--template", "Default", "--dry-run", "--report", tmp_path / "r.csv") == 0


class TestRunRefusals:
    def test_report_and_json_out_must_be_different_files(self, tmp_path, no_db, monkeypatch, capsys):
        _good_plan(tmp_path / "in")
        out = tmp_path / "same.out"
        out.write_text("old")
        monkeypatch.setattr(ingest_cli, "discover", lambda _: pytest.fail("discover called"))
        spelled = tmp_path / "in" / ".." / "same.out"
        assert _run(tmp_path / "in", "--template", "Default", "--dry-run", "--report", out, "--json-out", spelled) == 2
        assert capsys.readouterr().err == ingest_cli.SAME_OUTPUT + "\n"
        assert out.read_text() == "old"

    def test_an_unlistable_sub_folder_exits_2_before_any_connection(self, tmp_path, no_db, monkeypatch, capsys):
        _good_plan(tmp_path / "in")
        locked = tmp_path / "in" / "SYNTHETIC_LOCKED"
        locked.mkdir()
        real = os.scandir

        def scandir(path="."):
            if Path(path) == locked:
                raise PermissionError(13, "denied", str(path))
            return real(path)

        monkeypatch.setattr(os, "scandir", scandir)
        assert _run(tmp_path / "in", "--template", "Default") == 2
        assert capsys.readouterr().err == ingest_cli.UNLISTABLE_FOLDER + "\n"


class TestArguments:
    def test_argument_errors_do_not_echo_arguments(self, tmp_path, no_db, capsys):
        with pytest.raises(SystemExit) as exc:
            _run(tmp_path / "SYNTHETIC_FOLDER", "--template", "Default", "extra/SYNTHETIC_PATH")
        assert exc.value.code == 2
        out = "".join(capsys.readouterr())
        assert "invalid arguments" in out and "SYNTHETIC" not in out and str(tmp_path) not in out


def _target_plan(root, number=1, dose_refs=None):
    """A plan whose dose references name no ROI, with a PTV-typed ROI that has contours."""
    refs = [DoseRef(roi_number=None)] if dose_refs is None else dose_refs
    return build_plan_set(root, layout="dataprep", plan_number=number, rois=_rois(), dose=_dose(),
                          plan_kwargs={"dose_references": refs})


class TestTargetOption:
    """--target NAME: dry-run-only argument checks, and the values reach assign_slots for every plan."""

    def test_parses_repeatable_with_empty_default(self):
        parser = ingest_cli.build_parser()
        assert parser.parse_args(["f", "--template", "t"]).target == []
        assert parser.parse_args(["f", "--template", "t", "--target", "a", "--target", "b"]).target == ["a", "b"]

    def test_bare_target_is_the_generic_argument_error(self, tmp_path, no_db, capsys):
        with pytest.raises(SystemExit) as exc:
            _run(tmp_path, "--template", "Default", "--dry-run", "--target")
        assert exc.value.code == 2
        assert capsys.readouterr().err == "Error: invalid arguments (see --help)\n"

    @pytest.mark.parametrize(("extra", "message"), [
        (["--target", ROI_PTV.lower()], "Error: --target requires --dry-run"),
        (["--dry-run", "--target", ""], "Error: --target needs a non-empty ROI name"),
        (["--dry-run", "--target", " \t "], "Error: --target needs a non-empty ROI name"),
        (["--dry-run", "--target", ROI_PTV, "--target", "  "], "Error: --target needs a non-empty ROI name"),
    ])
    def test_argument_errors_exit_2_before_everything(self, tmp_path, no_db, monkeypatch, capsys, extra, message):
        # A bad template would abort first if the template check ran before the --target checks.
        monkeypatch.setattr(ingest_cli, "discover", lambda *_: pytest.fail("discover ran"))
        monkeypatch.setattr(ingest_cli, "open_private", lambda *a, **k: pytest.fail("open_private ran"))
        js = tmp_path / "o.json"
        rep = tmp_path / "r.csv"
        assert _run(tmp_path / "in", "--template", "nope", "--json-out", js, "--report", rep, *extra) == 2
        out = capsys.readouterr()
        assert out.err == message + "\n" and out.out == ""
        assert ROI_PTV.lower() not in out.err and "nope" not in out.err
        assert not js.exists() and not rep.exists()

    def test_requires_dry_run_reads_no_dicom_and_opens_no_connection(self, tmp_path, no_db, capsys):
        _target_plan(tmp_path / "in")
        assert _run(tmp_path / "in", "--template", "Default", "--target", ROI_PTV) == 2
        assert capsys.readouterr().err == "Error: --target requires --dry-run\n"

    def test_cli_target_fills_the_slot_end_to_end(self, tmp_path, no_db, caplog, capsys):
        caplog.set_level(logging.DEBUG)
        _target_plan(tmp_path / "in")
        js = tmp_path / "out.json"
        value = f"  {ROI_PTV.lower()} "
        assert _run(tmp_path / "in", "--template", "Default", "--dry-run", "--json-out", js, "--target", value) == 0
        (plan,) = json.loads(js.read_text())["plans"]
        (slot,) = plan["slots"]
        assert slot["target_source"] == "cli" and slot["group_name"] == "PTV" and slot["roi_name"] == ROI_PTV
        objectives = templates.load_shipped_template("Default").target_objectives("PTV")
        assert set(slot["metrics"]) == set(objectives)
        assert all(slot["metrics"][o] is not None for o in objectives)
        out = capsys.readouterr()
        text = "\n".join([r.getMessage() for r in caplog.records] + [out.out, out.err])
        assert "plan #1: 1 target slot(s) from --target" in text
        for token in (value, value.strip(), ROI_PTV, ROI_PTV.lower()):
            assert token not in text

    def test_without_target_the_plan_has_no_target_slot_and_no_new_log(self, tmp_path, no_db, caplog):
        caplog.set_level(logging.DEBUG)
        _target_plan(tmp_path / "in")
        js = tmp_path / "out.json"
        assert _run(tmp_path / "in", "--template", "Default", "--dry-run", "--json-out", js) == 0
        assert json.loads(js.read_text())["plans"][0]["slots"] == []
        assert not any("--target" in r.getMessage() for r in caplog.records)

    def test_values_reach_every_plan(self, tmp_path, no_db, caplog):
        caplog.set_level(logging.INFO)
        _target_plan(tmp_path / "in", number=1)
        _target_plan(tmp_path / "in", number=2)
        js = tmp_path / "out.json"
        assert _run(tmp_path / "in", "--template", "Default", "--dry-run", "--json-out", js,
                    "--target", ROI_PTV) == 0
        plans = json.loads(js.read_text())["plans"]
        assert [p["plan_ordinal"] for p in plans] == [1, 2]
        for plan in plans:
            assert [s["target_source"] for s in plan["slots"]] == ["cli"]
        messages = [r.getMessage() for r in caplog.records]
        assert "plan #1: 1 target slot(s) from --target" in messages
        assert "plan #2: 1 target slot(s) from --target" in messages

    def test_rx_targets_win_and_are_marked_rx(self, tmp_path, no_db, caplog):
        caplog.set_level(logging.INFO)
        _target_plan(tmp_path / "in", dose_refs=[DoseRef(roi_number=1)])
        js = tmp_path / "out.json"
        assert _run(tmp_path / "in", "--template", "Default", "--dry-run", "--json-out", js,
                    "--target", ROI_PTV) == 0
        (slot,) = json.loads(js.read_text())["plans"][0]["slots"]
        assert slot["target_source"] == "rx"
        assert "plan #1: Rx gave target slots; --target ignored" in [r.getMessage() for r in caplog.records]

    def test_unmatched_target_warns_by_position_without_the_value(self, tmp_path, no_db, caplog, capsys):
        caplog.set_level(logging.DEBUG)
        _target_plan(tmp_path / "in")
        value = "SYNTHETIC_NO_SUCH_ROI"
        assert _run(tmp_path / "in", "--template", "Default", "--dry-run", "--target", value) == 0
        out = capsys.readouterr()
        messages = [r.getMessage() for r in caplog.records]
        assert "plan #1: --target #1 matched no ROI (no target metrics)" in messages
        assert value not in "\n".join(messages + [out.out, out.err])


class TestSlotIsolation:
    """#10: one slot whose DVH raises is skipped by class name; the other slots still compute and write."""

    @staticmethod
    def _fail_roi(monkeypatch, roi_number, exc):
        orig = ingest_cli.dvh.compute_slot
        calls = []

        def compute_slot(contours, grid, objectives, ref=""):
            calls.append(ref)
            if f"(ROI {roi_number})" in ref:
                raise exc
            return orig(contours, grid, objectives, ref)

        monkeypatch.setattr(ingest_cli.dvh, "compute_slot", compute_slot)
        return calls

    def test_failing_slot_is_skipped_and_others_compute(self, tmp_path, no_db, monkeypatch, caplog, capsys):
        caplog.set_level(logging.DEBUG)
        _good_plan(tmp_path / "in")
        calls = self._fail_roi(monkeypatch, 2, RuntimeError(f"{MRN} {NAME} {ROI_PTV} Bladder"))
        js = tmp_path / "o.json"
        assert _run(tmp_path / "in", "--template", "Pelvis - Prostate", "--dry-run", "--json-out", js) == 0
        assert len(calls) == 2
        (plan,) = json.loads(js.read_text())["plans"]
        assert plan["outcome"] == "dry-run partial" and plan["dvh_status"] == "ok"
        assert plan["reasons"] == ["1 slot(s) skipped"]
        by_roi = {s["roi_number"]: s for s in plan["slots"]}
        assert by_roi[2]["skip_reason"] == "DVH computation failed (RuntimeError)"
        assert by_roi[2]["mean_dose"] is None and by_roi[2]["curve"] is None
        assert by_roi[1]["skip_reason"] is None and by_roi[1]["mean_dose"] == pytest.approx(5000.0, rel=1e-3)
        assert any(r.getMessage().endswith("(ROI 2): DVH computation failed (RuntimeError)") for r in caplog.records)
        _assert_no_phi(caplog, capsys, tmp_path, extra=["Bladder"])

    def test_writer_writes_the_other_slots(self, tmp_path, fake_db, monkeypatch, caplog, capsys):
        caplog.set_level(logging.DEBUG)
        _good_plan(tmp_path / "in")
        self._fail_roi(monkeypatch, 2, RuntimeError(f"{MRN} {NAME} {ROI_PTV}"))
        js = tmp_path / "o.json"
        assert _run(tmp_path / "in", "--template", "Pelvis - Prostate", "--json-out", js) == 0
        (plan,) = json.loads(js.read_text())["plans"]
        assert plan["outcome"] == "partial" and plan["reasons"] == ["1 slot(s) skipped"]
        assert fake_db.conns[1].committed == 1  # conns[0] is the coded-schema probe
        msgs = [r.getMessage() for r in caplog.records]
        assert any("skipped, nothing written (DVH computation failed (RuntimeError))" in m for m in msgs)
        _assert_no_phi(caplog, capsys, tmp_path)

    def test_failing_contour_read_is_skipped_and_others_compute(self, tmp_path, no_db, monkeypatch, caplog, capsys):
        """#98: the contour read is inside the per-slot guard too, not only compute_slot."""
        caplog.set_level(logging.DEBUG)
        _good_plan(tmp_path / "in")
        orig = ingest_cli.dvh.read_roi_contours

        def read_roi_contours(rtstruct, roi_number, ref=""):
            if roi_number == 2:
                raise ValueError(f"{MRN} {NAME} {ROI_PTV} Bladder")
            return orig(rtstruct, roi_number, ref)

        monkeypatch.setattr(ingest_cli.dvh, "read_roi_contours", read_roi_contours)
        js = tmp_path / "o.json"
        assert _run(tmp_path / "in", "--template", "Pelvis - Prostate", "--dry-run", "--json-out", js) == 0
        (plan,) = json.loads(js.read_text())["plans"]
        assert plan["outcome"] == "dry-run partial" and plan["reasons"] == ["1 slot(s) skipped"]
        by_roi = {s["roi_number"]: s for s in plan["slots"]}
        assert by_roi[2]["skip_reason"] == "DVH computation failed (ValueError)"
        assert by_roi[1]["skip_reason"] is None and by_roi[1]["mean_dose"] == pytest.approx(5000.0, rel=1e-3)
        _assert_no_phi(caplog, capsys, tmp_path, extra=["Bladder"])

    @pytest.mark.parametrize("dry", [True, False], ids=["dry-run", "real"])
    def test_every_slot_failing_refuses_the_plan(self, tmp_path, fake_db, monkeypatch, caplog, capsys, dry):
        """#98: when every slot raised, the plan is refused rather than PARTIAL "no DVH slots to write"."""
        caplog.set_level(logging.DEBUG)
        _good_plan(tmp_path / "in")
        monkeypatch.setattr(ingest_cli.dvh, "compute_slot", lambda *a, **k: (_ for _ in ()).throw(TypeError("x")))
        j = tmp_path / "o.json"
        args = ["--dry-run"] if dry else []
        assert _run(tmp_path / "in", "--template", "Pelvis - Prostate", *args, "--json-out", j) == 1
        (plan,) = json.loads(j.read_text())["plans"]
        assert plan["outcome"] == ("dry-run refused" if dry else "refused")
        assert plan["reasons"] == ["every DVH slot failed"]
        assert len(plan["slots"]) == 2
        # a dry run opens nothing; a real run opens only the coded-schema probe, never the plan's connection
        assert len(fake_db.conns) == (0 if dry else 1)
        assert any(r.getMessage() == f"plan #1: {plan['outcome']} (every DVH slot failed)"
                   and r.levelno == logging.ERROR for r in caplog.records)
        assert "0 written, 0 partial, 1 refused" in capsys.readouterr().out

    def test_a_bug_in_our_code_refuses_the_plan_instead_of_skipping_slots(self, tmp_path, no_db, monkeypatch, caplog):
        """#98: a TypeError raised in a dicom_ingest/rt_dvh frame is our bug: it propagates out of the slot guard
        and refuses the plan by class name, instead of passing as a skipped slot."""
        caplog.set_level(logging.DEBUG)
        _good_plan(tmp_path / "in")
        monkeypatch.setattr(ingest_cli.dvh, "compute_dvh", None)  # dicom_ingest/dvh.py then calls None(...)
        j = tmp_path / "o.json"
        assert _run(tmp_path / "in", "--template", "Pelvis - Prostate", "--dry-run", "--json-out", j) == 1
        (plan,) = json.loads(j.read_text())["plans"]
        assert plan["outcome"] == "refused" and plan["reasons"] == ["TypeError"]
        assert not any("DVH computation failed" in r.getMessage() for r in caplog.records)

    @staticmethod
    def _raised_in(module_file, source):
        """The exception ``source`` raises, with its innermost frame attributed to ``module_file``."""
        try:
            exec(compile(source, module_file, "exec"), {"np": np})
        except Exception as exc:  # noqa: BLE001 - the test inspects whatever was raised
            return exc
        raise AssertionError("nothing raised")

    @pytest.mark.parametrize("source", [
        "np.zeros(3)[np.int64(7)]",  # numpy raises from C: the innermost Python frame is the caller's line
        "{}['missing']",
        "[][0]",
    ], ids=["numpy-index", "dict-key", "list-index"])
    def test_lookup_errors_from_our_frames_stay_data_errors(self, source):
        """Review of #98: an IndexError/KeyError raised by C code has our line as its innermost frame even when the
        data caused it (e.g. an out-of-range histogram index), so it must stay a slot skip, not refuse the plan."""
        for module_file in (ingest_cli.dvh.__file__, RT_DVH_FRAME_FILE):
            assert not ingest_cli._is_own_bug(self._raised_in(module_file, source))

    @pytest.mark.parametrize("source", ["f = None; f()", "undefined_name", "None.attr", "assert False"])
    def test_programming_errors_from_our_frames_are_bugs(self, source):
        exc = self._raised_in(ingest_cli.dvh.__file__, source)
        assert ingest_cli._is_own_bug(exc)
        assert not ingest_cli._is_own_bug(self._raised_in(__file__, source))  # same error outside our packages

    @pytest.mark.parametrize("source", ["f = None; f()", "undefined_name", "None.attr", "assert False"])
    def test_a_programming_error_framed_in_rt_dvh_is_an_own_bug(self, source):
        """#98 with rt_dvh as a dependency: a TypeError (or sibling) whose innermost frame is in rt_dvh's package
        directory is still our bug and refuses the plan; the same error from outside our packages is not."""
        exc = self._raised_in(RT_DVH_FRAME_FILE, source)
        assert ingest_cli._is_own_bug(exc)
        assert not ingest_cli._is_own_bug(self._raised_in(__file__, source))

    def test_a_pydicom_missing_tag_stays_a_slot_skip(self, tmp_path, no_db, monkeypatch):
        """The same class raised from a pydicom frame (a tag missing from the data) is a data error: slot skip."""
        from pydicom.dataset import Dataset

        _good_plan(tmp_path / "in")
        orig = ingest_cli.dvh.read_roi_contours

        def read_roi_contours(rtstruct, roi_number, ref=""):
            if roi_number == 2:
                return Dataset().ContourSequence  # AttributeError raised inside pydicom
            return orig(rtstruct, roi_number, ref)

        monkeypatch.setattr(ingest_cli.dvh, "read_roi_contours", read_roi_contours)
        j = tmp_path / "o.json"
        assert _run(tmp_path / "in", "--template", "Pelvis - Prostate", "--dry-run", "--json-out", j) == 0
        (plan,) = json.loads(j.read_text())["plans"]
        assert plan["outcome"] == "dry-run partial"
        skips = {s["roi_number"]: s["skip_reason"] for s in plan["slots"]}
        assert skips[2] == "DVH computation failed (AttributeError)"

    def test_metric_parse_error_still_refuses_the_plan(self, tmp_path, no_db, monkeypatch, caplog):
        caplog.set_level(logging.DEBUG)
        _good_plan(tmp_path / "in")
        from rt_dvh import MetricParseError

        self._fail_roi(monkeypatch, 2, MetricParseError("bad objective"))
        assert _run(tmp_path / "in", "--template", "Pelvis - Prostate", "--dry-run") == 1
        assert any("refused (MetricParseError)" in r.getMessage() for r in caplog.records)


class TestPhi:
    def test_full_suite_paths_are_phi_free(self, tmp_path, fake_db, monkeypatch, caplog, capsys):
        caplog.set_level(logging.DEBUG)
        root = tmp_path / "in"
        _good_plan(root)  # 1 success
        build_plan_set(root, layout="dataprep", plan_number=2, rois=_rois(), dose=None)  # 2 skip
        _good_plan(root, number=3, dose_kwargs={"patient_id": "SYNTHETIC_OTHER"})  # 3 gate refusal
        _good_plan(root, number=4)  # 4 exception path
        orig = ingest_cli.dvh.read_roi_contours

        def boom(ds, n, ref=""):
            if boom.calls == 3:
                boom.calls += 1
                raise ValueError(f"{MRN} {NAME} {ROI_PTV}")
            boom.calls += 1
            return orig(ds, n, ref)

        boom.calls = 0
        monkeypatch.setattr(ingest_cli.dvh, "read_roi_contours", boom)
        code = _run(root, "--template", "Pelvis - Prostate", "--report", tmp_path / "r.csv",
                    "--json-out", tmp_path / "j.json")
        assert code == 1
        msgs = [r.getMessage() for r in caplog.records]
        assert any("DVH computation failed (ValueError)" in m for m in msgs)  # slot-level since #10
        _assert_no_phi(caplog, capsys, tmp_path)

    def test_main_never_prints_a_traceback(self, tmp_path, no_db, monkeypatch, capsys):
        def boom(*_):
            raise OSError(f"{MRN} {tmp_path}")

        monkeypatch.setattr(ingest_cli, "discover", boom)
        assert _run(tmp_path, "--template", "Default", "--dry-run") == 2
        text = "".join(capsys.readouterr())
        assert "OSError" in text and MRN not in text and str(tmp_path) not in text and "Traceback" not in text

    def test_configures_pydicom(self, tmp_path, no_db, monkeypatch):
        called = []
        monkeypatch.setattr(run_log, "configure_pydicom", lambda: called.append(1))
        _run(tmp_path, "--template", "Default", "--dry-run")
        assert called


class TestEntryPoint:
    def test_top_level_dispatch(self, tmp_path, no_db, monkeypatch):
        seen = []
        monkeypatch.setattr(ingest_cli, "main", lambda argv: seen.append(argv) or 0)
        assert top_cli.main(["ingest-dicom", "folder", "--template", "Default"]) == 0
        assert seen == [["folder", "--template", "Default"]]

    def test_existing_usage_unchanged(self, tmp_path):
        out = tmp_path / "o.sql"
        assert top_cli.main(["-i", str(Path(__file__).parent.parent / "src/Resources/O3_20250128_Fixed.json"),
                             "-o", str(out)]) == 0
        text = out.read_text()
        assert text.rfind("DVHIngestSource") > text.rfind("FOREIGN KEY", 0, text.find("CREATE TABLE DVHIngestSource"))
