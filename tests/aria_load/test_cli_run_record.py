"""``py-o3 load-aria --run-id / --run-record`` (spec 2026-12-23-conductor-env-run-record.md, Part B, CLI side).

The CLI runs through ``main`` with the mocked ``World`` of ``test_cli.py`` (fake preflight, reader and writer). Every
written record is validated with the vendored copy of the contract (``tests/contracts/run_record.py``). The record
builder and writer have their own tests in ``test_run_record.py``. SYNTHETIC_ / FAKE_ values only.
"""
from __future__ import annotations

import ast
import csv
import importlib.metadata
import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

import aria_load.cli as load_cli
import aria_load.run_record as rr
from aria_load.o3_writer import PatientResult
from aria_load.runner import ABORT_INTERRUPTED, ABORT_READ
from tests.aria_load.test_cli import COLLISION, World, owner_only_file, run
from tests.aria_load.test_runner import bundle
from tests.contracts import run_record as contract

RUN_ID = "SYNTHETIC_run-0001"
PAIRING = "Error: --run-id and --run-record must be given together\n"
BAD_RUN_ID = ("Error: --run-id must be 1 to 64 letters, digits, '.', '_' or '-', start with a letter or digit, "
              "not end with '.' and not be a Windows device name\n")
BAD_VERSION = "Error: the py-o3 package version is missing or not valid for the run record\n"
RECORD_FOLDER = "Error: the --run-record folder does not exist or the path is a folder\n"
WRITE_FAILED = "Error: cannot write the --run-record file ({name})\n"
XRT = "RTTreatedPlanDetailsXRT"
SKIPPED = PatientResult(True, None, None, ((XRT, "details type conflict"),), ((XRT, "DimPlan", "7001"),))
REFUSED = PatientResult(False, "ambiguous existing row: RTCourse", "RTCourse", ())
DB_ERROR = PatientResult(False, "database error: SYNTHETIC_DbError", "RTCourse", ())


@pytest.fixture(autouse=True)
def _in_tmp_path(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)


@pytest.fixture(autouse=True)
def _no_real_input(monkeypatch):
    def refuse(*_a, **_k):
        raise AssertionError("input() called without a TTY test")
    monkeypatch.setattr("builtins.input", refuse)


def args_for(tmp_path, *extra, run_id=RUN_ID):
    """``--yes`` plus the two record options (the record is ``tmp_path/record.json``) and ``extra``."""
    return ["--yes", "--run-id", run_id, "--run-record", str(tmp_path / "record.json"), *extra]


def load(path):
    """The record at ``path`` validated by the vendored contract (raises on any violation)."""
    return contract.load_run_record(path)


def mixed_world(monkeypatch):
    """Six patients: two committed (one with a skipped entity), one refused, one database error, two internal errors."""
    results = {"SYNTHETIC_MRN_2": SKIPPED, "SYNTHETIC_MRN_3": REFUSED, "SYNTHETIC_MRN_4": DB_ERROR,
               "SYNTHETIC_MRN_5": RuntimeError("SYNTHETIC_secret_in_message"),
               "SYNTHETIC_MRN_6": ValueError("SYNTHETIC_secret_in_message")}
    return World(monkeypatch, [bundle(n) for n in range(1, 7)], writer_results=results)


# ------------------------------------------------------------------ B1, B2: the two options

class TestRunIdAndRecordPairing:
    @pytest.mark.parametrize("which", ["id", "record"])
    def test_one_without_the_other_exits_2_before_anything_happens(self, monkeypatch, capsys, tmp_path, which):
        world = World(monkeypatch, [bundle(1)])
        argv = ["--yes", "--run-id", RUN_ID] if which == "id" else ["--yes", "--run-record", str(tmp_path / "r.json")]
        code, out, err = run(argv, capsys)
        assert (code, out, err) == (2, "", PAIRING)
        assert world.requested == [] and world.written == 0
        assert list(tmp_path.iterdir()) == []

    def test_an_empty_record_path_with_an_id_is_the_empty_path_error_not_the_pairing_error(self, monkeypatch, capsys):
        World(monkeypatch, [bundle(1)])
        code, out, err = run(["--yes", "--run-id", RUN_ID, "--run-record", ""], capsys)
        assert (code, out, err) == (2, "", "Error: --run-record needs a file path\n")

    def test_the_pairing_check_comes_before_the_run_id_check(self, monkeypatch, capsys):
        World(monkeypatch, [bundle(1)])
        code, out, err = run(["--yes", "--run-id", "bad id"], capsys)
        assert err == PAIRING

    @pytest.mark.parametrize("run_id", ["", "bad id", "trailing.", "COM1", "nul", "NUL.txt", "lpt9.log", "x" * 65,
                                        ".lead", "a/b", "caf\u00e9", "\u0663abc", "abc\n"])
    def test_an_invalid_run_id_exits_2_with_a_fixed_message_that_omits_the_value(
            self, monkeypatch, capsys, tmp_path, run_id):
        world = World(monkeypatch, [bundle(1)])
        code, out, err = run(args_for(tmp_path, run_id=run_id), capsys)
        assert (code, out, err) == (2, "", BAD_RUN_ID)
        assert run_id not in err or run_id == ""
        assert world.requested == [] and not (tmp_path / "record.json").exists()


class TestLeadingDashRunId:
    def test_the_equals_form_reaches_the_run_id_check(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1)])
        code, out, err = run(["--yes", "--run-id=-lead", "--run-record", str(tmp_path / "record.json")], capsys)
        assert (code, out, err) == (2, "", BAD_RUN_ID)

    def test_the_two_argument_form_gets_argparses_fixed_message_without_the_value(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1)])
        with pytest.raises(SystemExit) as exit_info:  # argparse exits in parse_args, before _run
            load_cli.main(["--yes", "--run-id", "-lead", "--run-record", str(tmp_path / "record.json")])
        out, err = capsys.readouterr()
        assert (exit_info.value.code, out, err) == (2, "", "Error: invalid arguments (see --help)\n")


# ------------------------------------------------------------------ the CLI check agrees with the contract

def _valid_sample() -> dict:
    return json.loads(Path(contract.__file__).with_name("samples").joinpath("valid", "minimal_completed.json")
                      .read_text(encoding="utf-8"))


def contract_accepts(run_id=None, version=None) -> bool:
    """The vendored validator's verdict on a valid sample with the run id or the tool version replaced."""
    record = _valid_sample()
    if run_id is not None:
        record["run_id"] = run_id
    if version is not None:
        record["tool"]["version"] = version
    return contract.validate_run_record(record) == []


RUN_IDS = ["SYNTHETIC_run-1", "a", "A" * 64, "1.0", "a.b_c-d", "trailing.", "COM1.x", "com1", "nul", "NUL.txt", "con",
           "x" * 65, "", "\u0663abc", "ab\u0663", "abc\n", "ab c", ".a", "_a", "COM10", "aux.", "LPT0"]
VERSIONS = ["0.2.0", "1", "1.0+local", "0.2.0.", "COM1.x", "nul", "v" * 64, "v" * 65, "", "\u0663", "0.2.\u0663",
            "0.2.0\n", "-1", "1 2", "1.2.3rc1", "a_b-c+d"]


class TestAgreementWithTheContract:
    @pytest.mark.parametrize("run_id", RUN_IDS)
    def test_the_run_id_check_agrees_with_the_vendored_validator(self, run_id):
        assert load_cli._valid_run_id(run_id) is contract_accepts(run_id=run_id)

    @pytest.mark.parametrize("version", VERSIONS)
    def test_the_version_check_agrees_with_the_vendored_validator(self, version):
        assert load_cli._valid_version(version) is contract_accepts(version=version)

    @pytest.mark.parametrize("run_id", RUN_IDS)
    def test_main_exits_2_for_exactly_the_run_ids_the_contract_refuses(self, monkeypatch, capsys, tmp_path, run_id):
        World(monkeypatch, [bundle(1)])
        code, out, err = run(args_for(tmp_path, "--dry-run", run_id=run_id), capsys)
        if contract_accepts(run_id=run_id):
            assert code == 0 and load(tmp_path / "record.json").run_id == run_id
        else:
            assert (code, err) == (2, BAD_RUN_ID) and not (tmp_path / "record.json").exists()

    @pytest.mark.parametrize("version", VERSIONS)
    def test_main_exits_2_for_exactly_the_versions_the_contract_refuses(self, monkeypatch, capsys, tmp_path, version):
        World(monkeypatch, [bundle(1)])
        monkeypatch.setattr(importlib.metadata, "version", lambda name: version)
        code, out, err = run(args_for(tmp_path, "--dry-run"), capsys)
        if contract_accepts(version=version):
            assert code == 0 and load(tmp_path / "record.json").tool.version == version
        else:
            assert (code, err) == (2, BAD_VERSION) and not (tmp_path / "record.json").exists()


# ------------------------------------------------------------------ B14: the package version

class TestPackageVersion:
    def test_the_version_is_read_for_the_distribution_py_o3(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1)])
        asked = []
        monkeypatch.setattr(importlib.metadata, "version", lambda name: asked.append(name) or "9.8.7")
        code, *_ = run(args_for(tmp_path), capsys)
        assert code == 0 and asked == ["py-o3"]
        assert load(tmp_path / "record.json").tool.version == "9.8.7"

    def test_the_record_carries_the_installed_version(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1)])
        code, *_ = run(args_for(tmp_path), capsys)
        record = load(tmp_path / "record.json")
        assert code == 0 and record.tool.version == importlib.metadata.version("py-o3")
        assert (record.tool.name, record.command, record.tool.commit) == ("py-o3", "load-aria", None)

    def test_the_release_version_is_0_2_0(self):
        """B13: the release that carries --run-id/--run-record; the conductor pins tag v0.2.0."""
        import tomllib
        pyproject = tomllib.loads((Path(__file__).resolve().parents[2] / "pyproject.toml").read_text(encoding="utf-8"))
        assert pyproject["project"]["version"] == "0.2.0"

    def test_a_missing_package_exits_2_before_the_private_report_and_the_preflight(
            self, monkeypatch, capsys, tmp_path):
        world = World(monkeypatch, [bundle(1)])

        def missing(name):
            raise importlib.metadata.PackageNotFoundError(name)
        monkeypatch.setattr(importlib.metadata, "version", missing)
        claimed = []
        monkeypatch.setattr(load_cli, "open_private", lambda path, **kw: claimed.append(path))
        private = tmp_path / "p.csv"
        code, out, err = run(args_for(tmp_path, "--private-report", str(private)), capsys)
        assert (code, out, err) == (2, "", BAD_VERSION)
        assert claimed == [] and world.requested == [] and not private.exists()
        assert not (tmp_path / "record.json").exists()

    def test_a_non_string_version_is_refused_not_a_traceback(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1)])
        monkeypatch.setattr(importlib.metadata, "version", lambda name: None)
        code, out, err = run(args_for(tmp_path), capsys)
        assert (code, err) == (2, BAD_VERSION)

    def test_without_the_flags_the_version_is_never_read(self, monkeypatch, capsys):
        World(monkeypatch, [bundle(1)])

        def forbidden(name):
            raise AssertionError("the version was read")
        monkeypatch.setattr(importlib.metadata, "version", forbidden)
        code, out, err = run(["--yes"], capsys)
        assert code == 0 and err == ""


# ------------------------------------------------------------------ B3 and the check order

class TestOptionChecks:
    def test_the_empty_and_nul_checks_cover_run_record_with_the_existing_templates(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1)])
        code, out, err = run(["--yes", "--run-id", RUN_ID, "--run-record", "  "], capsys)
        assert (code, err) == (2, "Error: --run-record needs a file path\n")
        code, out, err = run(["--yes", "--run-id", RUN_ID, "--run-record", "SYNTHETIC_x\x00y"], capsys)
        assert (code, err) == (2, "Error: --run-record is not a valid file path\n")
        assert "SYNTHETIC_x" not in err

    def test_a_missing_folder_or_a_folder_path_exits_2_before_the_preflight(self, monkeypatch, capsys, tmp_path):
        world = World(monkeypatch, [bundle(1)])
        for target in (tmp_path / "nope" / "r.json", tmp_path):
            code, out, err = run(["--yes", "--run-id", RUN_ID, "--run-record", str(target)], capsys)
            assert (code, out, err) == (2, "", RECORD_FOLDER)
        assert world.requested == []

    def test_the_report_folder_is_checked_before_the_run_record_folder(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1)])
        argv = ["--yes", "--run-id", RUN_ID, "--run-record", str(tmp_path / "nope" / "r.json"),
                "--report", str(tmp_path / "nope" / "report.json")]
        code, out, err = run(argv, capsys)
        assert code == 2 and "--report folder" in err

    def test_the_run_record_folder_is_checked_before_the_package_version(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1)])
        monkeypatch.setattr(importlib.metadata, "version", lambda name: "bad version")
        code, out, err = run(["--yes", "--run-id", RUN_ID, "--run-record", str(tmp_path / "nope" / "r.json")], capsys)
        assert err == RECORD_FOLDER

    def test_a_failed_check_leaves_no_private_report_claimed(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1)])
        private = tmp_path / "p.csv"
        code, *_ = run(["--yes", "--run-id", RUN_ID, "--run-record", str(tmp_path / "nope" / "r.json"),
                        "--private-report", str(private)], capsys)
        assert code == 2 and not private.exists()


class TestPathCollisionsWithTheRunRecord:
    @pytest.mark.parametrize("flag", ["--report", "--private-report", "--mrn-file", "--exclusions"])
    def test_run_record_equal_to_another_output_or_input_exits_2(self, monkeypatch, capsys, tmp_path, flag):
        world = World(monkeypatch, [bundle(1)])
        shared = tmp_path / "shared.txt"
        shared.write_text("SYNTHETIC_MRN_1\n", encoding="utf-8")
        before = shared.read_bytes()
        code, out, err = run(["--yes", "--run-id", RUN_ID, "--run-record", str(shared), flag, str(shared)], capsys)
        assert (code, out) == (2, "")
        first, second = ("--report", "--run-record") if flag == "--report" else ("--run-record", flag)
        assert err == COLLISION.format(a=first, b=second)
        assert shared.read_bytes() == before and world.requested == []

    def test_the_pair_order_is_report_run_record_private_mrn_then_exclusions(self):
        def collision(**paths):
            args = load_cli.build_parser().parse_args([])
            for name, value in paths.items():
                setattr(args, name, value)
            return load_cli._first_collision(args)

        same = "SYNTHETIC_same.txt"
        assert collision(report=same, run_record=same, private_report=same, mrn_file=same) == (
            "--report", "--run-record")
        assert collision(run_record=same, private_report=same, mrn_file=same) == ("--run-record", "--private-report")
        assert collision(run_record=same, mrn_file=same, exclusions=same) == ("--run-record", "--mrn-file")
        assert collision(run_record=same, exclusions=same) == ("--run-record", "--exclusions")
        assert collision(report=same, private_report=same, mrn_file=same) == ("--report", "--private-report")
        assert collision(private_report=same, mrn_file=same, exclusions=same) == ("--private-report", "--mrn-file")
        assert collision(report="a", run_record="b", private_report="c", mrn_file="d", exclusions="e") is None

    def test_a_different_spelling_of_the_report_path_collides_with_the_run_record(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1)])
        record = tmp_path / "r.json"
        other = str(tmp_path / "." / "r.json")
        code, out, err = run(["--yes", "--run-id", RUN_ID, "--run-record", str(record), "--report", other], capsys)
        assert code == 2 and err == COLLISION.format(a="--report", b="--run-record")


# ------------------------------------------------------------------ started_at is read first

class TestClockSeams:
    def clocks(self, monkeypatch):
        events: list[str] = []

        def wall():
            events.append("wall")
            return datetime(2026, 12, 23, 1, 2, 3, 456789, tzinfo=UTC)

        def mono():
            events.append("monotonic")
            return 100.0 + 0.25 * events.count("monotonic")
        monkeypatch.setattr(rr, "_wall_clock", wall)
        monkeypatch.setattr(rr, "_monotonic", mono)
        return events

    def test_both_clocks_are_read_before_the_first_option_check(self, monkeypatch, capsys):
        World(monkeypatch, [bundle(1)])
        events = self.clocks(monkeypatch)
        code, out, err = run(["--yes", "--run-id", RUN_ID], capsys)  # fails the pairing check, the first check
        assert code == 2 and err == PAIRING
        assert events == ["wall", "monotonic"]

    def test_both_clocks_are_read_before_the_preflight_and_the_monotonic_clock_once_more_at_the_end(
            self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1)])
        events = self.clocks(monkeypatch)
        real = load_cli.run_preflight
        monkeypatch.setattr(load_cli, "run_preflight", lambda **kw: events.append("preflight") or real(**kw))
        monkeypatch.setattr(load_cli, "write_report", lambda *a, **k: events.append("report"))
        code, *_ = run(args_for(tmp_path, "--report", str(tmp_path / "report.json")), capsys)
        assert code == 0
        assert events == ["wall", "monotonic", "preflight", "report", "monotonic"]
        load(tmp_path / "record.json")
        raw = json.loads((tmp_path / "record.json").read_text(encoding="utf-8"))
        assert raw["started_at"] == "2026-12-23T01:02:03.456789Z"
        assert raw["finished_at"] == "2026-12-23T01:02:03.706789Z"  # 0.25 s monotonic elapsed

    def test_the_clocks_are_read_at_the_start_even_without_the_flags(self, monkeypatch, capsys):
        World(monkeypatch, [bundle(1)])
        events = self.clocks(monkeypatch)
        code, *_ = run(["--yes"], capsys)
        assert code == 0 and events == ["wall", "monotonic"]


# ------------------------------------------------------------------ B4, B5, B6: the record

class TestRecordContent:
    def test_a_completed_write_run(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1), bundle(2)])
        code, out, err = run(args_for(tmp_path), capsys)
        record = load(tmp_path / "record.json")
        assert code == 0 and err == ""
        assert (record.run_id, record.mode, record.status, record.aborted_reason) == (
            RUN_ID, "write", "completed", None)
        assert record.counts["patients_committed"] == 2 and record.reasons == ()

    def test_a_completed_dry_run(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1), bundle(2)])
        code, *_ = run(args_for(tmp_path, "--dry-run"), capsys)
        record = load(tmp_path / "record.json")
        assert code == 0 and (record.mode, record.status) == ("dry-run", "completed")
        assert record.counts["patients_read"] == 2

    def test_an_aborted_run(self, monkeypatch, capsys, tmp_path):
        world = World(monkeypatch, [bundle(1), bundle(2)], reader_kw={"fail_after": 1, "error": RuntimeError("x")})
        code, out, err = run(args_for(tmp_path), capsys)
        record = load(tmp_path / "record.json")
        assert code == 1 and record.status == "aborted"
        assert record.aborted_reason == ABORT_READ.format(error_class="RuntimeError")
        assert record.counts["patients_read"] == 1 and world.written == 1
        assert f"Error: run aborted: {record.aborted_reason}" in err

    def test_counts_and_reasons_match_the_report_file(self, monkeypatch, capsys, tmp_path):
        mixed_world(monkeypatch)
        report_path = tmp_path / "report.json"
        code, out, err = run(args_for(tmp_path, "--report", str(report_path)), capsys)
        report = json.loads(report_path.read_text(encoding="utf-8"))
        record = json.loads((tmp_path / "record.json").read_text(encoding="utf-8"))
        load(tmp_path / "record.json")
        assert code == 0
        assert record["counts"] == {
            "cohort_size": report["cohort_size"], "patients_read": report["patients"]["read"],
            "patients_committed": report["patients"]["committed"], "patients_refused": report["patients"]["refused"],
            "internal_errors": report["internal_errors"], "database_errors": report["database_errors"]}
        assert record["counts"] == {"cohort_size": 6, "patients_read": 6, "patients_committed": 2,
                                    "patients_refused": 4, "internal_errors": 2, "database_errors": 1}
        expected = sorted([("refused", code_, n) for code_, n in report["refusals"].items()]
                          + [("skipped", code_, n) for code_, n in report["skips"].items()])
        assert expected and [(r["outcome"], r["code"], r["count"]) for r in record["reasons"]] == expected
        assert {r["outcome"] for r in record["reasons"]} == {"refused", "skipped"}
        assert record["report"] == report

    def test_the_record_does_not_change_what_the_run_prints_or_writes(self, monkeypatch, capsys, tmp_path):
        mixed_world(monkeypatch)
        plain = tmp_path / "plain.json"
        code_a, out_a, err_a = run(["--yes", "--report", str(plain)], capsys)
        mixed_world(monkeypatch)
        withrecord = tmp_path / "with.json"
        code_b, out_b, err_b = run(args_for(tmp_path, "--report", str(withrecord)), capsys)
        assert (code_a, out_a, err_a) == (code_b, out_b, err_b)
        assert plain.read_bytes() == withrecord.read_bytes()

    def test_no_synthetic_mrn_from_any_input_or_the_private_report_is_in_the_record(
            self, monkeypatch, capsys, tmp_path):
        mixed_world(monkeypatch)
        mrn_file = tmp_path / "mrns.txt"
        mrn_file.write_text("SYNTHETIC_MRN_FROM_MRN_FILE\nSYNTHETIC_MRN_1\n", encoding="utf-8")
        exclusions = owner_only_file(tmp_path / "e.json", {"exclude": ["SYNTHETIC_MRN_FROM_EXCLUSIONS"]})
        private = tmp_path / "private.csv"
        code, out, err = run(args_for(tmp_path, "--mrn-file", str(mrn_file), "--exclusions", str(exclusions),
                                      "--private-report", str(private)), capsys)
        assert code == 0
        rows = list(csv.reader(private.read_text(encoding="utf-8").splitlines()))[1:]
        assert len(rows) >= 3 and {row[0] for row in rows} >= {"SYNTHETIC_MRN_2", "SYNTHETIC_MRN_3", "SYNTHETIC_MRN_5"}
        blob = (tmp_path / "record.json").read_bytes()
        load(tmp_path / "record.json")
        for mrn in ("SYNTHETIC_MRN_FROM_MRN_FILE", "SYNTHETIC_MRN_FROM_EXCLUSIONS", "SYNTHETIC_MRN_1",
                    "SYNTHETIC_MRN_2", "SYNTHETIC_MRN_3", "SYNTHETIC_MRN_4", "SYNTHETIC_MRN_5",
                    "SYNTHETIC_secret_in_message", "SYNTHETIC_MRN"):
            assert mrn.encode() not in blob, mrn
        assert str(tmp_path).encode() not in blob


# ------------------------------------------------------------------ interrupts and the write order

class TestInterrupts:
    def test_an_interrupt_inside_run_load_writes_an_aborted_record_and_exits_1(self, monkeypatch, capsys, tmp_path):
        world = World(monkeypatch, [bundle(1), bundle(2), bundle(3)],
                      reader_kw={"fail_after": 1, "error": KeyboardInterrupt()})
        report = tmp_path / "report.json"
        code, out, err = run(args_for(tmp_path, "--report", str(report)), capsys)
        record = load(tmp_path / "record.json")
        assert code == 1 and world.written == 1
        assert (record.status, record.aborted_reason) == ("aborted", ABORT_INTERRUPTED)
        assert record.counts["patients_read"] == 1
        assert json.loads(report.read_text(encoding="utf-8"))["aborted"] == ABORT_INTERRUPTED
        assert f"Error: run aborted: {ABORT_INTERRUPTED}" in err and "Error: interrupted" not in err

    def test_an_interrupt_in_the_preflight_leaves_no_record(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1)])

        def interrupt(**kw):
            raise KeyboardInterrupt
        monkeypatch.setattr(load_cli, "run_preflight", interrupt)
        code, out, err = run(args_for(tmp_path), capsys)
        assert code == 1 and err == "Error: interrupted\n" and not (tmp_path / "record.json").exists()

    def test_an_interrupt_in_the_cohort_selection_leaves_no_record(self, monkeypatch, capsys, tmp_path):
        world = World(monkeypatch, [bundle(1)])

        def interrupt(**kw):
            raise KeyboardInterrupt
        monkeypatch.setattr(world.reader, "select_cohort", interrupt)
        code, out, err = run(args_for(tmp_path), capsys)
        assert code == 1 and err == "Error: interrupted\n" and not (tmp_path / "record.json").exists()

    def test_an_interrupt_in_the_report_write_leaves_no_record(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1)])

        def interrupt(path, report):
            raise KeyboardInterrupt
        monkeypatch.setattr(load_cli, "write_report", interrupt)
        code, out, err = run(args_for(tmp_path, "--report", str(tmp_path / "report.json")), capsys)
        assert code == 1 and "interrupted" in err and not (tmp_path / "record.json").exists()

    @pytest.mark.parametrize("phase", ["preflight", "confirmation"])
    def test_no_record_on_a_preflight_or_confirmation_failure(self, monkeypatch, capsys, tmp_path, phase):
        world = World(monkeypatch, [bundle(1)], o3_error=RuntimeError("x") if phase == "preflight" else None)
        argv = args_for(tmp_path)
        if phase == "confirmation":
            argv.remove("--yes")
        code, out, err = run(argv, capsys)
        assert code == 2 and world.written == 0 and not (tmp_path / "record.json").exists()

    def test_the_record_is_written_inline_never_from_a_finally_block_or_an_exit_stack_callback(self):
        source = Path(load_cli.__file__).read_text(encoding="utf-8")
        tree = ast.parse(source)
        run_fn = next(n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == "_run")
        for node in ast.walk(run_fn):
            if isinstance(node, ast.Try):
                final = [ast.unparse(stmt) for stmt in node.finalbody]
                assert not any("run_record" in text or "build_run_record" in text for text in final)
            if isinstance(node, ast.Call) and "callback" in ast.unparse(node.func):
                assert "run_record" not in ast.unparse(node)
        assert "finally" not in ast.unparse(run_fn)


class TestWriteFailures:
    @pytest.mark.parametrize("error", [OSError("SYNTHETIC_PATH_C:/secret/record.json"), ValueError("SYNTHETIC_value"),
                                       TypeError("SYNTHETIC_type"), RuntimeError("SYNTHETIC_runtime")])
    @pytest.mark.parametrize("stage", ["build_run_record", "write_run_record"])
    def test_any_exception_exits_1_with_the_class_name_and_still_writes_the_other_reports(
            self, monkeypatch, capsys, tmp_path, error, stage):
        mixed_world(monkeypatch)

        def fail(*a, **k):
            raise error
        monkeypatch.setattr(load_cli, stage, fail)
        report, private = tmp_path / "report.json", tmp_path / "private.csv"
        code, out, err = run(args_for(tmp_path, "--report", str(report), "--private-report", str(private)), capsys)
        assert code == 1
        assert WRITE_FAILED.format(name=type(error).__name__) in err
        for leaked in ("SYNTHETIC_PATH", "SYNTHETIC_value", "SYNTHETIC_type", "SYNTHETIC_runtime", "secret"):
            assert leaked not in out + err
        assert json.loads(report.read_text(encoding="utf-8"))["patients"]["read"] == 6
        assert "SYNTHETIC_MRN_3" in private.read_text(encoding="utf-8")
        assert not (tmp_path / "record.json").exists()

    def test_a_real_write_failure_leaves_no_file_and_no_temp_file(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1)])

        def fail_replace(src, dst):
            raise PermissionError(f"SYNTHETIC denied {dst}")
        monkeypatch.setattr(rr.os, "replace", fail_replace)
        code, out, err = run(args_for(tmp_path), capsys)
        assert code == 1 and WRITE_FAILED.format(name="PermissionError") in err and "denied" not in err
        assert sorted(p.name for p in tmp_path.iterdir()) == []

    def test_the_summary_is_printed_before_the_failure_line(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1)])
        monkeypatch.setattr(load_cli, "write_run_record", lambda *a: (_ for _ in ()).throw(OSError("x")))
        code, out, err = run(args_for(tmp_path), capsys)
        assert code == 1 and "Run completed (write)" in out


class TestWriteOrder:
    def spy(self, monkeypatch):
        order: list[str] = []
        for name, label in (("write_report", "report"), ("write_run_record", "record"),
                            ("write_private_report", "private")):
            real = getattr(load_cli, name)

            def wrapper(*a, _real=real, _label=label, **k):
                order.append(_label)
                return _real(*a, **k)
            monkeypatch.setattr(load_cli, name, wrapper)
        return order

    def test_the_order_is_report_then_run_record_then_private_report(self, monkeypatch, capsys, tmp_path):
        mixed_world(monkeypatch)
        order = self.spy(monkeypatch)
        code, *_ = run(args_for(tmp_path, "--report", str(tmp_path / "r.json"),
                                "--private-report", str(tmp_path / "p.csv")), capsys)
        assert code == 0 and order == ["report", "record", "private"]

    def test_the_record_is_still_written_when_the_report_write_fails_with_an_oserror(
            self, monkeypatch, capsys, tmp_path):
        mixed_world(monkeypatch)
        order = self.spy(monkeypatch)

        def fail(path, report):
            raise OSError("SYNTHETIC_report_failure")
        monkeypatch.setattr(load_cli, "write_report", fail)
        private = tmp_path / "p.csv"
        code, out, err = run(args_for(tmp_path, "--report", str(tmp_path / "r.json"),
                                      "--private-report", str(private)), capsys)
        assert code == 1 and "Error: cannot write the --report file (OSError)" in err
        assert order == ["record", "private"]
        assert load(tmp_path / "record.json").counts["patients_read"] == 6
        assert "SYNTHETIC_MRN_3" in private.read_text(encoding="utf-8")

    def test_a_non_oserror_from_the_report_write_propagates_as_today(self, monkeypatch, capsys, tmp_path):
        mixed_world(monkeypatch)

        def fail(path, report):
            raise RuntimeError("SYNTHETIC_report_failure")
        monkeypatch.setattr(load_cli, "write_report", fail)
        private = tmp_path / "p.csv"
        code, out, err = run(args_for(tmp_path, "--report", str(tmp_path / "r.json"),
                                      "--private-report", str(private)), capsys)
        assert (code, err) == (1, "Error: load-aria failed (RuntimeError)\n")
        assert not (tmp_path / "record.json").exists()
        assert private.read_text(encoding="utf-8") == ""  # claimed, never written
