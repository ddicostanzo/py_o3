"""``py-o3 load-aria`` (spec 2026-12-04-aria-load.md 4, 8): options, header and confirmation, exit codes, reports and
PHI-free output. Connections, reader and writer are mocked; SYNTHETIC_ / FAKE_ values only."""
from __future__ import annotations

import csv
import dataclasses
import io
import json
import logging
import os
import stat
import sys

import pytest

import aria_load.cli as load_cli
import cli as top_cli
from aria_load.dwh_reader import Cohort, DwhReader, DwhReadError, ExcludedPatient, ExclusionSummary
from aria_load.exclusions import (
    MSG_MALFORMED,
    MSG_NOT_OWNER_ONLY,
    MSG_OVERLAP,
    MSG_UNREADABLE,
    Exclusions,
)
from aria_load.o3_writer import O3ConnectionLost, PatientResult
from dicom_ingest.private_output import PrivateOutputError, is_owner_only, open_private
from helpers import same_file as same_file_module
from helpers.enums import ServerToConnect
from sql.connection.mssql import MSSQLConnection
from tests.aria_load.aria_fakes import (
    RUN_START,
    FakeConfig,
    FakeConnection,
    FakeReader,
    FakeWriter,
    dwh_answers,
    o3_answers,
)
from tests.aria_load.test_dwh_reader import FakeConnection as CohortConnection
from tests.aria_load.test_dwh_reader import archived_row, cohort_row, mrn_for, real_row
from tests.aria_load.test_runner import SER_RETIRED, bundle, mixed_bundle

LEAK = "SYNTHETIC_SECRET_IN_AN_EXCEPTION_MESSAGE"


class Tty(io.StringIO):
    def isatty(self) -> bool:
        return True


class World:
    """The mocked environment of one CLI run; ``install`` patches it in."""

    def __init__(self, monkeypatch, bundles=(), *, o3=None, cohort=None, writer_results=None, reader_kw=None,
                 aura_error=None, o3_error=None) -> None:
        self.o3_conn = FakeConnection(o3 if o3 is not None else o3_answers())
        self.requested: list[ServerToConnect] = []
        self.o3_cfg = FakeConfig("FAKE_O3_SERVER", "FAKE_O3_DATABASE", o3_error or self.o3_conn)
        self.aura_cfg = FakeConfig("FAKE_AURA_SERVER", "FAKE_AURA_DATABASE", aura_error or FakeConnection(dwh_answers()))
        self.reader = FakeReader(bundles=list(bundles), cohort=cohort, **(reader_kw or {}))
        self.writers: list[FakeWriter] = []
        self.events: list[str] = []
        results = writer_results or {}

        def create(cls, server):
            self.requested.append(server)
            return self.o3_cfg if server is ServerToConnect.O3 else self.aura_cfg

        def make_writer(connection, schema, run_start):
            w = FakeWriter(connection, schema, run_start, results=results)
            self.writers.append(w)
            return w

        monkeypatch.setattr(MSSQLConnection, "create_connection", classmethod(create))
        monkeypatch.setattr(load_cli, "DwhReader", lambda connection: self.reader)
        monkeypatch.setattr(load_cli, "O3Writer", make_writer)

    @property
    def written(self) -> int:
        return sum(len(w.written) for w in self.writers)


def run(argv, capsys):
    code = load_cli.main(argv)
    out, err = capsys.readouterr()
    return code, out, err


@pytest.fixture(autouse=True)
def _in_tmp_path(monkeypatch, tmp_path):
    """Every test runs in its own folder: a developer's real ./aria_exclusions.json is never read."""
    monkeypatch.chdir(tmp_path)


@pytest.fixture(autouse=True)
def _no_real_input(monkeypatch):
    def refuse(*_a, **_k):
        raise AssertionError("input() called without a TTY test")
    monkeypatch.setattr("builtins.input", refuse)


# ------------------------------------------------------------------ options

class TestParser:
    def test_defaults(self):
        args = load_cli.build_parser().parse_args([])
        assert (args.patids, args.dry_run, args.yes, args.limit, args.since) == ("Aria", False, False, None, None)
        assert args.mrn_file is None and args.report is None and args.private_report is None
        assert args.exclusions is None

    def test_every_option(self):
        args = load_cli.build_parser().parse_args(
            ["--mrn-file", "m.txt", "--limit", "5", "--since", "2026-01-31", "--dry-run", "--report", "r.json",
             "--private-report", "p.csv", "--patids", "FAKE", "--yes", "--exclusions", "e.json"])
        assert args.limit == 5 and str(args.since) == "2026-01-31" and args.dry_run and args.yes
        assert (args.mrn_file, args.report, args.private_report, args.patids) == ("m.txt", "r.json", "p.csv", "FAKE")
        assert args.exclusions == "e.json"

    @pytest.mark.parametrize("bad", [["--limit", "0"], ["--limit", "-3"], ["--limit", "x"], ["--since", "2026-13-01"],
                                     ["--since", "20261204"], ["--since", "2026-1-1"], ["--since", "yesterday"],
                                     ["--nope"]])
    def test_invalid_arguments_exit_2_with_a_fixed_message(self, bad, capsys):
        with pytest.raises(SystemExit) as info:
            load_cli.build_parser().parse_args(bad)
        assert info.value.code == 2
        err = capsys.readouterr().err
        assert "invalid arguments" in err and bad[-1] not in err

    def test_help(self, capsys):
        with pytest.raises(SystemExit) as info:
            load_cli.main(["--help"])
        assert info.value.code == 0
        out = capsys.readouterr().out
        assert "usage: py-o3 load-aria" in out
        for flag in ("--mrn-file", "--limit", "--since", "--dry-run", "--report", "--private-report", "--patids",
                     "--yes", "--exclusions"):
            assert flag in out


class TestDispatch:
    def test_top_level_cli_dispatches_load_aria(self, monkeypatch):
        seen = []
        monkeypatch.setattr(load_cli, "main", lambda argv: seen.append(argv) or 17)
        assert top_cli.main(["load-aria", "--limit", "3"]) == 17
        assert seen == [["--limit", "3"]]

    def test_top_level_help_still_works_for_load_aria(self, capsys):
        with pytest.raises(SystemExit) as info:
            top_cli.main(["load-aria", "--help"])
        assert info.value.code == 0 and "usage: py-o3 load-aria" in capsys.readouterr().out


class TestMrnFile:
    def test_unreadable_file_exits_2_without_connecting(self, monkeypatch, capsys, tmp_path):
        world = World(monkeypatch)
        code, out, err = run(["--mrn-file", str(tmp_path / "missing.txt"), "--yes"], capsys)
        assert code == 2 and world.requested == []
        assert "--mrn-file" in err

    def test_directory_and_undecodable_files_exit_2(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch)
        binary = tmp_path / "bin.txt"
        binary.write_bytes(b"\xff\xfe\x00SYNTHETIC_BINARY_MRN\xc3\x28")
        for path in (tmp_path, binary):
            code, out, err = run(["--mrn-file", str(path), "--yes"], capsys)
            assert code == 2 and "SYNTHETIC_BINARY_MRN" not in out + err

    def test_empty_file_exits_2_and_blank_lines_do_not_count(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch)
        path = tmp_path / "m.txt"
        path.write_text("\n   \n\t\n", encoding="utf-8")
        code, out, err = run(["--mrn-file", str(path), "--yes"], capsys)
        assert code == 2 and "--mrn-file" in err

    def test_contents_reach_the_reader_and_are_never_echoed(self, monkeypatch, capsys, tmp_path):
        world = World(monkeypatch, [bundle(1)], cohort=Cohort((1,), unknown_mrn_count=2))
        path = tmp_path / "m.txt"
        path.write_text("SYNTHETIC_MRN_1\r\n  SYNTHETIC_MRN_X \n\nSYNTHETIC_MRN_Y\n", encoding="utf-8-sig")
        code, out, err = run(["--mrn-file", str(path), "--yes"], capsys)
        assert code == 0
        assert list(world.reader.cohort_args["mrns"]) == ["SYNTHETIC_MRN_1", "SYNTHETIC_MRN_X", "SYNTHETIC_MRN_Y"]
        assert "SYNTHETIC_MRN" not in out + err
        assert "not in the cohort: 2" in out


MRN_TEXT = "SYNTHETIC_MRN_1\nSYNTHETIC_MRN_2\n"
COLLISION = "Error: {a} and {b} must be different files\n"
DEFAULT_LABEL = "the default exclusions file (./aria_exclusions.json)"


def _hard_link(source, link) -> bool:
    try:
        os.link(source, link)
    except (OSError, NotImplementedError, AttributeError):
        return False
    return True


class TestPathCollisions:
    """#168-8: --report, --private-report and --mrn-file must name three different files."""

    @pytest.fixture
    def spies(self, monkeypatch):
        world = World(monkeypatch, [bundle(1)])
        claimed: list[str] = []
        real = load_cli.open_private
        monkeypatch.setattr(load_cli, "open_private", lambda path, **kw: claimed.append(path) or real(path, **kw))
        read: list[str] = []
        real_read = load_cli._read_mrn_file
        monkeypatch.setattr(load_cli, "_read_mrn_file", lambda path: read.append(path) or real_read(path))
        return world, claimed, read

    def mrn_file(self, tmp_path):
        path = tmp_path / "mrns.txt"
        path.write_bytes(MRN_TEXT.encode("utf-8"))
        return path

    def assert_refused(self, spies, capsys, argv, a, b, mrn=None):
        world, claimed, read = spies
        before = (mrn.read_bytes(), stat.S_IMODE(mrn.stat().st_mode)) if mrn is not None else None
        code, out, err = run(argv, capsys)
        assert code == 2 and err == COLLISION.format(a=a, b=b)
        assert world.requested == [] and world.written == 0 and out == ""
        assert claimed == [] and read == []  # nothing claimed, nothing read
        if mrn is not None:
            assert (mrn.read_bytes(), stat.S_IMODE(mrn.stat().st_mode)) == before
        assert "SYNTHETIC_MRN" not in out + err

    @pytest.mark.parametrize(("flags", "names"), [
        (("--report", "--private-report"), ("--report", "--private-report")),
        (("--report", "--mrn-file"), ("--report", "--mrn-file")),
        (("--private-report", "--mrn-file"), ("--private-report", "--mrn-file")),
    ])
    def test_identical_path_exits_2_for_every_pair(self, spies, capsys, tmp_path, flags, names):
        mrn = self.mrn_file(tmp_path)
        argv = ["--yes", flags[0], str(mrn), flags[1], str(mrn)]
        self.assert_refused(spies, capsys, argv, *names, mrn=mrn)

    def test_a_different_spelling_of_the_same_file_collides(self, spies, capsys, tmp_path):
        mrn = self.mrn_file(tmp_path)
        (tmp_path / "sub").mkdir()
        respelled = str(tmp_path / "sub" / ".." / "mrns.txt")
        argv = ["--yes", "--mrn-file", str(mrn), "--private-report", respelled]
        self.assert_refused(spies, capsys, argv, "--private-report", "--mrn-file", mrn=mrn)

    def test_a_missing_file_spelled_two_ways_collides(self, spies, capsys, tmp_path):
        first = str(tmp_path / "out.json")
        second = str(tmp_path / "." / "out.json")
        self.assert_refused(spies, capsys, ["--yes", "--report", first, "--private-report", second],
                            "--report", "--private-report")

    @pytest.mark.skipif(os.name != "nt", reason="normcase folds case on Windows only")
    def test_case_differences_collide_on_windows(self, spies, capsys, tmp_path):
        mrn = self.mrn_file(tmp_path)
        argv = ["--yes", "--report", str(mrn).upper(), "--mrn-file", str(mrn)]
        self.assert_refused(spies, capsys, argv, "--report", "--mrn-file", mrn=mrn)

    def test_a_hard_link_to_the_mrn_file_collides(self, spies, capsys, tmp_path):
        mrn = self.mrn_file(tmp_path)
        link = tmp_path / "link.json"
        if not _hard_link(mrn, link):
            pytest.skip("hard links are not available here")
        argv = ["--yes", "--report", str(link), "--mrn-file", str(mrn)]
        self.assert_refused(spies, capsys, argv, "--report", "--mrn-file", mrn=mrn)

    def test_a_hard_link_between_the_two_reports_collides(self, spies, capsys, tmp_path):
        first = tmp_path / "r.json"
        first.write_text("{}", encoding="utf-8")
        link = tmp_path / "p.csv"
        if not _hard_link(first, link):
            pytest.skip("hard links are not available here")
        self.assert_refused(spies, capsys, ["--yes", "--report", str(first), "--private-report", str(link)],
                            "--report", "--private-report")

    def test_the_first_collision_in_pair_order_is_reported(self, spies, capsys, tmp_path):
        mrn = self.mrn_file(tmp_path)
        argv = ["--yes", "--report", str(mrn), "--private-report", str(mrn), "--mrn-file", str(mrn)]
        self.assert_refused(spies, capsys, argv, "--report", "--private-report", mrn=mrn)

    def test_report_and_mrn_file_pair_comes_before_private_report_and_mrn_file(self, spies, capsys, tmp_path):
        mrn = self.mrn_file(tmp_path)
        argv = ["--yes", "--mrn-file", str(mrn), "--private-report", str(tmp_path / "p.csv"),
                "--report", str(mrn)]
        self.assert_refused(spies, capsys, argv, "--report", "--mrn-file", mrn=mrn)

    def test_collision_is_checked_before_the_mrn_file_is_read(self, spies, capsys, tmp_path):
        missing = str(tmp_path / "missing.txt")  # unreadable, yet the collision message wins
        self.assert_refused(spies, capsys, ["--yes", "--report", missing, "--mrn-file", missing],
                            "--report", "--mrn-file")

    def test_blank_path_checks_run_before_the_collision_check(self, spies, capsys):
        world, claimed, read = spies
        code, out, err = run(["--yes", "--report", " ", "--private-report", " "], capsys)
        assert code == 2 and err == "Error: --report needs a file path\n"

    def test_collision_is_checked_before_the_report_folder_check(self, spies, capsys, tmp_path):
        same = str(tmp_path / "nope" / "r.json")  # the folder is missing too
        self.assert_refused(spies, capsys, ["--yes", "--report", same, "--private-report", same],
                            "--report", "--private-report")

    def test_distinct_files_are_not_a_collision(self, monkeypatch, capsys, tmp_path):
        world = World(monkeypatch, [bundle(1)], cohort=Cohort((1,)))
        mrn = self.mrn_file(tmp_path)
        argv = ["--yes", "--mrn-file", str(mrn), "--report", str(tmp_path / "r.json"),
                "--private-report", str(tmp_path / "p.csv")]
        code, out, err = run(argv, capsys)
        assert code == 0 and "must be different files" not in err and world.written == 1
        assert mrn.read_bytes() == MRN_TEXT.encode("utf-8")

    def test_samefile_is_not_trusted_when_the_inode_is_zero(self, monkeypatch, capsys, tmp_path):
        world = World(monkeypatch, [bundle(1)])
        first, second = tmp_path / "r.json", tmp_path / "p.csv"
        first.write_text("{}", encoding="utf-8")
        second.write_text("x", encoding="utf-8")
        monkeypatch.setattr(os.path, "samefile", lambda a, b: True)  # an SMB share that claims everything is equal
        monkeypatch.setattr(same_file_module, "_inode", lambda path: 0)
        code, out, err = run(["--yes", "--report", str(first), "--private-report", str(second)], capsys)
        assert code == 0 and "must be different files" not in err and world.written == 1

    def test_samefile_counts_when_the_inode_is_not_zero(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1)])
        first, second = tmp_path / "r.json", tmp_path / "p.csv"
        first.write_text("{}", encoding="utf-8")
        second.write_text("x", encoding="utf-8")
        monkeypatch.setattr(os.path, "samefile", lambda a, b: True)
        code, out, err = run(["--yes", "--report", str(first), "--private-report", str(second)], capsys)
        assert code == 2 and err == COLLISION.format(a="--report", b="--private-report")

    def test_an_os_error_while_comparing_falls_back_to_the_resolved_compare(self, monkeypatch, capsys, tmp_path):
        world = World(monkeypatch, [bundle(1)])
        first, second = tmp_path / "r.json", tmp_path / "p.csv"
        first.write_text("{}", encoding="utf-8")
        second.write_text("x", encoding="utf-8")

        def broken(a, b):
            raise OSError("synthetic")
        monkeypatch.setattr(os.path, "samefile", broken)
        code, out, err = run(["--yes", "--report", str(first), "--private-report", str(second)], capsys)
        assert code == 0 and world.written == 1


    def test_a_hard_link_to_the_mrn_file_collides_when_the_inode_is_zero(self, spies, monkeypatch, capsys,
                                                                          tmp_path):
        mrn = self.mrn_file(tmp_path)
        link = tmp_path / "link.json"
        if not _hard_link(mrn, link):
            pytest.skip("hard links are not available here")
        monkeypatch.setattr(same_file_module, "_inode", lambda path: 0)  # #207: an SMB share that reports inode 0
        argv = ["--yes", "--report", str(link), "--mrn-file", str(mrn)]
        self.assert_refused(spies, capsys, argv, "--report", "--mrn-file", mrn=mrn)

    def test_distinct_files_of_equal_size_are_not_a_collision_when_the_inode_is_zero(self, monkeypatch, capsys,
                                                                                     tmp_path):
        world = World(monkeypatch, [bundle(1)])
        first, second = tmp_path / "r.json", tmp_path / "p.csv"
        first.write_text("{}", encoding="utf-8")
        second.write_text("{}", encoding="utf-8")
        os.utime(first, ns=(1_000_000_000, 1_000_000_000))
        os.utime(second, ns=(2_000_000_000, 2_000_000_000))
        monkeypatch.setattr(same_file_module, "_inode", lambda path: 0)
        code, out, err = run(["--yes", "--report", str(first), "--private-report", str(second)], capsys)
        assert code == 0 and "must be different files" not in err and world.written == 1

    def test_a_symlinked_report_to_the_mrn_file_collides(self, spies, capsys, tmp_path):
        mrn = self.mrn_file(tmp_path)
        link = tmp_path / "link.json"
        try:
            os.symlink(mrn, link)
        except (OSError, NotImplementedError):
            pytest.skip("symlinks are not available here")
        argv = ["--yes", "--report", str(link), "--mrn-file", str(mrn)]
        self.assert_refused(spies, capsys, argv, "--report", "--mrn-file", mrn=mrn)

    @pytest.mark.parametrize("flag", ["--report", "--private-report", "--mrn-file"])
    def test_an_embedded_nul_exits_2_without_echoing_the_path(self, spies, capsys, tmp_path, flag):
        world, claimed, read = spies
        bad = str(tmp_path / "a") + chr(0) + "SYNTHETIC_MRN_1"
        code, out, err = run(["--yes", flag, bad], capsys)
        assert code == 2 and err == f"Error: {flag} is not a valid file path\n"
        assert world.requested == [] and world.written == 0 and claimed == [] and read == []
        assert out == "" and "SYNTHETIC_MRN" not in err

    def test_resolved_tolerates_a_value_error(self, monkeypatch):
        def bad(self, strict=False):
            raise ValueError("synthetic")
        monkeypatch.setattr(same_file_module.Path, "resolve", bad)
        assert same_file_module._resolved("x") == os.path.normcase(os.path.abspath("x"))


class TestIntersection:
    def test_mrn_file_limit_and_since_combine(self, monkeypatch, capsys, tmp_path):
        world = World(monkeypatch, [bundle(1)])
        path = tmp_path / "m.txt"
        path.write_text("SYNTHETIC_MRN_1\n", encoding="utf-8")
        code, out, _ = run(["--mrn-file", str(path), "--limit", "4", "--since", "2026-01-31", "--yes"], capsys)
        args = world.reader.cohort_args
        assert code == 0 and args["limit"] == 4 and str(args["since"]) == "2026-01-31"
        assert list(args["mrns"]) == ["SYNTHETIC_MRN_1"]
        assert "partial" in out and "--mrn-file" in out and "--limit" in out and "--since" in out

    def test_no_options_selects_the_whole_cohort(self, monkeypatch, capsys):
        world = World(monkeypatch, [bundle(1)])
        code, out, _ = run(["--yes"], capsys)
        args = dict(world.reader.cohort_args)
        rules = args.pop("rules")  # the preflight's patient class rules
        assert code == 0 and args == {"limit": None, "since": None, "mrns": None, "overrides": None}
        assert rules.rules_version
        assert "full" in out


# ------------------------------------------------------------------ header and confirmation

class TestHeaderAndConfirmation:
    def test_header_names_target_mode_scope_and_cohort_before_the_first_write(self, monkeypatch, capsys):
        world = World(monkeypatch, [bundle(1), bundle(2)])
        snapshots: list[str] = []
        original = FakeWriter.write_patient

        def spy(self, rows, unapproved=()):
            snapshots.append(capsys.readouterr().out)
            return original(self, rows, unapproved)

        monkeypatch.setattr(FakeWriter, "write_patient", spy)
        code = load_cli.main(["--yes"])
        assert code == 0 and world.written == 2
        header = snapshots[0]
        assert "FAKE_O3_SERVER" in header and "FAKE_O3_DATABASE" in header
        assert "write" in header and "full" in header and "2 patients" in header
        assert "FAKE_AURA" not in header

    def test_no_tty_and_no_yes_exits_2_without_writing(self, monkeypatch, capsys):
        world = World(monkeypatch, [bundle(1)])
        monkeypatch.setattr(sys, "stdin", io.StringIO(""))
        code, out, err = run([], capsys)
        assert code == 2 and world.written == 0 and world.writers == []
        assert "--yes" in err and "FAKE_O3_DATABASE" in out  # the header was still shown

    def test_tty_confirm_yes_runs(self, monkeypatch, capsys):
        world = World(monkeypatch, [bundle(1)])
        monkeypatch.setattr(sys, "stdin", Tty(""))
        monkeypatch.setattr("aria_load.cli._stdout_is_terminal", lambda: True)
        monkeypatch.setattr("builtins.input", lambda prompt="": "y")
        code, *_ = run([], capsys)
        assert code == 0 and world.written == 1

    @pytest.mark.parametrize("answer", ["n", "", "no", "maybe"])
    def test_tty_decline_exits_2_without_writing(self, monkeypatch, capsys, answer):
        world = World(monkeypatch, [bundle(1)])
        monkeypatch.setattr(sys, "stdin", Tty(""))
        monkeypatch.setattr("aria_load.cli._stdout_is_terminal", lambda: True)
        monkeypatch.setattr("builtins.input", lambda prompt="": answer)
        code, *_ = run([], capsys)
        assert code == 2 and world.written == 0

    def test_tty_end_of_input_is_a_decline(self, monkeypatch, capsys):
        world = World(monkeypatch, [bundle(1)])
        monkeypatch.setattr(sys, "stdin", Tty(""))
        monkeypatch.setattr("aria_load.cli._stdout_is_terminal", lambda: True)

        def eof(prompt=""):
            raise EOFError
        monkeypatch.setattr("builtins.input", eof)
        code, *_ = run([], capsys)
        assert code == 2 and world.written == 0

    def test_redirected_stdout_is_not_a_terminal_for_confirmation(self, monkeypatch, capsys):
        # review-6 W1: the user must see the header naming the target before answering
        world = World(monkeypatch, [bundle(1)])
        monkeypatch.setattr(sys, "stdin", Tty(""))
        monkeypatch.setattr("aria_load.cli._stdout_is_terminal", lambda: False)
        code, *_ = run([], capsys)  # the autouse input() guard fails the test if it is called
        assert code == 2 and world.written == 0

    def test_ctrl_c_at_the_prompt_is_a_decline(self, monkeypatch, capsys):
        world = World(monkeypatch, [bundle(1)])
        monkeypatch.setattr(sys, "stdin", Tty(""))
        monkeypatch.setattr("aria_load.cli._stdout_is_terminal", lambda: True)

        def interrupt(prompt=""):
            raise KeyboardInterrupt
        monkeypatch.setattr("builtins.input", interrupt)
        code, *_ = run([], capsys)
        assert code == 2 and world.written == 0

    @pytest.mark.parametrize("extra", [["--report", ""], ["--private-report", " "]])
    def test_empty_report_paths_exit_2(self, monkeypatch, capsys, extra):
        world = World(monkeypatch, [bundle(1)])
        code, *_ = run(["--yes", *extra], capsys)
        assert code == 2 and world.written == 0

    def test_report_path_that_is_a_folder_or_the_private_report_exits_2(self, monkeypatch, capsys, tmp_path):
        world = World(monkeypatch, [bundle(1)])
        assert run(["--yes", "--report", str(tmp_path)], capsys)[0] == 2
        same = str(tmp_path / "r.json")
        code, out, err = run(["--yes", "--report", same, "--private-report", same], capsys)
        assert code == 2 and err == "Error: --report and --private-report must be different files\n"
        assert world.written == 0

    def test_yes_never_prompts(self, monkeypatch, capsys):
        World(monkeypatch, [bundle(1)])
        monkeypatch.setattr(sys, "stdin", Tty(""))
        monkeypatch.setattr("aria_load.cli._stdout_is_terminal", lambda: True)
        code, *_ = run(["--yes"], capsys)  # the autouse input() guard fails the test if it is called
        assert code == 0

    def test_dry_run_needs_no_confirmation_and_opens_no_o3_connection(self, monkeypatch, capsys):
        world = World(monkeypatch, [bundle(1), bundle(2)])
        monkeypatch.setattr(sys, "stdin", io.StringIO(""))
        code, out, err = run(["--dry-run"], capsys)
        assert code == 0 and world.requested == [ServerToConnect.Aura]
        assert world.o3_cfg.opened == 0 and world.writers == []
        assert "dry-run" in out and "FAKE_O3" not in out
        assert "would-insert" in out

    def test_progress_lines_every_500_patients_carry_counts_only(self, monkeypatch, capsys):
        built = bundle(1)
        import dataclasses
        many = [dataclasses.replace(built, patient=dataclasses.replace(built.patient, patient_id=f"SYNTHETIC_P{n}"))
                for n in range(501)]
        World(monkeypatch, many, cohort=Cohort(tuple(range(501))))
        code, out, _ = run(["--dry-run"], capsys)
        assert code == 0 and "progress: 500/501 patients, 500 committed, 0 refused" in out
        assert "SYNTHETIC" not in out


# ------------------------------------------------------------------ preflight and exit codes

class TestPreflightFailures:
    @pytest.mark.parametrize("kw", [
        dict(o3=o3_answers(sha="0" * 64)),
        dict(o3=o3_answers(flags="clean")),
        dict(o3=o3_answers(sidecar=False)),
        dict(o3=o3_answers(coded_fk=False)),
        dict(aura_error=OSError(LEAK)),
        dict(o3_error=OSError(LEAK)),
    ])
    def test_exit_2_before_any_write_with_a_fixed_message(self, monkeypatch, capsys, kw):
        world = World(monkeypatch, [bundle(1)], **kw)
        code, out, err = run(["--yes"], capsys)
        assert code == 2 and world.writers == [] and world.reader.cohort_args is None
        assert "preflight failed" in err and LEAK not in out + err

    def test_dry_run_skips_the_o3_checks(self, monkeypatch, capsys):
        world = World(monkeypatch, [bundle(1)], o3=o3_answers(sha="0" * 64, flags="", sidecar=False))
        code, *_ = run(["--dry-run"], capsys)
        assert code == 0 and world.writers == []

    @pytest.mark.parametrize("argv", [["--yes"], ["--dry-run"]])
    def test_missing_dwh_column_exits_2_and_closes_the_dwh_connection(self, monkeypatch, capsys, argv):
        world = World(monkeypatch, [bundle(1)])
        world.aura_cfg._connection.answers = dwh_answers(drop_columns=[("DimPatient", "PatientId")])
        code, out, err = run(argv, capsys)
        assert code == 2 and world.writers == [] and world.reader.cohort_args is None
        assert "the DWH lacks DimPatient.PatientId, which load-aria reads" in err
        assert world.aura_cfg._connection.closed

    def test_cohort_read_failure_exits_2_before_any_write(self, monkeypatch, capsys):
        world = World(monkeypatch, [bundle(1)])

        def boom(**_):
            raise DwhReadError("DWH query failed: cohort (ProgrammingError)")
        world.reader.select_cohort = boom
        code, out, err = run(["--yes"], capsys)
        assert code == 2 and world.writers == [] and "DWH query failed: cohort (ProgrammingError)" in err


class TestExitCodes:
    def test_refusals_are_counted_and_exit_0(self, monkeypatch, capsys):
        results = {"SYNTHETIC_MRN_1": PatientResult(False, "plan belongs to another patient", "RTTreatedPlan", ())}
        World(monkeypatch, [bundle(1), bundle(2)], writer_results=results)
        code, out, _ = run(["--yes"], capsys)
        assert code == 0 and "plan belongs to another patient: 1" in out

    def test_lost_o3_connection_exits_1_after_reporting_the_counts_so_far(self, monkeypatch, capsys, tmp_path):
        results = {"SYNTHETIC_MRN_2": O3ConnectionLost("OperationalError")}
        world = World(monkeypatch, [bundle(1), bundle(2), bundle(3)], writer_results=results)
        report = tmp_path / "r.json"
        code, out, err = run(["--yes", "--report", str(report)], capsys)
        assert code == 1 and world.written == 2
        data = json.loads(report.read_text(encoding="utf-8"))
        assert data["patients"]["committed"] == 1 and "OperationalError" in data["aborted"]
        assert "OperationalError" in out + err

    def test_dwh_read_error_mid_run_exits_1(self, monkeypatch, capsys):
        error = DwhReadError("DWH query failed: plans (ProgrammingError)")
        World(monkeypatch, [bundle(1), bundle(2)], reader_kw=dict(fail_after=1, error=error))
        code, out, err = run(["--yes"], capsys)
        assert code == 1 and "DWH query failed: plans (ProgrammingError)" in out + err

    def test_unexpected_error_exits_1_with_the_class_name_only(self, monkeypatch, capsys):
        World(monkeypatch, [bundle(1)])

        def boom(**_):
            raise RuntimeError(LEAK)
        monkeypatch.setattr(load_cli, "run_preflight", boom)
        code, out, err = run(["--yes"], capsys)
        assert code == 1 and "RuntimeError" in err and LEAK not in out + err

    def test_connections_are_closed(self, monkeypatch, capsys):
        world = World(monkeypatch, [bundle(1)])
        run(["--yes"], capsys)
        assert world.o3_conn.closed and world.aura_cfg._connection.closed


class TestInternalErrorExit:
    """#168-4, #206: exit 1 when patients were read, none committed and every refusal was internal or database."""

    MESSAGE = "Error: every patient was refused with an internal or database error"

    def all_internal(self, monkeypatch, n=2, **kw):
        results = {f"SYNTHETIC_MRN_{i}": ValueError(LEAK) for i in range(1, n + 1)}
        return World(monkeypatch, [bundle(i) for i in range(1, n + 1)], writer_results=results, **kw)

    def test_write_run_exits_1_with_the_message_and_still_writes_both_reports(self, monkeypatch, capsys, tmp_path):
        self.all_internal(monkeypatch)
        report, private = tmp_path / "r.json", tmp_path / "p.csv"
        code, out, err = run(["--yes", "--report", str(report), "--private-report", str(private)], capsys)
        assert code == 1 and self.MESSAGE in err and "run aborted" not in err
        data = json.loads(report.read_text(encoding="utf-8"))
        assert data["internal_errors"] == data["patients"]["read"] == 2
        assert data["schema_version"] == 1 and set(data["patients"]) == {"read", "committed", "refused"}
        assert list(csv.reader(private.read_text(encoding="utf-8").splitlines()))[1:] == [
            ["SYNTHETIC_MRN_1", "internal error: ValueError", "", "", "", ""],
            ["SYNTHETIC_MRN_2", "internal error: ValueError", "", "", "", ""]]
        assert "patients: 2 read of 2 selected, 0 committed, 2 refused, 2 internal errors" in out
        assert LEAK not in out + err

    def test_dry_run_exits_1_too(self, monkeypatch, capsys, tmp_path):
        broken = dataclasses.replace(bundle(1), courses=())
        World(monkeypatch, [broken])
        report = tmp_path / "r.json"
        code, out, err = run(["--dry-run", "--report", str(report)], capsys)
        assert code == 1 and self.MESSAGE in err
        assert json.loads(report.read_text(encoding="utf-8"))["internal_errors"] == 1

    def test_one_internal_error_and_one_commit_exits_0(self, monkeypatch, capsys):
        World(monkeypatch, [bundle(1), bundle(2)], writer_results={"SYNTHETIC_MRN_1": ValueError(LEAK)})
        code, out, err = run(["--yes"], capsys)
        assert code == 0 and self.MESSAGE not in err
        assert "patients: 2 read of 2 selected, 1 committed, 1 refused, 1 internal error" in out

    def test_zero_patients_read_exits_0(self, monkeypatch, capsys):
        World(monkeypatch, [])
        code, out, err = run(["--yes"], capsys)
        assert code == 0 and self.MESSAGE not in err and "internal errors" not in out

    @staticmethod
    def db_error(table="Patient"):
        return PatientResult(False, "database error: ProgrammingError", table, ())

    def test_every_patient_a_database_error_exits_1_and_still_writes_both_reports(self, monkeypatch, capsys,
                                                                                   tmp_path):
        World(monkeypatch, [bundle(1), bundle(2)],
              writer_results={"SYNTHETIC_MRN_1": self.db_error(), "SYNTHETIC_MRN_2": self.db_error()})
        report, private = tmp_path / "r.json", tmp_path / "p.csv"
        code, out, err = run(["--yes", "--report", str(report), "--private-report", str(private)], capsys)
        assert code == 1 and self.MESSAGE in err and "run aborted" not in err
        data = json.loads(report.read_text(encoding="utf-8"))
        assert data["database_errors"] == data["patients"]["read"] == 2 and data["internal_errors"] == 0
        assert len(list(csv.reader(private.read_text(encoding="utf-8").splitlines()))) == 3
        assert "patients: 2 read of 2 selected, 0 committed, 2 refused, 2 database errors" in out

    def test_internal_and_database_errors_with_no_commit_exit_1(self, monkeypatch, capsys):
        World(monkeypatch, [bundle(1), bundle(2)],
              writer_results={"SYNTHETIC_MRN_1": ValueError(LEAK), "SYNTHETIC_MRN_2": self.db_error()})
        code, out, err = run(["--yes"], capsys)
        assert code == 1 and self.MESSAGE in err and LEAK not in out + err
        assert "0 committed, 2 refused, 1 internal error, 1 database error" in out

    def test_database_error_beside_an_ordinary_refusal_exits_0(self, monkeypatch, capsys):
        ordinary = PatientResult(False, "plan belongs to another patient", "RTTreatedPlan", ())
        World(monkeypatch, [bundle(1), bundle(2)],
              writer_results={"SYNTHETIC_MRN_1": self.db_error(), "SYNTHETIC_MRN_2": ordinary})
        code, out, err = run(["--yes"], capsys)
        assert code == 0 and self.MESSAGE not in err
        assert "0 committed, 2 refused, 1 database error" in out

    def test_database_error_beside_a_commit_exits_0(self, monkeypatch, capsys):
        World(monkeypatch, [bundle(1), bundle(2)], writer_results={"SYNTHETIC_MRN_1": self.db_error()})
        code, out, err = run(["--yes"], capsys)
        assert code == 0 and self.MESSAGE not in err
        assert "1 committed, 1 refused, 1 database error" in out

    def test_ordinary_refusals_only_exit_0(self, monkeypatch, capsys):
        results = {"SYNTHETIC_MRN_1": PatientResult(False, "plan belongs to another patient", "RTTreatedPlan", ())}
        World(monkeypatch, [bundle(1)], writer_results=results)
        code, out, err = run(["--yes"], capsys)
        assert code == 0 and self.MESSAGE not in err

    def test_message_comes_before_the_run_aborted_line_and_after_the_summary(self, monkeypatch, capsys):
        error = DwhReadError("DWH query failed: plans (ProgrammingError)")
        World(monkeypatch, [bundle(1), bundle(2)], writer_results={"SYNTHETIC_MRN_1": ValueError(LEAK)},
              reader_kw=dict(fail_after=1, error=error))
        code, out, err = run(["--yes"], capsys)
        assert code == 1 and "patients: 1 read of 2 selected, 0 committed, 1 refused, 1 internal error" in out
        assert 0 <= err.index(self.MESSAGE) < err.index("Error: run aborted:")


class TestOrphansInTheCli:
    def test_counted_after_a_full_run_only(self, monkeypatch, capsys, tmp_path):
        stale = [("RTCourse", "9001", "DimCourse", "1")]  # (O3Table, PatientSourceKey, SourceTable, SourceKey)
        World(monkeypatch, [bundle(1)], o3=o3_answers(orphan_rows=stale))
        report = tmp_path / "full.json"
        run(["--yes", "--report", str(report)], capsys)
        assert json.loads(report.read_text(encoding="utf-8"))["orphans"]["RTCourse"] == 1

        World(monkeypatch, [bundle(1)], o3=o3_answers(orphan_rows=stale))
        partial = tmp_path / "partial.json"
        run(["--yes", "--limit", "1", "--report", str(partial)], capsys)
        assert json.loads(partial.read_text(encoding="utf-8"))["orphans"] is None

    def test_writer_gets_the_run_start_read_at_preflight(self, monkeypatch, capsys):
        world = World(monkeypatch, [bundle(1)])
        run(["--yes"], capsys)
        assert world.writers[0].run_start == RUN_START


# ------------------------------------------------------------------ reports

class TestReports:
    def test_report_json_is_written_with_counts(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1), bundle(2)])
        report = tmp_path / "r.json"
        code, *_ = run(["--yes", "--report", str(report)], capsys)
        data = json.loads(report.read_text(encoding="utf-8"))
        assert code == 0 and data["mode"] == "write" and data["tables"]["Patient"]["inserted"] == 2
        assert b"\r\n" not in report.read_bytes()

    def test_missing_report_folder_exits_2_before_connecting(self, monkeypatch, capsys, tmp_path):
        world = World(monkeypatch, [bundle(1)])
        code, out, err = run(["--yes", "--report", str(tmp_path / "nope" / "r.json")], capsys)
        assert code == 2 and world.requested == [] and "--report" in err

    def test_private_report_lists_refused_mrns_via_open_private(self, monkeypatch, capsys, tmp_path):
        results = {"SYNTHETIC_MRN_2": PatientResult(False, "ambiguous existing row: RTCourse", "RTCourse", ())}
        World(monkeypatch, [bundle(1), bundle(2)], writer_results=results)
        calls = []
        real = load_cli.open_private
        monkeypatch.setattr(load_cli, "open_private", lambda path, **kw: calls.append(kw) or real(path, **kw))
        private = tmp_path / "private.csv"
        code, out, err = run(["--yes", "--private-report", str(private)], capsys)
        assert code == 0 and calls == [{"truncate": False}]
        rows = list(csv.reader(private.read_text(encoding="utf-8").splitlines()))
        assert rows == [["mrn", "reason", "table", "source_table", "source_key", "valid_mrn"],
                        ["SYNTHETIC_MRN_2", "ambiguous existing row: RTCourse", "", "", "", ""]]
        assert "SYNTHETIC_MRN_2" not in out + err

    def test_private_report_lists_skipped_entities_and_the_report_counts_them(self, monkeypatch, capsys, tmp_path):
        xrt = "RTTreatedPlanDetailsXRT"
        skipped = PatientResult(True, None, None, ((xrt, "details type conflict"),), ((xrt, "DimPlan", "7001"),))
        World(monkeypatch, [bundle(1)], writer_results={"SYNTHETIC_MRN_1": skipped})
        report, private = tmp_path / "r.json", tmp_path / "p.csv"
        code, out, err = run(["--yes", "--report", str(report), "--private-report", str(private)], capsys)
        assert code == 0
        rows = list(csv.reader(private.read_text(encoding="utf-8").splitlines()))
        assert rows[1:] == [["SYNTHETIC_MRN_1", "details type conflict", xrt, "DimPlan", "7001", ""]]
        assert json.loads(report.read_text(encoding="utf-8"))["skips"] == {"details type conflict": 1}
        assert "entity skips (left for a manual fix; listed in --private-report): details type conflict: 1" in out
        assert "SYNTHETIC_MRN_1" not in out + err + report.read_text(encoding="utf-8")

    def test_private_report_is_claimed_before_preflight(self, monkeypatch, capsys, tmp_path):
        world = World(monkeypatch, [bundle(1)])

        def refuse(path, **kw):
            raise PrivateOutputError()
        monkeypatch.setattr(load_cli, "open_private", refuse)
        code, out, err = run(["--yes", "--private-report", str(tmp_path / "p.csv")], capsys)
        assert code == 2 and world.requested == [] and "--private-report" in err

    def test_private_report_in_a_missing_folder_exits_2(self, monkeypatch, capsys, tmp_path):
        world = World(monkeypatch, [bundle(1)])
        code, out, err = run(["--yes", "--private-report", str(tmp_path / "nope" / "p.csv")], capsys)
        assert code == 2 and world.requested == [] and str(tmp_path) not in err

    def test_dry_run_reports_would_insert_and_required_value_refusals(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1, plan_kw={"plan_setup_id": " "}), bundle(2)])
        report, private = tmp_path / "r.json", tmp_path / "p.csv"
        code, *_ = run(["--dry-run", "--report", str(report), "--private-report", str(private)], capsys)
        data = json.loads(report.read_text(encoding="utf-8"))
        assert code == 0 and data["mode"] == "dry-run"
        assert data["refusals"] == {"required value missing: RTTreatedPlan.Name": 1}
        assert "SYNTHETIC_MRN_1" in private.read_text(encoding="utf-8")

    def test_objective_and_unknown_site_counts_are_in_the_report(self, monkeypatch, capsys, tmp_path):
        srs = dict(rt_treatment_technique="SRS VMAT", no_fractions=1, no_fractions_treated=1,
                   volume_id="SYNTHETIC_TARGET", primary_ref_point_planned=18)
        World(monkeypatch, [bundle(1, plan_kw=srs, course_kw={"intent_label": "Curative"}), bundle(2)])
        report = tmp_path / "r.json"
        run(["--yes", "--report", str(report)], capsys)
        data = json.loads(report.read_text(encoding="utf-8"))
        assert data["objectives"]["intent"] == 2 and data["stereotactic_unknown_site"] == 1

    def test_patids_option_reaches_the_patient_row(self, monkeypatch, capsys):
        world = World(monkeypatch, [bundle(1)])
        run(["--yes", "--patids", "FAKE_IDS"], capsys)
        assert world.writers[0].written[0][0].owned["PatIDS"] == "FAKE_IDS"


# ------------------------------------------------------------------ PHI

class TestNoPhiInOutput:
    def test_synthetic_values_appear_nowhere_but_the_private_report(self, monkeypatch, capsys, caplog, tmp_path):
        caplog.set_level(logging.DEBUG)
        values = ("SYNTHETIC_MRN_1", "SYNTHETIC_MRN_2", "SYNTHETIC_MRN_3", "SYNTHETIC_PLAN_NAME", "FAKE_UID_1",
                  "SYNTHETIC_TARGET", "SYNTHETIC cause", "SYNTHETIC_COURSE", "SYNTHETIC_RACE", "SYNTHETIC_ZIP",
                  "SYNTHETIC_ORIENTATION", LEAK)
        kw = dict(patient_kw={"race": "SYNTHETIC_RACE", "language": "SYNTHETIC_LANGUAGE"},
                  plan_kw={"plan_setup_id": "SYNTHETIC_PLAN_NAME", "volume_id": "SYNTHETIC_TARGET",
                           "treatment_orientation": "SYNTHETIC_ORIENTATION"},
                  course_kw={"course_id": "SYNTHETIC_COURSE"})
        results = {"SYNTHETIC_MRN_2": PatientResult(False, "plan belongs to another patient", "RTTreatedPlan", ()),
                   "SYNTHETIC_MRN_3": ValueError(f"bad value {LEAK} SYNTHETIC_MRN_3")}
        World(monkeypatch, [bundle(1, **kw), bundle(2, **kw), bundle(3, **kw)], writer_results=results,
              cohort=Cohort((1, 2, 3), unknown_mrn_count=1))
        mrn_file = tmp_path / "mrns.txt"
        mrn_file.write_text("SYNTHETIC_MRN_1\nSYNTHETIC_MRN_2\nSYNTHETIC_MRN_3\nSYNTHETIC_MRN_UNKNOWN\n",
                            encoding="utf-8")
        report, private = tmp_path / "r.json", tmp_path / "p.csv"
        code, out, err = run(["--yes", "--mrn-file", str(mrn_file), "--report", str(report),
                              "--private-report", str(private)], capsys)
        assert code == 0
        everything = out + err + caplog.text + report.read_text(encoding="utf-8")
        for value in values + ("SYNTHETIC_MRN_UNKNOWN",):
            assert value not in everything, value
        assert "SYNTHETIC" not in everything and "FAKE_" not in everything.replace("FAKE_O3", "")
        private_text = private.read_text(encoding="utf-8")
        assert "SYNTHETIC_MRN_2" in private_text and "SYNTHETIC_MRN_3" in private_text
        assert "internal error: ValueError" in private_text


class TestPrescriptionsNoLongerApproved:
    """Spec 2026-12-09 6: the private report lists them with the existing five columns; nothing else shows a serial."""

    def hit(self):
        return PatientResult(True, None, None, (), (), (("Retired", str(SER_RETIRED)),))

    def test_private_report_rows_and_public_output(self, monkeypatch, capsys, caplog, tmp_path):
        caplog.set_level(logging.DEBUG)
        World(monkeypatch, [mixed_bundle()], writer_results={"SYNTHETIC_MRN_1": self.hit()})
        report, private = tmp_path / "r.json", tmp_path / "p.csv"
        code, out, err = run(["--yes", "--report", str(report), "--private-report", str(private)], capsys)
        assert code == 0
        rows = list(csv.reader(private.read_text(encoding="utf-8").splitlines()))
        assert rows == [["mrn", "reason", "table", "source_table", "source_key", "valid_mrn"],
                        ["SYNTHETIC_MRN_1", "prescription no longer approved", "RTPrescription", "DimPrescription",
                         str(SER_RETIRED), ""]]
        data = json.loads(report.read_text(encoding="utf-8"))
        assert data["loaded_prescriptions_no_longer_approved"] == {"Retired": 1}
        assert data["prescriptions_not_loaded_by_status"] == {"Draft": 1, "Retired": 2}
        assert data["skips"] == {}
        assert ("loaded prescriptions no longer approved (listed in --private-report): Retired 1") in out
        everything = out + err + caplog.text + report.read_text(encoding="utf-8")
        assert str(SER_RETIRED) not in everything and "SYNTHETIC" not in everything

    def test_a_dry_run_lists_none_and_never_asks_for_the_lookup(self, monkeypatch, capsys, tmp_path):
        world = World(monkeypatch, [mixed_bundle()], writer_results={"SYNTHETIC_MRN_1": self.hit()})
        private = tmp_path / "p.csv"
        code, out, err = run(["--dry-run", "--private-report", str(private)], capsys)
        assert code == 0 and world.writers == []
        assert list(csv.reader(private.read_text(encoding="utf-8").splitlines())) == [
            ["mrn", "reason", "table", "source_table", "source_key", "valid_mrn"]]
        assert "no longer approved" not in out


# ------------------------------------------------------------------ the override file (#162, spec 2026-12-11)

def owner_only_file(path, content):
    """An owner-only file made by ``open_private``, as the real outputs are."""
    with open_private(path) as handle:
        handle.write(content if isinstance(content, str) else json.dumps(content))
    return path


def loose_file(path, content="{}"):
    """A file made the ordinary way: not owner-only (skipped when the platform default already is)."""
    path.write_text(content, encoding="utf-8")
    if is_owner_only(path):
        pytest.skip("files made here are owner-only already (umask 077)")
    return path


def excluded(n, group="qa", rule="R10", valid=False):
    return ExcludedPatient(f"SYNTHETIC_MRN_{n}", str(5000 + n), group, rule, valid)


def summary(**fields):
    return dataclasses.replace(ExclusionSummary.empty(rules_version="SYNTHETIC_VERSION", override_file=True), **fields)


def zero_overrides(**counts):
    return {"exclude": 0, "include": 0, "include_unneeded": 0, "not_in_cohort": 0, **counts}


@pytest.fixture
def preflight_calls(monkeypatch):
    calls: list[dict] = []
    real = load_cli.run_preflight
    monkeypatch.setattr(load_cli, "run_preflight", lambda **kw: calls.append(kw) or real(**kw))
    return calls


class TestExclusionsOption:
    def test_a_default_file_in_the_working_directory_is_used(self, monkeypatch, capsys, tmp_path):
        world = World(monkeypatch, [bundle(1)])
        owner_only_file(tmp_path / "aria_exclusions.json",
                        {"exclude": [" SYNTHETIC_MRN_E "], "include": ["SYNTHETIC_MRN_I"]})
        code, out, err = run(["--yes"], capsys)
        assert code == 0
        assert world.reader.cohort_args["overrides"] == Exclusions(
            exclude=frozenset({"synthetic_mrn_e"}), include=frozenset({"synthetic_mrn_i"}))
        assert "SYNTHETIC_MRN" not in out + err

    def test_the_explicit_path_wins_over_the_default_file(self, monkeypatch, capsys, tmp_path):
        world = World(monkeypatch, [bundle(1)])
        owner_only_file(tmp_path / "aria_exclusions.json", {"exclude": ["SYNTHETIC_MRN_DEFAULT"]})
        other = owner_only_file(tmp_path / "other.json", {"include": ["SYNTHETIC_MRN_OTHER"]})
        code, *_ = run(["--yes", "--exclusions", str(other)], capsys)
        assert code == 0
        assert world.reader.cohort_args["overrides"] == Exclusions(include=frozenset({"synthetic_mrn_other"}))

    def test_a_missing_default_file_is_ignored(self, monkeypatch, capsys):
        world = World(monkeypatch, [bundle(1)])
        code, out, err = run(["--yes"], capsys)
        assert code == 0 and err == "" and world.reader.cohort_args["overrides"] is None

    def test_an_empty_file_is_an_override_file_with_nothing_in_it(self, monkeypatch, capsys, tmp_path):
        world = World(monkeypatch, [bundle(1)])
        code, *_ = run(["--yes", "--exclusions", str(owner_only_file(tmp_path / "e.json", {}))], capsys)
        assert code == 0 and world.reader.cohort_args["overrides"] == Exclusions()

    def test_rules_come_from_the_preflight(self, monkeypatch, capsys):
        world = World(monkeypatch, [bundle(1)])
        run(["--yes"], capsys)
        assert world.reader.cohort_args["rules"].rules_version

    def test_a_dry_run_reads_the_file_too(self, monkeypatch, capsys, tmp_path):
        world = World(monkeypatch, [bundle(1)])
        code, *_ = run(["--dry-run", "--exclusions", str(owner_only_file(tmp_path / "e.json", {}))], capsys)
        assert code == 0 and world.reader.cohort_args["overrides"] == Exclusions()


class TestExclusionsRefusals:
    """AC11: each failure exits 2 with a fixed message before run_preflight, and a refused run creates no file."""

    def made(self, kind, tmp_path):
        """(path argument or None, expected message) of one failure kind; the default file when the path is None."""
        path = tmp_path / ("aria_exclusions.json" if kind.endswith("default") else "SYNTHETIC_PATH_e.json")
        name = kind.removesuffix("_default")
        if name == "missing":
            return str(path), MSG_UNREADABLE, kind
        if name == "directory":
            path.mkdir()
            return str(path), MSG_UNREADABLE, kind
        if name == "malformed":
            owner_only_file(path, '{"exclude": ["SYNTHETIC_MRN_SECRET"], "other": []}')
            return str(path), MSG_MALFORMED, kind
        if name == "not_json":
            owner_only_file(path, "{SYNTHETIC_MRN_SECRET")
            return str(path), MSG_MALFORMED, kind
        if name == "overlap":
            owner_only_file(path, {"exclude": ["SYNTHETIC_MRN_SECRET"], "include": ["synthetic_mrn_secret"]})
            return str(path), MSG_OVERLAP, kind
        assert name == "loose"
        loose_file(path, '{"exclude": ["SYNTHETIC_MRN_SECRET"]}')
        return str(path), MSG_NOT_OWNER_ONLY, kind

    @pytest.mark.parametrize("kind", ["missing", "directory", "malformed", "not_json", "overlap", "loose",
                                      "directory_default", "malformed_default", "not_json_default",
                                      "overlap_default", "loose_default"])
    def test_every_failure_exits_2_before_the_preflight_and_creates_no_file(
            self, monkeypatch, capsys, tmp_path, preflight_calls, kind):
        world = World(monkeypatch, [bundle(1)])
        path, message, kind = self.made(kind, tmp_path)
        report, private = tmp_path / "r.json", tmp_path / "p.csv"
        argv = ["--yes", "--report", str(report), "--private-report", str(private)]
        if not kind.endswith("default"):
            argv += ["--exclusions", path]
        code, out, err = run(argv, capsys)
        assert code == 2 and err == f"Error: {message}\n" and out == ""
        assert preflight_calls == [] and world.requested == [] and world.writers == []
        assert world.reader.cohort_args is None
        assert not report.exists() and not private.exists()
        assert "SYNTHETIC" not in out + err and str(tmp_path) not in out + err

    def test_an_explicit_missing_path_is_refused_even_when_a_default_file_exists(self, monkeypatch, capsys, tmp_path,
                                                                               preflight_calls):
        World(monkeypatch, [bundle(1)])
        owner_only_file(tmp_path / "aria_exclusions.json", {})
        code, out, err = run(["--yes", "--exclusions", str(tmp_path / "nope.json")], capsys)
        assert code == 2 and err == f"Error: {MSG_UNREADABLE}\n" and preflight_calls == []

    def test_a_directory_named_like_the_default_file_is_refused_not_ignored(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1)])
        (tmp_path / "aria_exclusions.json").mkdir()
        code, out, err = run(["--yes"], capsys)
        assert code == 2 and err == f"Error: {MSG_UNREADABLE}\n"

    def test_the_file_is_read_after_the_mrn_file_and_before_the_report_folder_and_the_private_claim(
            self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1)])
        events: list[str] = []
        real_read, real_claim = load_cli.read_exclusions, load_cli.open_private
        real_mrn = load_cli._read_mrn_file
        monkeypatch.setattr(load_cli, "_read_mrn_file", lambda path: events.append("mrn") or real_mrn(path))
        monkeypatch.setattr(load_cli, "read_exclusions", lambda path: events.append("exclusions") or real_read(path))
        monkeypatch.setattr(load_cli, "open_private", lambda path, **kw: events.append("claim") or real_claim(path, **kw))
        mrns = tmp_path / "m.txt"
        mrns.write_text("SYNTHETIC_MRN_1\n", encoding="utf-8")
        good = owner_only_file(tmp_path / "e.json", {})
        code, *_ = run(["--yes", "--mrn-file", str(mrns), "--exclusions", str(good),
                        "--private-report", str(tmp_path / "p.csv")], capsys)
        assert code == 0 and events == ["mrn", "exclusions", "claim"]

    def test_a_bad_mrn_file_is_reported_before_a_bad_exclusions_file(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1)])
        events: list[str] = []
        real_read = load_cli.read_exclusions
        monkeypatch.setattr(load_cli, "read_exclusions", lambda path: events.append("exclusions") or real_read(path))
        code, out, err = run(["--yes", "--mrn-file", str(tmp_path / "missing.txt"),
                              "--exclusions", str(tmp_path / "missing.json")], capsys)
        assert code == 2 and "--mrn-file" in err and events == []

    def test_a_bad_exclusions_file_is_reported_before_the_report_folder_check(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1)])
        code, out, err = run(["--yes", "--report", str(tmp_path / "nope" / "r.json"),
                              "--exclusions", str(tmp_path / "missing.json")], capsys)
        assert code == 2 and err == f"Error: {MSG_UNREADABLE}\n"

    def test_a_bad_exclusions_file_leaves_an_existing_private_report_untouched(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1)])
        private = owner_only_file(tmp_path / "p.csv", "SYNTHETIC_OLD_CONTENT")
        code, *_ = run(["--yes", "--private-report", str(private), "--exclusions", str(tmp_path / "missing.json")],
                       capsys)
        assert code == 2 and private.read_text(encoding="utf-8") == "SYNTHETIC_OLD_CONTENT"

    def test_the_mrn_file_is_read_even_though_the_exclusions_file_fails_later(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1)])
        mrns = tmp_path / "m.txt"
        mrns.write_text("SYNTHETIC_MRN_1\n", encoding="utf-8")
        code, out, err = run(["--yes", "--mrn-file", str(mrns), "--exclusions", str(tmp_path / "missing.json")], capsys)
        assert code == 2 and err == f"Error: {MSG_UNREADABLE}\n"
        assert mrns.read_text(encoding="utf-8") == "SYNTHETIC_MRN_1\n"


class TestExclusionsPathChecks:
    @pytest.fixture
    def spies(self, monkeypatch):
        world = World(monkeypatch, [bundle(1)])
        seen: dict[str, list] = {"claim": [], "mrn": [], "exclusions": []}
        real_claim, real_mrn, real_read = load_cli.open_private, load_cli._read_mrn_file, load_cli.read_exclusions
        monkeypatch.setattr(load_cli, "open_private", lambda p, **kw: seen["claim"].append(p) or real_claim(p, **kw))
        monkeypatch.setattr(load_cli, "_read_mrn_file", lambda p: seen["mrn"].append(p) or real_mrn(p))
        monkeypatch.setattr(load_cli, "read_exclusions", lambda p: seen["exclusions"].append(p) or real_read(p))
        return world, seen

    def assert_refused(self, spies, capsys, argv, a, b):
        world, seen = spies
        code, out, err = run(argv, capsys)
        assert code == 2 and err == COLLISION.format(a=a, b=b) and out == ""
        assert world.requested == [] and seen == {"claim": [], "mrn": [], "exclusions": []}

    @pytest.mark.parametrize("flag", ["--report", "--private-report", "--mrn-file"])
    def test_the_exclusions_file_must_differ_from_every_other_file(self, spies, capsys, tmp_path, flag):
        shared = owner_only_file(tmp_path / "shared.json", {})
        before = shared.read_bytes()
        self.assert_refused(spies, capsys, ["--yes", flag, str(shared), "--exclusions", str(shared)],
                            flag, "--exclusions")
        assert shared.read_bytes() == before

    def test_a_different_spelling_of_the_same_file_collides(self, spies, capsys, tmp_path):
        shared = owner_only_file(tmp_path / "shared.json", {})
        (tmp_path / "sub").mkdir()
        respelled = str(tmp_path / "sub" / ".." / "shared.json")
        self.assert_refused(spies, capsys, ["--yes", "--report", respelled, "--exclusions", str(shared)],
                            "--report", "--exclusions")

    def test_an_existing_default_file_joins_the_check(self, spies, capsys, tmp_path):
        owner_only_file(tmp_path / "aria_exclusions.json", {})
        self.assert_refused(spies, capsys, ["--yes", "--report", "aria_exclusions.json"], "--report", DEFAULT_LABEL)
        self.assert_refused(spies, capsys, ["--yes", "--private-report", str(tmp_path / "aria_exclusions.json")],
                            "--private-report", DEFAULT_LABEL)

    def test_a_missing_default_file_does_not_join_the_check(self, monkeypatch, capsys, tmp_path):
        World(monkeypatch, [bundle(1)])
        code, out, err = run(["--yes", "--report", str(tmp_path / "aria_exclusions.json")], capsys)
        assert code == 0 and "must be different files" not in err

    def test_the_first_collision_in_pair_order_is_reported(self, spies, capsys, tmp_path):
        shared = owner_only_file(tmp_path / "shared.json", {})
        argv = ["--yes", "--report", str(shared), "--private-report", str(shared), "--exclusions", str(shared)]
        self.assert_refused(spies, capsys, argv, "--report", "--private-report")

    def test_collision_is_checked_before_the_file_is_read(self, spies, capsys, tmp_path):
        missing = str(tmp_path / "missing.json")  # unreadable, yet the collision message wins
        self.assert_refused(spies, capsys, ["--yes", "--report", missing, "--exclusions", missing],
                            "--report", "--exclusions")

    def test_blank_path_exits_2(self, spies, capsys):
        world, seen = spies
        code, out, err = run(["--yes", "--exclusions", "  "], capsys)
        assert code == 2 and err == "Error: --exclusions needs a file path\n" and world.requested == []
        assert seen["exclusions"] == []

    def test_empty_path_exits_2(self, spies, capsys):
        code, out, err = run(["--yes", "--exclusions", ""], capsys)
        assert code == 2 and err == "Error: --exclusions needs a file path\n"

    def test_an_embedded_nul_exits_2_without_echoing_the_path(self, spies, capsys, tmp_path):
        world, seen = spies
        bad = str(tmp_path / "a") + chr(0) + "SYNTHETIC_MRN_1"
        code, out, err = run(["--yes", "--exclusions", bad], capsys)
        assert code == 2 and err == "Error: --exclusions is not a valid file path\n"
        assert world.requested == [] and seen["exclusions"] == [] and "SYNTHETIC" not in err

    def test_each_collision_is_found_with_the_default_file_spelled_absolute_or_relative(self, spies, capsys, tmp_path):
        owner_only_file(tmp_path / "aria_exclusions.json", {})
        self.assert_refused(spies, capsys, ["--yes", "--mrn-file", "aria_exclusions.json"],
                            "--mrn-file", DEFAULT_LABEL)


class TestCohortLineAndReports:
    """The header cohort line and the reports receive the exclusions."""

    def cohort(self, **kw):
        listed = (excluded(2), excluded(3, "archived", "R2a", True))
        return Cohort((1,), excluded=listed, exclusion_summary=summary(
            by_group={"qa": 1, "archived": 1, "unsure": 0},
            by_rule={**ExclusionSummary.empty().by_rule, "R10": 1, "R2a": 1}, **kw))

    def test_the_header_cohort_line_has_included_and_excluded_counts(self, monkeypatch, capsys):
        World(monkeypatch, [bundle(1)], cohort=self.cohort())
        code, out, err = run(["--yes"], capsys)
        assert code == 0
        assert "cohort: 1 patient (excluded: 2 by the rules, 0 by the override file)\n" in out

    def test_the_line_is_plural_and_shows_zero_excluded(self, monkeypatch, capsys):
        World(monkeypatch, [bundle(1), bundle(2)])
        code, out, err = run(["--yes"], capsys)
        assert "cohort: 2 patients (excluded: 0 by the rules, 0 by the override file)\n" in out

    def test_the_header_is_printed_before_the_confirmation_and_names_no_patient(self, monkeypatch, capsys):
        World(monkeypatch, [bundle(1)], cohort=self.cohort())
        monkeypatch.setattr(sys, "stdin", io.StringIO(""))
        code, out, err = run([], capsys)
        assert code == 2 and "(excluded: 2 by the rules, 0 by the override file)" in out
        assert "SYNTHETIC" not in out + err

    def test_the_report_and_the_private_report_receive_the_exclusions(self, monkeypatch, capsys, tmp_path):
        world = World(monkeypatch, [bundle(1)], cohort=self.cohort(), o3=o3_answers(
            orphan_rows=[("RTCourse", "5003", "DimCourse", "1")]))
        report, private = tmp_path / "r.json", tmp_path / "p.csv"
        code, out, err = run(["--yes", "--report", str(report), "--private-report", str(private)], capsys)
        assert code == 0 and world.written == 1
        data = json.loads(report.read_text(encoding="utf-8"))["exclusions"]
        assert data["by_group"] == {"qa": 1, "archived": 1, "unsure": 0}
        assert data["by_rule"]["R10"] == 1 and data["by_rule"]["R2a"] == 1
        assert data["override_file"] is True and data["rules_version"] == "SYNTHETIC_VERSION"
        assert data["already_in_o3"]["patients"] == 1 and data["already_in_o3"]["rows"]["RTCourse"] == 1
        rows = list(csv.reader(private.read_text(encoding="utf-8").splitlines()))
        assert rows[1:] == [
            ["SYNTHETIC_MRN_2", "excluded: qa (R10)", "", "", "", "no"],
            ["SYNTHETIC_MRN_3", "excluded: archived (R2a)", "", "", "", "yes"],
            ["SYNTHETIC_MRN_3", "excluded patient already in O3", "", "", "", "yes"]]
        assert "SYNTHETIC_MRN" not in out + err + report.read_text(encoding="utf-8")

    def test_a_dry_run_lists_the_excluded_patients_and_reports_already_in_o3_as_null(self, monkeypatch, capsys,
                                                                                    tmp_path):
        World(monkeypatch, [bundle(1)], cohort=self.cohort())
        report, private = tmp_path / "r.json", tmp_path / "p.csv"
        code, out, err = run(["--dry-run", "--report", str(report), "--private-report", str(private)], capsys)
        assert code == 0
        assert json.loads(report.read_text(encoding="utf-8"))["exclusions"]["already_in_o3"] is None
        rows = list(csv.reader(private.read_text(encoding="utf-8").splitlines()))
        assert [r[1] for r in rows[1:]] == ["excluded: qa (R10)", "excluded: archived (R2a)"]


class TestCohortSelectionFailures:
    """AC15 (decision 16): any other exception from cohort selection exits 2 with the class name only."""

    def test_a_non_dwh_read_error_prints_the_class_name_only(self, monkeypatch, capsys, caplog):
        caplog.set_level(logging.DEBUG)
        world = World(monkeypatch, [bundle(1)])
        leaked = "SYNTHETIC_PATIENT_NAME_IN_A_MESSAGE"

        def boom(**_):
            raise RuntimeError(f"{leaked} {LEAK}")
        world.reader.select_cohort = boom
        code, out, err = run(["--yes"], capsys)
        assert code == 2 and err == "Error: cannot select the cohort (RuntimeError)\n"
        assert leaked not in out + err + caplog.text and LEAK not in out + err and out == ""
        assert world.writers == [] and world.o3_conn.closed and world.aura_cfg._connection.closed

    @pytest.mark.parametrize("error", [KeyError("SYNTHETIC_KEY"), ValueError("SYNTHETIC_VALUE"),
                                       UnicodeDecodeError("utf-8", b"\xff", 0, 1, "SYNTHETIC_REASON")])
    def test_other_exception_classes_are_named(self, monkeypatch, capsys, error):
        world = World(monkeypatch, [bundle(1)])

        def boom(**_):
            raise error
        world.reader.select_cohort = boom
        code, out, err = run(["--yes"], capsys)
        assert code == 2 and err == f"Error: cannot select the cohort ({type(error).__name__})\n"
        assert "SYNTHETIC" not in out + err

    def test_a_dwh_read_error_keeps_its_own_message(self, monkeypatch, capsys):
        world = World(monkeypatch, [bundle(1)])

        def boom(**_):
            raise DwhReadError("DWH query failed: cohort (ProgrammingError)")
        world.reader.select_cohort = boom
        code, out, err = run(["--yes"], capsys)
        assert code == 2 and err == "Error: cannot select the cohort: DWH query failed: cohort (ProgrammingError)\n"


class TestTheRealReaderWithOverrides:
    """The real ``DwhReader.select_cohort`` on fake rows: an include override loads a rule-excluded SYNTHETIC patient."""

    NAME = "Hartwell"

    class BundleReader(DwhReader):
        """The real cohort selection; the bundles are the mocked ones."""

        def __init__(self, connection, bundles):
            super().__init__(connection)
            self.bundles = bundles
            self.read_ids = None

        def read_bundles(self, ids):
            self.read_ids = tuple(ids)
            yield from (b for b in self.bundles if b.patient.dim_patient_id in self.read_ids)

    def setup_world(self, monkeypatch, rows):
        world = World(monkeypatch, [])
        connection = CohortConnection(cohort=rows)
        reader = self.BundleReader(connection, [bundle(1)])
        monkeypatch.setattr(load_cli, "DwhReader", lambda _connection: reader)
        return world, reader, connection

    def test_include_loads_an_excluded_patient_and_the_reports_reflect_it(self, monkeypatch, capsys, tmp_path):
        valid = mrn_for(4)
        rows = [cohort_row(1),                       # qa (R10), lifted by the include
                cohort_row(2),                       # qa (R10), left out
                archived_row(3),                     # archived (R2a), left out
                real_row(4)]                         # real (R4), kept out by the exclude
        world, reader, connection = self.setup_world(monkeypatch, rows)
        overrides = owner_only_file(tmp_path / "e.json", {
            "include": ["SYNTHETIC_MRN_1", "SYNTHETIC_NOT_IN_THE_COHORT"], "exclude": [valid]})
        report, private = tmp_path / "r.json", tmp_path / "p.csv"
        code, out, err = run(["--yes", "--exclusions", str(overrides), "--report", str(report),
                              "--private-report", str(private)], capsys)
        assert code == 0 and world.written == 1 and reader.read_ids == (1,)
        assert world.writers[0].written[0][0].owned["MRN"] == "SYNTHETIC_MRN_1"
        assert "cohort: 1 patient (excluded: 2 by the rules, 1 by the override file)" in out

        data = json.loads(report.read_text(encoding="utf-8"))
        exclusions = data["exclusions"]
        assert exclusions["by_group"] == {"qa": 1, "archived": 1, "unsure": 0}
        assert exclusions["by_rule"]["R10"] == 1 and exclusions["by_rule"]["R2a"] == 1
        assert exclusions["overrides"] == zero_overrides(exclude=1, include=1, not_in_cohort=1)
        assert exclusions["override_file"] is True and data["patients"]["committed"] == 1
        assert "excluded patients by group: archived 1, qa 1, unsure 0" in out

        rows_out = list(csv.reader(private.read_text(encoding="utf-8").splitlines()))
        assert rows_out[1:] == [["SYNTHETIC_MRN_2", "excluded: qa (R10)", "", "", "", "no"],
                                ["SYNTHETIC_MRN_3", "excluded: archived (R2a)", "", "", "", "no"],
                                [valid, "excluded: override file", "", "", "", "yes"]]
        # the include is never listed as excluded; no MRN or name reaches the public outputs
        public = out + err + report.read_text(encoding="utf-8")
        for secret in ("SYNTHETIC", valid, self.NAME, "Fionn"):
            assert secret not in public, secret

    def test_without_the_file_the_rule_excluded_patients_stay_out(self, monkeypatch, capsys, tmp_path):
        world, reader, connection = self.setup_world(monkeypatch, [cohort_row(1), cohort_row(2)])
        report = tmp_path / "r.json"
        code, out, err = run(["--yes", "--report", str(report)], capsys)
        assert code == 0 and world.written == 0 and reader.read_ids == ()
        data = json.loads(report.read_text(encoding="utf-8"))["exclusions"]
        assert data["by_group"]["qa"] == 2 and data["override_file"] is False
        assert "cohort: 0 patients (excluded: 2 by the rules, 0 by the override file)" in out
        assert "SYNTHETIC" not in out + err

    def overrides_file(self, tmp_path, **lists):
        return str(owner_only_file(tmp_path / "e.json", lists))

    def test_overrides_apply_with_the_mrn_file(self, monkeypatch, capsys, tmp_path):
        valid = mrn_for(4)
        world, reader, connection = self.setup_world(monkeypatch, [cohort_row(1), real_row(4)])
        mrn_file = tmp_path / "mrns.txt"
        mrn_file.write_text(f"SYNTHETIC_MRN_1\n{valid}\n", encoding="utf-8")
        exclusions = self.overrides_file(tmp_path, include=["SYNTHETIC_MRN_1"], exclude=[valid])
        code, out, err = run(["--yes", "--mrn-file", str(mrn_file), "--exclusions", exclusions], capsys)
        assert code == 0 and reader.read_ids == (1,) and world.written == 1
        (sql, params), = connection.of("cohort")
        assert "PatientId IN (?, ?)" in sql and params == ("SYNTHETIC_MRN_1", valid)
        assert "cohort: 1 patient (excluded: 0 by the rules, 1 by the override file)\n" in out

    def test_overrides_apply_with_since(self, monkeypatch, capsys, tmp_path):
        world, reader, connection = self.setup_world(monkeypatch, [cohort_row(1), cohort_row(2), real_row(4)])
        exclusions = self.overrides_file(tmp_path, include=["SYNTHETIC_MRN_1"])
        code, out, err = run(["--yes", "--since", "2026-06-15", "--exclusions", exclusions], capsys)
        assert code == 0 and reader.read_ids == (1, 4)
        (sql, params), = connection.of("cohort")
        assert "p.HstryDateTime >= ?" in sql and params
        assert "cohort: 2 patients (excluded: 1 by the rules, 0 by the override file)\n" in out

    def test_overrides_apply_before_limit_and_the_line_says_so(self, monkeypatch, capsys, tmp_path):
        world, reader, connection = self.setup_world(
            monkeypatch, [cohort_row(1), cohort_row(2), real_row(3), real_row(4)])
        exclusions = self.overrides_file(tmp_path, include=["SYNTHETIC_MRN_1"], exclude=[mrn_for(3)])
        code, out, err = run(["--yes", "--limit", "1", "--exclusions", exclusions], capsys)
        assert code == 0 and reader.read_ids == (1,) and world.written == 1
        assert ("cohort: 1 patient (excluded: 1 by the rules, 1 by the override file, counted before --limit)\n"
                in out)

    def test_overrides_apply_with_the_mrn_file_since_and_limit_together(self, monkeypatch, capsys, tmp_path):
        valid = mrn_for(4)

        def respond(sql, params):
            rows = [cohort_row(1), cohort_row(2), real_row(4)]
            if "PatientId IN" in sql:
                return rows
            return [row for row in rows if row[0] in params]  # the --since stage keeps every found id

        world = World(monkeypatch, [])
        connection = CohortConnection(cohort=respond)
        reader = self.BundleReader(connection, [bundle(1)])
        monkeypatch.setattr(load_cli, "DwhReader", lambda _connection: reader)
        mrn_file = tmp_path / "mrns.txt"
        mrn_file.write_text(f"SYNTHETIC_MRN_1\nSYNTHETIC_MRN_2\n{valid}\n", encoding="utf-8")
        exclusions = self.overrides_file(tmp_path, include=["SYNTHETIC_MRN_1"])
        code, out, err = run(["--yes", "--mrn-file", str(mrn_file), "--since", "2026-06-15", "--limit", "1",
                              "--exclusions", exclusions], capsys)
        assert code == 0 and reader.read_ids == (1,) and world.written == 1
        assert len(connection.of("cohort")) == 2
        assert "run: partial (--mrn-file, --limit, --since)\n" in out
        assert ("cohort: 1 patient (excluded: 1 by the rules, 0 by the override file, counted before --limit)\n"
                in out)
        assert "SYNTHETIC" not in out + err and valid not in out + err

    def test_the_cohort_query_reads_only_the_dwh(self, monkeypatch, capsys, tmp_path):
        world, reader, connection = self.setup_world(monkeypatch, [cohort_row(1)])
        run(["--dry-run"], capsys)
        assert all(sql.lstrip().startswith("SELECT") for sql, _ in connection.executed)


# ------------------------------------------------------------------ header settings line (A14)

def _header_lines(out: str) -> list[str]:
    return out.splitlines()


class TestHeaderSettingsLine:
    @pytest.mark.parametrize(("aura", "o3"), [("environment", ".env"), (".env", "environment"),
                                              ("environment", "environment"), (".env", ".env")])
    def test_a_write_run_names_both_sources_right_after_the_target_line(self, monkeypatch, capsys, aura, o3):
        world = World(monkeypatch, [bundle(1)])
        world.aura_cfg.settings_source, world.o3_cfg.settings_source = aura, o3
        code, out, _ = run(["--yes"], capsys)
        lines = _header_lines(out)
        at = next(i for i, line in enumerate(lines) if line.startswith("target O3 (server / database): "))
        assert code == 0
        assert lines[at] == "target O3 (server / database): FAKE_O3_SERVER / FAKE_O3_DATABASE"
        assert lines[at + 1] == f"settings: Aura from {aura}, O3 from {o3}"
        assert lines[at + 2].startswith("mode: ")

    @pytest.mark.parametrize("aura", ["environment", ".env"])
    def test_a_dry_run_names_the_aura_source_only(self, monkeypatch, capsys, aura):
        world = World(monkeypatch, [bundle(1)])
        world.aura_cfg.settings_source = aura
        code, out, _ = run(["--dry-run"], capsys)
        lines = _header_lines(out)
        at = next(i for i, line in enumerate(lines) if line.startswith("target O3 (server / database): "))
        assert code == 0
        assert lines[at] == "target O3 (server / database): none (dry run: no O3 connection)"
        assert lines[at + 1] == f"settings: Aura from {aura}"
        assert "O3 from" not in out

    def test_the_default_fake_source_is_the_dotenv_file(self, monkeypatch, capsys):
        World(monkeypatch, [bundle(1)])
        _, out, _ = run(["--yes"], capsys)
        assert "settings: Aura from .env, O3 from .env" in _header_lines(out)
