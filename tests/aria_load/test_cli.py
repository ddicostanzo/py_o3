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
from aria_load.dwh_reader import Cohort, DwhReadError
from aria_load.o3_writer import O3ConnectionLost, PatientResult
from dicom_ingest.private_output import PrivateOutputError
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

    def test_every_option(self):
        args = load_cli.build_parser().parse_args(
            ["--mrn-file", "m.txt", "--limit", "5", "--since", "2026-01-31", "--dry-run", "--report", "r.json",
             "--private-report", "p.csv", "--patids", "FAKE", "--yes"])
        assert args.limit == 5 and str(args.since) == "2026-01-31" and args.dry_run and args.yes
        assert (args.mrn_file, args.report, args.private_report, args.patids) == ("m.txt", "r.json", "p.csv", "FAKE")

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
                     "--yes"):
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
        monkeypatch.setattr(load_cli, "_inode", lambda path: 0)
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
        monkeypatch.setattr(load_cli, "_inode", lambda path: 0)  # #207: an SMB share that reports inode 0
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
        monkeypatch.setattr(load_cli, "_inode", lambda path: 0)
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
        monkeypatch.setattr(load_cli.Path, "resolve", bad)
        assert load_cli._resolved("x") == os.path.normcase(os.path.abspath("x"))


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
        rules = args.pop("rules")  # the preflight's patient class rules (wired fully in task-08)
        assert code == 0 and args == {"limit": None, "since": None, "mrns": None}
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
