"""The ``load-aria`` run record builder and atomic writer (spec 2026-12-23-conductor-env-run-record.md, Part B).

Records are built from synthetic ``LoadReport`` objects and the written files are validated with the vendored copy of
the contract (``tests/contracts/run_record.py``). SYNTHETIC_ values only.
"""
from __future__ import annotations

import json
import os
import re
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest

from aria_load import run_record as rr
from aria_load.dwh_reader import ExclusionSummary
from aria_load.o3_writer import TableCounts
from aria_load.report import LoadReport
from tests.contracts import run_record as contract

RUN_ID = "SYNTHETIC_run-0001"
VERSION = "0.2.0"
TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z")
T0 = datetime(2026, 12, 23, 1, 2, 3, 456789, tzinfo=UTC)

COUNT_KEYS = {"cohort_size", "patients_read", "patients_committed", "patients_refused", "internal_errors",
              "database_errors"}


def make(**kw) -> LoadReport:
    report = LoadReport(mode="write", full_run=True, cohort_size=10, patients_read=9, patients_committed=6,
                        patients_refused=3, internal_errors=1, database_errors=1)
    report.refusals = {"SYNTHETIC_refusal_b": 1, "internal error: SYNTHETIC_Error": 1, "SYNTHETIC_refusal_a": 1}
    report.skips = {"details type conflict": 2}
    for key, value in kw.items():
        setattr(report, key, value)
    return report


class Clocks:
    """Replaces the wall and monotonic seams with scripted values."""

    def __init__(self, monkeypatch, walls, monotonics):
        self.walls = list(walls)
        self.monotonics = list(monotonics)
        monkeypatch.setattr(rr, "_wall_clock", lambda: self.walls.pop(0))
        monkeypatch.setattr(rr, "_monotonic", lambda: self.monotonics.pop(0))


def build(report=None, *, elapsed=2.5, monkeypatch=None):
    """Build a record for a run that started at T0 and ran for ``elapsed`` monotonic seconds."""
    start = rr.RunStart(T0, 100.0)
    if monkeypatch is None:
        mp = pytest.MonkeyPatch()
    else:
        mp = monkeypatch
    mp.setattr(rr, "_monotonic", lambda: 100.0 + elapsed)
    try:
        return rr.build_run_record(RUN_ID, VERSION, report or make(), start)
    finally:
        if monkeypatch is None:
            mp.undo()


def written(tmp_path: Path, record: dict) -> Path:
    path = tmp_path / "record.json"
    rr.write_run_record(path, record)
    return path


class TestContent:
    def test_completed_write_run(self, monkeypatch):
        report = make()
        record = build(report, monkeypatch=monkeypatch)
        assert record["run_record_version"] == 1
        assert record["run_id"] == RUN_ID
        assert record["tool"] == {"name": "py-o3", "version": VERSION, "commit": None}
        assert record["components"] == []
        assert record["command"] == "load-aria"
        assert record["mode"] == "write"
        assert record["status"] == "completed"
        assert record["aborted_reason"] is None
        assert record["report"] == report.to_dict()
        assert set(record) == {"run_record_version", "run_id", "tool", "components", "command", "mode", "started_at",
                               "finished_at", "status", "aborted_reason", "counts", "reasons", "report"}

    def test_aborted_run_carries_the_fixed_reason(self, monkeypatch):
        report = make(aborted="SYNTHETIC_interrupted")
        record = build(report, monkeypatch=monkeypatch)
        assert record["status"] == "aborted"
        assert record["aborted_reason"] == "SYNTHETIC_interrupted"
        assert record["report"] == report.to_dict()

    def test_status_is_completed_only_when_aborted_is_none(self, monkeypatch):
        # an empty string is not None: the run did stop
        record = build(make(aborted=""), monkeypatch=monkeypatch)
        assert record["status"] == "aborted"

    def test_dry_run_mode(self, monkeypatch):
        record = build(make(mode="dry-run"), monkeypatch=monkeypatch)
        assert record["mode"] == "dry-run"

    def test_counts_has_exactly_the_six_counts(self, monkeypatch):
        report = make(unknown_mrns=4, stereotactic_unknown_site=2)
        counts = build(report, monkeypatch=monkeypatch)["counts"]
        assert set(counts) == COUNT_KEYS
        assert counts == {"cohort_size": 10, "patients_read": 9, "patients_committed": 6, "patients_refused": 3,
                          "internal_errors": 1, "database_errors": 1}

    def test_counts_are_present_for_an_empty_report(self, monkeypatch):
        counts = build(LoadReport(mode="write", full_run=True, cohort_size=0), monkeypatch=monkeypatch)["counts"]
        assert counts == dict.fromkeys(COUNT_KEYS, 0)

    def test_report_is_the_to_dict_unchanged(self, monkeypatch):
        report = make(unknown_mrns=4)
        before = json.dumps(report.to_dict(), sort_keys=True)
        record = build(report, monkeypatch=monkeypatch)
        assert json.dumps(record["report"], sort_keys=True) == before
        assert json.dumps(report.to_dict(), sort_keys=True) == before


class TestReasons:
    def test_refusals_and_skips_sorted_by_outcome_then_code(self, monkeypatch):
        reasons = build(make(), monkeypatch=monkeypatch)["reasons"]
        assert reasons == [
            {"outcome": "refused", "code": "SYNTHETIC_refusal_a", "count": 1},
            {"outcome": "refused", "code": "SYNTHETIC_refusal_b", "count": 1},
            {"outcome": "refused", "code": "internal error: SYNTHETIC_Error", "count": 1},
            {"outcome": "skipped", "code": "details type conflict", "count": 2},
        ]

    def test_sort_does_not_depend_on_insertion_order(self, monkeypatch):
        a = build(make(refusals={"b": 1, "a": 2}, skips={"z": 1, "y": 3}), monkeypatch=monkeypatch)["reasons"]
        b = build(make(refusals={"a": 2, "b": 1}, skips={"y": 3, "z": 1}), monkeypatch=monkeypatch)["reasons"]
        assert a == b
        assert [(r["outcome"], r["code"]) for r in a] == [("refused", "a"), ("refused", "b"), ("skipped", "y"),
                                                          ("skipped", "z")]

    def test_same_code_as_refusal_and_skip_gives_two_entries(self, monkeypatch):
        reasons = build(make(refusals={"SYNTHETIC_x": 2}, skips={"SYNTHETIC_x": 5}), monkeypatch=monkeypatch)["reasons"]
        assert reasons == [{"outcome": "refused", "code": "SYNTHETIC_x", "count": 2},
                           {"outcome": "skipped", "code": "SYNTHETIC_x", "count": 5}]

    def test_zero_counts_are_omitted(self, monkeypatch):
        reasons = build(make(refusals={"SYNTHETIC_a": 0, "SYNTHETIC_b": 1}, skips={"SYNTHETIC_c": 0}),
                        monkeypatch=monkeypatch)["reasons"]
        assert reasons == [{"outcome": "refused", "code": "SYNTHETIC_b", "count": 1}]

    def test_no_refusals_and_no_skips_give_no_reasons(self, monkeypatch):
        assert build(make(refusals={}, skips={}), monkeypatch=monkeypatch)["reasons"] == []

    def test_listed_only_categories_are_not_reasons(self, monkeypatch):
        summary = ExclusionSummary.empty(rules_version="2026-12-11", override_file=True)
        summary.by_group.update({"qa": 5})
        summary.by_rule.update({"R10": 5})
        report = make(refusals={}, skips={}, exclusions=summary, orphans={"Patient": 7},
                      prescriptions_no_longer_approved={"Retired": 3}, prescriptions_not_loaded={"Draft": 2},
                      already_in_o3={"patients": 1, "rows": {"Patient": 1}})
        record = build(report, monkeypatch=monkeypatch)
        assert record["reasons"] == []
        # they stay in the report
        assert record["report"]["orphans"] == {"Patient": 7}
        assert record["report"]["loaded_prescriptions_no_longer_approved"] == {"Retired": 3}
        assert record["report"]["exclusions"]["by_group"]["qa"] == 5


class TestTimestamps:
    def test_format_has_six_fraction_digits_and_z(self, monkeypatch):
        record = build(monkeypatch=monkeypatch)
        assert TIMESTAMP.fullmatch(record["started_at"])
        assert TIMESTAMP.fullmatch(record["finished_at"])
        assert record["started_at"] == "2026-12-23T01:02:03.456789Z"
        assert record["finished_at"] == "2026-12-23T01:02:05.956789Z"

    def test_zero_microseconds_still_have_six_digits(self, monkeypatch):
        start = rr.RunStart(datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC), 1.0)
        monkeypatch.setattr(rr, "_monotonic", lambda: 1.0)
        record = rr.build_run_record(RUN_ID, VERSION, make(), start)
        assert record["started_at"] == record["finished_at"] == "2026-01-02T03:04:05.000000Z"

    def test_a_non_utc_start_is_converted_to_utc(self, monkeypatch):
        offset = timezone(timedelta(hours=5))
        start = rr.RunStart(datetime(2026, 12, 23, 6, 0, 0, tzinfo=offset), 1.0)
        monkeypatch.setattr(rr, "_monotonic", lambda: 1.0)
        assert rr.build_run_record(RUN_ID, VERSION, make(), start)["started_at"] == "2026-12-23T01:00:00.000000Z"

    def test_a_naive_start_is_refused(self, monkeypatch):
        start = rr.RunStart(datetime(2026, 12, 23, 1, 0, 0), 1.0)
        monkeypatch.setattr(rr, "_monotonic", lambda: 1.0)
        with pytest.raises(ValueError):
            rr.build_run_record(RUN_ID, VERSION, make(), start)

    def test_finished_at_is_started_at_plus_monotonic_elapsed(self, monkeypatch):
        clocks = Clocks(monkeypatch, [T0], [50.0, 53.25])
        start = rr.start_clock()
        record = rr.build_run_record(RUN_ID, VERSION, make(), start)
        assert (clocks.walls, clocks.monotonics) == ([], [])
        assert record["started_at"] == "2026-12-23T01:02:03.456789Z"
        assert record["finished_at"] == "2026-12-23T01:02:06.706789Z"

    def test_finished_at_is_not_before_started_at_when_the_wall_clock_steps_back(self, monkeypatch):
        # The wall clock reads T0 at the start and an hour earlier at the end (an NTP step); only the monotonic
        # clock is used for the end, so it is unaffected.
        Clocks(monkeypatch, [T0, T0 - timedelta(hours=1)], [10.0, 14.0])
        start = rr.start_clock()
        record = rr.build_run_record(RUN_ID, VERSION, make(), start)
        assert record["finished_at"] >= record["started_at"]
        assert record["finished_at"] == "2026-12-23T01:02:07.456789Z"

    def test_a_monotonic_reading_that_goes_backwards_is_clamped(self, monkeypatch):
        Clocks(monkeypatch, [T0], [10.0, 9.0])
        record = rr.build_run_record(RUN_ID, VERSION, make(), rr.start_clock())
        assert record["finished_at"] == record["started_at"]

    def test_start_clock_reads_both_seams_once(self, monkeypatch):
        clocks = Clocks(monkeypatch, [T0], [42.0])
        start = rr.start_clock()
        assert start == rr.RunStart(T0, 42.0)
        assert (clocks.walls, clocks.monotonics) == ([], [])

    def test_default_seams_are_the_host_clocks(self):
        before = datetime.now(UTC)
        start = rr.start_clock()
        after = datetime.now(UTC)
        assert start.wall.tzinfo is not None
        assert before <= start.wall <= after
        assert isinstance(start.monotonic, float)


class TestContract:
    """B4: each record validates with the vendored copy of the contract."""

    @pytest.mark.parametrize("report", [
        make(),
        make(mode="dry-run", refusals={}, skips={}),
        make(aborted="SYNTHETIC_database_unreachable"),
        LoadReport(mode="write", full_run=False, cohort_size=0),
    ], ids=["completed-write", "completed-dry-run", "aborted", "empty"])
    def test_written_file_validates(self, tmp_path, monkeypatch, report):
        record = build(report, monkeypatch=monkeypatch)
        assert contract.validate_run_record(record) == []
        loaded = contract.load_run_record(written(tmp_path, record))
        assert loaded.run_id == RUN_ID
        assert loaded.command == "load-aria"
        assert loaded.mode == report.mode
        assert loaded.status == ("aborted" if report.aborted else "completed")
        assert loaded.tool.name == "py-o3"

    def test_a_fully_populated_report_validates(self, tmp_path, monkeypatch):
        summary = ExclusionSummary.empty(rules_version="2026-12-11", override_file=True)
        summary.by_group.update({"qa": 5, "archived": 3, "unsure": 1})
        summary.by_rule.update({"R10": 4})
        summary.overrides.update({"exclude": 2, "include": 3})
        summary.loaded_by_rule.update({"R4": 6, "include": 3})
        report = make(
            unknown_mrns=2, unmapped={("SYNTHETIC_map", "<other>"): 2, ("SYNTHETIC_map", "SYNTHETIC_label"): 1},
            orphans={"Patient": 7, "Course": 0}, already_in_o3={"patients": 1, "rows": {"Patient": 1}},
            prescriptions_not_loaded={"<null>": 1, "Draft": 2}, prescriptions_several_courses=1,
            prescriptions_no_longer_approved={"Retired": 3}, stereotactic_unknown_site=1,
            plan_classes={"SYNTHETIC_class": 4}, dose_category_paths={"SYNTHETIC_path": 4},
            facility_sources={"SYNTHETIC_source": 4}, exclusions=summary, aborted="SYNTHETIC_interrupted")
        report.tables["Patient"] = TableCounts(inserted=4, adopted=1, updated=1, unchanged=2, skipped=1, refused=1)
        record = build(report, monkeypatch=monkeypatch)
        assert contract.validate_run_record(record) == []
        loaded = contract.load_run_record(written(tmp_path, record))
        assert loaded.status == "aborted"

    def test_loaded_counts_and_reasons_match_the_report(self, tmp_path, monkeypatch):
        report = make()
        loaded = contract.load_run_record(written(tmp_path, build(report, monkeypatch=monkeypatch)))
        assert loaded.counts["cohort_size"] == report.cohort_size
        assert loaded.counts["patients_refused"] == report.patients_refused
        assert [(r.outcome, r.code, r.count) for r in loaded.reasons] == [
            ("refused", "SYNTHETIC_refusal_a", 1), ("refused", "SYNTHETIC_refusal_b", 1),
            ("refused", "internal error: SYNTHETIC_Error", 1), ("skipped", "details type conflict", 2)]

    def test_the_contract_rejects_a_tampered_record(self, monkeypatch):
        # guards the guard: the validator used above does reject a bad record
        record = build(monkeypatch=monkeypatch)
        record["finished_at"] = "2026-12-23T01:02:05Z+00:00"
        assert contract.validate_run_record(record) != []


class TestFileContent:
    def test_bytes_are_the_documented_json_layout(self, tmp_path, monkeypatch):
        record = build(monkeypatch=monkeypatch)
        path = written(tmp_path, record)
        expected = json.dumps(record, ensure_ascii=True, sort_keys=True, indent=2, allow_nan=False) + "\n"
        assert path.read_bytes() == expected.encode("ascii")

    def test_lf_only_ascii_and_one_trailing_newline(self, tmp_path, monkeypatch):
        data = written(tmp_path, build(monkeypatch=monkeypatch)).read_bytes()
        assert b"\r" not in data
        assert data.endswith(b"}\n") and not data.endswith(b"\n\n")
        data.decode("ascii")

    def test_non_ascii_text_is_escaped(self, tmp_path, monkeypatch):
        record = build(make(refusals={"SYNTHETIC_caf\u00e9": 1}), monkeypatch=monkeypatch)
        data = written(tmp_path, record).read_bytes()
        assert b"caf\\u00e9" in data
        data.decode("ascii")

    def test_serialize_matches_the_file(self, tmp_path, monkeypatch):
        record = build(monkeypatch=monkeypatch)
        assert rr.serialize_run_record(record) == written(tmp_path, record).read_bytes()

    def test_written_json_equals_the_record(self, tmp_path, monkeypatch):
        record = build(monkeypatch=monkeypatch)
        assert json.loads(written(tmp_path, record).read_bytes()) == json.loads(json.dumps(record))

    def test_overwrites_an_existing_file(self, tmp_path, monkeypatch):
        path = tmp_path / "record.json"
        path.write_bytes(b"SYNTHETIC_old")
        rr.write_run_record(path, build(monkeypatch=monkeypatch))
        contract.load_run_record(path)
        assert os.listdir(tmp_path) == ["record.json"]

    def test_accepts_str_and_relative_paths(self, tmp_path, monkeypatch):
        record = build(monkeypatch=monkeypatch)
        monkeypatch.chdir(tmp_path)
        rr.write_run_record("relative.json", record)
        rr.write_run_record(str(tmp_path / "absolute.json"), record)
        assert sorted(os.listdir(tmp_path)) == ["absolute.json", "relative.json"]


class TestAtomicWrite:
    """B9: no file at the target and no temp file left after a failure."""

    def test_temp_file_is_created_in_the_target_folder(self, tmp_path, monkeypatch):
        seen = {}
        real = rr.tempfile.mkstemp

        def spy(*args, **kwargs):
            seen.update(kwargs)
            return real(*args, **kwargs)

        monkeypatch.setattr(rr.tempfile, "mkstemp", spy)
        rr.write_run_record(tmp_path / "record.json", build(monkeypatch=monkeypatch))
        assert Path(seen["dir"]) == tmp_path
        assert seen["prefix"] == "." and seen["suffix"] == ".tmp"

    def test_the_replace_moves_the_temp_file_over_the_target(self, tmp_path, monkeypatch):
        calls = []
        real = os.replace

        def spy(src, dst):
            calls.append((Path(src), Path(dst), Path(src).exists(), Path(dst).exists()))
            real(src, dst)

        monkeypatch.setattr(rr.os, "replace", spy)
        rr.write_run_record(tmp_path / "record.json", build(monkeypatch=monkeypatch))
        [(src, dst, src_existed, dst_existed)] = calls
        assert src.parent == tmp_path and src.name.startswith(".") and src.suffix == ".tmp"
        assert dst == tmp_path / "record.json"
        assert src_existed and not dst_existed

    def test_a_failing_replace_leaves_nothing_and_propagates(self, tmp_path, monkeypatch):
        def boom(src, dst):
            raise PermissionError("SYNTHETIC_replace_failed")

        monkeypatch.setattr(rr.os, "replace", boom)
        with pytest.raises(PermissionError):
            rr.write_run_record(tmp_path / "record.json", build(monkeypatch=monkeypatch))
        assert os.listdir(tmp_path) == []

    def test_a_failing_replace_keeps_an_existing_target_unchanged(self, tmp_path, monkeypatch):
        target = tmp_path / "record.json"
        target.write_bytes(b"SYNTHETIC_previous")

        def boom(src, dst):
            raise OSError("SYNTHETIC_replace_failed")

        monkeypatch.setattr(rr.os, "replace", boom)
        with pytest.raises(OSError):
            rr.write_run_record(target, build(monkeypatch=monkeypatch))
        assert target.read_bytes() == b"SYNTHETIC_previous"
        assert os.listdir(tmp_path) == ["record.json"]

    @pytest.mark.parametrize("exc", [OSError("SYNTHETIC_disk_full"), KeyboardInterrupt(), SystemExit(1),
                                     RuntimeError("SYNTHETIC")], ids=["OSError", "KeyboardInterrupt", "SystemExit",
                                                                      "RuntimeError"])
    def test_a_failure_during_the_write_leaves_nothing(self, tmp_path, monkeypatch, exc):
        record = build(monkeypatch=monkeypatch)
        real_write = os.write

        def boom(fd, data):
            real_write(fd, bytes(data[:10]))  # part of the content is on disk when it fails
            raise exc

        monkeypatch.setattr(rr.os, "write", boom)
        with pytest.raises(type(exc)):
            rr.write_run_record(tmp_path / "record.json", record)
        assert os.listdir(tmp_path) == []

    def test_a_failing_fsync_leaves_nothing(self, tmp_path, monkeypatch):
        record = build(monkeypatch=monkeypatch)

        def boom(fd):
            raise OSError("SYNTHETIC_fsync_failed")

        monkeypatch.setattr(rr.os, "fsync", boom)
        with pytest.raises(OSError):
            rr.write_run_record(tmp_path / "record.json", record)
        assert os.listdir(tmp_path) == []

    def test_a_failure_during_the_write_keeps_an_existing_target(self, tmp_path, monkeypatch):
        target = tmp_path / "record.json"
        target.write_bytes(b"SYNTHETIC_previous")
        record = build(monkeypatch=monkeypatch)

        def boom(fd):
            raise KeyboardInterrupt

        monkeypatch.setattr(rr.os, "fsync", boom)
        with pytest.raises(KeyboardInterrupt):
            rr.write_run_record(target, record)
        assert target.read_bytes() == b"SYNTHETIC_previous"
        assert os.listdir(tmp_path) == ["record.json"]

    def test_the_temp_descriptor_is_closed_on_failure(self, tmp_path, monkeypatch):
        record = build(monkeypatch=monkeypatch)
        opened = []
        real_mkstemp = rr.tempfile.mkstemp

        def spy(*args, **kwargs):
            fd, name = real_mkstemp(*args, **kwargs)
            opened.append(fd)
            return fd, name

        def boom(fd):
            raise OSError("SYNTHETIC_fsync_failed")

        monkeypatch.setattr(rr.tempfile, "mkstemp", spy)
        monkeypatch.setattr(rr.os, "fsync", boom)
        with pytest.raises(OSError):
            rr.write_run_record(tmp_path / "record.json", record)
        with pytest.raises(OSError):
            os.fstat(opened[0])  # closed

    def test_a_missing_folder_raises_and_creates_nothing(self, tmp_path, monkeypatch):
        with pytest.raises(OSError):
            rr.write_run_record(tmp_path / "missing" / "record.json", build(monkeypatch=monkeypatch))
        assert os.listdir(tmp_path) == []

    def test_an_unserialisable_record_leaves_nothing(self, tmp_path, monkeypatch):
        record = build(monkeypatch=monkeypatch)
        record["report"]["SYNTHETIC_nan"] = float("nan")
        with pytest.raises(ValueError):
            rr.write_run_record(tmp_path / "record.json", record)
        assert os.listdir(tmp_path) == []


def test_the_module_does_not_import_from_tests():
    source = Path(rr.__file__).read_text(encoding="utf-8")
    assert not re.search(r"^\s*(from|import)\s+(tests|contracts)\b", source, re.MULTILINE)
