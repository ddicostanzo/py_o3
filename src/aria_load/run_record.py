"""The shared run record of ``py-o3 load-aria`` (``--run-record``; spec 2026-12-23-conductor-env-run-record.md, Part B).

The conductor reads this file after the tool exits. It carries the run id, the tool version, two UTC timestamps,
six counts, the fixed refusal and skip reasons with their counts, and the whole ``--report`` dict. Like the
report it holds counts and fixed labels only: no MRN, name, UID or free text. The record is built by hand here;
the contract's validator is not part of the shipped package (the tests check real output against a copy of it).

``started_at`` is the host's UTC clock, read once at the start of the run. ``finished_at`` is ``started_at`` plus
the monotonic time elapsed since then, so a wall-clock step during a long run cannot put it before ``started_at``.
The clocks are module-level seams (``_wall_clock``, ``_monotonic``) that tests replace.
"""
from __future__ import annotations

import contextlib
import json
import os
import tempfile
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, NamedTuple

from aria_load.report import LoadReport

RUN_RECORD_VERSION = 1
TOOL_NAME = "py-o3"
COMMAND = "load-aria"
TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"
OUTCOME_REFUSED = "refused"
OUTCOME_SKIPPED = "skipped"


def _wall_clock() -> datetime:
    """The host's UTC time as an aware datetime (seam; tests replace it)."""
    return datetime.now(UTC)


_monotonic: Callable[[], float] = time.monotonic  # seam; tests replace it


class RunStart(NamedTuple):
    """The start of a run on both clocks: the host's UTC time and the monotonic reading taken with it."""

    wall: datetime
    monotonic: float


def start_clock() -> RunStart:
    """Read both clocks once, at the start of the run.

    Returns
    -------
    RunStart
        The wall clock (an aware UTC ``datetime``) and the monotonic clock, to pass to ``build_run_record``.
    """
    return RunStart(_wall_clock(), _monotonic())


def _as_utc(moment: datetime) -> datetime:
    """``moment`` in UTC; a naive datetime raises ``ValueError`` (``astimezone`` would assume local time)."""
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise ValueError("timestamp must be timezone-aware")
    return moment.astimezone(UTC)


def format_timestamp(moment: datetime) -> str:
    """Format an aware datetime as ``YYYY-MM-DDTHH:MM:SS.ffffffZ`` in UTC.

    Parameters
    ----------
    moment : datetime
        An aware datetime; a naive one raises ``ValueError``.

    Returns
    -------
    str
        Six fraction digits and a literal ``Z`` (``isoformat`` would write ``+00:00``, which the contract refuses).
    """
    return _as_utc(moment).strftime(TIMESTAMP_FORMAT)


def _reasons(report: LoadReport) -> list[dict[str, Any]]:
    """One entry per refusal reason and per entity-skip reason with a count of at least 1, sorted by (outcome, code).

    Exclusions, prescriptions no longer approved and orphans are not reasons: they recur every night and stay
    in ``report`` only.
    """
    entries = [(OUTCOME_REFUSED, code, count) for code, count in report.refusals.items() if count >= 1]
    entries += [(OUTCOME_SKIPPED, code, count) for code, count in report.skips.items() if count >= 1]
    return [{"outcome": outcome, "code": code, "count": count} for outcome, code, count in sorted(entries)]


def build_run_record(run_id: str, tool_version: str, report: LoadReport, start: RunStart) -> dict[str, Any]:
    """Build the run record (run_record_version 1) of a finished ``load-aria`` run as a plain dict.

    Reads the monotonic clock now: ``finished_at`` is ``start.wall`` plus the time elapsed since
    ``start.monotonic`` (never negative), so it is never before ``started_at``. The status is ``completed`` only
    when ``report.aborted`` is None; otherwise ``aborted`` with that fixed text as ``aborted_reason``.

    Parameters
    ----------
    run_id : str
        The run id from ``--run-id`` (already checked against the contract's rule).
    tool_version : str
        The installed package version.
    report : LoadReport
        The finished run's report; its ``mode`` (``write`` or ``dry-run``) is the record's mode.
    start : RunStart
        From ``start_clock()``, taken at the start of the run.

    Returns
    -------
    dict
        The record: ``report`` is ``report.to_dict()`` unchanged; ``counts`` has the six counts; ``reasons`` has
        the refusals and entity skips.
    """
    elapsed = max(0.0, _monotonic() - start.monotonic)
    started_at = _as_utc(start.wall)
    finished_at = started_at + timedelta(seconds=elapsed)
    return {
        "run_record_version": RUN_RECORD_VERSION,
        "run_id": run_id,
        "tool": {"name": TOOL_NAME, "version": tool_version, "commit": None},
        "components": [],
        "command": COMMAND,
        "mode": report.mode,
        "started_at": format_timestamp(started_at),
        "finished_at": format_timestamp(finished_at),
        "status": "completed" if report.aborted is None else "aborted",
        "aborted_reason": report.aborted,
        "counts": {
            "cohort_size": report.cohort_size,
            "patients_read": report.patients_read,
            "patients_committed": report.patients_committed,
            "patients_refused": report.patients_refused,
            "internal_errors": report.internal_errors,
            "database_errors": report.database_errors,
        },
        "reasons": _reasons(report),
        "report": report.to_dict(),
    }


def serialize_run_record(record: dict[str, Any]) -> bytes:
    """The file content: ASCII JSON, sorted keys, two-space indent, LF line endings, one trailing newline.

    Parameters
    ----------
    record : dict
        A record from ``build_run_record``.

    Returns
    -------
    bytes
        ``json.dumps(record, ensure_ascii=True, sort_keys=True, indent=2, allow_nan=False) + "\\n"`` as ASCII.
    """
    text = json.dumps(record, ensure_ascii=True, sort_keys=True, indent=2, allow_nan=False) + "\n"
    return text.encode("ascii")


def _write_all(fd: int, data: bytes) -> None:
    """Write all of ``data`` to ``fd``, completing partial writes; a write with no progress raises ``OSError``."""
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise OSError("write made no progress")
        view = view[written:]


def write_run_record(path: str | Path, record: dict[str, Any]) -> None:
    """Write the record to ``path`` atomically, so a reader never sees a half-written file.

    The bytes go to a ``tempfile.mkstemp`` file in the target folder, are flushed and fsynced, and the file is
    then moved over ``path`` with ``os.replace``. On any ``BaseException`` (a ``KeyboardInterrupt`` too), or a
    failing ``os.replace``, the temp file is closed and removed and the exception propagates; the target is
    untouched (a file that existed before stays as it was).

    Parameters
    ----------
    path : str or Path
        The ``--run-record`` file; its folder must exist.
    record : dict
        A record from ``build_run_record``.
    """
    destination = os.fspath(path)
    data = serialize_run_record(record)  # before the temp file exists: a serialisation error leaves nothing
    parent = os.path.dirname(destination) or os.curdir
    fd = -1
    temp_name: str | None = None
    try:
        fd, temp_name = tempfile.mkstemp(dir=parent, prefix=".", suffix=".tmp")
        _write_all(fd, data)
        os.fsync(fd)
        os.close(fd)
        fd = -1
        os.replace(temp_name, destination)
        temp_name = None  # renamed: nothing left to remove
    except BaseException:
        if fd >= 0:
            with contextlib.suppress(OSError):
                os.close(fd)
        if temp_name is not None:
            with contextlib.suppress(OSError):
                os.unlink(temp_name)
        raise


if __name__ == "__main__":
    pass
