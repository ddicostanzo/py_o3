"""Tests for the container fixture runner (spec 2026-12-08-aria-load-hardening.md, #169 item 7).

``run_script`` takes an open connection, so a fake connection and cursor are enough: no pyodbc, no database. These
run in the default test job. Synthetic statements only.
"""
from __future__ import annotations

import pytest

from tests.aria_load.sql_script import PREAMBLE, run_script


class FakeCursor:
    """Records ``execute`` text and the order of ``nextset`` calls; the first ``more_sets`` calls return True."""

    def __init__(self, events: list[str], more_sets: int = 0, fail: Exception | None = None) -> None:
        self.events = events
        self.statements: list[str] = []
        self._remaining = more_sets
        self._fail = fail

    def execute(self, sql: str) -> FakeCursor:
        self.events.append("execute")
        self.statements.append(sql)
        if self._fail is not None:
            raise self._fail
        return self

    def nextset(self) -> bool | None:
        self.events.append("nextset")
        if self._remaining > 0:
            self._remaining -= 1
            return True
        return None  # pyodbc returns None, not False, when there is no further result set


class FakeConnection:
    def __init__(self, more_sets: int = 0, fail: Exception | None = None) -> None:
        self.events: list[str] = []
        self.cursor_ = FakeCursor(self.events, more_sets, fail)

    def cursor(self) -> FakeCursor:
        return self.cursor_

    def commit(self) -> None:
        self.events.append("commit")

    def rollback(self) -> None:
        self.events.append("rollback")
        if getattr(self, "rollback_fails", False):
            raise RuntimeError("FAKE_rollback failed")


class TestRunScript:
    def test_prepends_nocount_and_xact_abort(self):
        conn = FakeConnection()
        run_script(conn, "SELECT 1 AS SYNTHETIC_ONE;")
        (sent,) = conn.cursor_.statements
        assert sent.startswith("SET NOCOUNT ON; SET XACT_ABORT ON;")
        assert PREAMBLE == "SET NOCOUNT ON; SET XACT_ABORT ON;\n"
        assert sent.endswith("SELECT 1 AS SYNTHETIC_ONE;")  # the script itself is sent unchanged

    def test_drains_every_result_set_before_the_commit(self):
        conn = FakeConnection(more_sets=3)
        run_script(conn, "SELECT 1;")
        # three sets after the first, then the call that returns None: four nextset calls, all before the commit
        assert conn.events == ["execute", "nextset", "nextset", "nextset", "nextset", "commit"]

    def test_commits_once_when_there_is_no_further_result_set(self):
        conn = FakeConnection()
        run_script(conn, "SELECT 1;")
        assert conn.events == ["execute", "nextset", "commit"]

    def test_rolls_back_and_re_raises_on_an_execute_error(self):
        boom = RuntimeError("FAKE_failure")
        conn = FakeConnection(fail=boom)
        with pytest.raises(RuntimeError) as caught:
            run_script(conn, "SELECT 1;")
        assert caught.value is boom
        assert conn.events == ["execute", "rollback"]  # no drain, no commit

    def test_rolls_back_when_draining_fails(self):
        conn = FakeConnection(more_sets=1)

        def broken_nextset() -> bool:
            conn.events.append("nextset")
            raise ValueError("FAKE_drain_failure")

        conn.cursor_.nextset = broken_nextset
        with pytest.raises(ValueError, match="FAKE_drain_failure"):
            run_script(conn, "SELECT 1;")
        assert conn.events == ["execute", "nextset", "rollback"]
        assert "commit" not in conn.events

    def test_a_failed_rollback_does_not_replace_the_script_error(self):
        conn = FakeConnection(fail=ValueError("FAKE_script error"))
        conn.rollback_fails = True
        with pytest.raises(ValueError, match="FAKE_script error"):
            run_script(conn, "SELECT 1;")
        assert conn.events == ["execute", "rollback"]


if __name__ == "__main__":
    pass
