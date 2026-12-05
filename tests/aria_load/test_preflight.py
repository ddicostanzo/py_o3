"""Preflight of ``py-o3 load-aria`` (spec 2026-12-04-aria-load.md 7.1): every failure is a ``PreflightError`` with a
fixed message and no value, raised before anything is written. Mocked connections; SYNTHETIC_ values only."""
from __future__ import annotations

import hashlib
import json
import re
import shutil
from pathlib import Path

import pytest

from aria_load import preflight
from aria_load.preflight import PreflightError, expected_schema_sha256, run_preflight
from helpers.enums import ServerToConnect
from tests.aria_load.aria_fakes import (
    FIXED_SCHEMA,
    RUN_START,
    FakeConfig,
    FakeConnection,
    o3_answers,
    schema_sha,
)

LEAK = "SYNTHETIC_DRIVER_SECRET_VALUE"


class Env:
    """The two fake servers and a ``create_connection`` that records which ones were asked for."""

    def __init__(self, o3_answers_=None, o3_error=None, aura_error=None) -> None:
        self.o3_conn = FakeConnection(o3_answers_ if o3_answers_ is not None else o3_answers())
        self.aura_conn = FakeConnection()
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
        env = Env([("O3SchemaVersion", [(schema_sha(), "phi_allowed")]), ("OBJECT_ID", [(1,)]),
                   ("SYSUTCDATETIME", [])])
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
        env = Env(o3_answers(sha="2" * 64, flags="", sidecar=False))
        run_preflight(dry_run=True, create_connection=env.create)

    def test_still_validates_maps_and_the_dwh_connection(self, tmp_path):
        with pytest.raises(PreflightError):
            run_preflight(dry_run=True, create_connection=Env().create, maps_dir=tmp_path)
        with pytest.raises(PreflightError):
            run_preflight(dry_run=True, create_connection=Env(aura_error=OSError()).create)

    def test_run_start_is_a_naive_datetime(self):
        result = run_preflight(dry_run=True, create_connection=Env().create)
        assert result.run_start.tzinfo is None


def test_packaged_schema_file_is_the_2026_fixed_file():
    assert preflight.SCHEMA_FILE.name == "O3_20261106_Fixed.json"
    json.loads(preflight.SCHEMA_FILE.read_text(encoding="utf-8"))
