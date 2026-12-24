"""Exercise load-aria settings failures through the CLI with a synthetic DWH."""
import json

import pytest

import aria_load.cli as cli
import sql.connection.mssql as mssql
from tests.aria_load.aria_fakes import FakeConnection, FakeReader, dwh_answers


def _unexpected(*args, **kwargs):
    pytest.fail("unexpected file, driver or load access")


@pytest.fixture
def aura(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("PY_O3_SETTINGS", "environment")
    for prefix in ("AURA_", "O3_"):
        for key in ("DRIVER", "SERVER", "DATABASE", "SCHEMA", "USERID", "PASSWORD"):
            monkeypatch.setenv(prefix + key, f"SYNTHETIC_{prefix}{key}")
        monkeypatch.setenv(prefix + "AUTH", "sQl")
    connection = FakeConnection(dwh_answers())

    def connect(string):
        assert "SYNTHETIC_AURA_SERVER" in string
        return connection

    monkeypatch.setattr(mssql, "dotenv_values", _unexpected)
    monkeypatch.setattr(mssql, "find_dotenv", _unexpected)
    monkeypatch.setattr(mssql.pyodbc, "connect", connect)
    monkeypatch.setattr(cli, "DwhReader", _unexpected)
    monkeypatch.setattr(cli, "O3Writer", _unexpected)
    return connection


def _remove_prefix(monkeypatch, prefix):
    for key in ("DRIVER", "SERVER", "DATABASE", "SCHEMA", "USERID", "PASSWORD", "AUTH"):
        monkeypatch.delenv(prefix + key)


@pytest.mark.parametrize("prefix,label", [("AURA_", "DWH (Aura)"), ("O3_", "O3")])
@pytest.mark.parametrize("case", ["missing", "empty", "invalid", "prefix", "driver"])
def test_cli_settings_failure(aura, monkeypatch, capsys, tmp_path, prefix, label, case):
    if case == "missing":
        monkeypatch.delenv(prefix + "SERVER")
        diagnostic = "Missing required config key 'SERVER'."
    elif case == "empty":
        monkeypatch.setenv(prefix + "PASSWORD", "")
        diagnostic = "Config key(s) PASSWORD have no value in the environment."
    elif case == "invalid":
        monkeypatch.setenv(prefix + "AUTH", "SYNTHETIC_INVALID")
        monkeypatch.delenv(prefix + "USERID")
        monkeypatch.delenv(prefix + "PASSWORD")
        diagnostic = "Config key AUTH must be one of SQL, INTEGRATED (in the environment)."
    elif case == "prefix":
        _remove_prefix(monkeypatch, prefix)
        diagnostic = f"PY_O3_SETTINGS=environment but no {prefix}* variable is set in the environment."
    else:
        def fail_open(string):
            if f"SYNTHETIC_{prefix}SERVER" in string:
                raise RuntimeError(string)  # A driver error may quote the whole connection string.
            assert prefix == "O3_" and "SYNTHETIC_AURA_SERVER" in string
            return aura

        monkeypatch.setattr(mssql.pyodbc, "connect", fail_open)
        diagnostic = "RuntimeError)"

    record = tmp_path / "record.json"
    assert cli.main(["--yes", "--run-id", "test", "--run-record", str(record)]) == 2
    out, err = capsys.readouterr()
    assert "SYNTHETIC_" not in out + err
    assert err.startswith(f"Error: preflight failed: cannot open the {label} connection ({diagnostic}")
    if case != "driver":
        assert "environment" in err.splitlines()[0]
    assert aura.closed == (prefix == "O3_")
    assert not record.exists()


def test_cli_environment_only_dry_run_without_o3(aura, monkeypatch, capsys, tmp_path):
    _remove_prefix(monkeypatch, "O3_")
    monkeypatch.setattr(cli, "DwhReader", lambda connection: FakeReader(bundles=[]))
    record = tmp_path / "record.json"
    assert cli.main(["--dry-run", "--run-id", "test", "--run-record", str(record)]) == 0
    out, err = capsys.readouterr()
    assert "settings: Aura from environment" in out.splitlines()
    assert "SYNTHETIC_" not in out + err + record.read_text()
    assert json.loads(record.read_text())["mode"] == "dry-run"
    assert aura.closed
