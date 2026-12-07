"""Build the wheel, install it into a clean venv and run the installed ``py-o3`` console script (#7).

Slow (builds and installs, needs uv and the package index), so it runs only when PY_O3_PACKAGING_TEST=1;
CI sets it in the ``package`` job. Runs from a temp cwd so the repo's ``src/`` cannot leak onto sys.path.
"""
from __future__ import annotations

import os
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

from tests.test_rt_dvh_pin_docs import pinned_tag

REPO = Path(os.environ.get("PY_O3_REPO", Path(__file__).resolve().parents[1]))

pytestmark = pytest.mark.skipif(os.environ.get("PY_O3_PACKAGING_TEST") != "1",
                                reason="set PY_O3_PACKAGING_TEST=1 (builds and installs the wheel)")


def _uv() -> str:
    uv = shutil.which("uv")
    if uv is None:  # opted in with PY_O3_PACKAGING_TEST=1, so a skip would let the package job pass untested
        pytest.fail("PY_O3_PACKAGING_TEST=1 but uv is not on PATH")
    return uv


@pytest.fixture(scope="module")
def wheel(tmp_path_factory) -> Path:
    dist = tmp_path_factory.mktemp("dist")
    r = subprocess.run([_uv(), "build", "--wheel", "-o", str(dist), str(REPO)], capture_output=True, text=True)
    assert r.returncode == 0, f"uv build failed:\n{r.stderr}"
    return next(dist.glob("py_o3-*.whl"))


@pytest.fixture(scope="module")
def installed(tmp_path_factory, wheel) -> Path:
    uv = _uv()
    root = tmp_path_factory.mktemp("pkg")
    venv = root / "venv"
    subprocess.run([uv, "venv", "-q", "-p", f"{sys.version_info.major}.{sys.version_info.minor}", str(venv)], check=True)
    subprocess.run([uv, "pip", "install", "-q", "-p", str(venv), str(wheel)], check=True)
    exe = venv / ("Scripts/py-o3.exe" if os.name == "nt" else "bin/py-o3")
    assert exe.is_file(), "the wheel installs no py-o3 console script"
    return exe


def _run(exe: Path, *args: str, cwd: Path) -> subprocess.CompletedProcess:
    env = {k: v for k, v in os.environ.items() if k not in ("PYTHONPATH", "VIRTUAL_ENV")}
    return subprocess.run([str(exe), *args], cwd=cwd, env=env, capture_output=True, text=True)


def test_installed_venv_has_the_pinned_rt_dvh(installed, tmp_path):
    """The wheel depends on rt_dvh (a pinned git tag), so it is installed next to py-o3, not vendored in the wheel."""
    python = installed.parent / ("python.exe" if os.name == "nt" else "python")
    env = {k: v for k, v in os.environ.items() if k not in ("PYTHONPATH", "VIRTUAL_ENV")}
    r = subprocess.run([str(python), "-c", "import rt_dvh; print(rt_dvh.__version__)"], cwd=tmp_path, env=env,
                       capture_output=True, text=True)
    assert r.returncode == 0, r.stderr
    pinned = pinned_tag((REPO / "pyproject.toml").read_text(encoding="utf-8"))
    assert r.stdout.strip() == pinned.removeprefix("v")


@pytest.mark.parametrize("sub", [[], ["ingest-dicom"], ["migrate"], ["migration-draft"], ["load-aria"]])
def test_help_runs_for_every_subcommand(installed, tmp_path, sub):
    r = _run(installed, *sub, "--help", cwd=tmp_path)
    assert r.returncode == 0, r.stderr
    assert "usage: py-o3" in r.stdout


@pytest.mark.parametrize("server", ["mssql", "psql"])
def test_installed_cli_generates_ddl(installed, tmp_path, server):
    out = tmp_path / "o3.sql"
    r = _run(installed, "-i", str(REPO / "src" / "Resources" / "O3_20261106_Fixed.json"), "-o", str(out),
             "-s", server, "--phi-allowed", "--include-lookup", "--include-patient-hash", cwd=tmp_path)
    assert r.returncode == 0, r.stderr
    assert "CREATE TABLE" in out.read_text(encoding="utf-8")


def test_migrate_finds_the_packaged_schemas(installed, tmp_path):
    """migrations.cli defaults --schemas-dir/--migrations-dir to the installed Resources, not the cwd."""
    r = _run(installed, "migrate", "--from", "O3_20261106_Fixed.json", "-o", str(tmp_path / "m"), cwd=tmp_path)
    assert r.returncode == 0, r.stderr


def test_wheel_ships_only_the_runtime_modules(wheel):
    """Each module is top level (no `src` package); the experimental, offline-only etl_main is left out."""
    names = zipfile.ZipFile(wheel).namelist()
    top = {n.split("/")[0] for n in names if not n.startswith("py_o3-")}
    assert top == {"Resources", "api", "aria_load", "base", "cli.py", "dicom_ingest", "etl", "helpers", "migrations",
                   "sql"}
    assert not [n for n in names if "__pycache__" in n or n.endswith((".pyc", ".env"))]
