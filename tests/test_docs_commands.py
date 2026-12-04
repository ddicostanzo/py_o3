"""Docs drift (#50): the commands CLAUDE.md and README document must exist and run from the repo root."""
import re
import shlex
import subprocess
import sys
from pathlib import Path

try:
    import tomllib
except ModuleNotFoundError:  # Python 3.10
    tomllib = None

ROOT = Path(__file__).resolve().parents[1]
_DOCS = ("CLAUDE.md", "README.md")
_SCRIPT_RE = re.compile(r"uv run python ((?:src|scripts|tools)/[\w/.-]+\.py)")
_CLI_RE = re.compile(r"uv run py-o3\b")
_DDL_CMD_RE = re.compile(r"^uv run py-o3 (-i \S+ -o \S+[^#\n]*?)\s*(?:#.*)?$", re.MULTILINE)


def _docs_text() -> str:
    return "".join((ROOT / name).read_text(encoding="utf-8") for name in _DOCS)


def test_documented_scripts_exist():
    scripts = set(_SCRIPT_RE.findall(_docs_text()))
    assert scripts, "expected at least one documented script"
    missing = sorted(s for s in scripts if not (ROOT / s).is_file())
    assert not missing, f"documented scripts that do not exist: {missing}"


def test_documented_cli_is_the_cli_main_console_script():
    """The docs run ``uv run py-o3``; it must stay the ``cli:main`` entry point that the DDL test below runs (#7)."""
    assert _CLI_RE.search(_docs_text()), "expected the docs to document `uv run py-o3`"
    pyproject = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    if tomllib is not None:
        assert tomllib.loads(pyproject)["project"]["scripts"]["py-o3"] == "cli:main"
    else:
        assert re.search(r'^py-o3 = "cli:main"$', pyproject, re.MULTILINE)


def test_main_py_is_gone_and_not_documented():
    assert not (ROOT / "src" / "main.py").exists()
    assert "src/main.py" not in _docs_text()


def test_documented_ddl_command_runs_from_repo_root(tmp_path):
    """Run the CLAUDE.md DDL command as documented (cwd = repo root), with only the output path redirected.

    ``py-o3`` is ``cli:main`` (checked above), so this runs ``src/cli.py`` with the same arguments.
    """
    commands = _DDL_CMD_RE.findall((ROOT / "CLAUDE.md").read_text(encoding="utf-8"))
    assert len(commands) == 1, commands
    args = shlex.split(commands[0])
    out = tmp_path / "o3.sql"
    args[args.index("-o") + 1] = str(out)
    result = subprocess.run([sys.executable, str(ROOT / "src" / "cli.py"), *args], cwd=ROOT, capture_output=True,
                            text=True, timeout=300)
    assert result.returncode == 0, result.stderr
    ddl = out.read_text(encoding="utf-8")
    assert "CREATE TABLE StandardValuesLookup" in ddl
    assert "CREATE TABLE PatientIdentifierHash" in ddl
    assert "CREATE TABLE O3SchemaVersion" in ddl
