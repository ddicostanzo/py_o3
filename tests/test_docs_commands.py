"""Docs drift (#50): the commands CLAUDE.md and README document must exist and run from the repo root."""
import ast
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


def _readme_reason_table() -> str:
    """The README "Plan outcomes and reasons" section, up to the next heading."""
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    match = re.search(r"^### Plan outcomes and reasons\n(.*?)(?=^#)", readme, re.MULTILINE | re.DOTALL)
    assert match, "README.md lost its 'Plan outcomes and reasons' section"
    return match.group(1)


# ``_Refused`` arguments that are not a literal or a module constant, each checked by hand: ``refusal`` is the return
# value of ``pre_db_refusal``, which is always a ``REASON_*`` constant. A new entry needs the same check.
_KNOWN_DYNAMIC_REFUSALS = {"o3_writer.py:refusal"}


def _fixed_reasons() -> tuple[dict[str, str], set[str]]:
    """Every ingest reason defined in src/, and the ``_Refused`` arguments that could not be resolved.

    Reasons are module-level ``REASON_* = "..."`` constants and ``_Refused(...)`` arguments that are a string literal
    or a module-level string constant. Any other ``_Refused`` argument (a local name, an f-string) is returned as
    unresolved, so a new dynamic refusal cannot slip past the README table.
    """
    reasons, unresolved = {}, set()
    for path in sorted((ROOT / "src").rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        constants = {}
        for node in tree.body:
            if (isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant)
                    and isinstance(node.value.value, str)):
                for target in node.targets:
                    if isinstance(target, ast.Name):
                        constants[target.id] = node.value.value
                        if target.id.startswith("REASON_"):
                            reasons[f"{path.name}:{target.id}"] = node.value.value
        for node in ast.walk(tree):
            if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "_Refused"):
                continue
            arg = node.args[0] if node.args else None
            if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                reasons[f"{path.name}:_Refused({arg.value!r})"] = arg.value
            elif isinstance(arg, ast.Name) and arg.id in constants:
                reasons[f"{path.name}:_Refused({arg.id})"] = constants[arg.id]
            else:
                unresolved.add(f"{path.name}:{arg.id if isinstance(arg, ast.Name) else ast.dump(arg) if arg else ''}")
    return reasons, unresolved


def test_readme_lists_every_ingest_reason():
    """#54: the README reason table must name every fixed refusal and partial reason the ingest can report."""
    reasons, unresolved = _fixed_reasons()
    assert unresolved == _KNOWN_DYNAMIC_REFUSALS, f"_Refused arguments to check against the README by hand: {unresolved}"
    assert len(reasons) >= 16, sorted(reasons)  # 13 REASON_* constants + 3 writer refusals when this was written
    table = _readme_reason_table()
    rows = [line for line in table.splitlines() if line.startswith("| ")]
    missing = sorted(name for name, text in reasons.items() if not any(f"`{text}`" in row for row in rows))
    assert not missing, f"README 'Plan outcomes and reasons' table misses: {missing}"


def test_readme_snippet_paths_exist():
    """The README Python snippets run from the repo root, so every ``"src/..."`` path they name must exist there."""
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    blocks = re.findall(r"^```python\n(.*?)^```", readme, re.MULTILINE | re.DOTALL)
    paths = set(re.findall(r"\"((?:src|tests|scripts)/[^\"]+)\"", "".join(blocks)))
    assert paths, "expected the README snippets to name a schema file"
    missing = sorted(p for p in paths if not (ROOT / p).is_file())
    assert not missing, f"README snippet paths that do not exist from the repo root: {missing}"


def _readme_load_aria() -> str:
    """The README "Load Aria data into O3" section, up to the next level-2 heading."""
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    match = re.search(r"^## Load Aria data into O3\n(.*?)(?=^## )", readme, re.MULTILINE | re.DOTALL)
    assert match, "README.md lost its 'Load Aria data into O3' section"
    return match.group(1)


def _load_aria_module(name: str):
    sys.path.insert(0, str(ROOT / "src"))
    try:
        return __import__(name, fromlist=["_"])
    finally:
        sys.path.remove(str(ROOT / "src"))


def test_documented_load_aria_help_runs_and_names_every_documented_option():
    """The README documents `py-o3 load-aria`; its --help must run from the repo root and list each documented option."""
    section = _readme_load_aria()
    assert "uv run py-o3 load-aria" in section
    documented = set(re.findall(r"^- `(--[a-z-]+)", section, re.MULTILINE))
    assert documented, "expected the README to list the load-aria options"
    result = subprocess.run([sys.executable, str(ROOT / "src" / "cli.py"), "load-aria", "--help"], cwd=ROOT,
                            capture_output=True, text=True, timeout=300)
    assert result.returncode == 0, result.stderr
    assert "usage: py-o3 load-aria" in result.stdout
    missing = sorted(flag for flag in documented if flag not in result.stdout)
    assert not missing, f"documented options that --help does not list: {missing}"
    parser_flags = {opt for action in _load_aria_module("aria_load.cli").build_parser()._actions
                    for opt in action.option_strings if opt.startswith("--") and opt != "--help"}
    assert parser_flags == documented, f"README options differ from the parser: {sorted(parser_flags ^ documented)}"


def test_readme_documents_load_aria_dry_run_without_running_it():
    """--dry-run still reads the DWH, so it cannot run in a test; check that the README documents it."""
    section = _readme_load_aria()
    assert "--dry-run" in section
    assert re.search(r"^- `--dry-run`:.*", section, re.MULTILINE)
    assert "uv run py-o3 load-aria --dry-run" in section


def test_readme_lists_every_load_aria_reason_and_preflight_message():
    """The README refusal table names every fixed refusal, skip and abort text; the preflight table every message."""
    writer = _load_aria_module("aria_load.o3_writer")
    runner = _load_aria_module("aria_load.runner")
    rows_module = _load_aria_module("aria_load.rows")
    preflight = _load_aria_module("aria_load.preflight")

    def placeholders(text: str) -> str:
        return (text.replace("{table}", "<Table>").replace("{column}", "<Column>")
                .replace("{error_class}", "<ClassName>").replace("{detail}", "<file>"))

    reasons = [placeholders(v) for k, v in vars(writer).items() if k.startswith(("REFUSAL_", "SKIP_"))]
    reasons += [placeholders(getattr(runner, name))
                for name in ("REFUSAL_INTERNAL", "REFUSAL_AMBIGUOUS_SOURCE", "NO_LONGER_APPROVED_REASON",
                             "ABORT_O3", "ABORT_READ", "ABORT_INTERNAL")]
    # The six prescription skip reasons are built by rows.py (they equal rules.SKIP_*).
    reasons += [placeholders(v) for k, v in vars(rows_module).items() if k.startswith("SKIP_")]
    messages = [placeholders(v) for k, v in vars(preflight).items() if k.startswith("MSG_") and k != "MSG_CLOCK"]
    assert len(reasons) == 20 and len(messages) == 10, (reasons, messages)
    section = _readme_load_aria()
    rows = [line for line in section.splitlines() if line.startswith("| ")]
    missing = sorted(text for text in reasons + messages if not any(f"`{text}`" in row for row in rows))
    assert not missing, f"README 'Load Aria data into O3' tables miss: {missing}"
