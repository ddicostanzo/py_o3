"""Docs drift (#50): the commands AGENTS.md and README document must exist and run from the repo root."""
import ast
import re
import shlex
import subprocess
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
_DOCS = ("AGENTS.md", "README.md")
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
    assert tomllib.loads(pyproject)["project"]["scripts"]["py-o3"] == "cli:main"


def test_main_py_is_gone_and_not_documented():
    assert not (ROOT / "src" / "main.py").exists()
    assert "src/main.py" not in _docs_text()


def test_documented_ddl_command_runs_from_repo_root(tmp_path):
    """Run the AGENTS.md DDL command as documented (cwd = repo root), with only the output path redirected.

    ``py-o3`` is ``cli:main`` (checked above), so this runs ``src/cli.py`` with the same arguments.
    """
    commands = _DDL_CMD_RE.findall((ROOT / "AGENTS.md").read_text(encoding="utf-8"))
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
    report_module = _load_aria_module("aria_load.report")
    preflight = _load_aria_module("aria_load.preflight")

    def placeholders(text: str) -> str:
        return (text.replace("{table}", "<Table>").replace("{column}", "<Column>")
                .replace("{error_class}", "<ClassName>").replace("{detail}", "<file>")
                .replace("{group}", "<group>").replace("{rule}", "<rule>"))

    reasons = [placeholders(v) for k, v in vars(writer).items() if k.startswith(("REFUSAL_", "SKIP_"))]
    reasons += [placeholders(getattr(runner, name))
                for name in ("REFUSAL_INTERNAL", "REFUSAL_AMBIGUOUS_SOURCE", "NO_LONGER_APPROVED_REASON",
                             "ABORT_O3", "ABORT_READ", "ABORT_INTERNAL")]
    # The patient exclusion reasons of the private report (#162).
    reasons += [placeholders(getattr(report_module, name))
                for name in ("EXCLUDED_REASON", "EXCLUDED_OVERRIDE_REASON", "EXCLUDED_OVERRIDE_AND_RULE_REASON",
                             "EXCLUDED_IN_O3_REASON")]
    # The prescription skip reasons are built by rows.py (they equal rules.SKIP_*).
    reasons += [placeholders(v) for k, v in vars(rows_module).items() if k.startswith("SKIP_")]
    messages = [placeholders(v) for k, v in vars(preflight).items() if k.startswith("MSG_") and k != "MSG_CLOCK"]
    assert len(reasons) == 27 and len(messages) == 14, (reasons, messages)
    section = _readme_load_aria()
    rows = [line for line in section.splitlines() if line.startswith("| ")]
    missing = sorted(text for text in reasons + messages if not any(f"`{text}`" in row for row in rows))
    assert not missing, f"README 'Load Aria data into O3' tables miss: {missing}"


def _readme_code_lines() -> set[str]:
    """Every line of a fenced code block in the README load-aria section."""
    blocks = re.findall(r"^```[a-z]*\n(.*?)^```", _readme_load_aria(), re.MULTILINE | re.DOTALL)
    return {line.strip() for block in blocks for line in block.splitlines()}


def test_readme_owner_only_commands_equal_the_tested_constants():
    """The README icacls and chmod lines are the ones tests/owner_only_commands.py runs (#162).

    The cmd.exe form is the constant with the file name filled in; the PowerShell form is the same line with the
    ``%USERNAME%`` variable written as ``${env:USERNAME}``.
    """
    sys.path.insert(0, str(ROOT / "tests"))
    try:
        constants = __import__("owner_only_commands", fromlist=["_"])
    finally:
        sys.path.remove(str(ROOT / "tests"))
    lines = _readme_code_lines()
    name = "aria_exclusions.json"
    expected = [template.format(file=name) for template in constants.WINDOWS_COMMANDS + constants.POSIX_COMMANDS]
    expected += [template.format(file=name).replace("%USERNAME%", "${env:USERNAME}")
                 for template in constants.WINDOWS_COMMANDS]
    expected = list(dict.fromkeys(expected))  # the /reset line has no user variable: the same in both shells
    assert len(expected) == 6, expected
    missing = [line for line in expected if line not in lines]
    assert not missing, f"README code blocks miss: {missing}"
    stray = sorted(line for line in lines if line.startswith(("icacls ", "chmod ")) and line not in expected)
    assert not stray, f"README owner-only commands that the tests do not run: {stray}"


def test_readme_has_the_section_the_not_owner_only_message_names():
    """MSG_NOT_OWNER_ONLY points to a README section; a heading with that title must exist (#162)."""
    exclusions = _load_aria_module("aria_load.exclusions")
    named = re.search(r"\(section on ([^)]+)\)", exclusions.MSG_NOT_OWNER_ONLY)
    assert named, exclusions.MSG_NOT_OWNER_ONLY
    headings = re.findall(r"^### (.+)$", _readme_load_aria(), re.MULTILINE)
    assert named.group(1).casefold() in [heading.casefold() for heading in headings], (named.group(1), headings)


def test_readme_lists_every_exclusions_file_error_message():
    """Each distinct --exclusions refusal text is in a README table row (#162); the four causes stay distinct."""
    exclusions = _load_aria_module("aria_load.exclusions")
    messages = [v for k, v in vars(exclusions).items() if k.startswith("MSG_")]
    assert len(messages) == 4 and len(set(messages)) == 4, messages
    rows = [line for line in _readme_load_aria().splitlines() if line.startswith("| ")]
    missing = [text for text in messages if not any(f"`{text}`" in row for row in rows)]
    assert not missing, f"README 'Load Aria data into O3' tables miss: {missing}"


# --- Connection settings docs (rt-warehouse #11): environment variables, precedence, Integrated auth ---------------

def _flat(text: str) -> str:
    """The text with block-quote markers removed and every run of whitespace (including line wraps) collapsed."""
    return " ".join(re.sub(r"^>\s?", "", text, flags=re.MULTILINE).split())


def _readme_section(heading: str) -> str:
    """The README text under a level-2 ``## <heading>``, up to the next level-2 heading, whitespace collapsed."""
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    match = re.search(rf"^## {re.escape(heading)}\n(.*?)(?=^## |\Z)", readme, re.MULTILINE | re.DOTALL)
    assert match, f"README.md lost its '{heading}' section"
    return match.group(1)


def _agents_connectivity() -> str:
    """The AGENTS.md "Database Connectivity" bullets, up to the next heading, whitespace collapsed."""
    agents = (ROOT / "AGENTS.md").read_text(encoding="utf-8")
    match = re.search(r"^### Database Connectivity\n(.*?)(?=^#)", agents, re.MULTILINE | re.DOTALL)
    assert match, "AGENTS.md lost its 'Database Connectivity' section"
    return _flat(match.group(1))


def _mssql_module():
    return _load_aria_module("sql.connection.mssql")


def _settings_switch_text() -> str:
    """``PY_O3_SETTINGS=environment``, built from the constants ``create_connection`` reads."""
    mssql = _mssql_module()
    return f"{mssql._SETTINGS_SWITCH}={mssql._SETTINGS_SWITCH_VALUE}"


def test_settings_switch_is_the_documented_name_and_value():
    """The names the docs pin below are the ones the code reads."""
    mssql = _mssql_module()
    assert (mssql._SETTINGS_SWITCH, mssql._SETTINGS_SWITCH_VALUE) == ("PY_O3_SETTINGS", "environment")
    assert (mssql.SOURCE_ENVIRONMENT, mssql.SOURCE_DOTENV) == ("environment", ".env")


def test_readme_environment_setup_documents_the_precedence_rule():
    text = _flat(_readme_section("Environment setup"))
    mssql = _mssql_module()
    # Per prefix: any variable that starts with the prefix switches the whole prefix to the environment.
    assert "Each prefix is read from one source" in text
    assert "when any environment variable starts with `O3_`" in text
    assert "`AURA_`" in text
    assert "the environment wins entirely" in text
    assert "never mixed" in text
    assert "the prefix match is case-sensitive" in text.lower()
    assert "Windows upper-cases environment variable names" in text
    assert f"`{mssql.SOURCE_DOTENV}` is read only when a prefix has no variable in the {mssql.SOURCE_ENVIRONMENT}" in text
    # The environment-only switch.
    assert f"`{_settings_switch_text()}`" in text
    assert "`.env` is never read" in text
    assert "Any other value is an error" in text
    assert "fails closed" in text


def test_readme_documents_literal_environment_values_and_the_empty_value_rules():
    text = _flat(_readme_section("Environment setup"))
    assert "Environment values are literal: no quote stripping, no comment handling and no `${VAR}` expansion" in text
    assert "An empty required variable (`O3_SERVER=`) is refused" in text
    assert "An empty optional variable (`O3_ENCRYPT=`, `O3_TRUSTSERVERCERTIFICATE=`) counts as unset" in text
    assert "so the default applies" in text
    assert "`.env` is unchanged" in text
    assert "`O3_SERVER=` in `.env` is still a value" in text
    assert "a bare `O3_SERVER` line is refused" in text
    assert "(`O3_PASSWORD` is the same, but only with `AUTH=SQL`.)" in text
    # The error is a ConfigError that names the key and the source, never a value.
    assert "`ConfigError`" in text
    assert "never a value" in text


def test_readme_key_table_says_userid_and_password_are_not_required_under_integrated():
    section = _readme_section("Environment setup")
    rows = {re.match(r"\| `(\w+)`", line).group(1): line for line in section.splitlines()
            if re.match(r"\| `\w+` \|", line)}
    assert {"AUTH", "USERID", "PASSWORD"} <= set(rows), sorted(rows)
    for key in ("USERID", "PASSWORD"):
        assert "`AUTH=SQL`" in rows[key], rows[key]
        assert "not required under `INTEGRATED`" in rows[key], rows[key]
    for key in ("DRIVER", "SERVER", "DATABASE", "SCHEMA", "AUTH"):
        assert "| yes |" in rows[key], rows[key]
    text = _flat(section)
    assert "needs a value even under" not in text
    assert "placeholder" not in text.lower()
    assert "refused, even under Integrated auth" not in text


def test_documented_integrated_auth_needs_no_userid_or_password():
    """The README says USERID and PASSWORD are not required under INTEGRATED; the code agrees."""
    mssql = _mssql_module()
    keys = {"DRIVER": "SYNTHETIC_DRIVER", "SERVER": "localhost", "DATABASE": "SYNTHETIC_DB",
            "SCHEMA": "SYNTHETIC_SCHEMA", "AUTH": "INTEGRATED"}
    for extra in ({}, {"USERID": None, "PASSWORD": None}, {"USERID": "", "PASSWORD": ""}):
        assert mssql.MSSQLConnection({**keys, **extra}).authentication.value == "INTEGRATED"
    for source in (mssql.SOURCE_ENVIRONMENT, mssql.SOURCE_DOTENV):
        try:
            mssql.MSSQLConnection({**keys, "AUTH": "SQL"}, settings_source=source)
        except mssql.ConfigError as exc:
            assert "USERID" in str(exc), exc
        else:
            raise AssertionError("AUTH=SQL must still require USERID and PASSWORD")


def test_readme_documents_the_exact_prefix_change_for_dotenv_keys():
    text = _flat(_readme_section("Environment setup"))
    assert "matched by the exact prefix and the prefix is stripped by length" in text
    assert "`PRODO3_SERVER` (which only contains `O3`) used to be taken as `SERVER` and is now ignored" in text
    assert "it is now the key `SERVER_OLD`, which nothing reads" in text
    assert "`O3_SERVER_OLD` included, makes the environment the source for that prefix" in text
    assert "Upgrade note (rt-warehouse #11)" in _readme_section("Environment setup")


def test_documented_prefix_and_switch_scope_match_the_code(monkeypatch, tmp_path):
    """README/AGENTS.md: `O3_SERVER_OLD` is not read as SERVER from .env but selects the environment as the O3
    source; PY_O3_SETTINGS=environment applies to the connection being created (a dry run opens only Aura)."""
    mssql = _mssql_module()
    full = {"DRIVER": "SYNTHETIC_DRIVER", "SERVER": "localhost", "DATABASE": "SYNTHETIC_DB",
            "SCHEMA": "SYNTHETIC_SCHEMA", "AUTH": "INTEGRATED"}
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(mssql, "find_dotenv", lambda *a, **k: "")
    # .env: O3_SERVER_OLD becomes SERVER_OLD, so it never stands in for SERVER.
    lines = [f"O3_{k}={v}" for k, v in full.items() if k != "SERVER"] + ["O3_SERVER_OLD=SYNTHETIC_OLD"]
    (tmp_path / ".env").write_text("\n".join(lines) + "\n", encoding="utf-8")
    try:
        mssql.MSSQLConnection.create_connection(mssql.ServerToConnect.O3)
    except mssql.ConfigError as exc:
        assert "SERVER" in str(exc) and "the .env file" in str(exc), exc
    else:
        raise AssertionError("O3_SERVER_OLD in .env must not be read as SERVER")
    # Environment: a lone O3_SERVER_OLD still selects the environment as the O3 source.
    monkeypatch.setenv("O3_SERVER_OLD", "SYNTHETIC_OLD")
    try:
        mssql.MSSQLConnection.create_connection(mssql.ServerToConnect.O3)
    except mssql.ConfigError as exc:
        assert "the environment" in str(exc), exc
    else:
        raise AssertionError("O3_SERVER_OLD in the environment must select the environment as the O3 source")
    monkeypatch.delenv("O3_SERVER_OLD")
    # The switch: with only AURA_* set, Aura opens and O3 is refused naming its prefix.
    monkeypatch.setenv("PY_O3_SETTINGS", "environment")
    for key, value in full.items():
        monkeypatch.setenv(f"AURA_{key}", value)
    aura = mssql.MSSQLConnection.create_connection(mssql.ServerToConnect.Aura)
    assert aura.settings_source == mssql.SOURCE_ENVIRONMENT
    try:
        mssql.MSSQLConnection.create_connection(mssql.ServerToConnect.O3)
    except mssql.ConfigError as exc:
        assert "O3_" in str(exc), exc
    else:
        raise AssertionError("PY_O3_SETTINGS=environment must refuse O3 without O3_* variables")


def test_readme_says_ingest_dicom_uses_the_same_settings():
    """``ingest-dicom`` opens O3 through the same ``create_connection``, so the same sources apply."""
    assert "MSSQLConnection.create_connection(ServerToConnect.O3)" in (
        ROOT / "src" / "dicom_ingest" / "cli.py").read_text(encoding="utf-8")
    text = _flat(_readme_section("Environment setup"))
    assert "`ingest-dicom` and `load-aria` read their settings the same way" in text
    assert "`ingest-dicom` opens O3 with the `O3_*` settings, from the environment or `.env` as above" in text


def test_readme_documents_the_settings_header_line_and_the_preflight_text():
    """The README header line is what ``_header`` prints; the preflight rows say a setting error prints its text."""
    mssql = _mssql_module()
    cli = _load_aria_module("aria_load.cli")
    section = _flat(_readme_load_aria())
    from types import SimpleNamespace as NS
    cohort = NS(dim_patient_ids=[], exclusion_summary=NS(by_group={}, overrides={}))

    def header(dry_run: bool, aura: str, o3: str | None) -> list[str]:
        args = NS(dry_run=dry_run, mrn_file=None, limit=None, since=None)
        pre = NS(aura_settings_source=aura, o3_settings_source=o3, o3_server="localhost", o3_database="SYNTHETIC_DB")
        return cli._header(args, pre, cohort, True)

    env, dotenv = mssql.SOURCE_ENVIRONMENT, mssql.SOURCE_DOTENV
    for dry_run, aura, o3 in ((False, env, env), (False, dotenv, env), (True, dotenv, None)):
        line = header(dry_run, aura, o3)[2]
        assert line.startswith("settings: Aura from "), line
        assert f"`{line}`" in section, f"README header description misses {line!r}"
    assert "`settings: Aura from environment, O3 from environment`" in section
    assert "a dry run opens only Aura" in section
    assert "never a value" in section

    rows = [line for line in _readme_load_aria().splitlines() if line.startswith("| ")]
    preflight = _load_aria_module("aria_load.preflight")
    for message in (preflight.MSG_AURA, preflight.MSG_O3):
        template = message.replace("{error_class}", "<ClassName>")
        (row,) = [r for r in rows if f"`{template}`" in r]
        assert "`ConfigError`" in row, row
        assert "names the key and the source, never a value" in row, row


def test_readme_other_sections_name_both_settings_sources():
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    flat = _flat(readme)
    assert "Every command that connects to a database reads its settings from the environment or `.env`" in flat
    assert "the `AURA_*` settings (environment or `.env`)" in flat
    assert "the `O3_*` settings (environment or `.env`)" in flat


def test_agents_database_connectivity_documents_the_connection_settings():
    text = _agents_connectivity()
    mssql = _mssql_module()
    assert f"`{_settings_switch_text()}`" in text
    assert "the environment wins entirely" in text and "never mixed" in text
    assert "exact prefix" in text and "`PRODO3_SERVER`" in text
    assert "selects the environment as the O3 source" in text
    assert "for each connection the command opens" in text
    assert "environment values are literal" in text.lower()
    assert "an empty required variable is refused" in text.lower()
    assert "an empty optional variable counts as unset" in text.lower()
    assert "`USERID` and `PASSWORD` are required only when `AUTH` is `SQL`" in text
    assert "ConfigError" in text and "never a value" in text
    assert "`ingest-dicom`" in text and "`load-aria`" in text
    assert f"settings: Aura from {mssql.SOURCE_ENVIRONMENT}" in text
    assert "(all required)" not in text
    assert "placeholder" not in text.lower()
    assert "raises `ValueError`" not in text
    assert "`.env` file with prefixed keys" not in text


# ------------------------------------------------------------------ load-aria --run-id / --run-record (Part B)

def _readme_subsection(heading: str) -> str:
    """The text of a `### <heading>` subsection of the README load-aria section, up to the next heading."""
    match = re.search(rf"^### {re.escape(heading)}\n(.*?)(?=^#{{2,3}} )", _readme_load_aria() + "\n## end\n",
                      re.MULTILINE | re.DOTALL)
    assert match, f"README load-aria section lost its '{heading}' subsection"
    return match.group(1)


def test_readme_load_aria_usage_line_and_options_document_the_run_record_options():
    section = _readme_load_aria()
    usage = next(line for line in section.splitlines() if line.startswith("uv run py-o3 load-aria "))
    assert "[--run-id ID --run-record run-record.json]" in usage
    assert usage.index("[--report run.json]") < usage.index("--run-id") < usage.index("[--private-report")
    flat = _flat(section)
    assert re.search(r"^- `--run-id ID`:", section, re.MULTILINE)
    assert re.search(r"^- `--run-record PATH`:", section, re.MULTILINE)
    assert "Given together with `--run-record` or not at all; one without the other exits 2" in flat
    assert "1 to 64 ASCII letters, digits, `.`, `_` or `-`, starts with a letter or digit, does not end with `.`" in flat
    assert "is not a Windows device name" in flat
    assert "does not echo it" in flat
    assert "a different file from `--report`, `--private-report`, `--mrn-file` and the exclusions file" in flat
    assert "before the private report is claimed and before the preflight" in flat


def test_readme_exit_codes_cover_the_run_record():
    flat = _flat(_readme_subsection("Exit codes"))
    cli = _load_aria_module("aria_load.cli")
    assert cli.RUN_RECORD_FAILED.format(error_class="<ClassName>") in flat.replace("`", "")
    assert "the other reports are still written" in flat
    assert "so there is no run record" in flat
    assert "`--run-id` without `--run-record` (or the reverse)" in flat
    assert "`py-o3` version that is missing or not valid" in flat


def test_readme_run_record_section_documents_contents_timing_and_write_order():
    section = _readme_subsection("Run record")
    flat = _flat(section)
    record_module = _load_aria_module("aria_load.run_record")
    report_module = _load_aria_module("aria_load.report")
    cli = _load_aria_module("aria_load.cli")
    report = report_module.LoadReport(mode="dry-run", full_run=True, cohort_size=1)
    record = record_module.build_run_record("SYNTHETIC_run", "0.0.0", report, record_module.start_clock())
    for key in (*record, *record["counts"], *record["tool"]):
        assert f"`{key}`" in section, f"the Run record section does not name `{key}`"
    for word in ("`completed`", "`aborted`", "`aborted_reason`", "`refused`", "`skipped`", "`write`", "`dry-run`"):
        assert word in section
    assert "YYYY-MM-DDTHH:MM:SS.ffffffZ" in section and "monotonic" in flat
    assert "before the option checks" in flat and "The O3 server's clock is not used" in flat
    assert "the same dict as the `--report` file" in flat
    assert "no MRN, name, UID or free text" in flat
    assert "Test and QA exclusions, prescriptions no longer approved and orphans are not reasons" in flat
    assert "after the load returns, completed or aborted" in flat
    assert "`aborted_reason` `interrupted`" in flat and "exits 1" in flat
    assert "No record is written after a usage, preflight or confirmation failure (exit 2)" in flat
    assert "before the load returns (exit 1)" in flat
    assert "`--report`, then `--run-record`, then `--private-report`" in flat
    assert "still written when the `--report` write failed" in flat
    assert cli.RUN_RECORD_FAILED.format(error_class="<ClassName>") in flat.replace("`", "")
    assert "any exception, not only an I/O error" in flat
    assert "Without the two options nothing changes" in flat
    assert "temporary file in the same folder" in flat


def test_run_record_option_texts_stay_in_the_cli_module_docstring():
    doc = _load_aria_module("aria_load.cli").__doc__
    flat = " ".join(doc.split())
    assert "``--run-id`` and ``--run-record`` go together" in flat
    assert "``--report``, ``--run-record``, ``--private-report``" in flat
    assert "never from a ``finally`` block or an exit callback" in flat
    assert "``--run-record`` file that could not be written" in flat
    assert "so no run record" in flat


def test_readme_run_record_statements_match_the_writer_and_the_collision_check():
    """Review round of PR #276: what the README says about a failed record write and the collision check is true of
    the code (an existing target is kept; --run-record joins the "must be different files" check)."""
    text = _flat((ROOT / "README.md").read_text(encoding="utf-8"))
    assert "a failed write leaves no temporary file, and the path keeps what it held before" in text
    assert "neither the file nor the temporary one" not in text
    assert "`--report`, `--run-record`, `--private-report`, `--mrn-file` and the exclusions file" in text
    collision = _load_aria_module("aria_load.cli")._first_collision.__code__.co_consts
    assert "--run-record" in collision
