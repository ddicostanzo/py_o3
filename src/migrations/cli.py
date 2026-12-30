"""``py-o3 migration-draft`` and ``py-o3 migrate``: draft a decisions file, and generate MSSQL migration scripts.

Messages name files, tables and columns only; they never print the contents of a decisions file.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

from api.workflow import canonical_build_flags
from migrations.decisions import DecisionsError, draft_decisions, load_decisions, write_decisions
from migrations.mssql_script import (
    MigrationScriptError,
    add_indexes_script,
    adopt_build_flags_script,
    lookup_refresh_script,
    migration_script,
)

RESOURCES_DIR = Path(__file__).resolve().parent.parent / "Resources"  # not the CWD: the package ships the defaults
DEFAULT_MIGRATIONS_DIR = RESOURCES_DIR / "migrations"
STEP_NAME = re.compile(r"\d{4}_.+\.json")  # NNNN_<from-stem>_to_<to-stem>.json; schemas and the README do not match
PSQL_MESSAGE = "PostgreSQL migrations are not supported yet"
INCLUDE_LOOKUP_DEPRECATED = ("Warning: --include-lookup is deprecated and ignored: StandardValuesLookup is always "
                             "included (every coded column references it)")


def _add_build_flags(p: argparse.ArgumentParser) -> None:
    p.add_argument("--phi-allowed", action="store_true", help="Build flag: PHI columns may be NOT NULL.")
    p.add_argument("--clean", action="store_true", help="Build flag: the schema was parsed with --clean.")
    p.add_argument("--include-lookup", action="store_true",
                   help="Deprecated, ignored: StandardValuesLookup is always included.")
    p.add_argument("--include-patient-hash", action="store_true", help="Build flag: PatientIdentifierHash was included.")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="py-o3", description="O3 schema migrations.")
    sub = parser.add_subparsers(dest="command", required=True)

    d = sub.add_parser("migration-draft", help="Write a draft decisions file for a schema pair.")
    d.add_argument("--from", dest="from_file", required=True, metavar="A.json", help="Path of the old O3 schema.")
    d.add_argument("--to", dest="to_file", required=True, metavar="B.json", help="Path of the new O3 schema.")
    d.add_argument("-o", "--output", required=True, help="Decisions file to write, NNNN_<from-stem>_to_<to-stem>.json.")
    _add_build_flags(d)

    m = sub.add_parser("migrate", help="Write one MSSQL migration script per step, starting at --from.")
    m.add_argument("--from", dest="from_file", metavar="BASENAME",
                   help="Basename of the schema file the database was built from.")
    m.add_argument("-o", "--output", required=True,
                   help="Directory for the scripts (a file with --adopt-build-flags, --refresh-lookup or --add-indexes).")
    m.add_argument("-s", "--server", choices=["mssql", "psql"], default="mssql", help="Target server (default: mssql).")
    m.add_argument("--migrations-dir", default=str(DEFAULT_MIGRATIONS_DIR), help="Directory of decisions files.")
    m.add_argument("--schemas-dir", default=str(RESOURCES_DIR), help="Directory of O3 schema files.")
    m.add_argument("--adopt-build-flags", action="store_true",
                   help="Write the one-off script that adds O3SchemaVersion.BuildFlags to an older database.")
    m.add_argument("--refresh-lookup", action="store_true",
                   help="Write a script that brings StandardValuesLookup up to date on a database built from --from "
                        "(no schema change, no O3SchemaVersion row).")
    m.add_argument("--add-indexes", action="store_true",
                   help="Write a script that adds the foreign key indexes to a database built from --from before the "
                        "DDL had them (no O3SchemaVersion row).")
    _add_build_flags(m)
    return parser


def _error(message: str) -> int:
    print(f"Error: {message}", file=sys.stderr)
    return 1


def _flags(args: argparse.Namespace) -> dict:
    return dict(phi_allowed=args.phi_allowed, clean=args.clean, include_lookup=args.include_lookup,
                include_patient_hash=args.include_patient_hash)


def _draft(args: argparse.Namespace) -> int:
    for path in (args.from_file, args.to_file):
        if not Path(path).is_file():
            return _error(f"schema file {Path(path).name} not found")
    out = Path(args.output)
    if out.exists():  # it may hold curated decisions
        return _error(f"{out.name} already exists; a draft does not overwrite it")
    try:
        decisions = draft_decisions(args.from_file, args.to_file, **_flags(args))
        out.parent.mkdir(parents=True, exist_ok=True)
        write_decisions(decisions, out)
    except (OSError, ValueError, KeyError, AttributeError, TypeError) as exc:
        return _error(f"cannot draft {Path(args.from_file).name} -> {Path(args.to_file).name}: {exc}")
    print(f"Draft decisions written to {args.output}")
    return 0


def _read_steps(migrations_dir: Path) -> tuple[list[tuple[Path, dict]], list[str]]:
    """The step files in filename order with their parsed JSON, and the problems found (unreadable file, broken chain)."""
    steps, problems = [], []
    for path in sorted(p for p in migrations_dir.iterdir() if p.is_file() and STEP_NAME.fullmatch(p.name)):
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            problems.append(f"{path.name}: cannot read decisions file: {exc}")
            continue
        sides = [data.get(side) if isinstance(data, dict) else None for side in ("from", "to")]
        names = [side.get("file") if isinstance(side, dict) else None for side in sides]
        if not all(isinstance(n, str) for n in names):
            problems.append(f"{path.name}: needs 'from' and 'to' schema file names")
            continue
        steps.append((path, data))
    for (prev, pd), (cur, cd) in zip(steps, steps[1:], strict=False):
        if cd["from"]["file"] != pd["to"]["file"]:
            problems.append(f"broken chain: {cur.name} starts at {cd['from']['file']}, but {prev.name} ends at {pd['to']['file']}")
    return steps, problems


def _same_version_script(args: argparse.Namespace, build_flags: str, out: Path) -> int:
    """Write the ``--refresh-lookup`` or ``--add-indexes`` script: for a database that stays at its schema version."""
    generate, what, failure = (
        (lookup_refresh_script, "StandardValuesLookup refresh", "refresh StandardValuesLookup from")
        if args.refresh_lookup else (add_indexes_script, "Foreign key index", "write the index script for"))
    base = args.from_file
    if not base or Path(base).name != base:
        return _error("--from must be the basename of a schema file")
    schema = Path(args.schemas_dir) / base
    if not schema.is_file():
        return _error(f"{base} is not a schema file in the schemas directory")
    try:
        text = generate(schema, build_flags)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(text, encoding="utf-8", newline="\n")
    except (OSError, ValueError, KeyError) as exc:
        return _error(f"cannot {failure} {base}: {exc}")
    print(f"{what} script written to {out}")
    return 0


def _migrate(args: argparse.Namespace) -> int:
    if args.server == "psql":
        return _error(PSQL_MESSAGE)
    build_flags = canonical_build_flags(**_flags(args))
    out = Path(args.output)

    single = [name for name, given in (("--refresh-lookup", args.refresh_lookup), ("--add-indexes", args.add_indexes),
                                       ("--adopt-build-flags", args.adopt_build_flags)) if given]
    if len(single) > 1:
        return _error(f"{' and '.join(single)} are separate scripts; give one")
    if args.refresh_lookup or args.add_indexes:
        return _same_version_script(args, build_flags, out)

    if args.adopt_build_flags:
        if args.from_file:
            return _error("--from does not apply with --adopt-build-flags")
        try:
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text(adopt_build_flags_script(build_flags), encoding="utf-8", newline="\n")
        except OSError as exc:
            return _error(str(exc))
        print(f"Adopt script written to {out}")
        return 0

    base = args.from_file
    if not base or Path(base).name != base:
        return _error("--from must be the basename of a schema file")
    migrations_dir, schemas_dir = Path(args.migrations_dir), Path(args.schemas_dir)
    if not migrations_dir.is_dir():
        return _error(f"migrations directory {migrations_dir.name} not found")

    steps, problems = _read_steps(migrations_dir)
    if problems:
        return _refuse(problems)
    if not steps:
        if not (schemas_dir / base).is_file():
            return _error(f"no migrations, and {base} is not a schema file in the schemas directory")
        print(f"{base}: the database is up to date (no migrations)")
        return 0
    start = next((i for i, (_, d) in enumerate(steps) if d["from"]["file"] == base), None)
    if start is None:
        if steps[-1][1]["to"]["file"] == base:
            print(f"{base}: the database is up to date")
            return 0
        return _error(f"{base} is neither the start of a migration step nor the last step's target")

    scripts = []  # every step is validated and generated before any file is written
    for path, data in steps[start:]:
        try:
            scripts.append((path.with_suffix(".sql").name,
                            migration_script(load_decisions(data, schemas_dir, **_flags(args)), build_flags,
                                             schemas_dir=schemas_dir)))
        except DecisionsError as exc:
            problems += [f"{path.name}: {p}" for p in exc.problems]
        # ValueError/KeyError: e.g. building a pinned schema's columns; _draft catches the same (#59)
        except (MigrationScriptError, ValueError, KeyError, AttributeError, TypeError) as exc:
            problems.append(f"{path.name}: {exc}")
    if problems:
        return _refuse(problems)

    try:
        out.mkdir(parents=True, exist_ok=True)
        for name, text in scripts:
            (out / name).write_text(text, encoding="utf-8", newline="\n")
    except OSError as exc:
        return _error(str(exc))
    for name, _ in scripts:
        print(f"Migration script written to {out / name}")
    return 0


def _refuse(problems: list[str]) -> int:
    print("Error: migration refused; no file written:", file=sys.stderr)
    for problem in problems:
        print(f"- {problem}", file=sys.stderr)
    return 1


def main(argv: list[str] | None = None) -> int:
    """
    Entry point for ``py-o3 migration-draft`` and ``py-o3 migrate``.

    Parameters
    ----------
    argv : list[str] | None
        Arguments starting with the subcommand; ``None`` reads ``sys.argv[1:]``.

    Returns
    -------
    int
        0 on success (or up to date), 1 when refused; a refusal writes nothing and explains on stderr.
    """
    args = _build_parser().parse_args(sys.argv[1:] if argv is None else argv)
    if args.include_lookup:
        print(INCLUDE_LOOKUP_DEPRECATED, file=sys.stderr)
    return _draft(args) if args.command == "migration-draft" else _migrate(args)


if __name__ == "__main__":
    sys.exit(main())
