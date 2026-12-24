"""``py-o3 load-aria``: load the Aria DWH cohort into O3 (spec docs/specs/2026-12-04-aria-load.md 4, 7, 8).

Flow: validate the options (``--run-id`` and ``--run-record`` go together and the id and the package version must pass
the run-record contract's rules; ``--report``, ``--run-record``, ``--private-report``, ``--mrn-file`` and the
``--exclusions`` file must be different files), read the MRN file, read and validate the override file
(``--exclusions``, or ``./aria_exclusions.json`` when it exists; exit 2 on any failure, before the private report is
claimed and before the preflight), claim the private report, run the preflight (exit 2 on failure), select the cohort, print the header (target O3 server and
database names, mode, full or partial run, cohort size with the excluded count), confirm on a terminal unless
``--yes``, run, print the summary and write the reports in this order: ``--report``, ``--run-record`` (the run record
the conductor reads: counts, fixed reasons and the report, no MRN), ``--private-report``. The run record is written
inline once ``run_load`` has returned, completed or aborted (an interrupt inside ``run_load`` is an aborted run), never
from a ``finally`` block or an exit callback: an interrupt before ``run_load`` returns leaves no record.

Exit codes: 0 the run completed (refusals are counted, not failures); 1 a fatal error mid-run (lost O3 connection,
DWH read failure, interrupt), an unexpected error, or a run in which no patient was committed and every patient read
was refused with an internal or a database error (at least one patient read; the reports are still written), or a
``--run-record`` file that could not be written (the other reports are still written); 2 usage, preflight or
confirmation failure (nothing written, so no run record).

stdout, stderr, the ``--report`` file and the ``--run-record`` file carry only counts, fixed reasons, table and column
names and allowed-input labels. MRNs appear only in the owner-only ``--private-report`` and in the ``--mrn-file`` and
``--exclusions`` inputs. An unexpected exception (also one from cohort selection) is reported by its class name only.
"""
from __future__ import annotations

import argparse
import contextlib
import importlib.metadata
import os
import re
import sys
from datetime import date
from pathlib import Path

from aria_load.dwh_reader import Cohort, DwhReader, DwhReadError
from aria_load.exclusions import DEFAULT_EXCLUSIONS_FILE, ExclusionsError, read_exclusions
from aria_load.o3_writer import O3Writer
from aria_load.preflight import PreflightError, run_preflight
from aria_load.report import write_private_report, write_report
from aria_load.rows import DEFAULT_PATIDS
from aria_load.run_record import build_run_record, start_clock, write_run_record
from aria_load.runner import DryRunWriter, run_load
from dicom_ingest.private_output import PrivateOutputError, open_private

EXIT_OK = 0
EXIT_FATAL = 1
EXIT_USAGE = 2

_ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
# The run-record contract's rules for ``run_id`` and ``tool.version`` (tests/contracts/run_record.py, vendored into the
# tests only): ASCII patterns matched whole (``fullmatch``: a trailing newline fails), plus the run id's two extra rules.
_RUN_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", re.ASCII)
_VERSION_RE = re.compile(r"[0-9A-Za-z][0-9A-Za-z.+_-]{0,63}", re.ASCII)
_DEVICE_NAMES = frozenset({"CON", "PRN", "AUX", "NUL"} | {f"COM{n}" for n in range(1, 10)}
                          | {f"LPT{n}" for n in range(1, 10)})
INVALID_ARGUMENTS = "Error: invalid arguments (see --help)"
SAME_FILE = "Error: {a} and {b} must be different files"
NOT_A_PATH = "Error: {flag} is not a valid file path"
DEFAULT_EXCLUSIONS_LABEL = f"the default exclusions file (./{DEFAULT_EXCLUSIONS_FILE})"  # no --exclusions was given
ALL_FAILED = "Error: every patient was refused with an internal or database error"
RUN_ID_PAIRING = "Error: --run-id and --run-record must be given together"
BAD_RUN_ID = ("Error: --run-id must be 1 to 64 letters, digits, '.', '_' or '-', start with a letter or digit, "
              "not end with '.' and not be a Windows device name")
BAD_VERSION = "Error: the py-o3 package version is missing or not valid for the run record"
RUN_RECORD_FOLDER = "Error: the --run-record folder does not exist or the path is a folder"
RUN_RECORD_FAILED = "Error: cannot write the --run-record file ({error_class})"
PRIVATE_REFUSAL = ("Error: cannot make the --private-report file readable by its owner only; "
                   "nothing was written to it")


class _QuietArgumentParser(argparse.ArgumentParser):
    """Argument errors print a fixed message: argparse would echo the arguments (paths, MRN file names)."""

    def error(self, message: str):  # noqa: ARG002 - the message quotes user arguments
        self.exit(EXIT_USAGE, f"{INVALID_ARGUMENTS}\n")


def _positive_int(text: str) -> int:
    try:
        value = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError("not an integer") from None
    if value < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return value


def _iso_date(text: str) -> date:
    if not _ISO_DATE.match(text):
        raise argparse.ArgumentTypeError("not YYYY-MM-DD")
    try:
        return date.fromisoformat(text)
    except ValueError:
        raise argparse.ArgumentTypeError("not a date") from None


def build_parser() -> argparse.ArgumentParser:
    """Build the ``load-aria`` argument parser.

    Returns
    -------
    argparse.ArgumentParser
        The parser; an invalid argument exits 2 with a fixed message that does not echo the argument.
    """
    p = _QuietArgumentParser(
        prog="py-o3 load-aria",
        description="Load Varian Aria data-warehouse patients, courses and treated plans into the O3 database "
                    "(idempotent; never deletes). Run it before ingest-dicom.",
    )
    p.add_argument("--mrn-file", metavar="PATH", help="Load only the MRNs in this file, one per line.")
    p.add_argument("--exclusions", metavar="PATH",
                   help="Owner-only JSON of MRNs to exclude and include (PHI file; default: ./aria_exclusions.json "
                        "when it exists).")
    p.add_argument("--limit", type=_positive_int, metavar="N", help="Load only the first N loadable patients (after exclusion).")
    p.add_argument("--since", type=_iso_date, metavar="YYYY-MM-DD",
                   help="Best effort: patients with a delivered record or a DWH change on or after DATE minus 7 days.")
    p.add_argument("--dry-run", action="store_true",
                   help="Read, map and check required values; never open an O3 connection or write.")
    p.add_argument("--report", metavar="PATH", help="Write the run report as JSON (counts and labels only).")
    p.add_argument("--run-id", metavar="ID",
                   help="The run id for --run-record (1 to 64 letters, digits, '.', '_' or '-'); given with it.")
    p.add_argument("--run-record", metavar="PATH",
                   help="Write the run record for the conductor as JSON (counts and fixed labels only); "
                        "given with --run-id.")
    p.add_argument("--private-report", metavar="PATH",
                   help="Write an owner-only CSV of refused patients (MRN and reason; PHI file).")
    p.add_argument("--patids", default=DEFAULT_PATIDS, metavar="TEXT",
                   help="The Patient.PatIDS value (default: Aria).")
    p.add_argument("--yes", action="store_true", help="Skip the confirmation before writing.")
    return p


def _valid_run_id(text: str) -> bool:
    """True when ``text`` passes the run-record contract's ``run_id`` rule.

    Parameters
    ----------
    text : str
        The ``--run-id`` value.

    Returns
    -------
    bool
        True for 1 to 64 ASCII letters, digits, ``.``, ``_`` or ``-`` that start with a letter or digit, do not end
        with ``.`` and whose part before the first ``.`` is not a Windows device name (``CON``, ``NUL``, ``COM1``...).
    """
    return (_RUN_ID_RE.fullmatch(text) is not None and not text.endswith(".")
            and text.split(".", 1)[0].upper() not in _DEVICE_NAMES)


def _valid_version(text: object) -> bool:
    """True when ``text`` is a string that passes the run-record contract's ``tool.version`` rule.

    Parameters
    ----------
    text : object
        The installed package version.

    Returns
    -------
    bool
        True for 1 to 64 ASCII letters, digits, ``.``, ``+``, ``_`` or ``-`` that start with a letter or digit.
    """
    return isinstance(text, str) and _VERSION_RE.fullmatch(text) is not None


def _package_version() -> str | None:
    """The installed ``py-o3`` version when it passes the contract's version rule, else None."""
    try:
        version = importlib.metadata.version("py-o3")
    except importlib.metadata.PackageNotFoundError:
        return None
    return version if _valid_version(version) else None


def _read_mrn_file(path: str) -> list[str] | None:
    """The non-blank, stripped lines of the MRN file, or None when it is unreadable or has none."""
    try:
        text = Path(path).read_text(encoding="utf-8-sig")
    except (OSError, UnicodeDecodeError):
        return None
    return [line.strip() for line in text.splitlines() if line.strip()] or None


def _resolved(path: str) -> str:
    try:
        return os.path.normcase(str(Path(path).resolve()))
    except (OSError, RuntimeError, ValueError):  # a symlink loop or an embedded NUL compares by its absolute spelling
        return os.path.normcase(os.path.abspath(path))


def _inode(path: str) -> int:
    return os.stat(path).st_ino


def _fingerprint(path: str) -> tuple[int, int, int, int]:
    st = os.stat(path)
    return st.st_dev, st.st_size, st.st_mtime_ns, st.st_ctime_ns


def _same_file(first: str, second: str) -> bool:
    """True when both paths name the same file: equal resolved forms, or both exist and are one file on disk.

    ``samefile`` is trusted only when both inode numbers are not 0. An SMB share can report inode 0 for every file;
    there two existing files count as one when device, size, modification and change times all match, so a hard link
    is still caught (a false match only refuses the run). An ``OSError`` or ``ValueError`` while comparing falls back
    to the resolved compare.
    """
    if _resolved(first) == _resolved(second):
        return True
    try:
        if os.path.exists(first) and os.path.exists(second):
            if _inode(first) != 0 and _inode(second) != 0:
                return os.path.samefile(first, second)
            return _fingerprint(first) == _fingerprint(second)
    except (OSError, ValueError):
        pass
    return False


def _effective_exclusions_path(explicit: str | None) -> str | None:
    """The explicit path, else the default file in the working directory when it exists (a dangling link counts), else None."""
    if explicit is not None:
        return explicit
    default = Path.cwd() / DEFAULT_EXCLUSIONS_FILE
    return str(default) if os.path.lexists(default) else None


def _first_collision(args: argparse.Namespace, exclusions_label: str = "--exclusions") -> tuple[str, str] | None:
    """The flag names of the first colliding pair, in the order of the flags report, run-record, private-report,
    mrn-file, exclusions: each flag against the ones after it (``args.exclusions`` is the effective path;
    ``exclusions_label`` names it, ``DEFAULT_EXCLUSIONS_LABEL`` when it is the default file)."""
    named = (("--report", args.report), ("--run-record", args.run_record), ("--private-report", args.private_report),
             ("--mrn-file", args.mrn_file), (exclusions_label, args.exclusions))
    given = [(flag, value) for flag, value in named if value]
    for i, (flag_a, value_a) in enumerate(given):
        for flag_b, value_b in given[i + 1:]:
            if _same_file(value_a, value_b):
                return flag_a, flag_b
    return None


def _cohort_line(cohort: Cohort, limited: bool) -> str:
    """The header cohort line: loaded patients, then the rule and the override-file exclusions (counts only).

    The exclusion counts cover every row the cohort query returned, so with ``--limit`` they reach past the N loaded
    patients; the line says so.
    """
    size = len(cohort.dim_patient_ids)
    summary = cohort.exclusion_summary
    by_rules = sum(summary.by_group.values())
    by_file = summary.overrides.get("exclude", 0)
    scope = ", counted before --limit" if limited else ""
    return (f"cohort: {size} patient{'' if size == 1 else 's'} "
            f"(excluded: {by_rules} by the rules, {by_file} by the override file{scope})")


def _header(args: argparse.Namespace, pre, cohort: Cohort, full_run: bool) -> list[str]:
    scope = "full cohort" if full_run else "partial (" + ", ".join(
        flag for flag, given in (("--mrn-file", args.mrn_file), ("--limit", args.limit),
                                 ("--since", args.since)) if given is not None) + ")"
    target = "none (dry run: no O3 connection)" if args.dry_run else f"{pre.o3_server} / {pre.o3_database}"
    settings = f"settings: Aura from {pre.aura_settings_source}"
    if not args.dry_run:
        settings += f", O3 from {pre.o3_settings_source}"
    return ["py-o3 load-aria",
            f"target O3 (server / database): {target}",
            settings,
            "mode: " + ("dry-run (nothing is written)" if args.dry_run else "write"),
            f"run: {scope}",
            _cohort_line(cohort, args.limit is not None)]


def _stdout_is_terminal() -> bool:
    return bool(getattr(sys.stdout, "isatty", lambda: False)())


def _confirmed() -> bool:
    """Ask on a terminal; False without one, on a decline, at end of input or on Ctrl-C.

    Both stdin and stdout must be a terminal: with stdout redirected the user would answer without having seen the
    header that names the target O3 database.
    """
    if not getattr(sys.stdin, "isatty", lambda: False)() or not _stdout_is_terminal():
        return False
    try:
        answer = input("Write to this O3 database? [y/N]: ")
    except (EOFError, KeyboardInterrupt):
        return False
    return answer.strip().lower() in ("y", "yes")


def _run(args: argparse.Namespace, outputs: contextlib.ExitStack) -> int:
    start = start_clock()  # started_at: before the first option check
    if (args.run_id is None) != (args.run_record is None):
        print(RUN_ID_PAIRING, file=sys.stderr)
        return EXIT_USAGE
    if args.run_id is not None and not _valid_run_id(args.run_id):  # the value is not echoed
        print(BAD_RUN_ID, file=sys.stderr)
        return EXIT_USAGE
    for flag, value in (("--report", args.report), ("--run-record", args.run_record),
                        ("--private-report", args.private_report), ("--exclusions", args.exclusions)):
        if value is not None and not value.strip():
            print(f"Error: {flag} needs a file path", file=sys.stderr)
            return EXIT_USAGE
    for flag, value in (("--report", args.report), ("--run-record", args.run_record),
                        ("--private-report", args.private_report), ("--mrn-file", args.mrn_file),
                        ("--exclusions", args.exclusions)):
        if value is not None and "\x00" in value:  # the path is not echoed: it may hold an MRN
            print(NOT_A_PATH.format(flag=flag), file=sys.stderr)
            return EXIT_USAGE
    exclusions_label = "--exclusions" if args.exclusions is not None else DEFAULT_EXCLUSIONS_LABEL
    args.exclusions = _effective_exclusions_path(args.exclusions)  # the default file joins the collision check
    # before the MRN file is read and before the private report is claimed
    collision = _first_collision(args, exclusions_label)
    if collision is not None:
        print(SAME_FILE.format(a=collision[0], b=collision[1]), file=sys.stderr)
        return EXIT_USAGE
    mrns = None
    if args.mrn_file is not None:
        mrns = _read_mrn_file(args.mrn_file)
        if mrns is None:
            print("Error: --mrn-file cannot be read or has no MRNs", file=sys.stderr)
            return EXIT_USAGE
    overrides = None
    if args.exclusions is not None:  # after the MRN file, before the report folder check and the private-report claim
        try:
            overrides = read_exclusions(args.exclusions)
        except ExclusionsError as exc:  # a fixed message: no path, no MRN
            print(f"Error: {exc}", file=sys.stderr)
            return EXIT_USAGE
    if args.report and (not Path(args.report).resolve().parent.is_dir() or Path(args.report).is_dir()):
        print("Error: the --report folder does not exist or the path is a folder", file=sys.stderr)
        return EXIT_USAGE
    if args.run_record and (not Path(args.run_record).resolve().parent.is_dir() or Path(args.run_record).is_dir()):
        print(RUN_RECORD_FOLDER, file=sys.stderr)
        return EXIT_USAGE
    tool_version = None
    if args.run_record is not None:  # resolved only for the record; before the private report is claimed
        tool_version = _package_version()
        if tool_version is None:
            print(BAD_VERSION, file=sys.stderr)
            return EXIT_USAGE
    private_fh = None
    if args.private_report:
        try:  # claimed before any write, emptied only when written: a later failure keeps an old file's content
            private_fh = outputs.enter_context(open_private(args.private_report, truncate=False))
        except (PrivateOutputError, OSError):
            print(PRIVATE_REFUSAL, file=sys.stderr)
            return EXIT_USAGE

    try:
        pre = run_preflight(dry_run=args.dry_run)
    except PreflightError as exc:
        print(f"Error: preflight failed: {exc}", file=sys.stderr)
        return EXIT_USAGE
    outputs.callback(pre.close)

    reader = DwhReader(pre.aura_connection)
    try:
        cohort = reader.select_cohort(
            limit=args.limit, since=args.since, mrns=mrns, rules=pre.patient_class_rules, overrides=overrides)
    except DwhReadError as exc:
        print(f"Error: cannot select the cohort: {exc}", file=sys.stderr)
        return EXIT_USAGE
    except Exception as exc:  # noqa: BLE001 - a classifier error must not echo a name or an MRN
        print(f"Error: cannot select the cohort ({type(exc).__name__})", file=sys.stderr)
        return EXIT_USAGE

    full_run = mrns is None and args.limit is None and args.since is None
    for line in _header(args, pre, cohort, full_run):
        print(line)
    if not args.dry_run and not args.yes and not _confirmed():
        print("Error: not confirmed (no terminal for the header and prompt and no --yes, or the answer was no); "
              "nothing was written",
              file=sys.stderr)
        return EXIT_USAGE

    writer = DryRunWriter(pre.schema) if args.dry_run else O3Writer(pre.o3_connection, pre.schema, pre.run_start)
    result = run_load(
        reader, writer, pre.maps, pre.schema, cohort, dry_run=args.dry_run, full_run=full_run,
        run_start=pre.run_start, patids=args.patids,
        orphan_connection=None if args.dry_run else pre.o3_connection, emit=print)
    report = result.report
    for line in report.summary_lines():
        print(line)

    code = EXIT_FATAL if report.aborted else EXIT_OK
    if (report.patients_read and not report.patients_committed
            and report.internal_errors + report.database_errors == report.patients_read):
        print(ALL_FAILED, file=sys.stderr)  # the reports below are still written
        code = EXIT_FATAL
    if args.report:
        try:
            write_report(args.report, report)
        except OSError as exc:
            print(f"Error: cannot write the --report file ({type(exc).__name__})", file=sys.stderr)
            code = EXIT_FATAL
    if args.run_record:  # inline, after run_load returned: never from a finally block or an exit callback
        try:
            write_run_record(args.run_record, build_run_record(args.run_id, tool_version, report, start))
        except Exception as exc:  # noqa: BLE001 - class name only: an OSError message carries the path
            print(RUN_RECORD_FAILED.format(error_class=type(exc).__name__), file=sys.stderr)
            code = EXIT_FATAL
    if private_fh is not None:
        try:
            write_private_report(private_fh, result.refused, result.skipped, result.no_longer_approved,
                                 result.excluded, result.excluded_in_o3)
        except OSError as exc:
            print(f"Error: cannot write the --private-report file ({type(exc).__name__})", file=sys.stderr)
            code = EXIT_FATAL
    if report.aborted:
        print(f"Error: run aborted: {report.aborted}", file=sys.stderr)
    return code


def main(argv: list[str] | None = None) -> int:
    """Entry point for ``py-o3 load-aria``; never lets a traceback or exception message reach stderr.

    Parameters
    ----------
    argv : list[str], optional
        Arguments after ``load-aria``; ``sys.argv[1:]`` when None.

    Returns
    -------
    int
        0 the run completed, 1 a fatal error, no patient committed with every refusal an internal or database error, or
        a run record that could not be written (the reports are still written), 2 usage or preflight failure.
    """
    args = build_parser().parse_args(argv)
    try:
        with contextlib.ExitStack() as outputs:
            return _run(args, outputs)
    except KeyboardInterrupt:
        print("Error: interrupted", file=sys.stderr)
        return EXIT_FATAL
    except Exception as exc:  # noqa: BLE001 - the message may hold a value
        print(f"Error: load-aria failed ({type(exc).__name__})", file=sys.stderr)
        return EXIT_FATAL


if __name__ == "__main__":
    pass
