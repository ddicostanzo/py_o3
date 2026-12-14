"""Count how the load-aria patient classifier (#162) sorts every DWH.DimPatient row: the parity check against the
source-database run.

    uv run python scripts/patient_class_counts.py [--rules PATH] [--private-csv PATH] [--batch N]

Opens the ``AURA_*`` connection the way ``load-aria`` does (read-only use), runs ONE parameterless ``SELECT`` over
``DWH.DimPatient`` (``DimPatientID``, ``PatientId``, ``PatientLastName``, ``PatientFirstName``, ``PatientType``,
``HstryUserName``), fetches it in batches, runs ``aria_load.patient_class.classify`` with the committed rules
(``--rules``, default the shipped ``patient_class_rules.json``) and prints counts only. No other statement is
executed and nothing is written to the DWH.

Clinical activity is assumed true for every row (spec decisions 6 and 15), and the DWH has no record creator
(``HstryUserName``, the last modifier, stands in for it). R11 and R12 counts are therefore expected to differ from the
source-database run: many valid MRNs have no Rad Onc activity.

Output (stdout)::

    rules_version: <version string of the rules file>
    total: N
    group <real|qa|archived|unsure>: N       every group, in the fixed order
    rule <R0 ... R15|unsure>: N              every rule label, in rule order, zeros included

What is never printed: an ID, an MRN, a name, a path, an argument or an exception message.

``--private-csv PATH`` also writes an owner-only file (``open_private``) with the header ``DimPatientID,group,rule``
and one row per patient: no MRN and no name column. A partly written file is left behind when the run fails after
the file was opened.

Exit 0: counted. 2: bad arguments or any other error (fixed text on stderr naming only the exception class).
"""

import argparse
import contextlib
import csv
import sys
from collections.abc import Callable
from typing import Any

from aria_load.patient_class import (
    DEFAULT_RULES_PATH,
    GROUPS,
    RULE_LABELS,
    PatientRecord,
    classify,
    load_patient_class_rules,
)
from dicom_ingest.private_output import open_private
from helpers.enums import ServerToConnect
from sql.connection.mssql import MSSQLConnection

DEFAULT_BATCH = 5000
CSV_COLUMNS = ("DimPatientID", "group", "rule")
# The only statement this script executes. Parameterless; the DWH schema is fixed text, not an input.
QUERY = (
    "SELECT DimPatientID, PatientId, PatientLastName, PatientFirstName, PatientType, HstryUserName\n"
    "FROM DWH.DimPatient"
)


class BadArguments(Exception):
    """A command line argparse rejected; its message is never printed (it can quote a path)."""


class _QuietParser(argparse.ArgumentParser):
    """An argument parser whose errors raise ``BadArguments`` instead of echoing the offending argument."""

    def error(self, message: str):  # noqa: ARG002 - the message quotes user arguments
        raise BadArguments


def _positive_int(text: str) -> int:
    try:
        value = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError("not an integer") from None
    if value < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return value


def _text(value: Any) -> str | None:
    return None if value is None else str(value)


def _record(row: Any) -> PatientRecord:
    return PatientRecord(
        dim_patient_id=int(row[0]),
        patient_id=_text(row[1]),
        last_name=_text(row[2]),
        first_name=_text(row[3]),
        patient_type=_text(row[4]),
        hstry_user_name=_text(row[5]),
    )


def _open_aura() -> Any:
    """The read-only DWH connection, opened the way ``load-aria`` opens it (``AURA_*`` keys of the ``.env``)."""
    return MSSQLConnection.create_connection(ServerToConnect.Aura).connection()


def count_patients(connection: Any, rules: Any, batch: int, csv_writer: Any = None) -> tuple[int, dict, dict]:
    """Classify every ``DimPatient`` row with one ``SELECT``, fetched ``batch`` rows at a time.

    Parameters
    ----------
    connection : Any
        An open DB-API connection (autocommit off: the read transaction is rolled back at the end).
    rules : PatientClassRules
        The loaded rules.
    batch : int
        Rows per ``fetchmany``.
    csv_writer : csv.writer, optional
        When given, receives one ``[DimPatientID, group, rule]`` row per patient.

    Returns
    -------
    tuple[int, dict[str, int], dict[str, int]]
        The total, the count per group and the count per rule label (every group and label present, zeros included).
    """
    by_group = dict.fromkeys(GROUPS, 0)
    by_rule = dict.fromkeys(RULE_LABELS, 0)
    total = 0
    cursor = connection.cursor()
    try:
        cursor.execute(QUERY)
        while True:
            rows = cursor.fetchmany(batch)
            if not rows:
                break
            for row in rows:
                record = _record(row)
                result = classify(record, rules)
                total += 1
                by_group[result.group] += 1
                by_rule[result.rule] += 1
                if csv_writer is not None:
                    csv_writer.writerow([record.dim_patient_id, result.group, result.rule])
    finally:
        # closing must not hide the result or the first error
        with contextlib.suppress(Exception):
            cursor.close()
        with contextlib.suppress(Exception):
            connection.rollback()  # ends the read transaction; nothing was written
    return total, by_group, by_rule


def main(argv: list[str] | None = None, connect: Callable[[], Any] | None = None) -> int:
    """Run the script: classify every ``DimPatient`` row and print the counts.

    Parameters
    ----------
    argv : list[str] or None, optional
        Command line arguments; ``sys.argv[1:]`` when None.
    connect : Callable[[], Any], optional
        Returns an open DB-API connection (a test seam); the ``AURA_*`` connection when None.

    Returns
    -------
    int
        0 when counted; 2 on bad arguments or any other error (stderr names only the exception class).
    """
    parser = _QuietParser(description="Counts of the load-aria patient classifier over every DWH.DimPatient row. "
                                      "Clinical activity is assumed true for every row (spec decisions 6 and 15).")
    parser.add_argument("--rules", metavar="PATH", default=str(DEFAULT_RULES_PATH),
                        help="patient class rules JSON (default: the shipped patient_class_rules.json)")
    parser.add_argument("--private-csv", metavar="PATH", default=None,
                        help="also write an owner-only CSV of DimPatientID, group, rule (no MRN, no name)")
    parser.add_argument("--batch", metavar="N", type=_positive_int, default=DEFAULT_BATCH,
                        help=f"rows per fetch (default {DEFAULT_BATCH})")
    try:
        args = parser.parse_args(argv)
    except BadArguments:
        print("Error: bad arguments (see --help)", file=sys.stderr)
        return 2
    label = None
    connection = None
    handle = None
    try:
        rules = load_patient_class_rules(args.rules)
        writer = None
        if args.private_csv is not None:
            handle = open_private(args.private_csv)
            writer = csv.writer(handle, lineterminator="\n")
            writer.writerow(CSV_COLUMNS)
        connection = (connect or _open_aura)()
        total, by_group, by_rule = count_patients(connection, rules, args.batch, writer)
        lines = [f"rules_version: {rules.rules_version}", f"total: {total}"]
        lines += [f"group {group}: {n}" for group, n in by_group.items()]
        lines += [f"rule {rule}: {n}" for rule, n in by_rule.items()]
        if handle is not None:  # closed here so a failed final flush exits 2 instead of leaving a short CSV silently
            closing, handle = handle, None
            closing.close()
    except Exception as exc:  # noqa: BLE001 - the message could quote a name, an ID, a path or the connection string
        label = type(exc).__name__
    finally:
        if handle is not None:
            with contextlib.suppress(Exception):
                handle.close()
        if connection is not None:
            with contextlib.suppress(Exception):
                connection.close()
    if label is not None:
        print(f"Error: counting failed ({label})", file=sys.stderr)
        return 2
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main())
