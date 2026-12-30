"""``py-o3 ingest-dicom``: discover -> slots -> dose grid -> DVH -> metrics -> O3 writer, one plan at a time.

stdout, stderr and the log carry only plan ordinals, counts, template names and fixed reasons. Only the
optional ``--report`` CSV (RTPLAN directories) and ``--json-out`` file (ROI names, ROI numbers) hold PHI.
"""
from __future__ import annotations

import argparse
import contextlib
import csv
import dataclasses
import json
import logging
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import TextIO

import rt_dvh
from pydicom import dcmread
from rt_dvh import MetricParseError, parse_metric, read_dose_grid

import dicom_ingest
from dicom_ingest import coded_values, dvh, run_log, templates
from dicom_ingest.discover import DiscoveryError, discover
from dicom_ingest.models import PlanOutcome, PlanStatus
from dicom_ingest.o3_writer import O3Unreachable, O3Writer, pre_db_refusal, slot_failure_reason
from dicom_ingest.private_output import PrivateOutputError, open_private
from dicom_ingest.slots import assign_slots
from helpers.enums import ServerToConnect
from helpers.same_file import same_file
from sql import o3_probes

logger = logging.getLogger(__name__)

EXIT_REFUSED = 1  # at least one plan refused, nothing to ingest, or the --report file could not be completed
EXIT_ABORT = 2  # bad template, delivery map, folder, unusable O3 database, or an unexpected error: nothing ingested
SCHEMA_VERSION = 1
REPORT_HEADER = ["plan_ordinal", "rtplan_directory", "outcome", "reason"]
PRIVATE_OUTPUT_REFUSAL = ("Error: cannot make the --report/--json-out file readable by its owner only; "
                          "nothing was written to it")
SAME_OUTPUT = "Error: --report and --json-out must be different files"
UNLISTABLE_FOLDER = "Error: a folder in the input folder cannot be listed; nothing was ingested"
REPORT_INCOMPLETE = "Error: cannot write the --report file; it is incomplete, the ingest continues"


def refusal(message: str) -> str:
    """The line a run that aborts before writing prints for a fixed ``sql.o3_probes`` message."""
    return f"Error: {message}. Nothing was written"


class _QuietArgumentParser(argparse.ArgumentParser):
    """Argument errors print a fixed message: argparse would echo the arguments, which can be patient paths."""

    def error(self, message: str):  # noqa: ARG002 - the message quotes user arguments
        self.exit(2, "Error: invalid arguments (see --help)\n")


def build_parser() -> argparse.ArgumentParser:
    """Build the ``ingest-dicom`` argument parser."""
    p = _QuietArgumentParser(
        prog="py-o3 ingest-dicom",
        description="Ingest RTPLAN/RTSTRUCT/RTDOSE metadata and DVHs into the O3 database.",
    )
    p.add_argument("folder", help="DICOM_Transport or rt-dataprep folder.")
    p.add_argument("--template", required=True,
                   help="DVH template file stem (case-insensitive), e.g. 'Pelvis - Prostate'.")
    p.add_argument("--dry-run", action="store_true", help="Compute everything; never open a DB connection.")
    p.add_argument("--target", metavar="NAME", action="append", default=[],
                   help="Dry run only. Repeatable. ROI name (case and surrounding spaces ignored) to use as a "
                        "target when a plan's Rx dose references give no PTV/CTV/GTV target slot; the ROI must be "
                        "typed PTV, CTV or GTV. Never written to the database.")
    p.add_argument("--report", metavar="PATH", help="CSV of plan ordinal, RTPLAN directory, outcome, reason (PHI file).")
    p.add_argument("--json-out", metavar="PATH", help="Computed slots, statistics and metrics per plan (PHI file).")
    return p


def _validate_template(name: str) -> templates.Template:
    """Load the template and parse every group and target objective (raises ``TemplateError``/``MetricParseError``)."""
    template = templates.load_shipped_template(name)
    for objective in [o for g in template.groups for o in g.objectives] + [o for t in template.targets.values() for o in t]:
        parse_metric(objective)
    return template


# Exception classes that, raised from a frame of our own packages, mean a bug of ours rather than bad data.
# IndexError and KeyError are left out: numpy/dict lookups raise them from C code, so the innermost Python frame
# is our calling line even when the data's values caused them (an out-of-range histogram index, say).
_PROGRAMMING_ERRORS = (AttributeError, NameError, TypeError, AssertionError)
_OWN_PACKAGES = tuple(Path(m.__file__).resolve().parent for m in (dicom_ingest, rt_dvh))


def _is_own_bug(exc: BaseException) -> bool:
    """Whether ``exc`` is a programming-error class whose innermost frame is in ``dicom_ingest`` or ``rt_dvh``.

    A pydicom missing tag also raises ``AttributeError``, but from a pydicom frame: that is the data's fault and
    stays a per-slot skip. The same class raised in our own code is a bug, which must not pass as a skipped slot.
    """
    if not isinstance(exc, _PROGRAMMING_ERRORS) or exc.__traceback__ is None:
        return False
    tb = exc.__traceback__
    while tb.tb_next is not None:
        tb = tb.tb_next
    path = Path(tb.tb_frame.f_code.co_filename).resolve()
    return any(path.is_relative_to(own) for own in _OWN_PACKAGES)


def _compute_one(rtstruct, slot, grid, ref: str) -> dict:
    """One slot's DVH fields, or ``{"skip_reason": ...}`` when the data makes it raise.

    ``MetricParseError`` (a template error) and a bug in our own code (``_is_own_bug``) propagate: the CLI then
    refuses the plan by exception class name.
    """
    try:
        contours = dvh.read_roi_contours(rtstruct, slot.roi_number, ref)
        return dvh.compute_slot(contours, grid, slot.objectives, ref)
    except MetricParseError:  # a template error, not data: refuse the plan as before
        raise
    except Exception as exc:  # noqa: BLE001 - class name only; the message can quote PHI
        if _is_own_bug(exc):
            raise
        reason = slot_failure_reason(exc)
        logger.warning("%s: %s", ref, reason)
        return {"skip_reason": reason}


def _compute(dp, template: templates.Template, cli_targets: Sequence[str] = ()) -> list:
    """Dose grid and DVH for one discovered plan. Mutates ``dp.facts``; returns the slots.

    A slot whose contour read or DVH raises on its data is skipped with ``slot_failure_reason`` so the other
    slots still compute (#10); the writer then reports it like any other skipped slot, and refuses the plan when
    every slot failed that way (``pre_db_refusal``).
    """
    facts = dp.facts
    slots = assign_slots(template, facts, dp.dose_reference_rois, dp.nonempty_roi_numbers, cli_targets=cli_targets)
    grid = None
    if facts.rtdose_path is not None:
        res = read_dose_grid(facts.rtdose_path)
        grid = res.grid
        if grid is None:  # rejected grid: leave DicomDoseUID/DoseCalculationVoxelSize unchanged
            facts.skip_reasons.append(res.reason)
            facts.rtdose_uid = None
            facts.dose_pixel_spacing = None
            facts.dvh_status = "skipped"
    if grid is None or facts.dvh_status != "pending":
        return slots
    rtstruct = dcmread(facts.rtstruct_path)
    out = []
    for i, slot in enumerate(slots, start=1):
        ref = f"plan #{facts.plan_ordinal} {run_log.slot_ref(i, slot.roi_number)}"
        out.append(dataclasses.replace(slot, **_compute_one(rtstruct, slot, grid, ref)))
    facts.dvh_status = "ok"
    return out


def _dry_outcome(facts, slots) -> PlanOutcome:
    """The outcome ``O3Writer.write_plan`` would report if the DB matched the plan (same reasons, same order)."""
    refusal = pre_db_refusal(facts, slots)
    if refusal is not None:
        return PlanOutcome(PlanStatus.REFUSED, [refusal])
    reasons = list(facts.skip_reasons)
    if facts.structure_set is None:
        reasons.append("no structure set read")
    write_slots = [s for s in slots if s.skip_reason is None] if facts.dvh_status == "ok" else []
    if facts.dvh_status == "ok" and not write_slots:
        reasons.append("no DVH slots to write")
    elif facts.dvh_status == "ok":
        if len(write_slots) < len(slots):
            reasons.append(f"{len(slots) - len(write_slots)} slot(s) skipped")
    else:
        reasons.append("dvh not written")
    return PlanOutcome(PlanStatus.PARTIAL if reasons else PlanStatus.WRITTEN, reasons)


class _Report:
    """The ``--report`` CSV, one flushed row per plan as it finishes, so an interrupted run keeps the rows so far.

    An error while starting the file propagates (no plan is written yet). A later one is printed once and ends the
    report, not the ingest: plans may already be committed.
    """

    def __init__(self, fh: TextIO | None) -> None:
        self._fh = fh
        self.failed = False
        if fh is not None:
            fh.truncate(0)
            self._write(REPORT_HEADER)

    def _write(self, row: list) -> None:
        csv.writer(self._fh).writerow(row)
        self._fh.flush()

    def add(self, row: list) -> None:
        if self._fh is None or self.failed:
            return
        try:
            self._write(row)
        except OSError:  # the message can hold the path
            self.failed = True
            print(REPORT_INCOMPLETE, file=sys.stderr)
            with contextlib.suppress(OSError):  # closed here: a later close would raise on the unwritten row again
                self._fh.close()


def _run(args: argparse.Namespace) -> int:
    with contextlib.ExitStack() as outputs:
        return _run_with_outputs(args, outputs)


def _run_with_outputs(args: argparse.Namespace, outputs: contextlib.ExitStack) -> int:
    run_log.configure_pydicom()
    if args.target and not args.dry_run:
        print("Error: --target requires --dry-run", file=sys.stderr)
        return EXIT_ABORT
    if any(not t.strip() for t in args.target):
        print("Error: --target needs a non-empty ROI name", file=sys.stderr)
        return EXIT_ABORT
    try:
        template = _validate_template(args.template)
        machine_map = coded_values.load_delivery_device_map()
    except (templates.TemplateError, MetricParseError, coded_values.DeliveryDeviceMapError) as exc:
        print(f"Error: {exc}", file=sys.stderr)  # template/map content only, never DICOM data
        return EXIT_ABORT
    folder = Path(args.folder)
    if not folder.is_dir():
        print("Error: input folder is not a directory", file=sys.stderr)
        return EXIT_ABORT
    if args.report and args.json_out and same_file(args.report, args.json_out):
        print(SAME_OUTPUT, file=sys.stderr)
        return EXIT_ABORT
    try:
        found = discover(folder)
    except DiscoveryError:
        print(UNLISTABLE_FOLDER, file=sys.stderr)
        return EXIT_ABORT
    if not found.plans and not found.refused:
        print("Error: No RTPLAN found in the input folder", file=sys.stderr)
        return EXIT_REFUSED

    # Claim the PHI outputs before any DB write, so a refusal or an unwritable path never follows a commit.
    # Each is emptied only when its writing starts (--report just before the first plan, --json-out after the last):
    # a refusal of the other output or an unusable database leaves an existing file's content as it was.
    try:
        report_fh = outputs.enter_context(open_private(args.report, truncate=False)) if args.report else None
        json_fh = outputs.enter_context(open_private(args.json_out, truncate=False)) if args.json_out else None
    except PrivateOutputError:
        print(PRIVATE_OUTPUT_REFUSAL, file=sys.stderr)
        return EXIT_ABORT

    writer = None
    if not args.dry_run:
        message = None  # what stops the run; built in an except, printed after it
        conn = None
        try:  # only the two steps whose failure means "the O3 database cannot be opened"
            from sql.connection.mssql import MSSQLConnection  # lazy: pyodbc needs the ODBC driver, a dry run does not

            conn = MSSQLConnection.create_connection(ServerToConnect.O3)
        except Exception as exc:  # noqa: BLE001 - the driver message can quote a connection string; class name only
            message = o3_probes.MSG_O3.format(error_class=type(exc).__name__)
        if conn is not None:
            # Constructing the writer is not a connection step: a bug there ends in main's "ingest failed (<Class>)".
            writer = O3Writer(conn.connection, template.name, machine_map)
            try:
                message = writer.schema_refusal()  # run-level abort: an unusable database fails every plan
            except O3Unreachable as exc:  # the factory or cursor() failed; carries the original class name only
                message = o3_probes.MSG_O3.format(error_class=exc.error_class)
        if message is not None:
            print(refusal(message), file=sys.stderr)
            return EXIT_ABORT

    report = _Report(report_fh)
    # shortcut: --json-out holds every plan's curves in memory until the end; stream it if runs outgrow memory
    plans_json: list[dict] = []
    counts = {s: 0 for s in PlanStatus}

    def finish(ordinal: int, path: Path | None, status: PlanStatus, label: str, reasons: list[str],
               dvh_status: str, slots: list) -> None:
        counts[status] += 1
        report.add([ordinal, str(path.parent) if path else "", label, "; ".join(reasons)])
        if json_fh is not None:
            plans_json.append({"plan_ordinal": ordinal, "outcome": label, "reasons": reasons, "dvh_status": dvh_status,
                               "slots": [dataclasses.asdict(s) for s in slots]})

    refused = {r.plan_ordinal: r for r in found.refused}
    plans = {dp.facts.plan_ordinal: dp for dp in found.plans}
    for ordinal in sorted(refused | plans):
        if ordinal in refused:
            r = refused[ordinal]
            finish(ordinal, r.rtplan_path, PlanStatus.REFUSED, "refused", r.reasons, "skipped", [])
            continue
        dp = plans[ordinal]
        facts, slots = dp.facts, []
        try:
            slots = _compute(dp, template, args.target)
            if writer is None:
                outcome = _dry_outcome(facts, slots)
                label = f"dry-run {outcome.status.value}"
                run_log.log_plan(logger, facts.plan_ordinal, label, "; ".join(outcome.reasons) or "ok",
                                 level=logging.ERROR if outcome.status is PlanStatus.REFUSED else logging.INFO)
            else:
                outcome = writer.write_plan(facts, slots)  # logs its own final plan line
                label = outcome.status.value
        except Exception as exc:  # noqa: BLE001 - class name only; the message can quote PHI
            run_log.log_plan_exception(logger, facts.plan_ordinal, exc)
            outcome = PlanOutcome(PlanStatus.REFUSED, [run_log.exception_reason(exc)])
            label = "refused"
        finish(ordinal, facts.rtplan_path, outcome.status, label, outcome.reasons, facts.dvh_status, slots)

    if json_fh is not None:
        doc = {"schema_version": SCHEMA_VERSION, "template": template.name, "dry_run": bool(args.dry_run),
               "plans": plans_json}
        json_fh.truncate(0)
        json.dump(doc, json_fh, indent=2)
    print(f"{sum(counts.values())} plan(s): {counts[PlanStatus.WRITTEN]} written, {counts[PlanStatus.PARTIAL]} partial, "
          f"{counts[PlanStatus.REFUSED]} refused" + (" (dry run)" if args.dry_run else ""))
    return EXIT_REFUSED if counts[PlanStatus.REFUSED] or report.failed else 0


def main(argv: list[str] | None = None) -> int:
    """Entry point for ``py-o3 ingest-dicom``; never lets a traceback or exception message reach stderr."""
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        return _run(args)
    except Exception as exc:  # noqa: BLE001 - the message may hold paths or PHI
        print(f"Error: ingest failed ({run_log.exception_reason(exc)})", file=sys.stderr)
        return EXIT_ABORT


if __name__ == "__main__":
    pass
