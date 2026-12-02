"""``py-o3 ingest-dicom``: discover -> slots -> dose grid -> DVH -> metrics -> O3 writer, one plan at a time.

stdout, stderr and the log carry only plan ordinals, counts, template names and fixed reasons. Only the
optional ``--report`` CSV (RTPLAN directories) and ``--json-out`` file (ROI names, ROI numbers) hold PHI.
"""
from __future__ import annotations

import argparse
import csv
import dataclasses
import json
import logging
import os
import sys
from pathlib import Path

from pydicom import dcmread

from dicom_ingest import coded_values, dvh, run_log, templates
from dicom_ingest.discover import discover
from dicom_ingest.dose_grid import read_dose_grid
from dicom_ingest.metrics import MetricParseError, parse_metric
from dicom_ingest.models import PlanOutcome, PlanStatus
from dicom_ingest.o3_writer import O3Writer
from dicom_ingest.slots import assign_slots
from helpers.enums import ServerToConnect

logger = logging.getLogger(__name__)

EXIT_REFUSED = 1  # at least one plan refused, or nothing to ingest
EXIT_ABORT = 2  # bad template, delivery map, folder, or an unexpected error: nothing was ingested
SCHEMA_VERSION = 1
REPORT_HEADER = ["plan_ordinal", "rtplan_directory", "outcome", "reason"]


def build_parser() -> argparse.ArgumentParser:
    """Build the ``ingest-dicom`` argument parser."""
    p = argparse.ArgumentParser(
        prog="py-o3 ingest-dicom",
        description="Ingest RTPLAN/RTSTRUCT/RTDOSE metadata and DVHs into the O3 database.",
    )
    p.add_argument("folder", help="DICOM_Transport or rt-dataprep folder.")
    p.add_argument("--template", required=True,
                   help="DVH template file stem (case-insensitive), e.g. 'Pelvis - Prostate'.")
    p.add_argument("--dry-run", action="store_true", help="Compute everything; never open a DB connection.")
    p.add_argument("--report", metavar="PATH", help="CSV of plan ordinal, RTPLAN directory, outcome, reason (PHI file).")
    p.add_argument("--json-out", metavar="PATH", help="Computed slots, statistics and metrics per plan (PHI file).")
    return p


def _validate_template(name: str) -> templates.Template:
    """Load the template and parse every group and target objective (raises ``TemplateError``/``MetricParseError``)."""
    template = templates.load_shipped_template(name)
    for objective in [o for g in template.groups for o in g.objectives] + [o for t in template.targets.values() for o in t]:
        parse_metric(objective)
    return template


def _compute(dp, template: templates.Template) -> list:
    """Dose grid and DVH for one discovered plan. Mutates ``dp.facts``; returns the slots."""
    facts = dp.facts
    slots = assign_slots(template, facts, dp.dose_reference_rois, dp.nonempty_roi_numbers)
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
        contours = dvh.read_roi_contours(rtstruct, slot.roi_number)
        out.append(dataclasses.replace(
            slot, **dvh.compute_slot(contours, grid, slot.objectives, run_log.slot_ref(i, slot.roi_number))))
    facts.dvh_status = "ok"
    return out


def _dry_outcome(facts, slots) -> PlanOutcome:
    reasons = list(facts.skip_reasons)
    skipped = sum(1 for s in slots if s.skip_reason)
    if skipped:
        reasons.append(f"{skipped} slot(s) skipped")
    return PlanOutcome(PlanStatus.PARTIAL if reasons else PlanStatus.WRITTEN, reasons)


def _rtplan_dirs(folder: Path) -> dict[int, str]:
    """Ordinal -> RTPLAN directory, mirroring discovery's numbering (only for plans discovery refused)."""
    seen: set[str] = set()
    dirs: dict[int, str] = {}
    for path in sorted(p for p in folder.rglob("*") if p.is_file()):
        try:
            ds = dcmread(path, stop_before_pixels=True, specific_tags=["Modality", "SOPInstanceUID"])
            modality, uid = str(ds.get("Modality", "")).strip(), str(ds.get("SOPInstanceUID", "")).strip()
        except Exception:  # noqa: BLE001 - unreadable files are not plans
            continue
        if modality not in ("RTPLAN", "RTSTRUCT", "RTDOSE") or not uid or uid in seen:
            continue
        seen.add(uid)
        if modality == "RTPLAN":
            dirs[len(dirs) + 1] = str(path.parent)
    return dirs


def _open_private(path: str):
    """Open a PHI-bearing output file for text writing, readable by the owner only."""
    return open(path, "w", encoding="utf-8", newline="", opener=lambda p, flags: os.open(p, flags, 0o600))


def _write_report(path: str, rows: list[list]) -> None:
    with _open_private(path) as fh:
        w = csv.writer(fh)
        w.writerow(REPORT_HEADER)
        w.writerows(sorted(rows, key=lambda r: r[0]))


def _run(args: argparse.Namespace) -> int:
    run_log.configure_pydicom()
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
    writer = None
    if not args.dry_run:
        from sql.connection.mssql import MSSQLConnection  # lazy: pyodbc needs the ODBC driver, a dry run does not

        conn = MSSQLConnection.create_connection(ServerToConnect.O3)
        writer = O3Writer(conn.connection, template.name, machine_map)

    found = discover(folder)
    if not found.plans and not found.refused:
        print("Error: No RTPLAN found in the input folder", file=sys.stderr)
        return EXIT_REFUSED

    rows: list[list] = []  # [ordinal, directory, outcome, reason]
    plans_json: dict[int, dict] = {}
    counts = {s: 0 for s in PlanStatus}
    dirs = _rtplan_dirs(folder) if args.report and found.refused else {}
    for r in found.refused:
        counts[PlanStatus.REFUSED] += 1
        reason = "; ".join(r.reasons)
        rows.append([r.plan_ordinal, dirs.get(r.plan_ordinal, ""), "refused", reason])
        plans_json[r.plan_ordinal] = {"plan_ordinal": r.plan_ordinal, "outcome": "refused", "reasons": r.reasons,
                                      "dvh_status": "skipped", "slots": []}

    for dp in found.plans:
        facts, slots = dp.facts, []
        try:
            slots = _compute(dp, template)
            if writer is None:
                outcome = _dry_outcome(facts, slots)
                label = f"dry-run {outcome.status.value}"
                run_log.log_plan(logger, facts.plan_ordinal, label, "; ".join(outcome.reasons) or "ok")
            else:
                outcome = writer.write_plan(facts, slots)  # logs its own final plan line
                label = outcome.status.value
        except Exception as exc:  # noqa: BLE001 - class name only; the message can quote PHI
            run_log.log_plan_exception(logger, facts.plan_ordinal, exc)
            outcome = PlanOutcome(PlanStatus.REFUSED, [run_log.exception_reason(exc)])
            label = "refused"
        counts[outcome.status] += 1
        rows.append([facts.plan_ordinal, str(facts.rtplan_path.parent) if facts.rtplan_path else "",
                     label, "; ".join(outcome.reasons)])
        plans_json[facts.plan_ordinal] = {
            "plan_ordinal": facts.plan_ordinal, "outcome": label, "reasons": outcome.reasons,
            "dvh_status": facts.dvh_status, "slots": [dataclasses.asdict(s) for s in slots]}

    if args.report:
        _write_report(args.report, rows)
    if args.json_out:
        doc = {"schema_version": SCHEMA_VERSION, "template": template.name, "dry_run": bool(args.dry_run),
               "plans": [plans_json[k] for k in sorted(plans_json)]}
        with _open_private(args.json_out) as fh:
            json.dump(doc, fh, indent=2)
    print(f"{len(rows)} plan(s): {counts[PlanStatus.WRITTEN]} written, {counts[PlanStatus.PARTIAL]} partial, "
          f"{counts[PlanStatus.REFUSED]} refused" + (" (dry run)" if args.dry_run else ""))
    return EXIT_REFUSED if counts[PlanStatus.REFUSED] else 0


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
