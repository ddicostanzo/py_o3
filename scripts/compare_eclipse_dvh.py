"""Compare `py-o3 ingest-dicom --json-out` DVH metrics with an Eclipse cumulative DVH text export (AC16).

    uv run python scripts/compare_eclipse_dvh.py <eclipse_export.txt> <json_out.json> \
        --plan <ordinal> --tolerance-pct X --tolerance-cgy Y

Each --json-out slot is matched to an export structure by exact ROI name. Its objectives are re-computed from the
Eclipse curve with the ingest's own metric definitions and compared with the stored values. The Eclipse curve is
read as cGy (or Gy) against percent of the total structure volume; the structure volume comes from its
`Volume [cm3]` line. Metrics are relative to the volume the curve covers (like the ingest's in-grid volume).

Tolerances: cGy-valued metrics (D..., DMean, DMedian) use --tolerance-cgy as an absolute difference; V...[%] uses
--tolerance-pct as percentage points; V...[cc] uses --tolerance-pct as a percent of the covered volume.
Each matched structure's total volume (json total_volume_cc vs the export's Volume line) is compared too, with
--tolerance-pct as a percent of the Eclipse volume; this is where a slab or end-cap convention difference shows.

Exit 0: every compared metric passed. 1: a metric failed or nothing could be compared. 2: bad input.
Reads two files, writes nothing, and never prints the export's file header (patient identifiers) or any line quoted
from an input; messages are fixed text plus structure names.
"""

import argparse
import json
import math
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from dvh_core.accumulator import DoseAccumulator  # noqa: E402
from dvh_core.eclipse import EclipseStructure, ExportError, accumulator_from_curve, parse_eclipse_export  # noqa: E402
from dvh_core.metrics import MetricParseError, parse_metric  # noqa: E402


class BadInput(Exception):
    """Fixed-text message for exit code 2 (never quotes input)."""


def _export_message(e: ExportError) -> str:
    """The script's message for a parser error: the core keeps the structure name out of its text, the script
    (which prints structure names anyway) puts it in front."""
    return e.message if e.structure is None else f"structure {e.structure!r}: {e.message}"


def _compare(metric, acc, expected, tol_pct, tol_cgy):
    """Return (ok, eclipse_value, diff or None, tolerance, unit) for one objective."""
    got = metric.evaluate(acc)
    if metric.kind == "volume_pct":
        tol, unit = tol_pct, "%-points"
    elif metric.kind == "volume_cc":
        tol, unit = tol_pct / 100.0 * acc.total_volume_cc, "cc"
    else:
        tol, unit = tol_cgy, "cGy"
    if got is None or expected is None:
        return got is None and expected is None, got, None, tol, unit
    diff = float(expected) - got
    return abs(diff) <= tol + 1e-9, got, diff, tol, unit


def _fmt(v):
    return "n/a" if v is None else f"{v:.2f}"


def _load_json(path: str, ordinal: int) -> dict:
    try:
        with open(path, encoding="utf-8") as f:
            doc = json.load(f)
    except (OSError, ValueError):
        raise BadInput("cannot read json-out file (missing or not valid JSON)") from None
    if not isinstance(doc, dict) or doc.get("schema_version") != 1 or not isinstance(doc.get("plans"), list):
        raise BadInput("json-out file is not schema_version 1 output of ingest-dicom")
    plan = next((p for p in doc["plans"] if isinstance(p, dict) and p.get("plan_ordinal") == ordinal), None)
    if plan is None:
        raise BadInput("plan ordinal not found in the json-out file")
    if plan.get("dvh_status") != "ok" or not isinstance(plan.get("slots"), list):
        raise BadInput("plan has dvh_status other than 'ok' (no DVH values to compare)")
    return plan


def run(args) -> int:
    try:
        with open(args.export, encoding="utf-8", errors="replace") as f:
            structures = parse_eclipse_export(f.read())
    except OSError:
        raise BadInput("cannot read the Eclipse export file") from None
    except ExportError as e:
        raise BadInput(_export_message(e)) from None
    by_name: dict[str, EclipseStructure] = {}
    for s in structures:
        if s.name in by_name:
            raise BadInput(f"structure {s.name!r} appears more than once in the export")
        by_name[s.name] = s
    plan = _load_json(args.json_out, args.plan)

    accs: dict[str, DoseAccumulator] = {}
    used: set[str] = set()
    volume_checked: set[str] = set()
    unmatched_json: list[str] = []
    rows = failed = skipped = 0
    print(f"plan {args.plan}: tolerance {args.tolerance_pct} (percent / percentage points), {args.tolerance_cgy} cGy")
    for slot in plan["slots"]:
        roi = slot.get("roi_name")
        label = roi if slot.get("slot_name") in (None, roi) else f"{roi} [{slot['slot_name']}]"
        if roi not in by_name:
            unmatched_json.append(str(roi))
            continue
        used.add(roi)
        if slot.get("skip_reason"):
            print(f"not compared  {label}: slot was skipped by the ingest ({slot['skip_reason']})")
            skipped += 1
            continue
        if roi not in accs:
            try:
                accs[roi] = accumulator_from_curve(by_name[roi])
            except ExportError as e:
                raise BadInput(_export_message(e)) from None
        total = slot.get("total_volume_cc")
        if roi not in volume_checked and total is not None:
            volume_checked.add(roi)
            ecl = by_name[roi].volume_cc
            tol = args.tolerance_pct / 100.0 * ecl
            ok = abs(float(total) - ecl) <= tol + 1e-9
            rows += 1
            failed += not ok
            print(f"{'PASS' if ok else 'FAIL'}  {roi}  structure volume  json={_fmt(float(total))}  "
                  f"eclipse={_fmt(ecl)}  diff={float(total) - ecl:+.2f} cc  (tol {tol:.2f} cc)")
        for objective in slot.get("objectives") or []:
            try:
                metric = parse_metric(objective)
            except MetricParseError:
                raise BadInput("json-out holds an objective outside the metric grammar") from None
            ok, got, diff, tol, unit = _compare(metric, accs[roi], (slot.get("metrics") or {}).get(objective),
                                                args.tolerance_pct, args.tolerance_cgy)
            rows += 1
            failed += not ok
            d = "n/a" if diff is None else f"{diff:+.2f} {unit}"
            expected = (slot.get("metrics") or {}).get(objective)
            print(f"{'PASS' if ok else 'FAIL'}  {label}  {objective}  json={_fmt(expected)}  "
                  f"eclipse={_fmt(got)}  diff={d}  (tol {tol:.2f} {unit})")
    for name in unmatched_json:
        print(f"unmatched  json structure not in the export (not compared): {name}")
    for name in by_name:
        if name not in used:
            print(f"unmatched  export structure with no json slot (not compared): {name}")
    if rows == 0:
        print("no metrics compared")
        return 1
    print(f"compared {rows} values: {rows - failed} within tolerance, {failed} outside; "
          f"{len(unmatched_json)} json slot(s) unmatched, {skipped} skipped, "
          f"{len(by_name) - len(used)} export structure(s) unmatched")
    return 1 if failed else 0


class _QuietArgumentParser(argparse.ArgumentParser):
    """Argument errors print a fixed message: argparse would echo the arguments, which can be patient paths."""

    def error(self, message: str):
        self.exit(2, "Error: invalid arguments (see --help)\n")


def _non_negative(text: str) -> float:
    value = float(text)
    if not math.isfinite(value) or value < 0:
        raise argparse.ArgumentTypeError("must be >= 0")
    return value


def main(argv=None) -> int:
    p = _QuietArgumentParser(description="Compare ingest-dicom --json-out DVH metrics with an Eclipse DVH export.")
    p.add_argument("export", help="Eclipse cumulative DVH text export.")
    p.add_argument("json_out", help="--json-out file written by ingest-dicom.")
    p.add_argument("--plan", type=int, required=True, help="plan_ordinal of the plan to compare.")
    p.add_argument("--tolerance-pct", type=_non_negative, required=True,
                   help="percentage points for V[%%]; percent of covered volume for V[cc]; percent of the "
                        "Eclipse volume for structure volume.")
    p.add_argument("--tolerance-cgy", type=_non_negative, required=True, help="cGy for D metrics.")
    args = p.parse_args(argv)
    try:
        return run(args)
    except BadInput as e:
        print(f"Error: {e}", file=sys.stderr)
        return 2
    except Exception as e:  # no traceback: it could quote input values
        print(f"Error: comparison failed ({type(e).__name__})", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
