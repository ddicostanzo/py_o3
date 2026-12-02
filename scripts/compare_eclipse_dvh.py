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
import re
import sys
from dataclasses import dataclass
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from dicom_ingest.metrics import DoseAccumulator, MetricParseError, parse_metric  # noqa: E402

_SUB_SAMPLE_CGY = 0.1  # the accumulator's bin width: each curve interval is spread in samples no wider than this
_RISE_TOL_PCT = 0.001  # Eclipse prints a few decimals; a cumulative curve may rise by rounding noise this much
_HEADER = re.compile(r"(Relative dose \[%\]\s+)?Dose \[(cGy|Gy)\]\s+Ratio of Total Structure Volume \[%\]")
_VOLUME = re.compile(r"Volume \[cm[^\]]*\]\s*:\s*(\S+)")


class BadInput(Exception):
    """Fixed-text message for exit code 2 (never quotes input)."""


class ExportError(BadInput):
    """The Eclipse export is not the supported cumulative DVH layout."""


@dataclass
class Structure:
    name: str
    volume_cc: float  # whole structure, from the `Volume [cm3]` line
    dose_cgy: np.ndarray
    volume_pct: np.ndarray  # percent of the whole structure with dose >= dose_cgy


def _parse_block(lines: list[str]) -> Structure:
    name = lines[0].split(":", 1)[1].strip()
    if not name:
        raise ExportError("a 'Structure:' line has no name")
    head = next((i for i, ln in enumerate(lines) if ln.strip().startswith(("Dose [", "Relative dose ["))), None)
    if head is None:
        raise ExportError(f"structure {name!r}: no DVH table (cumulative export with a 'Dose [cGy]' header expected)")
    m = _HEADER.fullmatch(lines[head].strip())
    if m is None:
        raise ExportError(
            f"structure {name!r}: unsupported column header; only 'Dose [cGy|Gy]' with "
            "'Ratio of Total Structure Volume [%]' (optionally after 'Relative dose [%]') is supported, "
            "absolute volumes are not")
    volume = None
    for ln in lines[1:head]:
        v = _VOLUME.match(ln.strip())
        if v:
            try:
                volume = float(v.group(1))
            except ValueError:
                volume = None
            break
    if volume is None or not math.isfinite(volume) or volume <= 0:
        raise ExportError(f"structure {name!r}: missing or invalid 'Volume [cm3]' line")
    ncols, dose_col = (3, 1) if m.group(1) else (2, 0)
    rows = []
    for ln in lines[head + 1:]:
        if not ln.strip():
            if rows:
                break
            continue
        parts = ln.split()
        try:
            values = [float(p) for p in parts]
        except ValueError:
            raise ExportError(f"structure {name!r}: a table row is not numeric") from None
        if len(values) != ncols:
            raise ExportError(f"structure {name!r}: a table row has the wrong number of columns")
        rows.append(values)
    if len(rows) < 2:
        raise ExportError(f"structure {name!r}: the DVH table needs at least two rows")
    table = np.array(rows, dtype=float)
    dose = table[:, dose_col] * (100.0 if m.group(2) == "Gy" else 1.0)
    vol = table[:, -1]
    if not (np.isfinite(dose).all() and np.isfinite(vol).all()):
        raise ExportError(f"structure {name!r}: non-finite value in the DVH table")
    if dose[0] < 0 or np.any(np.diff(dose) <= 0):
        raise ExportError(f"structure {name!r}: dose must be non-negative and strictly increasing")
    if vol.min() < 0 or vol.max() > 100 + _RISE_TOL_PCT or vol[0] <= 0:
        raise ExportError(f"structure {name!r}: volume ratio must lie within 0..100 and start above 0")
    if np.any(np.diff(vol) > _RISE_TOL_PCT):
        raise ExportError(f"structure {name!r}: not a cumulative DVH (volume rises with dose)")
    return Structure(name, volume, dose, np.minimum.accumulate(vol))


def parse_export(text: str) -> list[Structure]:
    """Parse an Eclipse cumulative DVH export; everything before the first `Structure:` line is ignored."""
    lines = text.splitlines()
    starts = [i for i, ln in enumerate(lines) if ln.strip().startswith("Structure:")]
    if not starts:
        raise ExportError("no 'Structure:' block found; not an Eclipse cumulative DVH export")
    ends = [*starts[1:], len(lines)]
    return [_parse_block(lines[s:e]) for s, e in zip(starts, ends, strict=True)]


def curve_accumulator(s: Structure) -> DoseAccumulator:
    """Feed the ingest's accumulator from the piecewise-linear cumulative curve.

    The volume that leaves the curve between two rows is spread evenly over that dose interval in samples <= 0.1
    cGy wide, so D/V/mean/median are evaluated with exactly the ingest's definitions (a nonzero last row is a tail
    at its dose). The accumulated total is the covered volume, `Volume x first ratio`.
    """
    d0, d1 = s.dose_cgy[:-1], s.dose_cgy[1:]
    drop = (s.volume_pct[:-1] - s.volume_pct[1:]) / 100.0 * s.volume_cc
    keep = drop > 0
    d0, d1, drop = d0[keep], d1[keep], drop[keep]
    n = np.maximum(np.ceil((d1 - d0) / _SUB_SAMPLE_CGY - 1e-9), 1).astype(np.int64)
    idx = np.repeat(np.arange(len(n)), n)
    k = np.arange(n.sum()) - np.repeat(np.cumsum(n) - n, n)
    dose = d0[idx] + (k + 0.5) * ((d1 - d0) / n)[idx]
    weight = (drop / n)[idx]
    tail = s.volume_pct[-1] / 100.0 * s.volume_cc
    acc = DoseAccumulator()
    try:
        acc.add(np.append(dose, s.dose_cgy[-1]), np.append(weight, tail))
    except ValueError:
        raise ExportError(f"structure {s.name!r}: dose or volume outside the supported range") from None
    return acc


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
            structures = parse_export(f.read())
    except OSError:
        raise BadInput("cannot read the Eclipse export file") from None
    by_name: dict[str, Structure] = {}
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
            accs[roi] = curve_accumulator(by_name[roi])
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
