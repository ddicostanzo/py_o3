"""Print PHI-free facts about a real Eclipse DVH export or RTSTRUCT, for #148 and #129 (rt_dvh validation).

    uv run python scripts/probe_real_exports.py export <eclipse_export.txt>
    uv run python scripts/probe_real_exports.py rtstruct <rtstruct_file> [--slice-gap-mm 0.2]

``export`` reports the encoding and line endings, the labels used in the ``Structure:`` blocks (label text only,
never a value), each DVH table header split into columns with its separator, whether rt_dvh parses the file, and
row counts and dose steps per block (#148 items 1-3).

``rtstruct`` reports, per ROI by its position in ROIContourSequence (never its name or number): contour counts,
contours rt_dvh drops as non-planar, the largest z spread of one contour, and how rt_dvh's plane grouping treats
each physical slice. A slice is a run of contours whose mean z values are within ``--slice-gap-mm`` of each other.
``split`` counts slices that rt_dvh's grouping cuts into more than one plane (#129 item 1). The tolerances are read
from rt_dvh's own defaults (``compute_dvh(plane_tol_mm=...)`` and ``read_contours(planar_tol_mm=...)``).

What is never printed: the export's patient header, any value from a ``Label: value`` line, structure or ROI names,
ROI numbers, UIDs, file paths and exception messages. Library diagnostics are silenced too: pydicom validates a
value lazily, on first access, and its warning or log record would quote it on stderr (``_quiet``). A label or column name that contains a digit or an
unexpected character is withheld and counted instead. Review the output before sharing it anyway.

Reads one file and writes nothing. Exit 0: probed. 2: bad input or any other error (fixed text on stderr: an
exception is reduced to its class name, never its message or traceback).
"""

import argparse
import codecs
import inspect
import logging
import re
import statistics
import sys
import unicodedata
import warnings
from collections import Counter

import numpy as np
import pydicom
import rt_dvh

from dicom_ingest.run_log import configure_pydicom

PLANE_TOL_MM = inspect.signature(rt_dvh.compute_dvh).parameters["plane_tol_mm"].default
PLANAR_TOL_MM = inspect.signature(rt_dvh.read_contours).parameters["planar_tol_mm"].default
_CLOSED_TYPES = ("CLOSED_PLANAR", "CLOSEDPLANAR_XOR")  # the types rt_dvh.read_contours keeps

# Label and column text that is safe to print: letters, spaces and unit punctuation, no digits (no IDs or dates).
_SAFE_CHAR = r"[A-Za-z .\[\]%³/()-]"
_SAFE = re.compile(r"[A-Za-z]" + _SAFE_CHAR + "{0,47}")
_TABLE_START = ("Dose [", "Relative dose [", "Ratio of Total Structure Volume [")
# The column names rt_dvh's parse_eclipse_export accepts: each is a header column wherever it occurs.
_KNOWN_COLUMN = re.compile(r"Relative dose \[%\]|Dose \[(?:cGy|Gy)\]|Ratio of Total Structure Volume \[%\]")


class BadInput(Exception):
    """Fixed-text message for exit code 2 (never quotes input)."""


def _safe(text: str) -> str | None:
    text = text.strip()
    return text if _SAFE.fullmatch(text) else None


def _why_withheld(text: str) -> str:
    """Why ``text`` is not safe to print, without quoting it: a digit, its length, or each unexpected character by
    code point and Unicode name (a character outside the safe set says nothing about a patient)."""
    text = text.strip()
    why = []
    if len(text) > 48:
        why.append("longer than 48 characters")
    if text and not re.fullmatch("[A-Za-z]", text[0]):
        why.append("does not start with a letter")
    if any(c.isdigit() for c in text):
        why.append("digit")
    odd = sorted({c for c in text if not c.isdigit() and not re.fullmatch(_SAFE_CHAR, c)})
    why += [f"U+{ord(c):04X} {unicodedata.name(c, 'unnamed')}" for c in odd]
    return "; ".join(why) or "empty"


def _decode(data: bytes) -> tuple[str, str]:
    """(text, encoding description)."""
    for bom, codec, label in ((codecs.BOM_UTF8, "utf-8-sig", "UTF-8 with BOM"),
                              (codecs.BOM_UTF16_LE, "utf-16", "UTF-16-LE with BOM"),
                              (codecs.BOM_UTF16_BE, "utf-16", "UTF-16-BE with BOM")):
        if data.startswith(bom):
            return data.decode(codec, errors="replace"), label
    if len(data) >= 4 and (data[1::2][:8].count(0) >= 3 or data[0::2][:8].count(0) >= 3):
        return "", "UTF-16 without BOM (likely; rt_dvh's compare script refuses it)"
    text = data.decode("utf-8", errors="replace")
    return text, "UTF-8 (no BOM)" + (f", {text.count(chr(0xFFFD))} undecodable bytes" if "�" in text else "")


def _split_header(line: str) -> tuple[str, list[str]]:
    """(separator description, columns) of a table header line.

    rt_dvh's column names (``_KNOWN_COLUMN``) are columns wherever they occur, so even a single space separates
    them. Other text is split on runs of 2+ spaces; a single space there stays inside one column, and the separator
    description then says so (the split is ambiguous)."""
    line = line.strip()
    if "\t" in line:
        return "tab", [c for c in line.split("\t") if c.strip()]
    spans, pos = [], 0  # (start, end, known)
    for m in [*_KNOWN_COLUMN.finditer(line), None]:
        end = m.start() if m else len(line)
        spans += [(pos + u.start(), pos + u.end(), False) for u in re.finditer(r"[^ ]+(?: [^ ]+)*", line[pos:end])]
        if m:
            spans.append((m.start(), m.end(), True))
            pos = m.end()
    runs = [b[0] - a[1] for a, b in zip(spans, spans[1:], strict=False)]
    sep = f"spaces (runs of {min(runs)}-{max(runs)})" if runs else "none (one column)"
    if any(not known and " " in line[s:e] for s, e, known in spans):
        sep += ", other text split on 2+ spaces only (ambiguous)"
    return sep, [line[s:e] for s, e, _ in spans]


def probe_export(data: bytes) -> list[str]:
    text, encoding = _decode(data)
    out = ["export probe", f"encoding: {encoding}"]
    if not text:
        return out
    crlf = text.count("\r\n")
    out.append(f"line endings: CRLF {crlf}, LF only {text.count(chr(10)) - crlf}")
    lines = text.splitlines()
    starts = [i for i, ln in enumerate(lines) if ln.strip().startswith("Structure:")]
    out.append(f"structure blocks: {len(starts)}")
    labels: Counter = Counter()
    headers: Counter = Counter()
    withheld: Counter = Counter()
    for s, e in zip(starts, [*starts[1:], len(lines)], strict=True):
        for ln in lines[s:e]:
            if ln.strip().startswith(_TABLE_START):
                sep, cols = _split_header(ln)
                shown = [_safe(c) for c in cols]
                for n, (c, ok) in enumerate(zip(cols, shown, strict=True), start=1):
                    if ok is None:
                        withheld[f"table column {n}: {_why_withheld(c)}"] += 1
                headers[(sep, " | ".join(c if c else "<withheld>" for c in shown))] += 1
                break
            if ":" in ln:
                label = _safe(ln.split(":", 1)[0])
                if label is None:
                    withheld[f"block label: {_why_withheld(ln.split(':', 1)[0])}"] += 1
                else:
                    labels[label] += 1
    out.append("block labels (label: blocks), values withheld:")
    out += [f"  {k}: {v}" for k, v in labels.items()]
    out.append("table headers ([blocks] separator: columns):")
    out += [f"  [{v}] {sep}: {cols}" for (sep, cols), v in headers.items()]
    out.append(f"withheld labels or columns: {sum(withheld.values())} (where: why [blocks]; text never shown)")
    out += [f"  {k} [{v}]" for k, v in withheld.items()]
    try:
        structures = rt_dvh.parse_eclipse_export(text)
    except rt_dvh.ExportError as exc:
        names = [ln.split(":", 1)[1].strip() for ln in (lines[i] for i in starts)]
        where = f"block {names.index(exc.structure) + 1}" if exc.structure in names else "file"
        out.append(f"rt_dvh parse: FAILED at {where}: {exc.message}")
        return out
    out.append(f"rt_dvh parse: ok, {len(structures)} structures")
    rows = [len(s.dose_cgy) for s in structures]
    steps = np.concatenate([np.diff(s.dose_cgy) for s in structures])
    out.append(f"table rows per block: min {min(rows)}, median {statistics.median(rows):g}, max {max(rows)}")
    out.append(f"dose step [cGy]: min {steps.min():.4g}, median {np.median(steps):.4g}, max {steps.max():.4g}")
    return out


def _group(zs: list[float], tol: float, from_first: bool) -> list[list[int]]:
    """Indices of ascending ``zs`` grouped: a new group starts when z is more than ``tol`` above the group's first z
    (``from_first``, rt_dvh's plane rule) or above the previous z (a physical slice)."""
    order = sorted(range(len(zs)), key=zs.__getitem__)
    groups = [[order[0]]]
    for i in order[1:]:
        ref = zs[groups[-1][0]] if from_first else zs[groups[-1][-1]]
        if zs[i] - ref > tol:
            groups.append([])
        groups[-1].append(i)
    return groups


def probe_rtstruct(ds, slice_gap_mm: float) -> list[str]:
    out = ["rtstruct probe",
           f"rt_dvh tolerances: planar {PLANAR_TOL_MM} mm, plane {PLANE_TOL_MM} mm; slice gap {slice_gap_mm} mm",
           "roi  contours  closed_planar  dropped  max_contour_z_spread_mm  slices  rt_dvh_planes  split  "
           "max_slice_span_mm  spacing_mm(min/median/max)  gaps>1.5x_median"]
    worst_span, worst_roi, split_total, split_rois, dropped_total = 0.0, None, 0, 0, 0
    for k, roi in enumerate(getattr(ds, "ROIContourSequence", None) or [], start=1):
        items = list(getattr(roi, "ContourSequence", None) or [])
        if not items:
            continue
        types = [str(getattr(it, "ContourGeometricType", "")).strip().upper() for it in items]
        spreads = []
        for it, t in zip(items, types, strict=True):
            try:
                z = np.asarray(it.ContourData, dtype=float).reshape(-1, 3)[:, 2]
            except (AttributeError, TypeError, ValueError):
                continue
            if t in _CLOSED_TYPES and z.size and np.isfinite(z).all():
                spreads.append(float(np.ptp(z)))
        cs = rt_dvh.read_contours(ds, getattr(roi, "ReferencedROINumber", None))
        dropped_total += cs.dropped
        row = f"{k:>3}  {len(items):>8}  {sum(t in _CLOSED_TYPES for t in types):>13}  {cs.dropped:>7}  " \
              f"{max(spreads, default=0.0):>23.4f}"
        if not cs.contours:
            out.append(row + "  (no usable contours)")
            continue
        zs = [float(c[:, 2].mean()) for c in cs.contours]
        slices = _group(zs, slice_gap_mm, from_first=False)
        plane_of = {i: p for p, g in enumerate(_group(zs, PLANE_TOL_MM, from_first=True)) for i in g}
        split = sum(len({plane_of[i] for i in s}) > 1 for s in slices)
        span = max(max(zs[i] for i in s) - min(zs[i] for i in s) for s in slices)
        centres = sorted(statistics.fmean(zs[i] for i in s) for s in slices)
        gaps = np.diff(centres)
        spacing, wide = "-", 0
        if gaps.size:
            med = float(np.median(gaps))
            spacing = f"{gaps.min():.3f}/{med:.3f}/{gaps.max():.3f}"
            wide = int((gaps > 1.5 * med).sum())
        out.append(row + f"  {len(slices):>6}  {len(set(plane_of.values())):>13}  {split:>5}  {span:>17.4f}  "
                         f"{spacing:>26}  {wide:>16}")
        split_total += split
        split_rois += split > 0
        if span >= worst_span:
            worst_span, worst_roi = span, k
    out.append(f"summary: largest in-slice span {worst_span:.4f} mm (roi {worst_roi}); slices split by rt_dvh "
               f"grouping: {split_total} in {split_rois} ROIs; contours dropped as unusable: {dropped_total}")
    return out


def _quiet() -> None:
    """Keep library diagnostics, which can quote input values, off stdout and stderr for the whole run."""
    configure_pydicom()
    warnings.simplefilter("ignore")
    logging.disable(logging.CRITICAL)


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="PHI-free facts about a real Eclipse export or RTSTRUCT.")
    sub = p.add_subparsers(dest="kind", required=True)
    sub.add_parser("export", help="Eclipse cumulative DVH text export.").add_argument("path")
    r = sub.add_parser("rtstruct", help="RTSTRUCT DICOM file.")
    r.add_argument("path")
    r.add_argument("--slice-gap-mm", type=float, default=0.2,
                   help="contours whose mean z values are within this of the previous one form one slice")
    args = p.parse_args(argv)
    _quiet()
    try:
        if args.kind == "export":
            try:
                with open(args.path, "rb") as f:
                    data = f.read()
            except OSError:
                raise BadInput("cannot read the export file") from None
            lines = probe_export(data)
        else:
            if not (args.slice_gap_mm > 0 and np.isfinite(args.slice_gap_mm)):
                raise BadInput("--slice-gap-mm must be a positive number")
            try:
                ds = pydicom.dcmread(args.path)
            except Exception:  # noqa: BLE001 - pydicom raises many types; the message could quote the path
                raise BadInput("cannot read the file as DICOM") from None
            if str(getattr(ds, "Modality", "")).upper() != "RTSTRUCT":
                raise BadInput("not an RTSTRUCT (Modality is not RTSTRUCT)")
            lines = probe_rtstruct(ds, args.slice_gap_mm)
    except BadInput as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:  # noqa: BLE001 - lazy DICOM access or a malformed file; the message could quote values
        print(f"Error: probe failed ({type(exc).__name__})", file=sys.stderr)
        return 2
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main())
