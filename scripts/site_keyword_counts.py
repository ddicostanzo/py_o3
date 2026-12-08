"""Count what the load-aria site fallback (spec 5.7, source 3) does with a local list of plan volume names (#157).

    uv run python scripts/site_keyword_counts.py <names file> [--maps DIR]

Reads one name per line (for example the VolumeId column of a DimPlan export) and prints aggregate counts only: the
lines read, the distinct names, the names per site group and unknown, and for every entry of
``target_site_keywords.json`` how many distinct names it triggered a match in and how many it vetoed. Compare two
runs (``--maps`` points at a folder holding an edited copy of the map) to see what a map change does to the data.

Input: UTF-8 (BOM optional) or UTF-16 with a BOM, detected from the first bytes. Every line is stripped and blank
lines are skipped. A file whose name ends in ``.rpt`` (any case; SQL Server results-to-file) must have a non-blank
header line and then a dash rule (only ``-`` and spaces); both are skipped, and the lines ``(N rows affected)``,
``(N row affected)``, ``(N row(s) affected)`` (older SSMS and sqlcmd), ``Completion time: ...`` and ``NULL`` (how
results-to-file writes a NULL VolumeId; R36 already excludes them) are dropped. Other files are read as they are.

Output (stdout)::

    lines read: N        name lines kept, before de-duplication
    distinct names: N    exact stripped strings
    <group>: N           distinct names classified into the group (file order), then ``unknown: N``
    group kind entry triggered vetoed
    <one row per map entry: groups in file order; in a group, kind order, then file order>

``kind`` is, in this order, tokens, token_sequences, qualified_tokens, exclude_tokens or exclude_sequences
(sequences are joined with ``+``; context tokens get no row; counts are kept per kind). ``triggered`` counts the
distinct names where the entry fired in its group and that group had no veto; ``vetoed`` counts the distinct names
where the entry vetoed and the group had at least one trigger. Both come
from ``TargetSiteKeywords.explain``, the matching ``classify`` uses.

What is never printed: an input name, the file path, any token that is not in the map, or an exception message.
Exit 0: counted. 2: bad input or any other error (fixed text on stderr naming only the exception class).
"""

import argparse
import codecs
import re
import sys
from pathlib import Path

from aria_load.maps import MapError, TargetSiteKeywords, load_target_site_keywords

ROW_KINDS = ("tokens", "token_sequences", "qualified_tokens", "exclude_tokens", "exclude_sequences")
_DASH_RULE = re.compile(r"[- ]*-[- ]*")
_RPT_FOOTER = re.compile(r"\(\d+ (?:rows?|row\(s\)) affected\)")
_NEWLINE = re.compile(r"\r\n|\r|\n")


class BadHeader(Exception):
    """A ``.rpt`` file without a non-blank header line followed by a dash rule."""


class BadArguments(Exception):
    """A command line argparse rejected; its message is never printed (it can quote a path or a name)."""


class _QuietParser(argparse.ArgumentParser):
    """An argument parser whose errors raise ``BadArguments`` instead of echoing the offending argument."""

    def error(self, message: str):
        raise BadArguments


def _decode(data: bytes) -> str:
    """Decode by byte order mark: UTF-8 with BOM, UTF-16 (either order) with BOM, else strict UTF-8.

    A NUL in the decoded text (UTF-16 without a BOM, or UTF-32) is a decode error rather than garbage names.
    """
    if data.startswith(codecs.BOM_UTF8):
        text = data.decode("utf-8-sig")
    elif data.startswith((codecs.BOM_UTF16_LE, codecs.BOM_UTF16_BE)):
        text = data.decode("utf-16")
    else:
        text = data.decode("utf-8")
    if "\x00" in text:
        raise UnicodeDecodeError("utf-8", b"\x00", 0, 1, "NUL in decoded text")
    return text


def read_names(path: Path) -> list[str]:
    """The name lines of ``path``: stripped, blanks skipped, ``.rpt`` framing removed.

    Parameters
    ----------
    path : Path
        The names file.

    Returns
    -------
    list[str]
        The kept lines, in file order, duplicates included.

    Raises
    ------
    OSError
        The file cannot be read.
    UnicodeDecodeError
        The bytes are not valid in the encoding the byte order mark (or its absence) selects.
    BadHeader
        A ``.rpt`` file has fewer than two lines, a blank first line, or a second line that is not a dash rule.
    """
    lines = _NEWLINE.split(_decode(path.read_bytes()))
    if lines and lines[-1] == "":
        lines.pop()
    rpt = path.suffix.lower() == ".rpt"
    if rpt:
        if len(lines) < 2 or not lines[0].strip() or not _DASH_RULE.fullmatch(lines[1].strip()):
            raise BadHeader
        lines = lines[2:]
    names = [line.strip() for line in lines]
    names = [n for n in names if n]
    if rpt:
        names = [n for n in names
                 if not _RPT_FOOTER.fullmatch(n) and not n.startswith("Completion time:") and n != "NULL"]
    return names


def _label(entry: str | tuple[str, ...]) -> str:
    return entry if isinstance(entry, str) else "+".join(entry)


_TRIGGER, _VETO = "trigger", "veto"
_TRIGGER_KINDS = ("tokens", "token_sequences", "qualified_tokens")


def _entry_kinds(lists) -> dict[tuple[str, str | tuple[str, ...]], str]:
    """(role, entry as written) -> the list it came from, so a trigger row and an exclude row never share a count."""
    out: dict[tuple[str, str | tuple[str, ...]], str] = {}
    for kind in ROW_KINDS:
        for entry in lists.get(kind, ()):
            key = entry if isinstance(entry, str) else tuple(entry)  # explain gives sequences as tuples
            out.setdefault((_TRIGGER if kind in _TRIGGER_KINDS else _VETO, key), kind)
    return out


def count_names(names: list[str], keywords: TargetSiteKeywords) -> list[str]:
    """The report lines for ``names`` (kept lines, duplicates included) under ``keywords``.

    Parameters
    ----------
    names : list[str]
        The name lines.
    keywords : TargetSiteKeywords
        The map to count with.

    Returns
    -------
    list[str]
        Report lines: headline counts, then one row per map entry (see the module docstring).
    """
    distinct = set(names)
    per_group = {group: 0 for group in keywords.groups}
    unknown = 0
    kinds = {group: _entry_kinds(lists) for group, lists in keywords.groups.items()}
    triggered: dict[tuple[str, str, str], int] = {}
    vetoed: dict[tuple[str, str, str], int] = {}
    for name in distinct:
        winner = None
        for group, match in keywords.explain(name).items():
            if match.triggers and not match.vetoes and winner is None:
                winner = group
            if not match.vetoes:
                for entry in match.triggers:
                    key = (group, kinds[group][_TRIGGER, entry], _label(entry))
                    triggered[key] = triggered.get(key, 0) + 1
            elif match.triggers:
                for entry in match.vetoes:
                    key = (group, kinds[group][_VETO, entry], _label(entry))
                    vetoed[key] = vetoed.get(key, 0) + 1
        if winner is None:
            unknown += 1
        else:
            per_group[winner] += 1
    out = [f"lines read: {len(names)}", f"distinct names: {len(distinct)}"]
    out += [f"{group}: {n}" for group, n in per_group.items()]
    out.append(f"unknown: {unknown}")
    out.append("group kind entry triggered vetoed")
    for group, lists in keywords.groups.items():
        for kind in ROW_KINDS:
            for entry in lists.get(kind, ()):
                label = _label(entry)
                out.append(f"{group} {kind} {label} {triggered.get((group, kind, label), 0)} "
                           f"{vetoed.get((group, kind, label), 0)}")
    return out


def main(argv: list[str] | None = None) -> int:
    """Run the script: read the names file, count under the map, print the aggregate report.

    Parameters
    ----------
    argv : list[str] or None, optional
        Command line arguments; ``sys.argv[1:]`` when None.

    Returns
    -------
    int
        0 when counted; 2 on bad input or any other error (fixed text on stderr naming only the exception class).
    """
    p = _QuietParser(description="Aggregate counts of the load-aria site fallback over a local name list.")
    p.add_argument("names_file", help="one plan volume name per line (UTF-8 or UTF-16 with BOM; .rpt framing skipped)")
    p.add_argument("--maps", metavar="DIR", default=None,
                   help="folder holding target_site_keywords.json (default: the shipped aria_maps)")
    try:
        args = p.parse_args(argv)
    except BadArguments:
        print("Error: bad arguments (see --help)", file=sys.stderr)
        return 2
    try:
        keywords = load_target_site_keywords(args.maps)
    except MapError:
        print("Error: cannot load the keyword map (MapError)", file=sys.stderr)
        return 2
    except Exception as exc:  # noqa: BLE001 - the message could quote a path or an entry
        print(f"Error: counting failed ({type(exc).__name__})", file=sys.stderr)
        return 2
    try:
        names = read_names(Path(args.names_file))
        report = count_names(names, keywords)
    except BadHeader:
        print("Error: bad .rpt header (the file needs a header line, then a line of dashes)", file=sys.stderr)
        return 2
    except UnicodeDecodeError:
        print("Error: cannot decode the names file (UnicodeDecodeError)", file=sys.stderr)
        return 2
    except OSError as exc:
        print(f"Error: cannot read the names file ({type(exc).__name__})", file=sys.stderr)
        return 2
    except Exception as exc:  # noqa: BLE001 - the message could quote a name or the path
        print(f"Error: counting failed ({type(exc).__name__})", file=sys.stderr)
        return 2
    print("\n".join(report))
    return 0


if __name__ == "__main__":
    sys.exit(main())
