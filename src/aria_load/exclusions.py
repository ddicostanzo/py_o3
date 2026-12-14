"""The local override file of ``py-o3 load-aria`` (spec 2026-12-11-aria-load-test-patients.md, decision 13).

``aria_exclusions.json`` is a local, never committed file of MRNs, which are PHI, so it must be readable by its owner
only. It has the shape ``{"exclude": [MRN, ...], "include": [MRN, ...]}``: both keys optional, no other keys, every
entry a string. ``exclude`` keeps a patient out of the load even when the classifier says ``real``; ``include`` lets a
patient the classifier excluded through.

The file is opened once. The owner-only check and the read use that same handle, and a file that is not a regular
file is refused, so the content that was checked is the content that is read, and nothing waits on a pipe.

PHI: every error message is fixed text. None holds the path or an MRN.
"""
from __future__ import annotations

import json
import os
import stat
from dataclasses import dataclass
from pathlib import Path

from aria_load.dwh_reader import normalize_mrns, override_key
from dicom_ingest.private_output import is_owner_only

DEFAULT_EXCLUSIONS_FILE = "aria_exclusions.json"
ALLOWED_KEYS = ("exclude", "include")

MSG_UNREADABLE = "the exclusions file is missing, not a regular file, or cannot be read"
MSG_MALFORMED = (
    'the exclusions file is not valid: it must be a JSON object with the optional keys "exclude" and "include" only, '
    "each a list of MRN strings"
)
MSG_OVERLAP = "the exclusions file lists the same MRN under both exclude and include"
MSG_NOT_OWNER_ONLY = (
    "the exclusions file is readable by users other than its owner, or is not owned by you; "
    "restrict it as the README describes (section on excluding test and QA patients), then run again"
)


class ExclusionsError(Exception):
    """The override file was refused. The message is one of the fixed ``MSG_*`` texts, never a path or an MRN."""


@dataclass(frozen=True)
class Exclusions:
    """The MRNs of an override file as ``override_key`` values (NFC, trimmed, case-folded).

    Attributes
    ----------
    exclude : frozenset[str]
        Case-folded MRNs that are kept out of the load.
    include : frozenset[str]
        Case-folded MRNs that are loaded although the rules exclude them.
    """

    exclude: frozenset[str] = frozenset()
    include: frozenset[str] = frozenset()


def read_exclusions(path: str | os.PathLike) -> Exclusions:
    """Read and validate the override file.

    Parameters
    ----------
    path : str or os.PathLike
        The file. It must exist, be a regular file and be owner-only (``is_owner_only``).

    Returns
    -------
    Exclusions
        The ``exclude`` and ``include`` MRNs, each ``normalize_mrns`` output as an ``override_key`` (NFC, trimmed,
        case-folded); an absent key gives an empty set.

    Raises
    ------
    ExclusionsError
        With a fixed message per cause: the file is missing, not regular or unreadable (``MSG_UNREADABLE``); it is
        not owned by the running user or is readable by others (``MSG_NOT_OWNER_ONLY``, checked before the content
        is read); it is not UTF-8 JSON of the required shape (``MSG_MALFORMED``); an MRN is in both lists
        (``MSG_OVERLAP``).
    """
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NONBLOCK", 0)  # a FIFO must not block the open
    try:
        fd = os.open(os.fspath(Path(path)), flags)
    except (OSError, ValueError):  # ValueError: an embedded NUL in the path
        raise ExclusionsError(MSG_UNREADABLE) from None
    try:
        try:
            regular = stat.S_ISREG(os.fstat(fd).st_mode)
        except OSError:
            regular = False
        if not regular:
            raise ExclusionsError(MSG_UNREADABLE)
        try:
            owner_only = is_owner_only(fd)
        except OSError:
            owner_only = False  # the owner and the ACL could not be read, so the file cannot be shown to be private
        if not owner_only:
            raise ExclusionsError(MSG_NOT_OWNER_ONLY)
        try:
            with os.fdopen(os.dup(fd), "rb") as handle:  # the same open file; the dup is closed with the handle
                raw = handle.read()
        except OSError:
            raise ExclusionsError(MSG_UNREADABLE) from None
    finally:
        os.close(fd)
    return _parse(raw)


class _RepeatedKey(ValueError):
    """A JSON object repeats a key: the last value would silently win."""


def _no_repeated_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    keys = [key for key, _ in pairs]
    if len(keys) != len(set(keys)):
        raise _RepeatedKey
    return dict(pairs)


def _parse(raw: bytes) -> Exclusions:
    try:
        data = json.loads(raw.decode("utf-8-sig"), object_pairs_hook=_no_repeated_keys)
    except (UnicodeDecodeError, ValueError, RecursionError):
        raise ExclusionsError(MSG_MALFORMED) from None
    if not isinstance(data, dict) or set(data) - set(ALLOWED_KEYS):
        raise ExclusionsError(MSG_MALFORMED)
    sets: dict[str, frozenset[str]] = {}
    for key in ALLOWED_KEYS:
        entries = data.get(key, [])
        if not isinstance(entries, list) or not all(isinstance(e, str) for e in entries):
            raise ExclusionsError(MSG_MALFORMED)
        sets[key] = frozenset(override_key(m) for m in normalize_mrns(entries))
    if sets["exclude"] & sets["include"]:
        raise ExclusionsError(MSG_OVERLAP)
    return Exclusions(exclude=sets["exclude"], include=sets["include"])


if __name__ == "__main__":
    pass
