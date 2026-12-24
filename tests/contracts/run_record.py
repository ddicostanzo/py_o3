"""Run-record contract v1: the envelope validator.

This file imports only the Python standard library so that a tool can vendor it unchanged. The validator
treats every value, and every key that is not a schema key, as possibly hostile:

- types are checked exactly (``type(v) is int``), never with ``isinstance``, so no subclass code runs;
- a dict is walked with ``items()`` and a key is hashed or compared only after ``type(k) is str``;
- no message contains an input string, an input number or an input class name.

Message format: ``<location>: <problem>``. A location names schema keys and list indices
(``reasons[3].code``). Messages follow schema field order, then input order, and are never sorted.
"""

from __future__ import annotations

import contextlib
import copy
import json
import math
import os
import re
import stat
import sys
import tempfile
import unicodedata
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import MappingProxyType
from typing import Any

RUN_RECORD_VERSION = 1
DEFAULT_MAX_BYTES = 16 * 1024 * 1024
# The most nodes (dict keys and values of any kind) the report walk visits; it does not scale with a
# caller's max_bytes. Read from the module global at call time, so a test can patch it.
REPORT_NODE_BUDGET = DEFAULT_MAX_BYTES // 2

# The number of code points in the forbidden code-text set on Python 3.13. forbidden_char_count() computes
# the same number on the running interpreter, so a Unicode upgrade that changes the set is caught by a test.
FORBIDDEN_CHAR_COUNT = 139753

_MAX_MESSAGES = 100
_MAX_COMPONENTS = 50
_MAX_ENTRIES = 1000
_MAX_COUNT = 2**63 - 1
_MAX_CODE_UNITS = 200
_MAX_REPORT_DEPTH = 64
_MAX_REPORT_INT = 10**30
_SCAN_MEMO_MIN_LENGTH = 32

_FORBIDDEN_CATEGORIES = frozenset({"Cc", "Cs", "Cf", "Co", "Zl", "Zp"})


def _is_forbidden_char(ch: str) -> bool:
    """The one predicate behind the code-text rule and forbidden_char_count()."""
    return unicodedata.category(ch) in _FORBIDDEN_CATEGORIES


def forbidden_char_count() -> int:
    """Count the code points the running interpreter treats as forbidden in code text."""
    return sum(1 for code_point in range(0x110000) if _is_forbidden_char(chr(code_point)))


class RunRecordError(ValueError):
    """A run record was refused. `errors` holds the messages; none of them echoes an input value."""

    errors: tuple[str, ...]

    def __init__(self, errors: str | tuple[str, ...] | list[str]) -> None:
        collected = (errors,) if isinstance(errors, str) else tuple(errors)
        self.errors = collected
        super().__init__("; ".join(collected))

    def __reduce__(self) -> tuple[Any, ...]:
        return (type(self), (self.errors,))


_ASCII = re.ASCII
_RUN_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", _ASCII)
_TOKEN_RE = re.compile(r"[a-z][a-z0-9_-]{0,39}", _ASCII)
_VERSION_RE = re.compile(r"[0-9A-Za-z][0-9A-Za-z.+_-]{0,63}", _ASCII)
_COMMIT_RE = re.compile(r"[0-9a-f]{7,40}", _ASCII)
_COUNT_KEY_RE = re.compile(r"[a-z][a-z0-9_]{0,39}", _ASCII)
# A containment search, not a validation pattern, so it is not a fullmatch with re.ASCII.
_SURROGATE_RE = re.compile(r"[\ud800-\udfff]")
_LONG_DIGITS_RE = re.compile(r"[0-9]{5,}", _ASCII)
_TIMESTAMP_RE = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T(?:[01][0-9]|2[0-3]):[0-9]{2}:[0-9]{2}(?:\.[0-9]{3}|\.[0-9]{6})?Z", _ASCII
)

_DEVICE_NAMES = frozenset(
    {"CON", "PRN", "AUX", "NUL"} | {f"COM{n}" for n in range(1, 10)} | {f"LPT{n}" for n in range(1, 10)}
)
_MODES = frozenset({"write", "dry-run"})
_STATUSES = frozenset({"completed", "aborted"})

_TOP_KEYS = (
    "run_record_version",
    "run_id",
    "tool",
    "components",
    "command",
    "mode",
    "started_at",
    "finished_at",
    "status",
    "aborted_reason",
    "counts",
    "reasons",
    "report",
)
_TOOL_KEYS = ("name", "version", "commit")
_REASON_KEYS = ("outcome", "code", "count")

_TOKEN_TEXT = "must be 1 to 40 characters of a-z, 0-9, '_' or '-', starting with a letter"
_VERSION_TEXT = (
    "must be 1 to 64 characters of letters, digits, '.', '+', '_' or '-', starting with a letter or digit"
)
_COMMIT_TEXT = "must be 7 to 40 lowercase hex digits or null"
_RUN_ID_TEXT = (
    "must be 1 to 64 characters of letters, digits, '.', '_' or '-', starting with a letter or digit"
)
_TIMESTAMP_TEXT = "must look like YYYY-MM-DDTHH:MM:SS[.fff|.ffffff]Z with hour 00 to 23"
_FORBIDDEN_TEXT = "contains a control, surrogate, format, private-use or separator character"
_ZS_TEXT = "must not start or end with a space separator"
_LENGTH_TEXT = "must be 1 to 200 UTF-16 code units"


class _Problems:
    """Collects messages: the first 100 are kept, the rest are only counted.

    It also remembers, for one validation call, the verdict on each code-text string, the surrogate scan of
    each long report string and the slot split of each object, keyed by id(). Input built in Python can
    reference one huge string or object from many slots; without this the work would grow with every
    reference. The input keeps every object alive for the whole call, so an id() is not reused within it.
    """

    def __init__(self) -> None:
        self.messages: list[str] = []
        self.total = 0
        self.code_verdicts: dict[int, tuple[bool, bool, bool]] = {}
        self.slot_splits: dict[tuple[int, tuple[str, ...]], tuple[dict[str, Any], int]] = {}
        self.surrogate_verdicts: dict[int, bool] = {}

    def add(self, message: str) -> None:
        self.total += 1
        if len(self.messages) < _MAX_MESSAGES:
            self.messages.append(message)

    def result(self) -> list[str]:
        if self.total > _MAX_MESSAGES:
            return [*self.messages, f"... and {self.total - _MAX_MESSAGES} more problems"]
        return list(self.messages)


def _type_word(value: object) -> str:
    """One word for the exact type of `value`; every other type, subclasses included, is 'other'."""
    if value is None:
        return "null"
    kind = type(value)
    if kind is str:
        return "string"
    if kind is bool:
        return "boolean"
    if kind is int:
        return "integer"
    if kind is float:
        return "number"
    if kind is list:
        return "array"
    if kind is dict:
        return "object"
    return "other"


def _plural(count: int, noun: str) -> str:
    return f"{count} {noun}" if count == 1 else f"{count} {noun}s"


def _join(prefix: str, key: str) -> str:
    return f"{prefix}.{key}" if prefix else key


def _wrong_type(problems: _Problems, loc: str, expected: str, value: object) -> None:
    problems.add(f"{loc}: expected {expected}, got {_type_word(value)}")


def _slots(problems: _Problems, obj: dict[Any, Any], keys: tuple[str, ...]) -> tuple[dict[str, Any], int]:
    """Split a raw dict into its schema slots and a count of every other key.

    A key is hashed only after `type(k) is str`, so a hostile key is never hashed or compared. The schema
    name is never looked up in the raw dict. The split is remembered per object for the call.
    """
    memo_key = (id(obj), keys)
    remembered = problems.slot_splits.get(memo_key)
    if remembered is not None:
        return remembered
    found: dict[str, Any] = {}
    unknown = 0
    for key, value in obj.items():
        if type(key) is str and key in keys:
            found[key] = value
        else:
            unknown += 1
    problems.slot_splits[memo_key] = (found, unknown)
    return found, unknown


def _check_pattern(problems: _Problems, loc: str, value: object, pattern: re.Pattern[str], text: str) -> bool:
    if type(value) is not str:
        _wrong_type(problems, loc, "string", value)
        return False
    if pattern.fullmatch(value) is None:
        problems.add(f"{loc}: {text}")
        return False
    return True


def _check_int(problems: _Problems, loc: str, value: object, low: int) -> bool:
    if type(value) is not int:
        _wrong_type(problems, loc, "integer", value)
        return False
    if not low <= value <= _MAX_COUNT:
        problems.add(f"{loc}: must be an integer from {low} to 2^63-1")
        return False
    return True


def _check_choice(problems: _Problems, loc: str, value: object, choices: frozenset[str], text: str) -> bool:
    if type(value) is not str:
        _wrong_type(problems, loc, "string", value)
        return False
    if value not in choices:
        problems.add(f"{loc}: {text}")
        return False
    return True


def _check_commit(problems: _Problems, loc: str, value: object) -> bool:
    if value is None:
        return True
    if type(value) is not str:
        _wrong_type(problems, loc, "string or null", value)
        return False
    if _COMMIT_RE.fullmatch(value) is None:
        problems.add(f"{loc}: {_COMMIT_TEXT}")
        return False
    return True


def _check_run_id(problems: _Problems, value: object) -> None:
    if not _check_pattern(problems, "run_id", value, _RUN_ID_RE, _RUN_ID_TEXT):
        return
    assert type(value) is str
    if value.endswith("."):
        problems.add("run_id: must not end with '.'")
    if value.split(".", 1)[0].upper() in _DEVICE_NAMES:
        problems.add("run_id: must not be a Windows device name")


def _check_code_text(problems: _Problems, loc: str, value: str) -> bool:
    """All three code-text rules are checked and each failure is reported, in rule order."""
    verdict = problems.code_verdicts.get(id(value))
    if verdict is None:
        # set(): one pass over the string, then the predicate once per distinct character.
        forbidden = any(_is_forbidden_char(ch) for ch in set(value))
        edge_space = bool(value) and (
            unicodedata.category(value[0]) == "Zs" or unicodedata.category(value[-1]) == "Zs"
        )
        # Every character is at least one UTF-16 unit, so a longer string fails without counting.
        if len(value) > _MAX_CODE_UNITS:
            bad_length = True
        else:
            units = sum(2 if ord(ch) > 0xFFFF else 1 for ch in value)
            bad_length = not 1 <= units <= _MAX_CODE_UNITS
        verdict = (forbidden, edge_space, bad_length)
        problems.code_verdicts[id(value)] = verdict
    forbidden, edge_space, bad_length = verdict
    if forbidden:
        problems.add(f"{loc}: {_FORBIDDEN_TEXT}")
    if edge_space:
        problems.add(f"{loc}: {_ZS_TEXT}")
    if bad_length:
        problems.add(f"{loc}: {_LENGTH_TEXT}")
    return not (forbidden or edge_space or bad_length)


def _check_required_code_text(problems: _Problems, loc: str, value: object) -> bool:
    if type(value) is not str:
        _wrong_type(problems, loc, "string", value)
        return False
    return _check_code_text(problems, loc, value)


def _check_timestamp(problems: _Problems, loc: str, value: object) -> datetime | None:
    if not _check_pattern(problems, loc, value, _TIMESTAMP_RE, _TIMESTAMP_TEXT):
        return None
    assert type(value) is str
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        pass
    problems.add(f"{loc}: not a real calendar date and time")
    return None


def _check_tool_info(problems: _Problems, loc: str, value: object) -> str | None:
    """Check a tool or component object. Returns the name when the name passed its own rule."""
    if type(value) is not dict:
        _wrong_type(problems, loc, "object", value)
        return None
    slots, unknown = _slots(problems, value, _TOOL_KEYS)
    name: str | None = None
    for key in _TOOL_KEYS:
        child = f"{loc}.{key}"
        if key not in slots:
            problems.add(f"{child}: missing")
        elif key == "name":
            if _check_pattern(problems, child, slots[key], _TOKEN_RE, _TOKEN_TEXT):
                name = slots[key]
        elif key == "version":
            _check_pattern(problems, child, slots[key], _VERSION_RE, _VERSION_TEXT)
        else:
            _check_commit(problems, child, slots[key])
    if unknown:
        problems.add(f"{loc}: {_plural(unknown, 'unknown key')}")
    return name


def _check_components(problems: _Problems, value: object) -> None:
    if type(value) is not list:
        _wrong_type(problems, "components", "array", value)
        return
    if len(value) > _MAX_COMPONENTS:
        problems.add("components: more than 50 entries")
        return
    seen: set[str] = set()
    for index, entry in enumerate(value):
        name = _check_tool_info(problems, f"components[{index}]", entry)
        if name is None:
            continue
        if name in seen:
            problems.add(f"components[{index}].name: duplicate name")
        else:
            seen.add(name)


def _check_aborted_reason(problems: _Problems, value: object) -> bool:
    if value is None:
        return True
    if type(value) is not str:
        _wrong_type(problems, "aborted_reason", "string or null", value)
        return False
    return _check_code_text(problems, "aborted_reason", value)


def _check_counts(problems: _Problems, value: object, cap: int = _MAX_ENTRIES) -> None:
    if type(value) is not dict:
        _wrong_type(problems, "counts", "object", value)
        return
    if len(value) > cap:
        problems.add(f"counts: more than {cap} entries")
        return
    invalid = 0
    for key, count in value.items():
        if type(key) is not str or _COUNT_KEY_RE.fullmatch(key) is None:
            invalid += 1
            continue
        # A valid key holding a run of 5+ digits could carry an identifier: its value is still checked,
        # but the key is withheld from the message.
        loc = "counts.(key withheld)" if _LONG_DIGITS_RE.search(key) else f"counts.{key}"
        _check_int(problems, loc, count, 0)
    if invalid:
        problems.add(f"counts: {_plural(invalid, 'invalid key')}")


def _check_reasons(problems: _Problems, value: object) -> None:
    if type(value) is not list:
        _wrong_type(problems, "reasons", "array", value)
        return
    if len(value) > _MAX_ENTRIES:
        problems.add("reasons: more than 1000 entries")
        return
    seen: set[tuple[str, str]] = set()
    for index, entry in enumerate(value):
        loc = f"reasons[{index}]"
        if type(entry) is not dict:
            _wrong_type(problems, loc, "object", entry)
            continue
        slots, unknown = _slots(problems, entry, _REASON_KEYS)
        outcome_ok = code_ok = False
        for key in _REASON_KEYS:
            child = f"{loc}.{key}"
            if key not in slots:
                problems.add(f"{child}: missing")
            elif key == "outcome":
                outcome_ok = _check_pattern(problems, child, slots[key], _TOKEN_RE, _TOKEN_TEXT)
            elif key == "code":
                code_ok = _check_required_code_text(problems, child, slots[key])
            else:
                _check_int(problems, child, slots[key], 1)
        if unknown:
            problems.add(f"{loc}: {_plural(unknown, 'unknown key')}")
        if outcome_ok and code_ok:
            pair = (slots["outcome"], slots["code"])
            if pair in seen:
                problems.add(f"{loc}: duplicate outcome and code")
            else:
                seen.add(pair)


def _has_lone_surrogate(problems: _Problems, text: str) -> bool:
    """Whether the exact str `text` holds a surrogate code point.

    An ASCII string cannot (str.isascii() is O(1) in CPython). A short non-ASCII string is scanned directly;
    a longer one is scanned once per call and remembered by id(), so a string shared by many slots costs
    one scan.
    """
    if text.isascii():
        return False
    if len(text) < _SCAN_MEMO_MIN_LENGTH:
        return _SURROGATE_RE.search(text) is not None
    verdict = problems.surrogate_verdicts.get(id(text))
    if verdict is None:
        verdict = _SURROGATE_RE.search(text) is not None
        problems.surrogate_verdicts[id(text)] = verdict
    return verdict


_END = object()


def _check_report(problems: _Problems, report: dict[Any, Any]) -> None:
    """Check that `report` is plain JSON data, reporting each kind of problem as a count with no path.

    The walk is iterative, so no input can exhaust the stack. It visits each path, not each object, so a
    shared or self-containing structure costs one visit per path; REPORT_NODE_BUDGET bounds that. A node
    is one dict key or one value. Types are checked exactly: a subclass is 'not plain JSON data' and none
    of its methods runs. Past the budget only 'too large to check' is reported, never partial counts.
    """
    budget = REPORT_NODE_BUDGET
    bad_types = non_finite = big_ints = non_string_keys = surrogates = 0
    too_deep = False
    nodes = 1
    # One frame per open container: an iterator over its values and its depth. The stack never holds more
    # than 64 frames, however wide the report is.
    stack: list[tuple[Any, int]] = []
    pending: Any = report
    pending_depth = 1
    while True:
        if pending is not None:
            # Entering a container: count its nodes and test the budget before any per-entry work, so an
            # over-budget container costs one len() and not a pass over its keys. A dict has a key and a
            # value per entry.
            container, depth = pending, pending_depth
            pending = None
            is_dict = type(container) is dict
            nodes += 2 * len(container) if is_dict else len(container)
            if nodes > budget:
                problems.add("report: too large to check")
                return
            if is_dict:
                for key in container:
                    if type(key) is not str:
                        non_string_keys += 1
                    elif _has_lone_surrogate(problems, key):
                        surrogates += 1
                stack.append((iter(container.values()), depth))
            else:
                stack.append((iter(container), depth))
        if not stack:
            break
        children, depth = stack[-1]
        value: Any = next(children, _END)
        if value is _END:
            stack.pop()
            continue
        kind = type(value)
        if kind is str:
            if _has_lone_surrogate(problems, value):
                surrogates += 1
        elif kind is list or kind is dict:
            if depth >= _MAX_REPORT_DEPTH:
                too_deep = True
            else:
                pending, pending_depth = value, depth + 1
        elif kind is int:
            if not -_MAX_REPORT_INT < value < _MAX_REPORT_INT:
                big_ints += 1
        elif kind is float:
            if not math.isfinite(value):
                non_finite += 1
        elif kind is not bool and value is not None:
            bad_types += 1
    if bad_types:
        verb = "value is" if bad_types == 1 else "values are"
        problems.add(f"report: {bad_types} {verb} not plain JSON data")
    if non_finite:
        problems.add(f"report: {_plural(non_finite, 'non-finite number')}")
    if big_ints:
        problems.add(f"report: {_plural(big_ints, 'integer')} too large")
    if too_deep:
        problems.add(f"report: nesting deeper than {_MAX_REPORT_DEPTH}")
    if non_string_keys:
        problems.add(f"report: {_plural(non_string_keys, 'non-string key')}")
    if surrogates:
        problems.add(f"report: {_plural(surrogates, 'lone surrogate')}")


def validate_run_record(obj: object) -> list[str]:
    """Return the problems found in a run record, or an empty list. Never raises, echoes nothing.

    At most 100 messages are returned, then one final '... and N more problems' line. `report` is only
    required to be an object or null, and its content is checked as plain JSON data (see _check_report).
    """
    problems = _Problems()
    if type(obj) is not dict:
        _wrong_type(problems, "top level", "object", obj)
        return problems.result()
    slots, unknown = _slots(problems, obj, _TOP_KEYS)
    started: datetime | None = None
    status: str | None = None
    for key in _TOP_KEYS:
        if key not in slots:
            problems.add(f"{key}: missing")
            continue
        value = slots[key]
        if key == "run_record_version":
            if type(value) is not int:
                _wrong_type(problems, key, "integer", value)
            elif value != RUN_RECORD_VERSION:
                problems.add("run_record_version: must be 1")
        elif key == "run_id":
            _check_run_id(problems, value)
        elif key == "tool":
            _check_tool_info(problems, "tool", value)
        elif key == "components":
            _check_components(problems, value)
        elif key == "command":
            _check_pattern(problems, key, value, _TOKEN_RE, _TOKEN_TEXT)
        elif key == "mode":
            _check_choice(problems, key, value, _MODES, "must be 'write' or 'dry-run'")
        elif key == "started_at":
            started = _check_timestamp(problems, key, value)
        elif key == "finished_at":
            finished = _check_timestamp(problems, key, value)
            if started is not None and finished is not None and finished < started:
                problems.add("finished_at: is before started_at")
        elif key == "status":
            if _check_choice(problems, key, value, _STATUSES, "must be 'completed' or 'aborted'"):
                status = value
        elif key == "aborted_reason":
            if _check_aborted_reason(problems, value) and status is not None:
                if status == "aborted" and value is None:
                    problems.add("aborted_reason: required when status is aborted")
                elif status == "completed" and value is not None:
                    problems.add("aborted_reason: must be null when status is completed")
        elif key == "counts":
            _check_counts(problems, value)
        elif key == "reasons":
            _check_reasons(problems, value)
        elif type(value) is dict:
            _check_report(problems, value)
        elif value is not None:
            _wrong_type(problems, "report", "object or null", value)
    if unknown:
        problems.add(f"top level: {_plural(unknown, 'unknown key')}")
    return problems.result()


@dataclass(frozen=True, repr=False)
class ToolInfo:
    """A tool or a component: name, version and an optional git commit. `repr` shows only the name."""

    name: str
    version: str
    commit: str | None

    def __repr__(self) -> str:
        return f"ToolInfo(name={self.name!r})"


@dataclass(frozen=True, repr=False)
class Reason:
    """One reason row: an outcome, a code and how many items. `repr` shows only outcome and count."""

    outcome: str
    code: str
    count: int

    def __repr__(self) -> str:
        return f"Reason(outcome={self.outcome!r}, count={self.count!r})"


@dataclass(frozen=True, repr=False)
class RunRecord:
    """A validated run record. Build it with `parse_run_record`; turn it back into a dict with `to_dict`.

    It is not hashable (`hash()` raises TypeError): `report` is a mutable dict, and `__hash__` is set to
    None explicitly so this holds even when the field values happen to be hashable.

    `repr` is safe to log (for a validated record; see the scope below): it shows only `run_id`, the tool
    name, `command`, `mode`, `status` and the number
    of counts, reasons and components. It never shows a version, a commit, code text, `aborted_reason`, a
    counts key or anything from `report`.

    `started_at_text` and `finished_at_text` keep the timestamp text exactly as it was read, so that
    `to_dict()` gives back the original record. Code that constructs a `RunRecord` directly must pass them.

    It is not meant to be subclassed: a copy or an unpickled subclass instance comes back as a plain
    `RunRecord`.

    It pickles and deep-copies, through a field-wise `__reduce__` that rebuilds the record with `counts`
    wrapped in a new `MappingProxyType` and does not validate again. `copy.deepcopy` shares no `report` with
    the original; `copy.copy` shares it. Pickles are for in-process use only, not for storage or
    interchange: a pickle names its restore function by module path, so it breaks when that name moves, and
    loading a pickle of unknown origin is unsafe. Store or exchange a record as `to_dict()` (the conductor
    stores that, #9) or as the file `write_run_record` writes.

    `==` ignores the timestamp texts and compares numbers by value (`1 == 1.0 == True`, inside `counts` and
    `report`). Code that needs the same record text compares `json.dumps(r.to_dict(), sort_keys=True)`, or
    the bytes `write_run_record` would write.

    `repr` is safe to log only for a record from `parse_run_record` or `load_run_record` and its copies. It
    is not safe for a record built by calling `RunRecord(...)` directly, or one unpickled from bytes of
    unknown origin, because neither has been validated.
    """

    run_record_version: int
    run_id: str
    tool: ToolInfo
    components: tuple[ToolInfo, ...]
    command: str
    mode: str
    started_at: datetime
    finished_at: datetime
    status: str
    aborted_reason: str | None
    counts: Mapping[str, int]
    reasons: tuple[Reason, ...]
    report: dict[str, Any] | None
    started_at_text: str = field(compare=False, repr=False)
    finished_at_text: str = field(compare=False, repr=False)

    __hash__ = None  # type: ignore[assignment]

    def __repr__(self) -> str:
        return (
            f"RunRecord(run_id={self.run_id!r}, tool={self.tool.name!r}, command={self.command!r}, "
            f"mode={self.mode!r}, status={self.status!r}, counts={len(self.counts)}, "
            f"reasons={len(self.reasons)}, components={len(self.components)})"
        )

    def __reduce__(self) -> tuple[Any, tuple[Any, ...]]:
        # MappingProxyType cannot be pickled or deep-copied, so hand over counts as a plain dict and
        # rewrap it in _restore_run_record. Field values in declaration order; deepcopy copies the tuple.
        return (
            _restore_run_record,
            (
                self.run_record_version,
                self.run_id,
                self.tool,
                self.components,
                self.command,
                self.mode,
                self.started_at,
                self.finished_at,
                self.status,
                self.aborted_reason,
                dict(self.counts),
                self.reasons,
                self.report,
                self.started_at_text,
                self.finished_at_text,
            ),
        )

    def to_dict(self) -> dict[str, Any]:
        """Return a new plain record dict: the original timestamp texts, a deep copy of `report`."""
        return {
            "run_record_version": self.run_record_version,
            "run_id": self.run_id,
            "tool": _tool_dict(self.tool),
            "components": [_tool_dict(c) for c in self.components],
            "command": self.command,
            "mode": self.mode,
            "started_at": self.started_at_text,
            "finished_at": self.finished_at_text,
            "status": self.status,
            "aborted_reason": self.aborted_reason,
            "counts": dict(self.counts),
            "reasons": [{"outcome": r.outcome, "code": r.code, "count": r.count} for r in self.reasons],
            "report": copy.deepcopy(self.report),
        }


def _restore_run_record(
    run_record_version: int,
    run_id: str,
    tool: ToolInfo,
    components: tuple[ToolInfo, ...],
    command: str,
    mode: str,
    started_at: datetime,
    finished_at: datetime,
    status: str,
    aborted_reason: str | None,
    counts: dict[str, int],
    reasons: tuple[Reason, ...],
    report: dict[str, Any] | None,
    started_at_text: str,
    finished_at_text: str,
) -> RunRecord:
    """Rebuild a RunRecord for pickle and copy. It does not validate: see the RunRecord docstring."""
    return RunRecord(
        run_record_version,
        run_id,
        tool,
        components,
        command,
        mode,
        started_at,
        finished_at,
        status,
        aborted_reason,
        MappingProxyType(counts),
        reasons,
        report,
        started_at_text,
        finished_at_text,
    )


def _tool_dict(tool: ToolInfo) -> dict[str, Any]:
    return {"name": tool.name, "version": tool.version, "commit": tool.commit}


def _tool_info(value: dict[str, Any]) -> ToolInfo:
    return ToolInfo(name=value["name"], version=value["version"], commit=value["commit"])


def parse_run_record(obj: object) -> RunRecord:
    """Validate `obj` and build a RunRecord from it; raise RunRecordError with every problem found.

    Nothing on the result is shared with `obj`: later changes to the input do not reach the record.
    """
    errors = validate_run_record(obj)
    if errors:
        raise RunRecordError(errors)
    # Validation passed: `obj` is a plain dict holding exactly the schema keys, so direct lookups are safe,
    # and `report` is bounded plain JSON data with no cycles, so deepcopy is bounded too.
    assert type(obj) is dict
    started_text: str = obj["started_at"]
    finished_text: str = obj["finished_at"]
    report = obj["report"]
    return RunRecord(
        run_record_version=obj["run_record_version"],
        run_id=obj["run_id"],
        tool=_tool_info(obj["tool"]),
        components=tuple(_tool_info(c) for c in obj["components"]),
        command=obj["command"],
        mode=obj["mode"],
        started_at=datetime.fromisoformat(started_text),
        finished_at=datetime.fromisoformat(finished_text),
        status=obj["status"],
        aborted_reason=obj["aborted_reason"],
        counts=MappingProxyType(dict(obj["counts"])),
        reasons=tuple(Reason(outcome=r["outcome"], code=r["code"], count=r["count"]) for r in obj["reasons"]),
        report=None if report is None else copy.deepcopy(report),
        started_at_text=started_text,
        finished_at_text=finished_text,
    )


_ToolArg = ToolInfo | tuple[str, str, str | None]
_ReasonArg = Reason | tuple[str, str, int]


def _utc_text(param: str, value: object, errors: list[str]) -> str | None:
    """Format an aware datetime as UTC text, or add a message naming `param` and return None.

    A caught exception is reduced to a fixed problem text inside `except`; nothing is raised here, so the
    caller's RunRecordError has no __context__ and no __cause__.
    """
    # issubclass(type(...)) rather than isinstance: a spoofed or raising __class__ is never consulted.
    if not issubclass(type(value), datetime):
        errors.append(f"{param}: expected datetime, got {_type_word(value)}")
        return None
    assert isinstance(value, datetime)  # cannot fail: type(value) already passed; narrows for mypy
    problem = ""
    text: str | None = None
    try:
        if value.tzinfo is None or value.utcoffset() is None:
            problem = "must be timezone-aware"
        else:
            utc = value.astimezone(UTC)
            text = (
                f"{utc.year:04d}-{utc.month:02d}-{utc.day:02d}T"
                f"{utc.hour:02d}:{utc.minute:02d}:{utc.second:02d}.{utc.microsecond:06d}Z"
            )
    except Exception as exc:
        problem = (
            "is out of range after conversion to UTC"
            if type(exc) is OverflowError
            else "could not be converted to UTC"
        )
    if text is None:
        errors.append(f"{param}: {problem}")
    return text


def _plain_counts(errors: list[str], counts: object) -> dict[Any, Any] | None:
    """Copy `counts` into a plain dict, then check key and value types exactly.

    No user code runs: the type test uses issubclass(type(...)), the size is capped before any copy, and the
    entries are copied as a list of pairs (which hashes nothing). Keys are hashed only when every key is an
    exact str.
    """
    if not issubclass(type(counts), dict):
        errors.append(f"counts: expected object, got {_type_word(counts)}")
        return None
    assert isinstance(counts, dict)
    if dict.__len__(counts) > _MAX_ENTRIES:
        errors.append(f"counts: more than {_MAX_ENTRIES} entries")
        return None
    pairs = list(dict.items(counts))
    bad_keys = sum(1 for key, _count in pairs if type(key) is not str)
    bad_values = sum(1 for _key, count in pairs if type(count) is not int)
    if bad_keys:
        errors.append(f"counts: {_plural(bad_keys, 'non-string key')}")
    if bad_values:
        errors.append(
            f"counts: {_plural(bad_values, 'value')} that {'is' if bad_values == 1 else 'are'} not an integer"
        )
    return None if bad_keys or bad_values else dict(pairs)


def _triples(
    errors: list[str],
    param: str,
    entries: object,
    kind: type,
    fields: tuple[str, str, str],
    cap: int,
    sort_width: int,
    what: str,
) -> list[tuple[Any, Any, Any]] | None:
    """Shape and sort-key checks on a components or reasons argument; returns its entries as 3-tuples.

    Each entry is an exact `kind` or an exact 3-tuple. Work is bounded by `cap` entries.
    """
    container = type(entries)
    if container is not list and container is not tuple:
        errors.append(f"{param}: expected list or tuple, got {_type_word(entries)}")
        return None
    assert isinstance(entries, list | tuple)
    if len(entries) > cap:
        errors.append(f"{param}: more than {cap} entries")
        return None
    rows: list[tuple[Any, Any, Any]] = []
    bad_shape = 0
    for entry in entries:
        if type(entry) is kind:
            rows.append((getattr(entry, fields[0]), getattr(entry, fields[1]), getattr(entry, fields[2])))
        elif type(entry) is tuple and len(entry) == 3:
            rows.append((entry[0], entry[1], entry[2]))
        else:
            bad_shape += 1
    if bad_shape:
        errors.append(f"{param}: {_plural(bad_shape, 'item')} with a bad shape")
        return None
    # sorted() must never see a mixed or non-str key, so exact str is checked before any sort.
    bad_keys = sum(1 for row in rows if any(type(row[i]) is not str for i in range(sort_width)))
    if bad_keys:
        errors.append(f"{param}: {_plural(bad_keys, 'item')} with {what} that is not a string")
        return None
    return rows


_MAX_TOKEN_LENGTH = 40


def _sorted_if_bounded(
    rows: list[tuple[Any, Any, Any]], limits: tuple[int, ...]
) -> list[tuple[Any, Any, Any]]:
    """Sort rows by their leading str keys, but only when every key is within its maximum length.

    Comparing huge strings is unbounded work. A key over its limit makes the record invalid, and the final
    validation reports it, so the order no longer matters and the rows are left as given.
    """
    width = len(limits)
    if any(len(row[i]) > limits[i] for row in rows for i in range(width)):
        return list(rows)
    return sorted(rows, key=lambda row: row[:width])


def build_run_record(
    *,
    run_id: str,
    tool_name: str,
    tool_version: str,
    tool_commit: str | None,
    components: list[_ToolArg] | tuple[_ToolArg, ...],
    command: str,
    mode: str,
    started_at: datetime,
    finished_at: datetime,
    status: str,
    aborted_reason: str | None,
    counts: dict[str, int],
    reasons: list[_ReasonArg] | tuple[_ReasonArg, ...],
    report: dict[str, Any] | None,
) -> dict[str, Any]:
    """Build a run-record dict and validate it before returning it. Raises RunRecordError.

    Order: shape, type, depth and plain-data checks come first (messages name the parameter); only when
    they pass are the values copied, reasons sorted by (outcome, code) and components by name. The final
    validate_run_record then reports its problems with record locations. The result shares nothing
    mutable with the arguments. No message contains an input value or an input class name.
    """
    errors: list[str] = []
    started_text = _utc_text("started_at", started_at, errors)
    finished_text = _utc_text("finished_at", finished_at, errors)
    plain_counts = _plain_counts(errors, counts)
    component_rows = _triples(
        errors,
        "components",
        components,
        ToolInfo,
        ("name", "version", "commit"),
        _MAX_COMPONENTS,
        1,
        "a name",
    )
    reason_rows = _triples(
        errors,
        "reasons",
        reasons,
        Reason,
        ("outcome", "code", "count"),
        _MAX_ENTRIES,
        2,
        "an outcome or code",
    )
    report_ok = False
    if report is None:
        report_ok = True
    elif type(report) is not dict:
        errors.append(f"report: expected object or null, got {_type_word(report)}")
    else:
        report_problems = _Problems()
        _check_report(report_problems, report)
        errors.extend(report_problems.result())
        report_ok = report_problems.total == 0
    if errors:
        raise RunRecordError(errors)
    assert plain_counts is not None and component_rows is not None and reason_rows is not None and report_ok
    record: dict[str, Any] = {
        "run_record_version": RUN_RECORD_VERSION,
        "run_id": run_id,
        "tool": {"name": tool_name, "version": tool_version, "commit": tool_commit},
        "components": [
            {"name": name, "version": version, "commit": commit}
            for name, version, commit in _sorted_if_bounded(component_rows, (_MAX_TOKEN_LENGTH,))
        ],
        "command": command,
        "mode": mode,
        "started_at": started_text,
        "finished_at": finished_text,
        "status": status,
        "aborted_reason": aborted_reason,
        "counts": plain_counts,
        "reasons": [
            {"outcome": outcome, "code": code, "count": count}
            for outcome, code, count in _sorted_if_bounded(reason_rows, (_MAX_TOKEN_LENGTH, _MAX_CODE_UNITS))
        ],
        "report": None if report is None else copy.deepcopy(report),
    }
    final_errors = validate_run_record(record)
    if final_errors:
        raise RunRecordError(final_errors)
    return record


def _serialise(record: dict[str, Any]) -> bytes:
    """Canonical ASCII bytes of a validated record, refused as soon as the output passes the size cap.

    The encoder is driven chunk by chunk, so a record whose shared references would expand to far more
    than the cap (a validated report may share one string many times) is never built in full.
    """
    limit = DEFAULT_MAX_BYTES
    encoder = json.JSONEncoder(sort_keys=True, indent=2, ensure_ascii=True, allow_nan=False)
    chunks: list[str] = []
    size = 1  # the trailing newline
    for chunk in encoder.iterencode(record):
        size += len(chunk)  # ensure_ascii: one character is one byte
        if size > limit:
            raise RunRecordError("record: serialised form is larger than the size limit")
        chunks.append(chunk)
    chunks.append("\n")
    return "".join(chunks).encode("ascii")


def _destination_text(path: object) -> str:
    """Return `path` as an exact str, or raise TypeError with fixed text and no __context__.

    Only an exact str or an os.PathLike (checked on the real type, so a spoofed __class__ is never
    consulted) is accepted; a str subclass and bytes are refused. A failing __fspath__ and one that returns
    anything but an exact str are reduced to the same fixed message, which names no input class.
    """
    if type(path) is str:
        return path
    destination: object = None
    if issubclass(type(path), os.PathLike):
        assert isinstance(path, os.PathLike)  # cannot fail: the real type already passed
        try:
            destination = os.fspath(path)
        except Exception:
            destination = None
    if type(destination) is str:
        assert isinstance(destination, str)
        return destination
    raise TypeError("path must be a str or an os.PathLike[str]")


def _write_all(fd: int, data: bytes) -> None:
    """Write all of `data` to `fd`, completing partial writes; refuse a write that makes no progress.

    This loop lives outside `write_run_record` on purpose. CPython 3.13 leaves a loop's backward jump inside
    a `try` outside the exception table, and that jump is where a real SIGINT is delivered, so a
    KeyboardInterrupt there would skip the cleanup handler. Here the interrupt leaves through the call,
    which the handler covers. A test asserts `write_run_record` itself has no backward jump.
    """
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise OSError("write made no progress")
        view = view[written:]


def write_run_record(path: str | os.PathLike[str], record: dict[str, Any]) -> None:
    """Validate `record` and write it to `path` as ASCII JSON with LF line endings, atomically.

    Order: validate (RunRecordError), serialise and refuse a size over DEFAULT_MAX_BYTES, then create a
    temp file in the destination directory, copy an existing destination's permission bits onto it (POSIX
    only), write, fsync, close and os.replace. On POSIX the destination's directory is then opened
    (read-only), fsynced and closed so the rename survives a power loss; this is best effort, and an
    OSError from opening, syncing or closing the directory is ignored because the new record is already in
    place. Windows opens no directory.

    The temp file is created inside the `try`, so every interrupt after `mkstemp` returns is covered. On any
    failure, including BaseException (a KeyboardInterrupt too), the handler runs in this order: close the
    temp descriptor if it is still open, close the directory descriptor if it is still open, then unlink
    the temp name if it has not been renamed yet (the name is cleared right after `os.replace` returns).
    Errors from that cleanup are suppressed and the original exception propagates. A descriptor is marked
    closed only after `os.close` returns (close, then clear).

    The destination is untouched on any failure before `os.replace`. An interrupt after `os.replace`
    propagates with the new record already in place, and a directory-fsync OSError is swallowed. A
    read-only destination on Windows raises PermissionError from os.replace, with no retry.

    Two residuals remain. An interrupt inside `tempfile.mkstemp`, or after it returns but before its result
    is bound to the local names (one source line), can leave an empty `.<name>.*.tmp` file and its
    descriptor; the file is harmless and no `*.json` reader picks it up. The same holds on POSIX for the
    directory `os.open`: an interrupt after it returns but before `dir_fd` is bound leaks that read-only
    descriptor. An interrupt right after `os.close`
    returns, before the descriptor is marked closed, makes the handler close the same descriptor number
    again: that raises EBADF, which is suppressed, unless another thread was handed the number in that
    instant (run-record writers are single-threaded tool CLIs).
    """
    problems = validate_run_record(record)
    if problems:
        raise RunRecordError(problems)
    data = _serialise(record)
    destination = _destination_text(path)
    directory, name = os.path.split(destination)
    parent = directory or os.curdir
    fd = -1
    dir_fd = -1
    temp_name: str | None = None
    try:
        fd, temp_name = tempfile.mkstemp(prefix=f".{name}.", suffix=".tmp", dir=parent)
        if sys.platform != "win32":
            # contextlib.suppress, not try/except: CPython leaves the NOP of a nested `try:` line outside
            # every exception-table range, so an interrupt delivered on that line would skip the handler.
            mode: int | None = None
            with contextlib.suppress(FileNotFoundError):
                mode = stat.S_IMODE(os.stat(destination).st_mode)
            if mode is not None:
                os.fchmod(fd, mode)
        _write_all(fd, data)
        os.fsync(fd)
        os.close(fd)
        fd = -1
        os.replace(temp_name, destination)
        temp_name = None  # renamed: the handler has nothing left to unlink
        if sys.platform != "win32":
            with contextlib.suppress(OSError):
                dir_fd = os.open(parent, os.O_RDONLY)
                os.fsync(dir_fd)
            if dir_fd >= 0:
                with contextlib.suppress(OSError):
                    os.close(dir_fd)
                dir_fd = -1
    except BaseException:
        if fd >= 0:
            with contextlib.suppress(Exception):
                os.close(fd)
        if dir_fd >= 0:
            with contextlib.suppress(Exception):
                os.close(dir_fd)
        if temp_name is not None:
            with contextlib.suppress(Exception):
                os.unlink(temp_name)
        raise


_READ_CHUNK = 1024 * 1024
_MAX_INTEGER_DIGITS = 30
_UTF8_BOM = b"\xef\xbb\xbf"


class _HookRefusal(Exception):
    """Base of the JSON hooks' private errors. They carry no text; the message comes from a table."""


class _DuplicateKeyRefusal(_HookRefusal):
    """An object has the same key twice."""


class _ConstantRefusal(_HookRefusal):
    """The document holds NaN, Infinity or -Infinity."""


class _FloatRefusal(_HookRefusal):
    """A number literal parsed to a non-finite float."""


class _IntegerRefusal(_HookRefusal):
    """An integer literal has more than 30 digits."""


# Chosen by exception class name, so no hook text and no input text can reach a message.
_HOOK_MESSAGES = {
    "_DuplicateKeyRefusal": "file: duplicate key",
    "_ConstantRefusal": "file: NaN or Infinity",
    "_FloatRefusal": "file: non-finite number",
    "_IntegerRefusal": "file: integer literal longer than 30 digits",
}


def _object_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise _DuplicateKeyRefusal
    return result


def _parse_constant(_name: str) -> Any:
    raise _ConstantRefusal


def _parse_float(text: str) -> float:
    value = float(text)
    if not math.isfinite(value):
        raise _FloatRefusal
    return value


def _parse_int(text: str) -> int:
    # The length is checked before any conversion, so a huge literal never reaches int().
    if len(text) - text.startswith("-") > _MAX_INTEGER_DIGITS:
        raise _IntegerRefusal
    return int(text)


class _NotRegularFile(Exception):
    """The path names something other than a regular file. Private: `load_run_record` turns it into a message.

    It derives from Exception directly, never from OSError or ValueError, so the `except (OSError,
    ValueError)` block that names read failures cannot catch it by accident.
    """


def _open_regular(path: str, flags: int) -> int:
    """`opener` for the builtin `open`: open, then refuse a descriptor that is not a regular file.

    O_NONBLOCK makes opening a FIFO with no writer return at once instead of blocking; O_NOCTTY stops
    opening a terminal path from making it the process's controlling terminal. Both are 0 where the
    platform has no such flag (read with getattr, not a platform test), and neither changes how a regular
    file is read. The check is on the new descriptor, so there is no stat-then-open race, and it has to be
    made here as well as after `open`: on POSIX `FileIO` raises IsADirectoryError for a directory before
    any handle exists.

    One residual remains, the same kind as on the write side: an interrupt after `os.open` returns but
    before its result is bound to `fd` and the `try` is entered (one source line) leaks that read-only
    descriptor until the process exits.
    """
    fd = os.open(path, flags | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_NOCTTY", 0))
    try:
        # The refusal is raised inside the try, so one handler closes the descriptor for it, for an fstat
        # error and for an interrupt alike.
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise _NotRegularFile
    except BaseException:
        with contextlib.suppress(OSError):
            os.close(fd)
        raise
    return fd


def _read_capped(path: str, limit: int) -> bytes:
    """Read at most `limit` bytes, in chunks, so a large `limit` never allocates more than the file holds.

    Raises `_NotRegularFile` for anything but a regular file, before reading a byte.
    """
    parts: list[bytes] = []
    remaining = limit
    with open(path, "rb", opener=_open_regular) as handle:
        # The Windows console (CON, CONIN$) is opened without calling the opener, so check the handle too.
        if not stat.S_ISREG(os.fstat(handle.fileno()).st_mode):
            raise _NotRegularFile
        while remaining > 0:
            chunk = handle.read(min(remaining, _READ_CHUNK))
            if not chunk:
                break
            parts.append(chunk)
            remaining -= len(chunk)
    return b"".join(parts)


def load_run_record(path: str | os.PathLike[str], *, max_bytes: int = DEFAULT_MAX_BYTES) -> RunRecord:
    """Read, strictly decode, strictly parse and validate the run record at `path`.

    Steps: open the file and refuse anything that is not a regular file; read at most `max_bytes + 1` bytes
    and refuse more than `max_bytes`; refuse a UTF-8 BOM; decode as strict UTF-8; `json.loads` with hooks
    that refuse a duplicate key at any depth, NaN and Infinity, a non-finite float and an integer literal of
    more than 30 digits; then `parse_run_record`.

    A FIFO, a character device (`/dev/null`, `NUL`, `CONIN$`) and, on POSIX, a directory are refused with
    `file: not a regular file` (no class name, no path), without being read and without blocking. The check
    is made on the open descriptor, so there is no stat-then-open race. It comes after a failed open
    (`file: could not be read (<Class>)`, which is what a missing file, a Unix socket or, on Windows, a
    directory gives) and before the size cap. An interrupt after the file's `os.open` returns but before
    its descriptor is bound can leak that read-only descriptor (one source line in `_open_regular`), the
    same kind of residual as on the write side.

    A failure in the first five steps raises `RunRecordError` with one fixed message. It names the exception
    class where there was one, never an exception message, a path, a byte position or any input text, and
    no exception raised in here is attached as `__context__` or `__cause__` (called inside a caller's
    `except` block, `__context__` is the caller's own exception, as Python always sets it). A
    `RunRecordError` from validation propagates as is, with its full error list.

    `path` and `max_bytes` are caller input and are checked first. A `path` that is not an exact str or an
    os.PathLike returning an exact str raises `TypeError("path must be a str or an os.PathLike[str]")`,
    the same as `write_run_record`; a `max_bytes` that is not an exact int raises `TypeError` and a negative
    one raises `ValueError`, both with fixed text. These are programming errors, not refused files.
    """
    destination = _destination_text(path)
    if type(max_bytes) is not int:
        raise TypeError("max_bytes must be an int")
    if max_bytes < 0:
        raise ValueError("max_bytes must not be negative")

    data = b""
    failure: str | None = None
    not_regular = False
    try:
        data = _read_capped(destination, max_bytes + 1)
    except _NotRegularFile:
        not_regular = True
    except (OSError, ValueError) as exc:
        failure = type(exc).__name__
    if not_regular:
        # Raised outside the except blocks, so the error carries no __context__ or __cause__ of ours.
        raise RunRecordError("file: not a regular file")
    if failure is not None:
        raise RunRecordError(f"file: could not be read ({failure})")
    if len(data) > max_bytes:
        raise RunRecordError("file: larger than max_bytes")
    if data.startswith(_UTF8_BOM):
        raise RunRecordError("file: starts with a UTF-8 BOM")

    text = ""
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as exc:
        failure = type(exc).__name__
    if failure is not None:
        raise RunRecordError(f"file: not valid UTF-8 ({failure})")

    obj: object = None
    try:
        obj = json.loads(
            text,
            object_pairs_hook=_object_pairs,
            parse_constant=_parse_constant,
            parse_float=_parse_float,
            parse_int=_parse_int,
        )
    except (_HookRefusal, ValueError, RecursionError) as exc:
        failure = type(exc).__name__
    if failure is not None:
        if failure in _HOOK_MESSAGES:
            raise RunRecordError(_HOOK_MESSAGES[failure])
        if failure == "RecursionError":
            raise RunRecordError(f"file: nested too deeply ({failure})")
        raise RunRecordError(f"file: not valid JSON ({failure})")

    return parse_run_record(obj)
