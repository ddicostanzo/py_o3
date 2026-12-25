"""Decisions file for O3 migrations: draft writer and validator (data only, no SQL emission).

A migration is a curated JSON decisions file (spec: ``docs/specs/2026-12-03-o3-schema-migrations.md``). This module

* drafts one from two schema files (``draft_decisions``; every decision starts ``"TODO"``),
* dumps it byte-stably (``dumps_decisions`` / ``write_decisions``), and
* validates a curated file against the diff recomputed from the two schema files (``load_decisions`` for a path or
  dict plus the schemas directory, ``check_decisions`` for a dict plus two snapshots, which needs no file I/O).

Validation raises ``DecisionsError`` listing every problem; each names the offending entry or the entry to add.

Keying conventions: a column entry names its table by the NEW table name, and a rename's ``type_changes`` entry
names the NEW column. A multi-coded column (value-table storage, #270) is keyed (table, column) like any other, by
its parent table and column; a flip (the same column single in one schema and multi in the other) has an entry under
the optional ``flips`` key, which a file without it simply lacks (``version`` stays 1). The decision ``not_rename`` is the spec's ``not_renames`` list.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, fields, replace
from pathlib import Path

from base.o3_standard_value import is_placeholder_value
from migrations.diff import (
    CROSS_FAMILY,
    NARROWING,
    WIDENING,
    ColumnDef,
    ColumnDiff,
    ColumnRef,
    MigrationDiff,
    SchemaSnapshot,
    SnapshotError,
    classify_diff,
    diff_table_pair,
    find_relabels,
    parse_sql_type,
    snapshot_schema,
    value_codes,
)

VERSION = 1
TODO = "TODO"
# Tables py_o3-owned tables reference (spec premise 3): generation refuses to rename them.
PROTECTED_TABLES = ("Patient", "DVHCurve")
# The decision words per section.
TABLE_DECISIONS = COLUMN_DECISIONS = ("rename", "not_rename", TODO)
TOGGLE_DECISIONS = ("copy", "new_empty", TODO)
TYPE_DECISIONS = ("convert", "new_empty", TODO)
REMOVAL_DECISIONS = ("drop", "keep", TODO)
FLIP_DECISIONS = ("new_empty", "copy", TODO)
# Type-change categories the DDL mapping covers (widening needs no decision but is ALTER COLUMN).
DDL_TYPE_CATEGORIES = (CROSS_FAMILY, NARROWING, WIDENING)
# A type change needs a decision only in these categories.
_DECIDED_CATEGORIES = (CROSS_FAMILY, NARROWING)
# Sentinel values for a coded backfill, in priority order.
_SENTINELS = ("unknown", "not documented", "not specified", "other")


class DecisionsError(ValueError):
    """
    A decisions file is not valid for its schema pair.

    Attributes
    ----------
    problems : list[str]
        One message per problem; each names the offending item or the entry to add.
    """

    def __init__(self, problems: list[str]):
        self.problems = list(problems)
        super().__init__(f"{len(self.problems)} problem(s) in decisions file:\n- " + "\n- ".join(self.problems))


# Reviewed independently of the decisions file. Each approval must document absence across ALL
# retained parent versions. Key: from/to SHA-256, canonical flags, target table, column, label, code.
# Values are non-sensitive review references, never free-form SQL or curator-provided reasons.
MISSING_APPROVALS: dict[tuple[str, str, str, str, str, str, str], str] = {}


@dataclass(frozen=True)
class RequiredScalar:
    """A checked multi-to-required transition. No marker means that both temporal pairs must be empty."""

    table: str
    source: str
    column: str
    marker: str | None = None
    approval: str | None = None


@dataclass(frozen=True)
class ValidatedDecisions:
    """
    A decisions file that passed validation.

    Attributes
    ----------
    decisions : dict
        The decisions as loaded.
    old, new : SchemaSnapshot
        The snapshots of the ``from`` and ``to`` schemas.
    diff : MigrationDiff
        The diff with accepted table renames applied: a renamed table is in neither ``removed_tables`` nor
        ``added_tables``, and its column changes (``diff_table_pair``) are merged in under the NEW table name.
    """

    decisions: dict
    old: SchemaSnapshot
    new: SchemaSnapshot
    diff: MigrationDiff
    required_scalars: tuple[RequiredScalar, ...] = ()


# ---------------------------------------------------------------- draft


def sha256_of(path: str | Path) -> str:
    """
    Lowercase hex SHA-256 of a file's bytes (the same as ``O3SchemaVersion.SchemaSha256``).

    Parameters
    ----------
    path : str | Path
        The file.

    Returns
    -------
    str
        The digest.
    """
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def line_ending_hint(path: str | Path | bytes, recorded_sha256: object) -> str:
    """
    Explain a SHA-256 mismatch that is caused only by converted line endings.

    The comparison that decides the mismatch stays on the raw bytes; this only adds a hint to the message when the
    file with CRLF turned into LF (or LF into CRLF) hashes to the recorded SHA-256.

    Parameters
    ----------
    path : str | Path | bytes
        The schema file whose SHA-256 did not match, or its bytes when the caller has already read them (so the file
        is read once).
    recorded_sha256 : object
        The SHA-256 the decisions file records.

    Returns
    -------
    str
        A sentence starting with "; " to append to the mismatch message, or "" when the content itself differs.
    """
    data = path if isinstance(path, bytes) else Path(path).read_bytes()
    lf = data.replace(b"\r\n", b"\n")
    for variant in (lf, lf.replace(b"\n", b"\r\n")):
        if variant != data and hashlib.sha256(variant).hexdigest() == recorded_sha256:
            # the schemas directory need not be a git checkout, so do not assume git converted them (#63)
            return ("; the file differs from the recorded SHA-256 only in line endings (CRLF/LF), for example an "
                    "editor or a git checkout with core.autocrlf converted them; restore the original bytes (for a "
                    "git checkout see .gitattributes and the README)")
    return ""


def _text_form_note(old_type: str, new_type: str) -> str:
    """The CONVERT text form a convert-to-text change stores; empty when the target is not text."""
    new_family, _, _, _ = parse_sql_type(new_type)
    old_family, _, _, scale = parse_sql_type(old_type)
    if new_family != "text" or old_family == "text":
        return ""
    if old_family == "number":
        shown = "1" if not scale else "1." + "0" * scale
        return f"convert to text stores CONVERT(varchar, x): {old_type} 1 -> '{shown}'"
    return f"convert to text stores the CONVERT(varchar, x) text form of the {old_type} value"


def _column(snapshot: SchemaSnapshot, table: str, column: str):
    return next((c for c in snapshot.tables[table].columns if c.name == column), None)


def required_destinations(diff: MigrationDiff, new: SchemaSnapshot) -> dict[tuple[str, str], str]:
    """Destination -> source. A multi comparison deliberately suppresses nullability, so read the target."""
    pairs = [(f.table, f.column, f.column) for f in diff.flips if f.direction == "multi_to_single"]
    pairs.extend((t.table, t.old, t.new) for t in diff.toggles if t.old_multi and not t.new_multi)
    result = {}
    for table, src, dst in pairs:
        col = _column(new, table, dst)
        if col is not None and not col.multi and not col.nullable:
            key = table, dst
            if key in result:
                raise DecisionsError([f"ambiguous multi sources for required target {table}.{dst}"])
            result[key] = src
    return result


def _sentinel(values: tuple[str, ...]) -> str:
    """First list member equal (case-insensitively, whole string) to Unknown, Not documented, Not specified, Other."""
    for sentinel in _SENTINELS:
        for value in values:
            if value.lower() == sentinel:
                return value
    return TODO


def _relabel_entry(relabel) -> dict:
    """One ``relabels`` entry of a draft: the code, where it is now and its old and new label (information only)."""
    entry = {"code": relabel.code, "table": relabel.new_table, "column": relabel.new_column,
             "from_label": relabel.old_label, "to_label": relabel.new_label}
    if (relabel.old_table, relabel.old_column) != (relabel.new_table, relabel.new_column):
        entry.update(from_table=relabel.old_table, from_column=relabel.old_column)
    return entry


def draft_decisions(from_path: str | Path, to_path: str | Path, *, phi_allowed: bool = False, clean: bool = False,
                    include_lookup: bool = False, include_patient_hash: bool = False) -> dict:
    """
    Draft a decisions file for a schema pair; every decision is ``"TODO"`` unless pre-filled.

    Lists every NumericCode match (rename candidate or toggle), every cross-family type change and in-family
    narrowing, every removal and every NOT NULL addition needing a backfill; nothing that needs no decision. A pair
    sharing a NumericCode appears only in ``renames`` / ``toggles``, never as a removal or backfill (validation asks
    for those entries once the pair is decided). A coded backfill is pre-filled with the first target-list member
    matching Unknown, Not documented, Not specified, then Other, with reason ``"TODO"``. The last key, ``relabels``,
    lists every NumericCode whose lookup row the migration rewrites (a new label or a new attribute, ``find_relabels``)
    for information only: it needs no decision and validation ignores it. A flip (``diff.flips``) is listed under the
    optional ``flips`` key, after ``backfills`` and before ``relabels``, only when the diff has one: ``table``,
    ``column``, ``decision`` and ``reason`` (``"TODO"``), then ``direction`` and the old and new value lists by
    NumericCode (``from_codes`` / ``to_codes``, information only). A multi entry never gets a type change, nullability
    or backfill entry. Required scalar destinations of multi transitions get a separate empty-proof TODO.

    Parameters
    ----------
    from_path, to_path : str | Path
        The old and new O3 JSON schema files.
    phi_allowed, clean, include_lookup, include_patient_hash : bool
        The build flags the database is built with.

    Returns
    -------
    dict
        The draft, in the key order of the decisions file shape.

    Raises
    ------
    DecisionsError
        If a snapshot holds a coded column whose values and codes differ in length (``SnapshotError``); the message
        names the column only.
    """
    flags = dict(phi_allowed=phi_allowed, clean=clean, include_lookup=include_lookup,
                 include_patient_hash=include_patient_hash)
    old = snapshot_schema(from_path, **flags)
    new = snapshot_schema(to_path, **flags)
    diff = classify_diff(old, new)
    try:
        relabels = [_relabel_entry(r) for r in find_relabels(old, new)]
    except SnapshotError as exc:  # a snapshot from a schema file always has one code per value; a damaged one stops here
        raise DecisionsError([f"cannot draft the relabels: {exc}"]) from exc

    paired_old = {(r.table, r.old) for r in (*diff.rename_candidates, *diff.toggles)}
    paired_new = {(r.table, r.new) for r in (*diff.rename_candidates, *diff.toggles)}
    paired_tables = {c.old for c in diff.table_rename_candidates}
    for child, src, dst in implied_fk_renames(old, new, {c.old: c.new for c in diff.table_rename_candidates}):
        paired_old.add((child, src))
        paired_new.add((child, dst))

    removals = [{"table": t, "column": None, "decision": TODO, "reason": TODO}
                for t in diff.removed_tables if t not in paired_tables]
    removals += [{"table": r.table, "column": r.column, "decision": TODO, "reason": TODO}
                 for r in diff.removed_columns if (r.table, r.column) not in paired_old]

    backfills = []
    for ref in diff.added_columns:
        col = _column(new, ref.table, ref.column)
        if col.nullable or (ref.table, ref.column) in paired_new:
            continue
        value = _sentinel(col.values) if col.coded else TODO
        backfills.append({"table": ref.table, "column": ref.column, "value": value, "reason": TODO})

    for table, column in required_destinations(diff, new):
        backfills.append({"table": table, "column": column, "require_empty": TODO, "reason": TODO})

    draft = {
        "version": VERSION,
        "from": {"file": Path(from_path).name, "sha256": sha256_of(from_path)},
        "to": {"file": Path(to_path).name, "sha256": sha256_of(to_path)},
        "renames": {
            "tables": [{"from": c.old, "to": c.new, "decision": TODO, "reason": TODO}
                       for c in diff.table_rename_candidates],
            "columns": [{"table": c.table, "from": c.old, "to": c.new, "decision": TODO, "reason": TODO}
                        for c in diff.rename_candidates],
        },
        "toggles": [{"table": t.table, "from": t.old, "to": t.new, "decision": TODO, "reason": TODO}
                    for t in diff.toggles],
        "type_changes": [{"table": t.table, "column": t.column, "from_type": t.old_type, "to_type": t.new_type,
                          "decision": TODO, "note": _text_form_note(t.old_type, t.new_type), "reason": TODO}
                         for t in diff.type_changes if t.category in _DECIDED_CATEGORIES],
        "removals": removals,
        "backfills": backfills,
    }
    if diff.flips:  # the key exists only for a flip, so a draft without one is byte-for-byte as before
        draft["flips"] = [{"table": f.table, "column": f.column, "decision": TODO, "reason": TODO,
                           "direction": f.direction, "from_codes": list(f.old_codes), "to_codes": list(f.new_codes)}
                          for f in diff.flips]
    draft["relabels"] = relabels
    return draft


def dumps_decisions(decisions: dict) -> str:
    """
    Serialize decisions byte-stably: insertion key order, ``indent=2``, a trailing newline.

    Parameters
    ----------
    decisions : dict
        A decisions dict (as ``draft_decisions`` returns it).

    Returns
    -------
    str
        The JSON text.
    """
    return json.dumps(decisions, indent=2, ensure_ascii=False) + "\n"


def write_decisions(decisions: dict, path: str | Path) -> None:
    """
    Write decisions to ``path`` as UTF-8 with ``\\n`` line ends (see ``dumps_decisions``).

    Parameters
    ----------
    decisions : dict
        The decisions.
    path : str | Path
        The file to create or overwrite.
    """
    Path(path).write_bytes(dumps_decisions(decisions).encode("utf-8"))


# ---------------------------------------------------------------- validation


class _Problems:
    """Collects problems; ``entries`` indexes a section by key, flagging malformed and duplicate entries."""

    def __init__(self) -> None:
        self.items: list[str] = []

    def add(self, message: str) -> None:
        self.items.append(message)

    def entries(self, section: str, items, keyfn) -> dict:
        found: dict = {}
        for item in items or []:
            try:
                key = keyfn(item)
            except (KeyError, TypeError):
                self.add(f"malformed {section} entry (missing key fields): {item!r}")
                continue
            if key in found:
                self.add(f"duplicate {section} entry {_name(key)}")
                continue
            found[key] = item
        return found

    def audit(self, section: str, found: dict, required: dict, maybe=(), stale_why=None, decisions=None) -> dict:
        """
        Compare indexed entries with the required keys.

        ``required`` maps key to the message for a missing entry; ``maybe`` keys are allowed but not required.
        Returns the found entries that are required or allowed. ``decisions`` (allowed words) turns on the
        decision and reason checks.
        """
        kept = {}
        for key, entry in found.items():
            if key not in required and key not in maybe:
                why = stale_why(key) if stale_why else "it is not in the diff"
                self.add(f"stale decision: {section} entry {_name(key)}: {why}")
                continue
            kept[key] = entry
            if decisions is not None:
                decision = entry.get("decision")
                if _is_todo(decision):
                    self.add(f"TODO decision in {section} entry {_name(key)}")
                elif decision not in decisions:
                    self.add(f"invalid decision {decision!r} in {section} entry {_name(key)}; "
                             f"use one of {', '.join(d for d in decisions if d != TODO)}")
            if _is_todo(entry.get("reason")):
                self.add(f"TODO reason in {section} entry {_name(key)}")
        for key, message in required.items():
            if key not in found:
                self.add(f"missing decision: {message}")
        return kept


def _is_todo(value) -> bool:
    """Whether a decision, reason or value is still the TODO placeholder (any case, surrounding spaces ignored)."""
    return isinstance(value, str) and value.strip().upper() == TODO


def _name(key: tuple) -> str:
    """Human name of an entry key: ``T.C``, ``A -> B``, or ``T.C -> D`` (a trailing ``None`` is a table)."""
    if len(key) == 3:
        return f"{key[0]}.{key[1]} -> {key[2]}"
    if len(key) == 2 and key[1] is None:
        return f"table {key[0]}"
    return ".".join(str(k) for k in key)


def implied_fk_renames(old: SchemaSnapshot, new: SchemaSnapshot,
                       table_renames: dict[str, str]) -> list[tuple[str, str, str]]:
    """
    Child foreign key columns a table rename renames with it (spec, Generated script step 6).

    A child table that references ``A`` through ``AId`` in the old schema and ``B`` through ``BId`` in the new one,
    for an accepted rename ``A -> B``, has its FK column renamed by the migration; it is neither a removal nor an
    addition and needs no decision.

    Parameters
    ----------
    old, new : SchemaSnapshot
        The ``from`` and ``to`` snapshots.
    table_renames : dict[str, str]
        Accepted (or candidate) table renames, old name to new name.

    Returns
    -------
    list[tuple[str, str, str]]
        ``(child table, old column, new column)`` per implied rename, child tables in name order.
    """
    out = []
    for old_name, new_name in table_renames.items():
        old_col, new_col = f"{old_name}Id", f"{new_name}Id"
        for child in sorted(set(old.tables) & set(new.tables)):
            before, after = old.tables[child], new.tables[child]
            old_cols = {c.name for c in before.columns}
            new_cols = {c.name for c in after.columns}
            if (any(fk.referenced_table == old_name for fk in before.foreign_keys)
                    and any(fk.referenced_table == new_name for fk in after.foreign_keys)
                    and old_col in old_cols and old_col not in new_cols
                    and new_col in new_cols and new_col not in old_cols):
                out.append((child, old_col, new_col))
    return out


def _effective_diff(old: SchemaSnapshot, new: SchemaSnapshot, raw: MigrationDiff,
                    accepted: dict[str, str]) -> MigrationDiff:
    """Apply accepted table renames: drop the pair from the table lists, merge its column diff under the new name,
    and drop the child FK columns each rename carries (``implied_fk_renames``) from the removed/added lists."""
    implied = implied_fk_renames(old, new, accepted)
    gone = {(t, o) for t, o, _ in implied}
    born = {(t, n) for t, _, n in implied}
    merged = {f.name: list(getattr(raw, f.name)) for f in fields(ColumnDiff)}
    merged["removed_columns"] = [r for r in merged["removed_columns"] if (r.table, r.column) not in gone]
    merged["added_columns"] = [a for a in merged["added_columns"] if (a.table, a.column) not in born]
    for old_name, new_name in accepted.items():
        part = diff_table_pair(old.tables[old_name], new.tables[new_name])
        part = replace(part, removed_columns=tuple(ColumnRef(new_name, r.column) for r in part.removed_columns))
        for name in merged:
            merged[name].extend(getattr(part, name))
    return replace(
        raw,
        removed_tables=tuple(t for t in raw.removed_tables if t not in accepted),
        added_tables=tuple(t for t in raw.added_tables if t not in accepted.values()),
        **{name: tuple(v) for name, v in merged.items()},
    )


def _conflicts(problems: _Problems, accepted: list[tuple[str, tuple, tuple]]) -> None:
    """Two accepted renames/copies sharing a source or a target (``accepted``: label, source key, target key)."""
    for index in (1, 2):
        seen: dict = {}
        for label, source, target in accepted:
            key = (source, target)[index - 1]
            if key in seen:
                kind = "source" if index == 1 else "target"
                problems.add(f"conflicting decisions share a {kind} ({_name(key)}): {seen[key]} and {label}")
            else:
                seen[key] = label


def _reason(entry: dict) -> bool:
    reason = entry.get("reason")
    return isinstance(reason, str) and bool(reason.strip()) and not _is_todo(reason)


def _required_scalar(decisions: dict, new: SchemaSnapshot, table: str, src: str, col: ColumnDef,
                     entry: dict, storage: dict, removal: dict) -> RequiredScalar:
    """Validate the two disjoint shapes without passing either through generic addition backfills."""
    dst = col.name
    prefix = f"backfills entry {table}.{dst}: "
    if col.source != "attribute" or col.multi or col.nullable:
        raise DecisionsError([prefix + "expected a required scalar attribute"])
    if not _reason(storage) or not _reason(entry):
        raise DecisionsError([prefix + "both the storage decision and backfill need a nonblank reason"])
    if src != dst and (removal.get("decision") != "keep" or not _reason(removal)):
        raise DecisionsError([prefix + f"retain {table}.{src} with a keep removal and reason"])
    allowed = ("new_empty", "copy") if col.coded else ("new_empty",)
    if storage.get("decision") not in allowed:
        raise DecisionsError([prefix + "invalid storage decision for a required scalar"])
    fields = {"table", "column", "reason"}
    if set(entry) == fields | {"require_empty"} and entry["require_empty"] is True:
        return RequiredScalar(table, src, dst)
    if set(entry) != fields | {"missing_value"} or not col.coded or storage["decision"] != "new_empty":
        raise DecisionsError([prefix + "use require_empty: true or an approved missing_value on a coded flip "
                              "with new_empty"])
    name = entry["missing_value"]
    if (not isinstance(name, str) or not name.strip() or _is_todo(name) or name in col.codes
            or is_placeholder_value(name)):
        raise DecisionsError([prefix + "expected a target missingness label"])
    try:
        codes = value_codes(col, name)
    except SnapshotError as exc:
        raise DecisionsError([prefix + "invalid target code mapping"]) from exc
    if len(codes) != 1 or not codes[0]:
        raise DecisionsError([prefix + "missing_value must resolve to exactly one target code"])
    hashes = tuple((decisions.get(side) or {}).get("sha256") for side in ("from", "to"))
    if not all(isinstance(h, str) and len(h) == 64 for h in hashes):
        raise DecisionsError([prefix + "missing_value requires pinned schemas"])
    approval = MISSING_APPROVALS.get((hashes[0], hashes[1], ",".join(new.build_flags), table, dst, name, codes[0]))
    if not approval or not approval.isascii() or not approval.replace("-", "").isalnum():
        raise DecisionsError([prefix + "missing_value has no matching reviewed approval"])
    return RequiredScalar(table, src, dst, name, approval)


def check_decisions(decisions: dict, old: SchemaSnapshot, new: SchemaSnapshot) -> ValidatedDecisions:
    """
    Validate decisions against two snapshots (no file I/O; SHA-256 is checked by ``load_decisions``).

    Refuses, naming the item: a ``"TODO"`` decision, value or reason; a change that needs a decision but has none; a
    decision naming a change not in the diff; a rename of ``Patient`` or ``DVHCurve``; two accepted renames or copy
    toggles sharing a source or target; a change kind with no DDL mapping; a missing removal entry (for a removed
    column or table not carried over by a rename or copy) or backfill (for a NOT NULL addition not carried over, and
    for a ``new_empty`` type change on a NOT NULL column); a removal, backfill or type_changes entry that is stale; a
    coded backfill outside the target value list or naming a value the list gives two codes; a nullable backfill
    that is not exactly ``true``, that also has a value, or that is on a column that is not coded or whose list has an
    Unknown-like member. For multi-coded columns (#270) it also refuses: a flip with no ``flips`` entry, a ``TODO`` or
    invalid decision on one (``new_empty`` or ``copy``), a stale one; a ``copy`` toggle with a multi side; a backfill
    on a multi column; and a rename between a single and a multi column (a rename and a flip in one step). A
    same-name coded flag change is refused as having no DDL mapping, except a plain <-> multi toggle decided
    ``new_empty`` (the script sets the old storage aside as a flip does).

    The ``relabels`` section of a draft is information only and is not read here.

    Parameters
    ----------
    decisions : dict
        The decisions file content.
    old, new : SchemaSnapshot
        Snapshots of the ``from`` and ``to`` schemas under the same build flags.

    Returns
    -------
    ValidatedDecisions
        The decisions with both snapshots and the effective diff.

    Raises
    ------
    DecisionsError
        With every problem found.
    """
    problems = _Problems()
    raw = classify_diff(old, new)
    renames = decisions.get("renames") or {}

    # ---- table renames
    found = problems.entries("renames.tables", renames.get("tables"), lambda e: (e["from"], e["to"]))
    required = {(c.old, c.new): f"add a renames.tables entry for {c.old} -> {c.new} (rename or not_rename)"
                for c in raw.table_rename_candidates}
    for key, entry in found.items():
        if entry.get("decision") == "rename" and key[0] in PROTECTED_TABLES:
            problems.add(f"table rename of {key[0]} is refused: py_o3-owned tables reference it "
                         f"(renames.tables entry {_name(key)})")
    kept_tables = problems.audit("renames.tables", found, required, decisions=TABLE_DECISIONS,
                                 stale_why=lambda k: "it is not a table NumericCode match in the diff")
    kept = kept_tables
    accepted_tables = {k[0]: k[1] for k, e in kept.items() if e.get("decision") == "rename"}
    # A protected rename never reaches the effective diff: it is already refused above.
    accepted_tables = {a: b for a, b in accepted_tables.items() if a not in PROTECTED_TABLES}
    undecided_tables = {k[0] for k, e in kept.items() if e.get("decision") not in ("rename", "not_rename")}
    _conflicts(problems, [(f"table rename {_name(k)}", (k[0],), (k[1],)) for k, e in kept.items()
                          if e.get("decision") == "rename"])

    diff = _effective_diff(old, new, raw, accepted_tables)

    # ---- change kinds with no DDL mapping
    for t in diff.type_changes:
        if t.category not in DDL_TYPE_CATEGORIES:
            problems.add(f"change kind '{t.category}' has no DDL mapping: type change {t.table}.{t.column}")
    for item in (*diff.rename_candidates, *diff.toggles):
        category = item.comparison.type_category
        if category is not None and category not in DDL_TYPE_CATEGORIES:
            problems.add(f"change kind '{category}' has no DDL mapping: {item.table}.{item.old} -> {item.new}")
    toggle_entries = decisions.get("toggles")
    same_name_new_empty = {(e["table"], e["from"]) for e in (toggle_entries if isinstance(toggle_entries, list) else [])
                           if isinstance(e, dict) and isinstance(e.get("table"), str) and isinstance(e.get("from"), str)
                           and e.get("from") == e.get("to") and e.get("decision") == "new_empty"}
    for t in diff.toggles:
        # #270 D11: a same-name plain <-> multi toggle with new_empty sets the old storage aside as a flip does; every
        # other same-name toggle (and a copy, which would write data) stays refused
        if t.old == t.new and not ((t.old_multi or t.new_multi) and (t.table, t.old) in same_name_new_empty):
            problems.add(f"change kind 'same-name toggle' has no DDL mapping: {t.table}.{t.old} "
                         f"changes its coded flag without a new name")

    # ---- column renames and toggles
    found = problems.entries("renames.columns", renames.get("columns"), lambda e: (e["table"], e["from"], e["to"]))
    required = {(c.table, c.old, c.new): f"add a renames.columns entry for {c.table}.{c.old} -> {c.new} "
                                         f"(rename or not_rename)" for c in diff.rename_candidates}
    renames_kept = problems.audit("renames.columns", found, required, decisions=COLUMN_DECISIONS,
                                  stale_why=lambda k: "it is not a NumericCode match in the diff")
    found = problems.entries("toggles", decisions.get("toggles"), lambda e: (e["table"], e["from"], e["to"]))
    required = {(t.table, t.old, t.new): f"add a toggles entry for {t.table}.{t.old} -> {t.new} (copy or new_empty)"
                for t in diff.toggles}
    toggles_kept = problems.audit("toggles", found, required, decisions=TOGGLE_DECISIONS,
                                  stale_why=lambda k: "it is not a coded/plain toggle in the diff")

    # ---- multi columns (#270): a rename that is also a flip, and a copy that would write data
    for (table, src, dst), entry in renames_kept.items():
        pair = next(c for c in diff.rename_candidates if (c.table, c.old, c.new) == (table, src, dst))
        if entry.get("decision") == "rename" and pair.old_multi != pair.new_multi:
            problems.add(f"rename {_name((table, src, dst))} is refused: it changes the column between single and "
                         f"multi storage, a rename and a flip in one step; decide not_rename, or curate it as two "
                         f"steps")
    for (table, src, dst), entry in toggles_kept.items():
        pair = next(t for t in diff.toggles if (t.table, t.old, t.new) == (table, src, dst))
        if entry.get("decision") == "copy" and (pair.old_multi or pair.new_multi):
            side = "old" if pair.old_multi else "new"
            problems.add(f"copy toggle {_name((table, src, dst))} is refused: its {side} side is multi (value-table "
                         f"storage) and a copy would write data; use new_empty")

    carried = []  # (label, source key, target key) of accepted renames and copy toggles
    undecided = []
    for section, kept, accept in (("rename", renames_kept, "rename"), ("copy toggle", toggles_kept, "copy")):
        for (table, src, dst), entry in kept.items():
            if entry.get("decision") == accept:
                carried.append((f"{section} {table}.{src} -> {dst}", (table, src), (table, dst)))
            elif entry.get("decision") not in ("not_rename", "new_empty"):
                undecided.append(((table, src), (table, dst)))
    _conflicts(problems, carried)
    consumed = {src for _, src, _ in carried}
    produced = {dst for _, _, dst in carried}
    maybe_old = {s for s, _ in undecided}
    maybe_new = {d for _, d in undecided}
    undecided_pairs = {k[0]: k[1] for k, e in kept_tables.items() if k[0] in undecided_tables}
    for child, src, dst in implied_fk_renames(old, new, undecided_pairs):
        maybe_old.add((child, src))
        maybe_new.add((child, dst))
    produced_by_copy = {(t, d) for (t, _, d), e in toggles_kept.items() if e.get("decision") == "copy"}

    def new_column(table: str, name: str):
        return _column(new, table, name) if table in new.tables else None

    # ---- type changes: flat cross-family changes and narrowings, plus accepted renames whose definition changes
    required = {(t.table, t.column): f"add a type_changes entry for {t.table}.{t.column} "
                                     f"({t.old_type} -> {t.new_type}; convert or new_empty)"
                for t in diff.type_changes if t.category in _DECIDED_CATEGORIES}
    maybe = set()
    for (table, src, dst), entry in renames_kept.items():
        cmp = next(c.comparison for c in diff.rename_candidates if (c.table, c.old, c.new) == (table, src, dst))
        if cmp.type_category not in _DECIDED_CATEGORIES:
            continue
        if entry.get("decision") == "rename":
            required[(table, dst)] = (f"add a type_changes entry for {table}.{dst} (the accepted rename from {src} "
                                      f"changes {cmp.old_type} -> {cmp.new_type}; convert or new_empty)")
        elif entry.get("decision") not in ("not_rename",):
            maybe.add((table, dst))

    def type_stale(key):
        if key in produced_by_copy:
            return "a copy toggle implies convert and needs no type_changes entry"
        return "it is not a cross-family change or narrowing on a surviving column"

    found = problems.entries("type_changes", decisions.get("type_changes"), lambda e: (e["table"], e["column"]))
    types_kept = problems.audit("type_changes", found, required, maybe, type_stale, TYPE_DECISIONS)
    for key, entry in types_kept.items():
        want = next(((t.old_type, t.new_type) for t in diff.type_changes if (t.table, t.column) == key), None)
        if want is None:
            want = next(((c.comparison.old_type, c.comparison.new_type) for c in diff.rename_candidates
                         if (c.table, c.new) == key), None)
        if want is not None and (entry.get("from_type"), entry.get("to_type")) != want:
            problems.add(f"type_changes entry {_name(key)} says {entry.get('from_type')} -> {entry.get('to_type')} "
                         f"but the diff has {want[0]} -> {want[1]}")
    type_new_empty = {k for k, e in types_kept.items() if e.get("decision") == "new_empty"}

    # ---- removals
    required, maybe = {}, set()
    for r in diff.removed_columns:
        key = (r.table, r.column)
        if key in consumed:
            continue
        if key in maybe_old:
            maybe.add(key)
        else:
            required[key] = (f"add a removals entry for {r.table}.{r.column} (drop or keep)")
    for table in diff.removed_tables:
        if table in undecided_tables:
            maybe.add((table, None))
        else:
            required[(table, None)] = f"add a removals entry for table {table} (drop or keep)"

    def removal_stale(key):
        if key in consumed:
            return "its values carry over through the accepted rename or copy, so it is not removed"
        return "it is not a removed column or table in the diff"

    found = problems.entries("removals", decisions.get("removals"), lambda e: (e["table"], e["column"]))
    removals_kept = problems.audit("removals", found, required, maybe, removal_stale, REMOVAL_DECISIONS)
    for (table, column), entry in found.items():
        if column is None and table in PROTECTED_TABLES and entry.get("decision") == "drop":
            problems.add(f"table drop of {table} is refused: py_o3-owned tables reference it (removals entry "
                         f"{_name((table, column))})")

    # ---- flips (validate before checking the storage-specific backfills)
    found = problems.entries("flips", decisions.get("flips"), lambda e: (e["table"], e["column"]))
    required = {(f.table, f.column): f"add a flips entry for {f.table}.{f.column} "
                f"({f.direction.replace('_to_', ' -> ')}; new_empty or copy)"
                for f in diff.flips}
    flips_kept = problems.audit("flips", found, required, decisions=FLIP_DECISIONS,
                                stale_why=lambda k: "it is not a single/multi flip of a surviving column in the diff")

    # ---- backfills
    destinations = required_destinations(diff, new)
    scalars = []
    required, maybe = {}, set()
    for ref in diff.added_columns:
        key = (ref.table, ref.column)
        col = new_column(*key)
        if col is None or col.nullable or key in produced:
            continue
        if col.source == "relationship":
            # any backfill would invent a parent link for every existing row
            if key not in maybe_new:
                problems.add(f"change kind 'new NOT NULL foreign key column' has no safe mapping: {ref.table}."
                             f"{ref.column} (a backfill would point every existing row at one invented parent)")
            continue
        if key in maybe_new:
            maybe.add(key)
        else:
            required[key] = f"add a backfills entry for {ref.table}.{ref.column} (NOT NULL; value and reason)"
    for key in type_new_empty:
        col = new_column(*key)
        if col is not None and not col.nullable:
            required[key] = (f"add a backfills entry for {key[0]}.{key[1]} (NOT NULL; the new_empty type change "
                             f"adds the column empty)")

    for key in destinations:
        required[key] = (f"add a backfills entry for {_name(key)} (required after multi storage, "
                         f"use require_empty: true or an approved coded new_empty missing_value and a reason)")

    def backfill_stale(key):
        if key in produced:
            return "its values carry over through the accepted rename or copy, so it needs no backfill"
        col = new_column(*key)
        if col is not None and col.multi:
            return "it is a multi column (value-table storage): a backfill cannot apply to it"
        if col is not None and col.nullable:
            return "the target is nullable and needs no backfill"
        return "it is not a new NOT NULL column (or a new_empty type change) in the diff"

    found = problems.entries("backfills", decisions.get("backfills"), lambda e: (e["table"], e["column"]))
    backfills_kept = problems.audit("backfills", found, required, maybe, backfill_stale)
    for key, entry in backfills_kept.items():
        value = entry.get("value")
        col = new_column(*key)
        if key in destinations:
            table, dst = key
            src = destinations[key]
            storage = flips_kept.get(key) if col.coded else toggles_kept.get((table, src, dst))
            try:
                scalars.append(_required_scalar(decisions, new, table, src, col, entry, storage or {},
                                                removals_kept.get((table, src), {})))
            except DecisionsError as exc:
                problems.items.extend(exc.problems)
            continue
        if "require_empty" in entry or "missing_value" in entry:
            problems.add(f"backfills entry {_name(key)}: multi transition strategy on an ordinary addition")
            continue
        if "nullable" in entry:
            if entry["nullable"] is not True:
                problems.add(f"backfills entry {_name(key)}: nullable must be true, got {entry['nullable']!r}")
            if "value" in entry:
                problems.add(f"backfills entry {_name(key)}: set value or nullable, not both")
            if col is None or not col.coded or _sentinel(col.values) != TODO:
                problems.add(f"backfills entry {_name(key)}: nullable is only for a coded column whose value list "
                             f"has no Unknown, Not documented, Not specified or Other member")
            continue
        if _is_todo(value):
            hint = ""
            if col is not None and col.coded and _sentinel(col.values) == TODO:
                hint = ' (the list has no Unknown-like member: pick a value or set "nullable": true)'
            problems.add(f"TODO value in backfills entry {_name(key)}{hint}")
        elif not isinstance(value, str):
            problems.add(f"backfills entry {_name(key)} needs a text value, got {value!r}")
        elif col is not None and col.coded:
            try:
                codes = value_codes(col, value)
            except SnapshotError as exc:  # a definition without one code per value cannot resolve any name
                problems.add(f"backfills entry {_name(key)}: {exc}")
                continue
            if not codes:
                problems.add(f"backfills entry {_name(key)}: value {value!r} is not in the target value list")
            elif len(codes) > 1:  # the column stores a code, and a name with two codes cannot pick one
                problems.add(f"backfills entry {_name(key)}: value {value!r} is ambiguous: the target value list "
                             f"gives it more than one code")

    if problems.items:
        raise DecisionsError(problems.items)
    return ValidatedDecisions(decisions, old, new, diff, tuple(scalars))


def load_decisions(source: dict | str | Path, schemas_dir: str | Path, *, phi_allowed: bool = False,
                   clean: bool = False, include_lookup: bool = False,
                   include_patient_hash: bool = False) -> ValidatedDecisions:
    """
    Load decisions (a dict or a JSON file path), check both schema files' SHA-256, and validate.

    The diff is recomputed from the two schema files named in the decisions, looked up in ``schemas_dir``; the files
    are read, never written.

    Parameters
    ----------
    source : dict | str | Path
        The decisions content or the path of the decisions file.
    schemas_dir : str | Path
        Directory holding the schema files named in ``from`` / ``to``.
    phi_allowed, clean, include_lookup, include_patient_hash : bool
        The build flags (see ``draft_decisions``).

    Returns
    -------
    ValidatedDecisions
        The validated decisions with snapshots and effective diff.

    Raises
    ------
    DecisionsError
        On a malformed file, a missing schema file, a SHA-256 mismatch, or any validation problem.
    """
    if isinstance(source, dict):
        decisions = source
    else:
        try:
            decisions = json.loads(Path(source).read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise DecisionsError([f"cannot read decisions file {Path(source).name}: {exc}"]) from exc
    if not isinstance(decisions, dict) or decisions.get("version") != VERSION:
        raise DecisionsError([f"unsupported decisions file: expected a JSON object with version {VERSION}"])

    paths, problems = {}, []
    for side in ("from", "to"):
        info = decisions.get(side) or {}
        name = info.get("file")
        if not isinstance(name, str) or Path(name).name != name or not name:
            problems.append(f"'{side}' needs a schema file basename, got {name!r}")
            continue
        path = Path(schemas_dir) / name
        if not path.is_file():
            problems.append(f"'{side}' schema file {name} not found in the schemas directory")
        elif (digest := hashlib.sha256(data := path.read_bytes()).hexdigest()) != info.get("sha256"):
            problems.append(f"SHA-256 mismatch for '{side}' schema file {name}: the decisions file records "
                            f"{str(info.get('sha256'))[:12]}..., the file is {digest[:12]}..."
                            f"{line_ending_hint(data, info.get('sha256'))}")
        else:
            paths[side] = path
    if problems:
        raise DecisionsError(problems)

    flags = dict(phi_allowed=phi_allowed, clean=clean, include_lookup=include_lookup,
                 include_patient_hash=include_patient_hash)
    return check_decisions(decisions, snapshot_schema(paths["from"], **flags), snapshot_schema(paths["to"], **flags))


__all__ = [
    "DecisionsError", "ValidatedDecisions", "check_decisions", "draft_decisions", "dumps_decisions", "implied_fk_renames",
    "line_ending_hint", "load_decisions", "sha256_of", "write_decisions",
]

if __name__ == "__main__":
    pass
