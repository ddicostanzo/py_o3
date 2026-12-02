"""DVHMetrics template loader and structure-ID matcher.

Follows the rules document for the vendored templates exactly (version 1 schema, whole-ID case-insensitive
matching, explicit members before rule matches, earlier groups win, member order). The one deviation forced by
the engine is that ``\\z`` is rewritten to ``\\Z`` before compiling, because the ``regex`` package rejects
``\\z``; validation compiles the rewritten pattern.

PHI: structure IDs and ROI names are PHI. Nothing here logs one; warnings carry template patterns (template
content), group names and counts only.

Typical use::

    template = load_shipped_template("Thorax")
    membership = resolve_groups(template.groups, roi_names)
    for resolved in membership.groups:
        resolved.members          # structure IDs in member order; the first is the representative
"""
from __future__ import annotations

import json
import logging
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

import regex

logger = logging.getLogger(__name__)

TEMPLATE_DIR = Path(__file__).resolve().parents[1] / "Resources" / "dvh_templates"
MATCH_TIMEOUT = 0.1  # seconds per match; module-level so tests can shrink it

INCLUDE = "Include"
EXCLUDE = "Exclude"
RULE_TYPES = (INCLUDE, EXCLUDE)
RULE_MODES = ("BeginsWith", "Contains", "EndsWith", "Exact", "Regex")
TARGET_TYPES = ("PTV", "CTV", "GTV")


class TemplateError(ValueError):
    """A template file is invalid. The message names the file or group, never a structure ID."""


# --------------------------------------------------------------------------- regex engine

# An odd run of backslashes before z is `\z`; an even run is an escaped backslash followed by a literal z.
_BACKSLASH_Z = re.compile(r"(?<!\\)((?:\\\\)*)\\z")
_regex_cache: dict[str, regex.Pattern[str] | None] = {}
_warned: set[tuple[str, str]] = set()


def rewrite_pattern(pattern: str) -> str:
    """Rewrite .NET ``\\z`` (strict end of string) to ``\\Z``, the ``regex`` spelling.

    Args:
        pattern: Pattern text, already stripped.

    Returns:
        The pattern with every ``\\z`` replaced by ``\\Z``.
    """
    return _BACKSLASH_Z.sub(r"\1\\Z", pattern)


def validate_regex(pattern: str) -> str | None:
    """Compile the rewritten pattern on its own.

    Args:
        pattern: Pattern text (stripped before compiling).

    Returns:
        None when it compiles, otherwise the compiler's error text.
    """
    try:
        regex.compile(rewrite_pattern(pattern.strip()), regex.IGNORECASE)
    except regex.error as exc:
        return str(exc)
    return None


def reset_cache() -> None:
    """Clear the compiled-pattern cache and the warn-once set (for tests)."""
    _regex_cache.clear()
    _warned.clear()


def _warn_once(kind: str, pattern: str, message: str) -> None:
    if (kind, pattern) not in _warned:
        _warned.add((kind, pattern))
        logger.warning(message, pattern)


def _compiled(pattern: str) -> regex.Pattern[str] | None:
    """Return the cached compiled pattern, or None (reported once) when it is invalid."""
    if pattern not in _regex_cache:
        try:
            _regex_cache[pattern] = regex.compile(rewrite_pattern(pattern), regex.IGNORECASE)
        except regex.error:
            _regex_cache[pattern] = None
            _warn_once("invalid", pattern, "invalid regex pattern never matches: %s")
    return _regex_cache[pattern]


def _regex_matches(pattern: str, structure_id: str, on_timeout: bool) -> bool:
    compiled = _compiled(pattern)
    if compiled is None:
        return False
    try:
        return compiled.fullmatch(structure_id.strip(), timeout=MATCH_TIMEOUT) is not None
    except TimeoutError:
        _warn_once("timeout", pattern, "regex pattern timed out and fails safe: %s")
        return on_timeout


# --------------------------------------------------------------------------- model


@dataclass(frozen=True)
class Rule:
    """One include/exclude rule. ``type`` and ``mode`` hold the canonical spellings."""

    type: str
    mode: str
    text: str

    @property
    def active(self) -> bool:
        """A rule with blank text is inactive and ignored."""
        return bool(self.text.strip())

    def matches(self, structure_id: str) -> bool:
        """Test one structure ID.

        An inactive rule never matches. On a regex timeout an Include counts as no match and an Exclude as a
        match; an invalid regex never matches. Only Regex mode strips the ID.

        Args:
            structure_id: The structure ID as read from the data.

        Returns:
            True when the rule matches the ID.
        """
        text = self.text.strip()
        if not text:
            return False
        if self.mode == "Regex":
            return _regex_matches(text, structure_id, on_timeout=self.type == EXCLUDE)
        ident, needle = structure_id.lower(), text.lower()
        if self.mode == "BeginsWith":
            return ident.startswith(needle)
        if self.mode == "EndsWith":
            return ident.endswith(needle)
        if self.mode == "Exact":
            return ident == needle
        return needle in ident  # Contains


@dataclass(frozen=True)
class Group:
    """A TG-263 group: its rules, explicit members, priority IDs and objective strings."""

    name: str
    rules: tuple[Rule, ...] = ()
    members: tuple[str, ...] = ()
    priority: tuple[str, ...] = ()
    objectives: tuple[str, ...] = ()

    def include_index(self, structure_id: str) -> int | None:
        """Index of the first active Include rule matching the ID (counting active Includes only)."""
        includes = [r for r in self.rules if r.type == INCLUDE and r.active]
        for index, rule in enumerate(includes):
            if rule.matches(structure_id):
                return index
        return None

    def is_rule_member(self, structure_id: str) -> bool:
        """True when the ID matches at least one active Include and no active Exclude.

        A group with no active Include gets no rule members.
        """
        if self.include_index(structure_id) is None:
            return False
        return not any(r.type == EXCLUDE and r.matches(structure_id) for r in self.rules if r.active)


@dataclass(frozen=True)
class Template:
    """A loaded template. ``name`` is the file stem."""

    name: str
    groups: tuple[Group, ...] = ()
    structures: dict[str, tuple[str, ...]] = field(default_factory=dict)
    targets: dict[str, tuple[str, ...]] = field(default_factory=dict)

    def target_objectives(self, rx_type: str) -> tuple[str, ...]:
        """Objective strings for an Rx target type (PTV, CTV or GTV); empty for any other type."""
        return self.targets.get(rx_type, ())


# --------------------------------------------------------------------------- loader


def _clean_list(value: object, where: str) -> tuple[str, ...]:
    """Trim texts, drop null and blank entries."""
    if value is None:
        return ()
    if not isinstance(value, list):
        raise TemplateError(f"{where} must be a list")
    return tuple(item.strip() for item in value if isinstance(item, str) and item.strip())


def _canonical(value: object, choices: Sequence[str], what: str, where: str) -> str:
    if isinstance(value, str):
        for choice in choices:
            if value.strip().lower() == choice.lower():
                return choice
    raise TemplateError(f"{where}: unknown rule {what}")


def _parse_group(raw: object, index: int) -> Group:
    if not isinstance(raw, dict) or not isinstance(raw.get("name"), str) or not raw["name"].strip():
        raise TemplateError(f"group #{index + 1} needs a name")
    name = raw["name"].strip()
    where = f'group "{name}"'
    rules = []
    for rule in raw.get("rules") or []:
        if not isinstance(rule, dict):
            raise TemplateError(f"{where}: a rule must be an object")
        text = rule.get("text")
        rule_obj = Rule(
            _canonical(rule.get("type"), RULE_TYPES, "type", where),
            _canonical(rule.get("mode"), RULE_MODES, "mode", where),
            text.strip() if isinstance(text, str) else "",
        )
        if rule_obj.mode == "Regex" and rule_obj.active:
            error = validate_regex(rule_obj.text)
            if error is not None:
                raise TemplateError(f'{where}: invalid regex "{rule_obj.text}": {error}')
        rules.append(rule_obj)
    return Group(
        name,
        tuple(rules),
        _clean_list(raw.get("members"), f"{where} members"),
        _clean_list(raw.get("priority"), f"{where} priority"),
        _clean_list(raw.get("objectives"), f"{where} objectives"),
    )


def parse_template(name: str, data: object) -> Template:
    """Validate parsed JSON and build a Template.

    Args:
        name: Template name (file stem).
        data: The decoded JSON document.

    Returns:
        The template.

    Raises:
        TemplateError: Version is not 1, a rule type or mode is unknown, a regex is invalid, a group name is
            blank or duplicated (trimmed, case-insensitive), or the structure is malformed.
    """
    if not isinstance(data, dict) or type(data.get("version")) is not int or data["version"] != 1:
        raise TemplateError(f"{name}: version must be 1")
    raw_groups = data.get("groups") or []
    if not isinstance(raw_groups, list):
        raise TemplateError(f"{name}: groups must be a list")
    groups = [_parse_group(g, i) for i, g in enumerate(raw_groups)]
    seen: set[str] = set()
    for group in groups:
        if group.name.lower() in seen:
            raise TemplateError(f'{name}: duplicate group name "{group.name}"')
        seen.add(group.name.lower())

    structures: dict[str, tuple[str, ...]] = {}
    for entry in data.get("structures") or []:
        ident = entry.get("id") if isinstance(entry, dict) else None
        if isinstance(ident, str) and ident.strip():
            structures[ident.strip()] = _clean_list(entry.get("objectives"), f"{name}: structures")
    raw_targets = data.get("targets") or {}
    if not isinstance(raw_targets, dict):
        raise TemplateError(f"{name}: targets must be an object")
    targets = {key: _clean_list(value, f"{name}: targets {key}") for key, value in raw_targets.items()}
    return Template(name, tuple(groups), structures, targets)


def load_template(path: Path | str) -> Template:
    """Read a template file (UTF-8, BOM allowed).

    Args:
        path: Path of a template ``.json`` file.

    Returns:
        The template, named after the file stem.

    Raises:
        TemplateError: The file is unreadable, not JSON, or invalid (see ``parse_template``).
    """
    path = Path(path)
    try:
        data = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError) as exc:
        raise TemplateError(f"{path.stem}: cannot read template ({type(exc).__name__})") from None
    return parse_template(path.stem, data)


def shipped_template_names() -> list[str]:
    """Names (file stems) of the vendored templates, sorted, including ``Default``."""
    return sorted(p.stem for p in TEMPLATE_DIR.glob("*.json"))


def load_shipped_template(name: str) -> Template:
    """Load a vendored template by name (case-insensitive, surrounding spaces ignored).

    Raises:
        TemplateError: No vendored template has that name, or it is invalid.
    """
    for known in shipped_template_names():
        if known.lower() == name.strip().lower():
            return load_template(TEMPLATE_DIR / f"{known}.json")
    # the requested name is not echoed: a mistyped argument can be a patient path
    raise TemplateError(f'unknown template; choose one of: {", ".join(shipped_template_names())}')


# --------------------------------------------------------------------------- resolution


@dataclass(frozen=True)
class Overlap:
    """A structure ID claimed by two groups; ``winner`` owns it."""

    structure_id: str
    winner: str
    loser: str


@dataclass
class ResolvedGroup:
    """A group and the IDs it owns, in member order (the first is the representative)."""

    name: str
    members: list[str] = field(default_factory=list)


@dataclass
class Membership:
    """Result of ``resolve_groups``: one ResolvedGroup per input group, in group order."""

    groups: list[ResolvedGroup]
    ungrouped: list[str]
    overlaps: list[Overlap]
    _owner: dict[str, str] = field(default_factory=dict, repr=False)

    def group_of(self, structure_id: str) -> str | None:
        """Name of the group that owns the ID (case-insensitive), or None when ungrouped."""
        return self._owner.get(structure_id.lower())

    def members_of(self, group_name: str) -> list[str]:
        """Members of the named group in member order (case-insensitive name); empty if unknown."""
        for resolved in self.groups:
            if resolved.name.lower() == group_name.lower():
                return resolved.members
        return []


def resolve_groups(
    groups: Sequence[Group],
    structure_ids: Iterable[str],
    patient_counts: Mapping[str, int] | None = None,
) -> Membership:
    """Assign structure IDs to groups.

    Explicit members are claimed first (group order; the first claimant wins). Remaining IDs go to the first
    group whose rules match; later matching groups only cause an overlap. Exclude rules never remove explicit
    members. Member order: position in ``priority``, explicit membership, first matching active Include index,
    patient count descending, then the ID ignoring case. Within one plan the patient count is 1 for every ID,
    so ``patient_counts`` may be omitted.

    IDs that differ only in case are merged and the first spelling is kept. Overlaps are logged by group name
    and count only.

    Args:
        groups: Template groups in display order.
        structure_ids: Distinct structure IDs (for example every ROI name of one structure set). Filtering to
            non-empty structures can be done on the result; ownership does not depend on the other IDs.
        patient_counts: Optional patients per ID (keys compared ignoring case).

    Returns:
        The membership, with groups in input order including groups that own nothing.
    """
    ids: dict[str, str] = {}
    for structure_id in structure_ids:
        ids.setdefault(structure_id.lower(), structure_id)
    counts = {k.lower(): v for k, v in (patient_counts or {}).items()}

    owner: dict[str, str] = {}
    explicit: dict[str, set[str]] = {g.name: set() for g in groups}
    overlaps: list[Overlap] = []

    for group in groups:
        for member in group.members:
            key = member.lower()
            if key not in ids:
                continue
            if key in owner:
                if owner[key] != group.name:
                    overlaps.append(Overlap(ids[key], owner[key], group.name))
            else:
                owner[key] = group.name
                explicit[group.name].add(key)
    claimed = set(owner)

    for group in groups:
        for key, structure_id in ids.items():
            if key in claimed or not group.is_rule_member(structure_id):
                continue
            if key in owner:
                overlaps.append(Overlap(structure_id, owner[key], group.name))
            else:
                owner[key] = group.name

    resolved = []
    for group in groups:
        priority = {p.lower(): i for i, p in enumerate(group.priority)}
        keys = [k for k in ids if owner.get(k) == group.name]

        def order(k: str, group: Group = group, priority: dict[str, int] = priority) -> tuple:
            include = group.include_index(ids[k])
            return (
                priority.get(k, len(priority)),
                0 if k in explicit[group.name] else 1,
                len(group.rules) if include is None else include,
                -counts.get(k, 1),
                ids[k].upper(),  # OrdinalIgnoreCase upper-cases
            )

        resolved.append(ResolvedGroup(group.name, [ids[k] for k in sorted(keys, key=order)]))

    if overlaps:
        pairs = sorted({(o.winner, o.loser) for o in overlaps})
        logger.warning(
            "%d structure(s) claimed by more than one group; earlier group wins (%s)",
            len(overlaps),
            ", ".join(f"{winner} over {loser}" for winner, loser in pairs),
        )
    return Membership(resolved, [ids[k] for k in ids if k not in owner], overlaps, owner)


if __name__ == "__main__":
    pass
