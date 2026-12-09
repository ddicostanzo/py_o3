"""Coded-value maps of the Aria -> O3 loader (spec 2026-12-04-aria-load.md, 5.1, 5.3, 5.4, 5.6, 5.7, 5.9;
spec 2026-12-09-aria-prescription.md, 5 for ``rx_technique``).

The maps are JSON files under ``src/Resources/aria_maps/``. ``load_maps`` reads and validates all of them and
returns an ``AriaMaps``. The O3 standard values of each coded column are checked by a unit test against the
Fixed schema, not at load time.

Matching is case-insensitive and ignores surrounding whitespace. A lookup of an unmapped (or blank) input gives
``None``. The keys of a map are its *allowed input list*: only those are echoed in logs and reports (spec 8);
any other value is reported as ``<other>``.

``TARGET_GROUP_NAMES`` is public: the only group names ``target_site_keywords.json`` may hold, in the order the
loader requires them (brain, spine, bone, lung; the first group with a trigger and no veto wins).
``TARGET_GROUP_LISTS`` names the lists one group may hold.

The delivery-device map is not here: ``load_maps`` reads ``src/Resources/delivery_device_map.json`` through
``dicom_ingest.coded_values.load_delivery_device_map``, the same file and key as ingest-dicom.
"""
from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from dicom_ingest.coded_values import DELIVERY_DEVICE_MAP_PATH, load_delivery_device_map

MAPS_DIR = Path(__file__).resolve().parent.parent / "Resources" / "aria_maps"
OTHER_LABEL = "<other>"


class MapError(ValueError):
    """A map file is missing or malformed. The message names the file only, never a value from it."""


def _norm(value: str | None) -> str:
    """The match key of an input: surrounding whitespace dropped, case folded. Blank and None give ``""``."""
    return value.strip().casefold() if value else ""


def _norm_icd(value: str | None) -> str:
    """The match key of an ICD code: case folded, whitespace and dots removed."""
    return _norm(value).replace(".", "").replace(" ", "")


@dataclass(frozen=True)
class CodedMap:
    """A map from an Aria label to an O3 value (or a site class), with an allowed input list.

    Attributes
    ----------
    name:
        Map name used in reports (the file stem).
    o3_column:
        StringCode of the O3 column the outputs belong to; None for non-coded outputs (site classes).
    entries:
        Canonical input spelling -> output (None means NULL).
    default:
        Output of a nonblank input that is not in ``entries``; None gives NULL.
    """

    name: str
    o3_column: str | None
    entries: Mapping[str, str | None]
    default: str | None = None
    _by_key: dict[str, str | None] = field(init=False, repr=False, compare=False)
    _label: dict[str, str] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        if any(not _norm(k) for k in self.entries):  # map files are checked at load too; this holds for any map
            raise ValueError(f"coded map {self.name} has a blank key")
        object.__setattr__(self, "_by_key", {_norm(k): v for k, v in self.entries.items()})
        object.__setattr__(self, "_label", {_norm(k): k for k in self.entries})

    @property
    def allowed_inputs(self) -> tuple[str, ...]:
        """The canonical spelling of every input the map knows (the PHI-safe reporting list)."""
        return tuple(self.entries)

    def is_known(self, value: str | None) -> bool:
        """True when ``value`` is on the allowed input list (case-insensitive).

        Parameters
        ----------
        value : str or None
            The raw Aria label; matched on its trimmed, casefolded text.

        Returns
        -------
        bool
            True when the map has an entry for ``value``, even one whose output is NULL; False for a blank
            value (a map never holds a blank key: ``CodedMap`` rejects one).
        """
        return _norm(value) in self._by_key

    def lookup(self, value: str | None) -> str | None:
        """Map ``value`` to its output.

        Parameters
        ----------
        value : str or None
            The raw Aria label; matched on its trimmed, casefolded text.

        Returns
        -------
        str or None
            The output; ``default`` for a nonblank value off the list; None for a blank value or when the map
            gives NULL.
        """
        key = _norm(value)
        if not key:
            return None
        return self._by_key.get(key, self.default)

    def report_label(self, value: str | None) -> str:
        """``value`` as the map spells it when it is on the allowed list, else ``<other>`` (never the raw value).

        Parameters
        ----------
        value : str or None
            The raw Aria label.

        Returns
        -------
        str
            The canonical spelling of the matching map key, or ``OTHER_LABEL`` (``<other>``) when there is none.
        """
        return self._label.get(_norm(value), OTHER_LABEL)


@dataclass(frozen=True)
class PalliativeSchedule:
    """One palliative fractionation schedule (spec 5.4) with its R12 counts."""

    fractions: int
    total_gy: Decimal
    n_palliative: int
    n_curative: int
    n_unknown: int
    n_plans: int


@dataclass(frozen=True)
class MachineOverride:
    """Overrides for one machine (spec 5.9); None means no override of that field."""

    modality: str | None = None
    category: str | None = None
    technique: str | None = None
    energy: str | None = None


@dataclass(frozen=True)
class MachineMap:
    """Machine id -> ``MachineOverride``, matched case-insensitively."""

    overrides: Mapping[str, MachineOverride]
    _by_key: dict[str, MachineOverride] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "_by_key", {_norm(k): v for k, v in self.overrides.items()})

    @property
    def machine_ids(self) -> tuple[str, ...]:
        """The machine ids that have an override."""
        return tuple(self.overrides)

    def override_for(self, machine_id: str | None) -> MachineOverride | None:
        """The override of ``machine_id``, or None when the machine has none.

        Parameters
        ----------
        machine_id : str or None
            The raw machine id; matched case-insensitively on its trimmed text.

        Returns
        -------
        MachineOverride or None
            The machine's override, or None when it has none.
        """
        return self._by_key.get(_norm(machine_id))


@dataclass(frozen=True)
class Facility:
    """Address and postal code of a treating facility (spec 5.3)."""

    address: str
    postal_code: str


@dataclass(frozen=True)
class FacilityMap:
    """Hospital name -> ``Facility``, matched case-insensitively."""

    facilities: Mapping[str, Facility]
    _by_key: dict[str, Facility] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, "_by_key", {_norm(k): v for k, v in self.facilities.items()})

    @property
    def names(self) -> tuple[str, ...]:
        """The hospital names on the map (the allowed input list)."""
        return tuple(self.facilities)

    def lookup(self, hospital_name: str | None) -> Facility | None:
        """The facility of ``hospital_name``, or None when unmapped.

        Parameters
        ----------
        hospital_name : str or None
            The raw hospital name; matched case-insensitively on its trimmed text.

        Returns
        -------
        Facility or None
            The facility address and postal code, or None when the name is not on the map.
        """
        return self._by_key.get(_norm(hospital_name))


@dataclass(frozen=True)
class IcdSiteMap:
    """Primary ICD code -> site class by prefix (spec 5.7, source 2)."""

    groups: Mapping[str, tuple[str, ...]]
    default: str
    _prefixes: tuple[tuple[str, str], ...] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        pairs = tuple((_norm_icd(p), group) for group, prefixes in self.groups.items() for p in prefixes)
        object.__setattr__(self, "_prefixes", pairs)

    def lookup(self, icd_code: str | None) -> str | None:
        """The site class (a group name, else ``default``) of ``icd_code``; None for a blank code.

        Parameters
        ----------
        icd_code : str or None
            The primary ICD code; matched by prefix, ignoring case, dots and spaces.

        Returns
        -------
        str or None
            The first group (in file order) with a matching prefix, else ``default``; None for a blank code.
        """
        key = _norm_icd(icd_code)
        if not key:
            return None
        for prefix, group in self._prefixes:
            if key.startswith(prefix):
                return group
        return self.default


# The six lists of a target-keyword group, in the order the loader fills them (spec
# 2026-12-08-aria-load-157-spine-context.md, section 3). Public: the only keys a group passed to TargetSiteKeywords
# may hold.
TARGET_GROUP_LISTS = (
    "tokens", "token_sequences", "qualified_tokens", "context_tokens", "exclude_tokens", "exclude_sequences")
_TARGET_SEQUENCE_LISTS = ("token_sequences", "exclude_sequences")
# The only group names of the target-site map, in the order the loader requires (spec
# 2026-12-08-aria-load-site-groups.md, section 3); the first group with a trigger and no veto wins.
TARGET_GROUP_NAMES = ("brain", "spine", "bone", "lung")


@dataclass(frozen=True)
class GroupMatch:
    """What one site group found in a plan volume name (``TargetSiteKeywords.explain``).

    Attributes
    ----------
    triggers : tuple of (str or tuple of str)
        The map entries that fired, as written in the file (a str for a token, a tuple of str for a sequence).
    vetoes : tuple of (str or tuple of str)
        The exclude entries that fired, as written in the file; listed even when ``triggers`` is empty.
    """

    triggers: tuple[str | tuple[str, ...], ...]
    vetoes: tuple[str | tuple[str, ...], ...]


@dataclass(frozen=True)
class TargetSiteKeywords:
    """Keywords of the plan-volume-name site fallback (spec 5.7, source 3; heuristic, #157).

    The shipped map has four groups, ``brain``, ``spine``, ``bone`` and ``lung``, in that order: brain wins over
    spine, spine over bone, bone over lung (spec 2026-12-08-aria-load-site-groups.md).

    Parameters
    ----------
    groups : Mapping[str, Mapping[str, tuple]]
        Group name (file order) -> its lists: ``tokens``, ``token_sequences``, ``qualified_tokens``,
        ``context_tokens``, ``exclude_tokens``, ``exclude_sequences`` (spec 2026-12-08-aria-load-157-spine-context.md,
        section 3). ``load_target_site_keywords`` always fills all six; a missing list counts as empty. Only the
        loader checks the entries and the group names (brain, spine, bone, lung) and their order; direct
        construction checks only the list names.

    Raises
    ------
    ValueError
        A group holds a key that is not one of the six lists (the message names the group, never an entry).
    """

    groups: Mapping[str, Mapping[str, tuple]]
    _norm_groups: dict[str, dict[str, tuple]] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        for group, spec in self.groups.items():
            if set(spec) - set(TARGET_GROUP_LISTS):
                raise ValueError(f"target site keywords group {group} holds a key that is not one of its six lists")

        def single(spec: Mapping[str, tuple], key: str) -> tuple[tuple[str, str], ...]:
            return tuple((entry, _norm(entry)) for entry in spec.get(key, ()))

        def runs(spec: Mapping[str, tuple], key: str) -> tuple[tuple[tuple[str, ...], tuple[str, ...]], ...]:
            return tuple((tuple(seq), tuple(_norm(t) for t in seq)) for seq in spec.get(key, ()))

        object.__setattr__(self, "_norm_groups", {
            g: {key: runs(spec, key) if key in _TARGET_SEQUENCE_LISTS else single(spec, key)
                for key in TARGET_GROUP_LISTS}
            for g, spec in self.groups.items()})

    def explain(self, volume_name: str | None) -> dict[str, GroupMatch]:
        """The triggers and vetoes of every group for a plan volume name.

        The name is split on non-alphanumerics and underscores and casefolded. ``tokens`` entries and
        ``token_sequences`` runs (adjacent tokens) match exactly. ``qualified_tokens`` trigger only when the name
        also holds a ``context_tokens`` entry. ``exclude_tokens`` entries and ``exclude_sequences`` runs veto.
        Context and exclude tokens are compared with the name token's trailing ASCII digits removed (``PTV1`` is
        ``ptv``), except that a name token equal to one of the group's qualified tokens is not stripped and an
        all-digit token stays as it is. Sequences always compare exact tokens.

        Parameters
        ----------
        volume_name : str or None
            The raw plan volume name.

        Returns
        -------
        dict[str, GroupMatch]
            Group name -> ``GroupMatch``, in file order. Entries are as written in the map file. A blank name
            gives empty records for every group.
        """
        tokens = [t for t in re.split(r"[\W_]+", (volume_name or "").casefold()) if t]
        present = set(tokens)
        out: dict[str, GroupMatch] = {}
        for group, lists in self._norm_groups.items():
            qualified = lists["qualified_tokens"]
            keep = {key for _, key in qualified}
            stripped = {t if t in keep else (re.sub(r"[0-9]+$", "", t) or t) for t in tokens}
            triggers: list[str | tuple[str, ...]] = [e for e, key in lists["tokens"] if key in present]
            triggers += [e for e, key in lists["token_sequences"] if self._has_run(tokens, key)]
            if any(key in stripped for _, key in lists["context_tokens"]):
                triggers += [e for e, key in qualified if key in present]
            vetoes: list[str | tuple[str, ...]] = [e for e, key in lists["exclude_tokens"] if key in stripped]
            vetoes += [e for e, key in lists["exclude_sequences"] if self._has_run(tokens, key)]
            out[group] = GroupMatch(tuple(triggers), tuple(vetoes))
        return out

    @staticmethod
    def _has_run(tokens: list[str], run: tuple[str, ...]) -> bool:
        n = len(run)
        return any(tuple(tokens[i:i + n]) == run for i in range(len(tokens) - n + 1))

    def classify(self, volume_name: str | None) -> str | None:
        """The site group of a plan volume name, or None (unknown).

        Groups are tried in file order, so the first group wins over later ones: brain over spine, spine over bone,
        bone over lung. A group matches when ``explain`` gives it at least one trigger and no veto.

        Parameters
        ----------
        volume_name : str or None
            The raw plan volume name.

        Returns
        -------
        str or None
            The name of the first group with a trigger and no veto, or None when none matches or the name is
            blank.
        """
        for group, match in self.explain(volume_name).items():
            if match.triggers and not match.vetoes:
                return group
        return None


BRACHY_ISOTOPES = ("Ir-192", "I-125", "Pd-103", "Co-60", "Cs-131")


@dataclass(frozen=True)
class BrachySources:
    """Source model -> canonical isotope (spec 2026-12-07-aria-load-166.md, brachy isotope).

    A key is a casefolded substring of the casefolded ``SourceIsotopeName``; of several matching keys the longest
    wins. Keys are trimmed and casefolded on load.

    Parameters
    ----------
    entries : Mapping[str, str]
        Source model key -> canonical isotope (one of ``BRACHY_ISOTOPES``).
    """

    entries: Mapping[str, str]
    _by_length: tuple[tuple[str, str], ...] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        pairs = sorted(((_norm(k), v) for k, v in self.entries.items()), key=lambda kv: -len(kv[0]))
        object.__setattr__(self, "_by_length", tuple(pairs))

    def lookup(self, source_name: str | None) -> str | None:
        """The canonical isotope of the longest key found in ``source_name``, or None.

        Parameters
        ----------
        source_name : str or None
            The raw ``SourceIsotopeName``; matched on its trimmed, casefolded text.

        Returns
        -------
        str or None
            The canonical isotope of the longest matching key, else None.
        """
        text = _norm(source_name)
        for key, isotope in self._by_length:
            if key in text:
                return isotope
        return None


@dataclass(frozen=True)
class AriaMaps:
    """Every map of the loader, as read by ``load_maps``."""

    sex: CodedMap
    race: CodedMap
    ethnicity: CodedMap
    language: CodedMap
    course_intent: CodedMap
    palliative_schedules: tuple[PalliativeSchedule, ...]
    xrt_technique: CodedMap
    brachy_technique: CodedMap
    rx_technique: CodedMap
    machines: MachineMap
    facilities: FacilityMap
    dx_site: CodedMap
    icd_site: IcdSiteMap
    target_site_keywords: TargetSiteKeywords
    brachy_sources: BrachySources
    delivery_devices: dict[str, str]


class UnmappedCounter:
    """Counts NULL outcomes of coded lookups by (map name, label) without ever holding a raw value.

    A nonblank input whose lookup gives None is counted under its map's spelling when it is on the allowed
    input list, else under ``<other>``.
    """

    def __init__(self) -> None:
        self.counts: dict[tuple[str, str], int] = {}

    def record(self, cmap: CodedMap, value: str | None) -> None:
        """Count ``value`` when it is nonblank and ``cmap`` maps it to NULL.

        Parameters
        ----------
        cmap : CodedMap
            The map that was consulted.
        value : str or None
            The raw Aria label; it is never stored, only its map spelling or ``<other>``.

        Returns
        -------
        None
            The count under ``(cmap.name, label)`` in ``counts`` is raised by one when it applies.
        """
        if _norm(value) and cmap.lookup(value) is None:
            key = (cmap.name, cmap.report_label(value))
            self.counts[key] = self.counts.get(key, 0) + 1


def _read(directory: Path, name: str) -> dict[str, Any]:
    """Read one map file as a JSON object; any problem raises ``MapError`` naming the file."""
    file_name = f"{name}.json"
    try:
        with open(directory / file_name, encoding="utf-8") as fh:
            data = json.load(fh)
    except (OSError, ValueError) as exc:
        raise MapError(f"map file {file_name} is missing or is not valid JSON ({type(exc).__name__})") from None
    if not isinstance(data, dict):
        raise MapError(f"map file {file_name} must be a JSON object")
    return data


def _fail(name: str, problem: str) -> MapError:
    return MapError(f"map file {name}.json is malformed: {problem}")


def _string_or_none_dict(name: str, data: Any, what: str) -> dict[str, str | None]:
    if not isinstance(data, dict) or not data:
        raise _fail(name, f"{what} must be a non-empty object")
    if not all(isinstance(k, str) and (v is None or isinstance(v, str)) for k, v in data.items()):
        raise _fail(name, f"{what} must map strings to strings or null")
    keys = [_norm(k) for k in data]
    if "" in keys or len(set(keys)) != len(keys):
        raise _fail(name, f"{what} has a blank key or keys that differ only in case")
    return data


def _optional_str(name: str, data: Mapping[str, Any], key: str) -> str | None:
    value = data.get(key)
    if value is not None and (not isinstance(value, str) or not value):
        raise _fail(name, f"{key} must be a string")
    return value


def _coded(directory: Path, name: str) -> tuple[CodedMap, dict[str, Any]]:
    data = _read(directory, name)
    entries = _string_or_none_dict(name, data.get("entries"), "entries")
    column = _optional_str(name, data, "o3_column")
    if column is None:
        raise _fail(name, "o3_column is required")
    return CodedMap(name, column, entries), data


def _site_classes(directory: Path, name: str) -> CodedMap:
    data = _read(directory, name)
    entries = _string_or_none_dict(name, data.get("entries"), "entries")
    default = _optional_str(name, data, "default")
    if default is None or any(v is None for v in entries.values()):
        raise _fail(name, "a default class is required and every entry needs a class")
    return CodedMap(name, None, entries, default)


def _ethnicity(race: CodedMap, data: dict[str, Any]) -> CodedMap:
    ethnicity = _string_or_none_dict("race", data.get("ethnicity_entries"), "ethnicity_entries")
    column = _optional_str("race", data, "ethnicity_o3_column")
    if column is None:
        raise _fail("race", "ethnicity_o3_column is required")
    if any(_norm(k) not in race._by_key for k in ethnicity):
        raise _fail("race", "ethnicity_entries must be a subset of entries")
    by_key = {_norm(k): v for k, v in ethnicity.items()}
    return CodedMap("ethnicity", column, {k: by_key.get(_norm(k)) for k in race.entries})


def _schedules(directory: Path) -> tuple[PalliativeSchedule, ...]:
    name = "palliative_schedules"
    data = _read(directory, name)
    rows = data.get("schedules")
    if not isinstance(rows, list) or not rows:
        raise _fail(name, "schedules must be a non-empty list")
    out = []
    counts = ("n_palliative", "n_curative", "n_unknown", "n_plans")
    for row in rows:
        if not isinstance(row, dict):
            raise _fail(name, "each schedule must be an object")
        try:
            gy = Decimal(row["total_gy"])
            fractions = row["fractions"]
            values = [row[c] for c in counts]
        except (KeyError, TypeError, InvalidOperation):
            raise _fail(name, "a schedule lacks fractions, total_gy or a count") from None
        ints = [fractions, *values]
        if (not isinstance(row["total_gy"], str) or not gy.is_finite() or gy <= 0
                or not all(isinstance(i, int) and not isinstance(i, bool) and i >= 0 for i in ints) or fractions < 1):
            raise _fail(name, "a schedule has an invalid value")
        out.append(PalliativeSchedule(fractions, gy, *values))
    if len({(s.fractions, s.total_gy) for s in out}) != len(out):
        raise _fail(name, "duplicate schedule")
    return tuple(out)


def _machines(directory: Path) -> MachineMap:
    name = "machines"
    rows = _read(directory, name).get("machines")
    if not isinstance(rows, dict) or not rows:
        raise _fail(name, "machines must be a non-empty object")
    fields = ("modality", "category", "technique", "energy")
    out: dict[str, MachineOverride] = {}
    for machine, spec in rows.items():
        if not isinstance(spec, dict) or not spec or set(spec) - set(fields):
            raise _fail(name, "each machine needs an object of known override fields")
        out[machine] = MachineOverride(**{f: _optional_str(name, spec, f) for f in fields})
    if len({_norm(k) for k in out}) != len(out):
        raise _fail(name, "machine ids that differ only in case")
    return MachineMap(out)


def _facilities(directory: Path) -> FacilityMap:
    name = "facilities"
    rows = _read(directory, name).get("facilities")
    if not isinstance(rows, dict) or not rows:
        raise _fail(name, "facilities must be a non-empty object")
    out: dict[str, Facility] = {}
    for hospital, spec in rows.items():
        if (not isinstance(spec, dict) or set(spec) != {"address", "postal_code"}
                or not all(isinstance(v, str) and v for v in spec.values())):
            raise _fail(name, "each facility needs a string address and postal_code")
        out[hospital] = Facility(spec["address"], spec["postal_code"])
    if len({_norm(k) for k in out}) != len(out):
        raise _fail(name, "hospital names that differ only in case")
    return FacilityMap(out)


def _icd_site(directory: Path) -> IcdSiteMap:
    name = "icd_site"
    data = _read(directory, name)
    groups = data.get("groups")
    default = _optional_str(name, data, "default")
    if not isinstance(groups, dict) or not groups or default is None:
        raise _fail(name, "groups and default are required")
    out: dict[str, tuple[str, ...]] = {}
    seen: set[str] = set()
    for group, prefixes in groups.items():
        if (not isinstance(prefixes, list) or not prefixes
                or not all(isinstance(p, str) and _norm_icd(p) for p in prefixes)):
            raise _fail(name, "each group needs a non-empty list of prefixes")
        keys = [_norm_icd(p) for p in prefixes]
        if seen & set(keys) or len(set(keys)) != len(keys):
            raise _fail(name, "a prefix is listed twice")
        seen |= set(keys)
        out[group] = tuple(prefixes)
    return IcdSiteMap(out, default)


def _target_entry_list(name: str, spec: dict[str, Any], key: str, sequences: bool, no_digit: bool) -> tuple:
    """One list of a target-keyword group, validated; a missing optional list is empty."""
    required = key in ("tokens", "token_sequences")
    value = spec.get(key, None if required else [])
    shape = f"{key} must be a list of {'lists of at least two ' if sequences else ''}strings"
    if not isinstance(value, list):
        raise _fail(name, shape)
    runs = value if sequences else [[entry] for entry in value]
    for run in runs:
        if not isinstance(run, list) or (sequences and len(run) < 2):
            raise _fail(name, shape)
        for entry in run:
            if not isinstance(entry, str):
                raise _fail(name, shape)
            if not re.fullmatch(r"[^\W_]+", entry.casefold()):
                raise _fail(name, f"an entry of {key} is empty or holds a separator (it must be one token)")
            if no_digit and re.search(r"[0-9]$", entry):
                raise _fail(name, f"an entry of {key} ends in a digit (it is compared without trailing digits)")
    return tuple(tuple(run) for run in value) if sequences else tuple(value)


def _target_group(name: str, spec: Any) -> dict[str, tuple]:
    if not isinstance(spec, dict) or set(spec) - set(TARGET_GROUP_LISTS):
        raise _fail(name, "each group must be an object holding only the lists " + ", ".join(TARGET_GROUP_LISTS))
    out = {
        key: _target_entry_list(
            name, spec, key, key in _TARGET_SEQUENCE_LISTS, key in ("context_tokens", "exclude_tokens"))
        for key in TARGET_GROUP_LISTS}
    if bool(out["qualified_tokens"]) != bool(out["context_tokens"]):
        raise _fail(name, "qualified_tokens and context_tokens must both be empty or both be non-empty")
    if not (out["tokens"] or out["token_sequences"] or out["qualified_tokens"]):
        raise _fail(name, "a group needs at least one of tokens, token_sequences, qualified_tokens")
    keys = [_norm(e) for k in ("tokens", "qualified_tokens", "context_tokens", "exclude_tokens") for e in out[k]]
    if len(set(keys)) != len(keys):
        raise _fail(name, "an entry is listed twice across tokens, qualified_tokens, context_tokens, exclude_tokens")
    runs = [tuple(_norm(t) for t in run) for k in _TARGET_SEQUENCE_LISTS for run in out[k]]
    if len(set(runs)) != len(runs):
        raise _fail(name, "a sequence is listed twice across token_sequences, exclude_sequences")
    return out


def load_target_site_keywords(directory: Path | str | None = None) -> TargetSiteKeywords:
    """Read and validate ``target_site_keywords.json`` (and no other map file).

    Parameters
    ----------
    directory : Path or str or None, optional
        Folder holding the file; ``src/Resources/aria_maps`` when None.

    Returns
    -------
    TargetSiteKeywords
        The keywords; every group holds all six lists (the optional ones empty when absent).

    Raises
    ------
    MapError
        The file is missing, is not valid JSON, or breaks a rule of spec 2026-12-08-aria-load-157-spine-context.md
        section 3 (group names, list shapes, one-token entries, no trailing digit on context and exclude entries,
        qualified and context tokens together, at least one trigger list, no duplicate entry or sequence) or of
        spec 2026-12-08-aria-load-site-groups.md section 3 (group names are brain, spine, bone, lung, and the groups
        present keep that relative order). The name check runs first. The message names the file and the rule,
        never an entry.
    """
    name = "target_site_keywords"
    groups = _read(Path(directory) if directory is not None else MAPS_DIR, name).get("groups")
    if not isinstance(groups, dict) or not groups:
        raise _fail(name, "groups must be a non-empty object")
    if set(groups) - set(TARGET_GROUP_NAMES):
        raise _fail(name, "a group name is not brain, spine, bone or lung")
    if list(groups) != [g for g in TARGET_GROUP_NAMES if g in groups]:
        raise _fail(name, "groups must appear in the order brain, spine, bone, lung (the first matching group wins)")
    return TargetSiteKeywords({group: _target_group(name, spec) for group, spec in groups.items()})


def _brachy_sources(directory: Path) -> BrachySources:
    name = "brachy_sources"
    entries = _read(directory, name).get("entries")
    if not isinstance(entries, dict):
        raise _fail(name, "entries must be an object")
    if not all(isinstance(k, str) and _norm(k) for k in entries):
        raise _fail(name, "entries has a blank key")
    if not all(v in BRACHY_ISOTOPES for v in entries.values()):
        raise _fail(name, f"every value must be one of {', '.join(BRACHY_ISOTOPES)}")
    if len({_norm(k) for k in entries}) != len(entries):
        raise _fail(name, "entries has keys that differ only in case or surrounding whitespace")
    return BrachySources(entries)


def _device_map(path: Path | str) -> dict[str, str]:
    try:
        return load_delivery_device_map(path)
    except (OSError, ValueError) as exc:
        raise MapError(
            f"map file {Path(path).name} is missing or malformed ({type(exc).__name__})") from None


def load_maps(directory: Path | str | None = None, device_map_path: Path | str | None = None) -> AriaMaps:
    """Read and validate every map of the loader.

    Parameters
    ----------
    directory : Path or str or None, optional
        Folder holding the map JSON files; ``src/Resources/aria_maps`` when None.
    device_map_path : Path or str or None, optional
        The shared delivery-device map; ``src/Resources/delivery_device_map.json`` when None. It is read with
        ``dicom_ingest.coded_values.load_delivery_device_map``.

    Returns
    -------
    AriaMaps
        All maps.

    Raises
    ------
    MapError
        A file is missing, is not valid JSON or has the wrong shape. The message names the file only.
    """
    folder = Path(directory) if directory is not None else MAPS_DIR
    sex, _ = _coded(folder, "sex")
    race, race_data = _coded(folder, "race")
    language, _ = _coded(folder, "language")
    intent, _ = _coded(folder, "course_intent")
    xrt, _ = _coded(folder, "xrt_technique")
    brachy, _ = _coded(folder, "brachy_technique")
    rx, _ = _coded(folder, "rx_technique")
    return AriaMaps(
        sex=sex,
        race=race,
        ethnicity=_ethnicity(race, race_data),
        language=language,
        course_intent=intent,
        palliative_schedules=_schedules(folder),
        xrt_technique=xrt,
        brachy_technique=brachy,
        rx_technique=rx,
        machines=_machines(folder),
        facilities=_facilities(folder),
        dx_site=_site_classes(folder, "dx_site"),
        icd_site=_icd_site(folder),
        target_site_keywords=load_target_site_keywords(folder),
        brachy_sources=_brachy_sources(folder),
        delivery_devices=_device_map(device_map_path or DELIVERY_DEVICE_MAP_PATH),
    )


if __name__ == "__main__":
    pass
