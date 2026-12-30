"""Pure derivation rules of the Aria -> O3 loader (spec 2026-12-04-aria-load.md, 3, 4, 5.1-5.7).

Every function is a pure function of the ``aria_load.models`` records and the ``aria_load.maps.AriaMaps``: no I/O,
no logging, no randomness. Ages, doses and dose per fraction use ``Decimal`` and round **half up**
(``ROUND_HALF_UP``, so 2.205 Gy per fraction is 2.21), not Python's half-even; doses may be passed as ``Decimal``,
``int`` or ``float`` (a float is read through its shortest repr, so ``14.8`` is ``Decimal("14.8")``).

Functions that take ``records`` accept every ``FactTreatmentHistory`` row of the plan (or course) and apply the
delivered / treatment-record definitions of spec 3 themselves.

Where a caller needs to know which path produced a value, the function returns a small result type
(``ObjectiveResult``, ``FacilityResult``, ``SiteResult``, ``DoseCategoryResult``).

The Prescription and Phase stage (spec 2026-12-09-aria-prescription.md, 3 to 5) adds, at the end of this module,
``status_label`` / ``select_prescriptions``, ``check_unambiguous_sources`` (``AmbiguousSourceRow``),
``linked_plans``, ``placed_courses``, ``prescription_name`` / ``approval_date`` / ``prescription_skip_reason``,
``target_doses`` and ``phase_modality`` / ``phase_technique``. They return decisions and values, never rows.
"""
from __future__ import annotations

import re
from collections.abc import Collection, Iterable, Iterator, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Context, Decimal
from typing import Literal

from aria_load import queries
from aria_load.maps import OTHER_LABEL, AriaMaps, Facility, MachineOverride
from aria_load.models import (
    BillingDay,
    BrachyRecord,
    CourseRecord,
    PatientBundle,
    PatientRecord,
    PlanRecord,
    PrescriptionAnatomyRecord,
    PrescriptionRecord,
    TreatmentRecord,
)

DELIVERED_STATUSES = frozenset(s.casefold() for s in queries.DELIVERED_STATUSES)
TREATMENT_DELIVERY_TYPES = frozenset({"treatment", "continuation"})
PLACEHOLDER_MACHINE_ID = "NA"
GAMMA_KNIFE_MACHINE_ID = "Gamma Knife"
STEREOTACTIC_CODES = frozenset(queries.STEREOTACTIC_CODES)
SRS_CHARGE_CODES = frozenset({"77371", "77372", "G0173"})
ULTRAHYPOFRACTIONATED_MIN_GY = Decimal("5")   # per fraction
SESSION_GAP = timedelta(hours=2)
DAYS_PER_YEAR = Decimal("365.25")

PlanClass = Literal["ebrt", "brachy", "radpharm"]

_CENTI = Decimal("0.01")
_AGE_PLACES = Decimal("0.0001")
_RADIATION_MODALITY = {"X": "Photon", "E": "Electron", "P": "Proton"}


def _fold(value: str | None) -> str:
    return value.strip().casefold() if value else ""


def _dec(value: Decimal | int | float | str | None) -> Decimal | None:
    """``value`` as a ``Decimal``; None stays None, a float goes through its repr."""
    if value is None:
        return None
    if isinstance(value, Decimal):
        return value
    return Decimal(repr(value)) if isinstance(value, float) else Decimal(value)


def _to_date(value: date | datetime | None) -> date | None:
    return value.date() if isinstance(value, datetime) else value


def _ordered(records: Iterable[TreatmentRecord]) -> list[TreatmentRecord]:
    """Records with a time, ordered by time (stable for equal times)."""
    return sorted((r for r in records if r.record_time is not None), key=lambda r: r.record_time)


# ------------------------------------------------------------------ ages (5.1, 5.3)

def age_years(on: date | datetime, date_of_birth: date | datetime | None) -> Decimal | None:
    """Age in years at ``on``: (date - date of birth) days / 365.25, rounded half up to 4 places.

    Parameters
    ----------
    on : date | datetime
        The date of the record (a datetime's time of day is ignored).
    date_of_birth : date | datetime | None
        The date of birth.

    Returns
    -------
    Decimal | None
        The age with exponent -4, or None when ``date_of_birth`` is None or ``on`` is before it (a record dated
        before the date of birth is a data error: it gives NULL, never 0 or a negative age; the same day gives 0).
    """
    dob = _to_date(date_of_birth)
    if dob is None:
        return None
    days = (_to_date(on) - dob).days
    if days < 0:
        return None
    return (Decimal(days) / DAYS_PER_YEAR).quantize(_AGE_PLACES, rounding=ROUND_HALF_UP)


def date_of_death(patient: PatientRecord) -> date | None:
    """The patient's death date as a date (the DWH column is a datetime), or None."""
    return _to_date(patient.death_date)


def age_at_death(patient: PatientRecord) -> Decimal | None:
    """Age at death (``age_years``); None unless both the death date and the date of birth exist, and None when the
    death date is before the date of birth."""
    died = date_of_death(patient)
    return None if died is None else age_years(died, patient.date_of_birth)


# ------------------------------------------------------------------ delivered and treatment records (3)

def is_delivered(record: TreatmentRecord) -> bool:
    """A delivered record has a record time and a RecordStatus of Treated or Pt. Treated (case-insensitive)."""
    return record.record_time is not None and _fold(record.record_status) in DELIVERED_STATUSES


def delivered_records(records: Iterable[TreatmentRecord]) -> list[TreatmentRecord]:
    """The delivered records of ``records``, in input order."""
    return [r for r in records if is_delivered(r)]


def treatment_records(records: Iterable[TreatmentRecord]) -> list[TreatmentRecord]:
    """The delivered records whose TreatmentDeliveryType is TREATMENT or CONTINUATION, in input order."""
    return [r for r in records if is_delivered(r) and _fold(r.treatment_delivery_type) in TREATMENT_DELIVERY_TYPES]


def first_delivered(records: Iterable[TreatmentRecord]) -> TreatmentRecord | None:
    """The earliest delivered record (the course's DateOfRecord source), or None."""
    ordered = _ordered(delivered_records(records))
    return ordered[0] if ordered else None


# ------------------------------------------------------------------ sessions (5.3)

def count_sessions(records: Iterable[TreatmentRecord]) -> int:
    """Number of sessions among the delivered records.

    Records are ordered by time. A record starts a new session when more than 2 h separate it from the previous
    record, so twice-daily (BID) treatment counts twice and a gap of exactly 2 h does not split.

    Parameters
    ----------
    records : Iterable[TreatmentRecord]
        Any treatment-history rows; only delivered records are counted.

    Returns
    -------
    int
        The session count, 0 when there is no delivered record.
    """
    ordered = _ordered(delivered_records(records))
    if not ordered:
        return 0
    return 1 + sum(1 for a, b in zip(ordered, ordered[1:], strict=False) if b.record_time - a.record_time > SESSION_GAP)


# ------------------------------------------------------------------ treating machine, facility (5.3, 5.5)

@dataclass(frozen=True)
class TreatingMachine:
    """The machine that delivered most of a plan's treatment records."""

    dim_machine_id: int | None
    machine_id: str


def is_placeholder_machine(machine_id: str | None) -> bool:
    """True for the DWH's unknown machine: a blank ``MachineId`` or ``NA`` (case-insensitive)."""
    return not _fold(machine_id) or _fold(machine_id) == _fold(PLACEHOLDER_MACHINE_ID)


def treating_machine(records: Iterable[TreatmentRecord]) -> TreatingMachine | None:
    """The most frequent actual machine on the treatment records, ignoring the placeholder.

    Machines are counted by ``DimActualMachineID`` (by ``MachineId`` when the key is missing). A tie goes to the
    machine whose first treatment record is earliest.

    Parameters
    ----------
    records : Iterable[TreatmentRecord]
        Any treatment-history rows; only treatment records count.

    Returns
    -------
    TreatingMachine | None
        None when no treatment record has a real machine.
    """
    groups: dict[object, list[TreatmentRecord]] = {}
    for r in _ordered(treatment_records(records)):
        if is_placeholder_machine(r.actual_machine_id):
            continue
        key = r.dim_actual_machine_id if r.dim_actual_machine_id is not None else _fold(r.actual_machine_id)
        groups.setdefault(key, []).append(r)
    if not groups:
        return None
    # groups preserve first-seen (earliest) order and max() keeps the first of equal counts
    rows = groups[max(groups, key=lambda k: len(groups[k]))]
    return TreatingMachine(rows[0].dim_actual_machine_id, rows[0].actual_machine_id.strip())


def _override(machine: TreatingMachine | None, maps: AriaMaps) -> MachineOverride | None:
    return maps.machines.override_for(machine.machine_id) if machine else None


@dataclass(frozen=True)
class FacilityResult:
    """The course facility: the hospital name, its address (None when unmapped) and where it came from.

    ``source`` is ``delivered`` (earliest delivered record with a real machine), ``plan`` (a treated plan's planned
    machine) or ``none``.
    """

    hospital_name: str | None
    facility: Facility | None
    source: Literal["delivered", "plan", "none"]


def course_facility(
    records: Iterable[TreatmentRecord], plans: Iterable[PlanRecord], maps: AriaMaps,
) -> FacilityResult:
    """The course's facility per spec 5.3.

    The hospital of the machine on the earliest delivered record with a real machine; when there is none (or that
    machine has no hospital), the hospital of the planned machine of the first treated plan (by serial) that has a
    real planned machine with a hospital; else none.

    Parameters
    ----------
    records : Iterable[TreatmentRecord]
        Treatment-history rows of the course (all plans).
    plans : Iterable[PlanRecord]
        The course's treated plans.
    maps : AriaMaps
        Supplies the facility address map.

    Returns
    -------
    FacilityResult
        The hospital name and its mapped address, and which path set it.
    """
    first_real = next((r for r in _ordered(delivered_records(records))
                       if not is_placeholder_machine(r.actual_machine_id)), None)
    if first_real is not None and _fold(first_real.machine_hospital_name):
        name = first_real.machine_hospital_name.strip()
        return FacilityResult(name, maps.facilities.lookup(name), "delivered")
    for p in sorted(plans, key=lambda p: p.ctr_plan_setup_ser):
        if not is_placeholder_machine(p.planned_machine_id) and _fold(p.planned_machine_hospital_name):
            name = p.planned_machine_hospital_name.strip()
            return FacilityResult(name, maps.facilities.lookup(name), "plan")
    return FacilityResult(None, None, "none")


# ------------------------------------------------------------------ course objective (5.4)

@dataclass(frozen=True)
class ObjectiveResult:
    """A course objective and the path that set it: ``intent``, ``schedule`` or ``none`` (value None)."""

    value: str | None
    source: Literal["intent", "schedule", "none"]


def _is_srs_technique(plan: PlanRecord) -> bool:
    return _fold(plan.rt_treatment_technique).startswith("srs")


def _matches_schedule(plan: PlanRecord, maps: AriaMaps) -> bool:
    dose = _dec(plan.primary_ref_point_planned)
    if dose is None or plan.no_fractions is None:
        return False
    rounded = dose.quantize(_CENTI, rounding=ROUND_HALF_UP)
    return any(s.fractions == plan.no_fractions and rounded == s.total_gy.quantize(_CENTI)
               for s in maps.palliative_schedules)


def course_objective(intent_label: str | None, ebrt_plans: Sequence[PlanRecord], maps: AriaMaps) -> ObjectiveResult:
    """The course objective: the intent map first, then the palliative-schedule fallback.

    The schedule fallback applies only when the intent gives nothing, there is at least one EBRT plan, every EBRT
    plan matches a schedule exactly (fractions equal and dose equal at 0.01 Gy, half up), and no EBRT plan has an
    SRS technique.

    Parameters
    ----------
    intent_label : str | None
        ``DimCourse`` intent label.
    ebrt_plans : Sequence[PlanRecord]
        The course's EBRT plans (see ``classify_plan``).
    maps : AriaMaps
        Supplies ``course_intent`` and the palliative schedules.

    Returns
    -------
    ObjectiveResult
        ``Definitive`` / ``Palliative`` with the path that set it, or ``(None, "none")``.
    """
    mapped = maps.course_intent.lookup(intent_label)
    if mapped is not None:
        return ObjectiveResult(mapped, "intent")
    if (ebrt_plans and not any(_is_srs_technique(p) for p in ebrt_plans)
            and all(_matches_schedule(p, maps) for p in ebrt_plans)):
        return ObjectiveResult("Palliative", "schedule")
    return ObjectiveResult(None, "none")


# ------------------------------------------------------------------ plan class, modality (4, 5.5, 5.6)

def classify_plan(plan: PlanRecord, records: Iterable[TreatmentRecord], maps: AriaMaps) -> PlanClass:
    """``radpharm`` when the treating machine's modality override is RADPHARM, else ``brachy`` for
    ``TreatmentType`` Brachy, else ``ebrt``.

    The machine override is tested first, as in the modality order of spec 5.5.
    """
    override = _override(treating_machine(records), maps)
    if override is not None and override.modality == "RADPHARM":
        return "radpharm"
    return "brachy" if _fold(plan.treatment_type) == "brachy" else "ebrt"


def _iso_key(name: str | None) -> str:
    return re.sub(r"[^a-z0-9]", "", _fold(name))


# element (symbol or name) -> (canonical isotope, mass number); the fixed pairs of the brachy isotope rule
_ELEMENT_MASS = {
    "ir": ("Ir-192", "192"), "iridium": ("Ir-192", "192"),
    "i": ("I-125", "125"), "iodine": ("I-125", "125"),
    "pd": ("Pd-103", "103"), "palladium": ("Pd-103", "103"),
    "co": ("Co-60", "60"), "cobalt": ("Co-60", "60"),
    "cs": ("Cs-131", "131"), "cesium": ("Cs-131", "131"), "caesium": ("Cs-131", "131"),
}

# (element, mass) of real isotopes outside the five canonical ones (#199). A spelling that parses to one stays
# unresolved and never reads the source-model map, so a broad map key cannot relabel Cs-137 as Cs-131.
_OTHER_ISOTOPES = frozenset(
    (element, mass)
    for elements, mass in (
        (("cs", "cesium", "caesium"), "137"), (("ra", "radium"), "226"), (("au", "gold"), "198"),
        (("sr", "strontium"), "90"), (("ru", "ruthenium"), "106"), (("yb", "ytterbium"), "169"),
        (("se", "selenium"), "75"), (("i", "iodine"), "131"), (("y", "yttrium"), "90"),
        (("am", "americium"), "241"),
    )
    for element in elements
)

# Unicode whitespace (str.isspace: no-break and ideographic spaces included), zero-width spaces (U+200B) and byte
# order marks (U+FEFF): the set stripped from the ends of a name and accepted between element and mass (#199).
_BLANKS = r"\s\u200b\ufeff"
# element (ASCII letters), a run of separators (_BLANKS, "_", ".", "-", en dash, em dash), the mass number (ASCII
# digits), then a non-digit or the end. Matched on the name after _strip_name, so it needs no leading-blank prefix.
# The letter and digit classes are spelled out (no IGNORECASE, no \d) so they stay ASCII while \s is Unicode.
# A known element with the wrong mass (Co0.A86) falls through to the source-model map (#193).
_ELEMENT_MASS_TOKEN = re.compile(rf"([A-Za-z]+)[{_BLANKS}_.\-\u2013\u2014]*([0-9]+)(?![0-9])")
_SURROUNDING_BLANKS = re.compile(rf"^[{_BLANKS}]+|[{_BLANKS}]+$")


def _strip_name(name: str | None) -> str:
    """Remove surrounding ``_BLANKS`` from ``name``.

    Args:
        name: A raw ``SourceIsotopeName``, or None.

    Returns:
        The name without leading or trailing blanks; an empty string for None.
    """
    return _SURROUNDING_BLANKS.sub("", name or "")


_HDR_ISOTOPES = frozenset({"Ir-192", "Co-60"})
_LDR_ISOTOPES = frozenset({"I-125", "Pd-103", "Cs-131"})


def resolve_brachy_isotope(source_name: str | None, maps: AriaMaps) -> str | None:
    """The canonical isotope of a ``FactBrachyTreatment.SourceIsotopeName``, or None when it is unknown.

    The name is first stripped of surrounding Unicode whitespace (no-break and ideographic spaces included),
    zero-width spaces (U+200B) and byte order marks (U+FEFF). Then, in order:

    1. A leading element-plus-mass token: an element symbol or name that is a key of ``_ELEMENT_MASS``, a run of
       Unicode whitespace, U+200B, U+FEFF, ``_``, ``.``, ``-``, en dash or em dash, the mass number, then a
       non-digit or the end (the rest of the text is ignored). The right mass gives the canonical isotope and the
       map is not read.
    2. A token naming a real isotope outside the canonical five (``_OTHER_ISOTOPES``: ``Cs-137``, ``Ra-226``,
       ``Au-198``, ``Sr-90``, ``Ru-106``, ``Yb-169``, ``Se-75``, ``I-131``, ``Y-90``, ``Am-241``, by symbol or
       name) gives None and the map is not read (#199).
    3. Otherwise (no token, leading letters that are no known element, or a known element with the wrong mass such
       as ``Ir-125`` or the vendor name ``Co0.A86``) the source-model map (``brachy_sources.json``: a casefolded
       substring, the longest key wins). The map is trusted: its isotope is returned even when it names another
       element than the parsed one (#193).
    4. Otherwise None.

    ``Ir 192``, ``Ir_192``, ``IR-192``, ``Iridium-192``, ``I-125 Model: 2301`` and ``Pd-103 Model 200`` resolve
    in step 1; ``Cs-137 LDR`` never resolves; ``I-1251``, ``192Ir`` and ``Ir-125`` resolve only through a matching
    map key.

    Parameters
    ----------
    source_name : str or None
        The raw ``SourceIsotopeName``.
    maps : AriaMaps
        The loaded maps; ``maps.brachy_sources`` is the source-model map.

    Returns
    -------
    str or None
        One of ``Ir-192``, ``I-125``, ``Pd-103``, ``Co-60``, ``Cs-131``, else None.
    """
    name = _strip_name(source_name)
    match = _ELEMENT_MASS_TOKEN.match(name)
    if match is not None:
        element, mass = match.group(1).casefold(), match.group(2)
        known = _ELEMENT_MASS.get(element)
        if known is not None and mass == known[1]:
            return known[0]
        if (element, mass) in _OTHER_ISOTOPES:
            return None
    return maps.brachy_sources.lookup(name)


@dataclass(frozen=True)
class DominantIsotope:
    """The most frequent isotope of a brachy plan: its canonical name (``resolved``) or its raw trimmed spelling."""

    name: str
    resolved: bool


def dominant_brachy_isotope(brachy_records: Iterable[BrachyRecord], maps: AriaMaps) -> DominantIsotope | None:
    """The most frequent isotope of ``brachy_records``, or None when no row names one.

    Rows are counted on the canonical isotope (``I-125`` and ``I-125 Model: 2301`` are one isotope); an
    unresolved spelling is counted on its folded text and is reported as its first raw spelling, trimmed of
    whitespace, U+200B and U+FEFF as for the parse. A row whose folded key (``_iso_key``: ASCII letters and
    digits only) is empty, such as ``-`` or ``?``, is skipped.
    A tie goes to the first one seen (rows arrive in query order, alphabetical by the raw spelling).

    Parameters
    ----------
    brachy_records : Iterable[BrachyRecord]
        The plan's brachytherapy rows.
    maps : AriaMaps
        The loaded maps, passed to ``resolve_brachy_isotope``.

    Returns
    -------
    DominantIsotope or None
        The canonical name (``resolved`` True) or the raw trimmed spelling (``resolved`` False); None when no row
        names an isotope.
    """
    counts: dict[tuple[bool, str], int] = {}
    names: dict[tuple[bool, str], str] = {}
    for b in brachy_records:
        folded = _iso_key(b.source_isotope_name)
        if not folded:
            continue
        isotope = resolve_brachy_isotope(b.source_isotope_name, maps)
        key = (True, isotope) if isotope else (False, folded)
        counts[key] = counts.get(key, 0) + 1
        names.setdefault(key, isotope or _strip_name(b.source_isotope_name))
    if not counts:
        return None
    key = max(counts, key=counts.__getitem__)
    return DominantIsotope(names[key], key[0])


def _brachy_modality(plan: PlanRecord, brachy_records: Sequence[BrachyRecord], maps: AriaMaps) -> str | None:
    top = dominant_brachy_isotope(brachy_records, maps)
    if top is None or not top.resolved:
        return None
    if top.name in _HDR_ISOTOPES:
        pulses = max((b.delivered_number_of_pulses or 0 for b in brachy_records), default=0)
        return "PDR" if pulses > 1 else "HDR"
    if top.name in _LDR_ISOTOPES:
        return "LDR-PERM" if _fold(plan.treatment_technique) == "permanent" else "LDR-TEMP"
    return None


def plan_modality(
    plan: PlanRecord, records: Iterable[TreatmentRecord], brachy_records: Sequence[BrachyRecord], maps: AriaMaps,
) -> str | None:
    """The plan's O3 modality per spec 5.5.

    Order: the treating machine's modality override; for a brachy plan the isotope rule on the canonical isotope
    of the most frequent ``SourceIsotopeName`` (``resolve_brachy_isotope``: Ir-192 / Co-60 give HDR, or PDR when
    any row has more than one delivered pulse; I-125 / Pd-103 / Cs-131 give LDR-PERM for a PERMANENT technique,
    else LDR-TEMP; an unresolved isotope gives None); for an EBRT plan the RadiationType of the treatment
    records (X Photon, E Electron, P Proton; NULL or blank values are ignored, as in ``xrt_energy``), None when the
    types are mixed, unknown or all blank.

    Parameters
    ----------
    plan : PlanRecord
        The treated plan.
    records : Iterable[TreatmentRecord]
        The plan's treatment-history rows.
    brachy_records : Sequence[BrachyRecord]
        The plan's brachytherapy rows.
    maps : AriaMaps
        Supplies the machine overrides and the source-model map.

    Returns
    -------
    str | None
        An O3 modality value, or None.
    """
    records = list(records)
    override = _override(treating_machine(records), maps)
    if override is not None and override.modality is not None:
        return override.modality
    if _fold(plan.treatment_type) == "brachy":
        return _brachy_modality(plan, brachy_records, maps)
    types = {_fold(r.radiation_type) for r in treatment_records(records) if _fold(r.radiation_type)}
    if len(types) != 1:
        return None
    return _RADIATION_MODALITY.get(next(iter(types)).upper())


# ------------------------------------------------------------------ energy (5.6)

_ENERGY_TOKEN = re.compile(r"^(\d+(?:\.\d+)?)(?:x|mv|mev)?$")


def _plain(value: Decimal) -> str:
    return format(value.normalize(), "f")


def _token_mev(number: Decimal) -> Decimal:
    """The MV energy an EnergyMode token names: 1000 or more is keV (``6000X`` is 6 MV), below 1000 is MV (``6X``)."""
    return number / 1000 if number >= 1000 else number


def _whole_mev(kev: Decimal) -> int:
    """keV to whole MeV, rounded half up."""
    return int((kev / 1000).quantize(Decimal(1), rounding=ROUND_HALF_UP))


def _fff_segments(energy_mode: str | None) -> list[tuple[bool, set[int]]]:
    """(has the FFF token, whole MV energies named) per comma/semicolon/slash/pipe-separated part of EnergyMode.

    An energy token is read in MV (1000 or more is keV) and rounded half up to a whole MV, the way a record's
    ``NominalEnergy`` is, so ``6.4X`` and ``6400X`` both name 6 MV.
    """
    out = []
    for part in re.split(r"[,;/|]", energy_mode or ""):
        tokens = re.findall(r"[a-z0-9.]+", part.casefold())
        named = {
            _whole_mev(_token_mev(Decimal(m.group(1))) * 1000) for t in tokens if (m := _ENERGY_TOKEN.match(t))
        }
        out.append(("fff" in tokens, named))
    return out


def _fff_for(segments: list[tuple[bool, set[int]]], whole_mev: int) -> bool:
    """Whether the ``EnergyMode`` segments make a rounded whole MV FFF.

    Returns True when any segment has the FFF token and either names ``whole_mev`` or names no energy at all (an
    FFF part without an energy applies to every photon MV). When ``EnergyMode`` names one MV in an FFF part and in
    a plain part (``5.8X-FFF, 6X``, both 6 MV) the FFF part wins: the plain part never vetoes it. The rows of
    ``test_xrt_energy_three_state_fluence_and_rounded_mv`` pin that case (``X06FFF`` for either record order).
    """
    return any(fff and (not named or whole_mev in named) for fff, named in segments)


def _is_dropped_energy(radiation: str, kev: Decimal) -> bool:
    """An electron or proton record whose energy rounds to 0 whole MeV (below 500 keV) is dropped (#174)."""
    return radiation in ("E", "P") and _whole_mev(kev) == 0


def _energy_records(records: Iterable[TreatmentRecord]) -> Iterator[tuple[TreatmentRecord, str, Decimal]]:
    """The treatment records that carry an energy: (record, stripped upper-cased RadiationType, keV > 0)."""
    for r in treatment_records(records):
        kev = _dec(r.nominal_energy)
        if kev is not None and kev > 0:
            yield r, (r.radiation_type or "").strip().upper(), kev


def has_dropped_energy(records: Iterable[TreatmentRecord]) -> bool:
    """Whether ``xrt_energy`` drops an electron or proton record of ``records`` (energy below 500 keV).

    Reads the records and filters ``xrt_energy`` reads (treatment records, stripped upper-cased ``RadiationType``,
    ``NominalEnergy`` above 0), so a partial drop (``E 300 keV`` beside ``E 6 MeV``) is True too; ``rows.py`` counts
    it only when the energy column ends NULL.

    Parameters
    ----------
    records : Iterable[TreatmentRecord]
        The plan's treatment-history records.

    Returns
    -------
    bool
        True when at least one electron or proton record rounds to 0 whole MeV.
    """
    return any(_is_dropped_energy(radiation, kev) for _, radiation, kev in _energy_records(records))


def xrt_energy(plan: PlanRecord, records: Iterable[TreatmentRecord], maps: AriaMaps) -> str | None:
    """The EBRT Energy text in the O3 format (spec 5.6 as amended by #165, #188 and #174).

    Takes the distinct ``NominalEnergy`` (keV) of the treatment records by radiation type. Photons below 1000 keV
    stay ``<n>kV`` (``120kV``) and never join an MV energy. From 1000 keV they are ``X`` plus the MV energy rounded
    half up to a whole number and zero-padded to 2 digits (``X06``, ``X15``; 100 or more keeps every digit,
    ``X100``). ``FFF`` is decided per rounded whole MV, over all photon treatment records (TREATMENT /
    CONTINUATION, 1000 keV or more) that round to it, so one MV gives one text (6000 and 6400 keV are both 6 MV).
    Each record has a fluence state: FFF (``TreatmentRecord.is_fff``, the ``DimAddOn`` ``PrimaryFluenceMode`` /
    ``FFF`` add-on), other (``has_fluence_mode`` without ``is_fff``: a fluence add-on that is not FFF) or none.
    Per MV:

    1. any record FFF gives ``FFF`` (FFF wins over none and over other);
    2. else any record other gives plain text (another delivered fluence mode vetoes ``EnergyMode``);
    3. else ``EnergyMode`` names FFF for the MV (matched by whole token; an FFF part naming no energy applies to
       every photon MV). An energy token of 1000 or more is keV (``6000X`` names 6 MV), below 1000 it is MV
       (``6X``, ``6MV``); it is rounded half up to a whole MV before it is compared (``6.4X`` names 6 MV,
       ``6.5X`` 7 MV); the single token ``6FFF`` is not matched;
    4. else plain text.

    The fluence state is ignored on kV photons, electrons, protons and records with NULL or zero energy.

    Electrons are ``E``
    plus the whole MeV, 2 digits (``E06``). Protons are ``P`` plus 3-digit whole MeV: ``P<min>-<max>``
    (``P070-226``), or ``P<n>`` (``P150``) when both ends round to the same number. Values are ordered numerically
    on the rounded energy (kV, then MV, then electrons, then protons), joined with ``", "``, and a text that
    repeats after rounding appears once. An electron or proton record below 500 keV rounds to 0 whole MeV and is
    dropped (no ``E00`` or ``P000``, and it does not pull a proton range down; ``has_dropped_energy`` tells
    ``rows.py``). A machine energy override (Gamma Knife: ``Co-60``) wins.

    Parameters
    ----------
    plan : PlanRecord
        The plan; ``energy_mode`` is read.
    records : Iterable[TreatmentRecord]
        The plan's treatment-history rows; ``is_fff`` and ``has_fluence_mode`` are read.
    maps : AriaMaps
        Supplies the machine overrides.

    Returns
    -------
    str | None
        The energy text, or None when no energy is known.
    """
    records = list(records)
    override = _override(treating_machine(records), maps)
    if override is not None and override.energy is not None:
        return override.energy
    kv_photons: set[Decimal] = set()
    mv_photons: dict[int, tuple[bool, bool]] = {}  # whole MV -> (a record is FFF, a record is other)
    electrons: set[Decimal] = set()
    protons: set[Decimal] = set()
    for r, radiation, kev in _energy_records(records):
        if _is_dropped_energy(radiation, kev):
            continue
        if radiation == "X" and kev < 1000:
            kv_photons.add(kev)
        elif radiation == "X":
            whole = _whole_mev(kev)
            fff, other = mv_photons.get(whole, (False, False))
            mv_photons[whole] = (fff or r.is_fff, other or (r.has_fluence_mode and not r.is_fff))
        elif radiation == "E":
            electrons.add(kev)
        elif radiation == "P":
            protons.add(kev)
    segments = _fff_segments(plan.energy_mode)
    # (group, rounded energy, text): sorting on the tuple orders numerically, never on the text
    keyed: list[tuple[int, Decimal, str]] = []
    for kev in kv_photons:
        keyed.append((0, kev, f"{_plain(kev)}kV"))
    for whole, (fff, other) in mv_photons.items():
        fff = fff or (not other and _fff_for(segments, whole))
        keyed.append((1, Decimal(whole), f"X{whole:02d}" + ("FFF" if fff else "")))
    for kev in electrons:
        whole = _whole_mev(kev)
        keyed.append((2, Decimal(whole), f"E{whole:02d}"))
    if protons:
        lo, hi = _whole_mev(min(protons)), _whole_mev(max(protons))
        keyed.append((3, Decimal(lo), f"P{lo:03d}" if lo == hi else f"P{lo:03d}-{hi:03d}"))
    texts = dict.fromkeys(text for *_, text in sorted(keyed))
    return ", ".join(texts) if texts else None


# ------------------------------------------------------------------ techniques (5.6)

def xrt_technique(plan: PlanRecord, records: Iterable[TreatmentRecord], maps: AriaMaps) -> str | None:
    """The EBRT Technique: the treating machine's technique override (Mobetron: IORT), else
    ``RTTreatmentTechnique`` through ``xrt_technique.json``; None when unmapped."""
    override = _override(treating_machine(list(records)), maps)
    if override is not None and override.technique is not None:
        return override.technique
    return maps.xrt_technique.lookup(plan.rt_treatment_technique)


def brachy_technique(plan: PlanRecord, maps: AriaMaps) -> str | None:
    """The brachytherapy Technique: ``TreatmentTechnique`` through ``brachy_technique.json``; None when unmapped."""
    return maps.brachy_technique.lookup(plan.treatment_technique)


# ------------------------------------------------------------------ site, dose delivery category (5.7)

# Source 3: target-site group -> site class (spec 2026-12-08-aria-load-site-groups.md, decision 1). Any other group
# name (only a hand-built TargetSiteKeywords has one) is unknown.
_TARGET_SITE_CLASS = {"brain": "brain", "spine": "bone", "bone": "bone", "lung": "other"}


@dataclass(frozen=True)
class SiteResult:
    """A resolved site class (``brain``, ``bone``, ``other`` or ``unknown``) and its source: ``dx_site``, ``icd``,
    ``target`` or None when unknown."""

    site_class: str
    source: Literal["dx_site", "icd", "target"] | None


def resolve_site(course: CourseRecord, plan: PlanRecord, maps: AriaMaps) -> SiteResult:
    """The treatment site, from the first source that resolves.

    1. The course ``DimDxSite`` label through ``dx_site.json`` (a blank or ``unknown`` class tries the next).
    2. The primary ICD code through ``icd_site.json`` (any non-blank code resolves; the code scheme is not used).
    3. ``DimPlan.VolumeId`` tokens through ``target_site_keywords.json``, whose groups are tried in the order brain,
       spine, bone, lung (heuristic): a ``brain`` match is ``brain``, ``spine`` and ``bone`` are ``bone``, ``lung`` is
       ``other``; any other group name is ``unknown`` (the later groups are not tried).

    Parameters
    ----------
    course : CourseRecord
        Supplies the diagnosis site label and primary ICD code.
    plan : PlanRecord
        Supplies ``volume_id``.
    maps : AriaMaps
        Supplies the three site maps.

    Returns
    -------
    SiteResult
        ``("unknown", None)`` when no source resolves.
    """
    dx = maps.dx_site.lookup(course.dx_site_label)
    if dx is not None and dx != "unknown":
        return SiteResult(dx, "dx_site")
    icd = maps.icd_site.lookup(course.primary_icd_code)
    if icd is not None:
        return SiteResult(icd, "icd")
    target = maps.target_site_keywords.classify(plan.volume_id)
    if target is not None:
        site_class = _TARGET_SITE_CLASS.get(target)
        return SiteResult(site_class, "target") if site_class else SiteResult("unknown", None)
    return SiteResult("unknown", None)


@dataclass(frozen=True)
class DoseCategoryResult:
    """A Dose Delivery Category and the rule that decided it.

    ``path`` is ``excluded`` (brachy or RADPHARM), ``machine_override``, ``stereotactic``, ``site_unknown``
    (stereotactic with no resolvable site: category None, ``site_unknown`` True, to be counted),
    ``fractionation`` or ``unclassified`` (no category: missing or zero dose or fractions, or d below 1.5).
    """

    category: str | None
    path: Literal["excluded", "machine_override", "stereotactic", "site_unknown", "fractionation", "unclassified"]
    site_unknown: bool = False


def _stereotactic_codes(billing_days: Iterable[BillingDay]) -> set[str]:
    return {c.strip().upper() for b in billing_days for c in b.stereotactic_codes} & STEREOTACTIC_CODES


def is_implausible_dose(dose: Decimal | None) -> bool:
    """Whether a dose in Gy is below 0 or above ``DOSE_MAX_GY`` (usually a cGy value labelled Gy). None is not."""
    return dose is not None and not 0 <= dose <= DOSE_MAX_GY


def _dose_per_fraction(plan: PlanRecord) -> Decimal | None:
    """Planned dose per fraction at 0.01 Gy (half up); None without a positive, plausible dose and fraction count."""
    dose, fractions = _dec(plan.primary_ref_point_planned), plan.no_fractions
    if dose is None or dose <= 0 or is_implausible_dose(dose) or not fractions or fractions < 0:
        return None
    return (dose / fractions).quantize(_CENTI, rounding=ROUND_HALF_UP)


def other_srs_days(bundle: PatientBundle, plan: PlanRecord) -> frozenset[date]:
    """The calendar days on which another plan of the patient with an SRS technique was delivered."""
    return frozenset(
        r.record_time.date() for other in bundle.plans
        if other.ctr_plan_setup_ser != plan.ctr_plan_setup_ser and _is_srs_technique(other)
        for r in delivered_records(bundle.records_of(other)))


def dose_delivery_category(
    plan: PlanRecord, course: CourseRecord, records: Iterable[TreatmentRecord],
    billing_days: Iterable[BillingDay], maps: AriaMaps, srs_days: Collection[date] = frozenset(),
) -> DoseCategoryResult:
    """The plan's Dose Delivery Category per spec 5.7 (first match wins).

    0. Brachy and RADPHARM plans: None.
    1. The treating machine's category override.
    2. Stereotactic: 1 to 5 planned fractions and either a stereotactic charge (77371, 77372, 77373, G0173,
       G0251) on a calendar day of one of the plan's delivered records, or no billing at all on those days and
       an SRS technique or treatment on Gamma Knife. Then SRS for Gamma Knife or a 77371 / 77372 / G0173 charge,
       a brain site, or 1 fraction with a bone site; any other known site is SBRT; an unknown site is None
       (``site_unknown``). The charge is ignored as another plan's (#308) when the plan has no SRS technique, every
       one of its charge days is in ``srs_days`` and its dose per fraction is known and below 5 Gy.
    3. Dose per fraction d = dose / fractions at 0.01 Gy (half up): 1.5 <= d <= 2.20 Conventional,
       2.20 < d < 5 Moderately Hypofractionated, d >= 5 Ultrahypofractionated. A plan dose below 0 or above
       ``DOSE_MAX_GY`` gives None (``dose_implausible``).
    4. Otherwise None.

    Parameters
    ----------
    plan : PlanRecord
        The treated plan.
    course : CourseRecord
        The plan's course (site label and primary ICD code).
    records : Iterable[TreatmentRecord]
        The plan's treatment-history rows.
    billing_days : Iterable[BillingDay]
        The patient's billing by day (all days; filtered to the plan's delivered days here).
    maps : AriaMaps
        Supplies machine overrides and the site maps.
    srs_days : Collection[date]
        The days another plan with an SRS technique was delivered (``other_srs_days``).

    Returns
    -------
    DoseCategoryResult
        The category (an O3 value or None) and the path that decided it.
    """
    records = list(records)
    if classify_plan(plan, records, maps) != "ebrt":
        return DoseCategoryResult(None, "excluded")
    machine = treating_machine(records)
    override = _override(machine, maps)
    if override is not None and override.category is not None:
        return DoseCategoryResult(override.category, "machine_override")

    fractions, per_fraction = plan.no_fractions, _dose_per_fraction(plan)
    gamma_knife = machine is not None and _fold(machine.machine_id) == _fold(GAMMA_KNIFE_MACHINE_ID)
    days = {r.record_time.date() for r in delivered_records(records)}
    if fractions is not None and 1 <= fractions <= 5 and days:
        on_days = [b for b in billing_days if _to_date(b.service_date) in days]
        codes = _stereotactic_codes(on_days)
        unbilled = not any(b.has_any_charge or b.stereotactic_codes for b in on_days)
        if (not _is_srs_technique(plan) and per_fraction is not None and per_fraction < ULTRAHYPOFRACTIONATED_MIN_GY
                and all(_to_date(b.service_date) in srs_days for b in on_days if _stereotactic_codes([b]))):
            codes = set()
        if codes or (unbilled and (_is_srs_technique(plan) or gamma_knife)):
            if gamma_knife or codes & SRS_CHARGE_CODES:
                return DoseCategoryResult("SRS", "stereotactic")
            site = resolve_site(course, plan, maps).site_class
            if site == "brain" or (site == "bone" and fractions == 1):
                return DoseCategoryResult("SRS", "stereotactic")
            if site == "unknown":
                return DoseCategoryResult(None, "site_unknown", True)
            return DoseCategoryResult("SBRT", "stereotactic")

    if is_implausible_dose(_dec(plan.primary_ref_point_planned)):
        return DoseCategoryResult(None, "dose_implausible")
    if per_fraction is None or per_fraction < Decimal("1.5"):
        return DoseCategoryResult(None, "unclassified")
    if per_fraction <= Decimal("2.20"):
        return DoseCategoryResult("Conventional", "fractionation")
    if per_fraction < ULTRAHYPOFRACTIONATED_MIN_GY:
        return DoseCategoryResult("Moderately Hypofractionated", "fractionation")
    return DoseCategoryResult("Ultrahypofractionated", "fractionation")


# ------------------------------------------------------------------ fractions, vital status, trial (5.2, 5.5)

def n_fractions_delivered(plan: PlanRecord, records: Iterable[TreatmentRecord]) -> int:
    """``NoFractionsTreated``; when NULL, the count of distinct ``FractionNumber`` on the treatment records."""
    if plan.no_fractions_treated is not None:
        return plan.no_fractions_treated
    return len({r.fraction_number for r in treatment_records(records) if r.fraction_number is not None})


def vital_status(patient: PatientRecord) -> str | None:
    """``Dead`` when the status is Dead or a death date exists; ``Alive`` when the status is Alive; else None."""
    status = _fold(patient.death_status)
    if status == "dead" or patient.death_date is not None:
        return "Dead"
    return "Alive" if status == "alive" else None


def has_been_on_clinical_trial(patient: PatientRecord) -> int | None:
    """1 when ``ClinicalTrial`` is Yes (case-insensitive), else None."""
    return 1 if _fold(patient.clinical_trial) == "yes" else None


# ------------------------------------------------------------------ Prescription and Phase stage (spec 2026-12-09)

PRESCRIPTION_APPROVED = "Approved"
STATUS_NULL_LABEL = "<null>"
_STATUS_LABELS = {"retired": "Retired", "draft": "Draft", "errorout": "ErrorOut", "reviewed": "Reviewed"}

# Spec 3.4: the exact fixed skip reasons (PHI-free). rows.py re-exports them as its SKIP_* constants.
SKIP_NO_FRACTIONS = "prescription without fraction count"
SKIP_NO_APPROVAL_DATE = "prescription without approval date"
SKIP_NO_NAME = "prescription without name"
SKIP_SEVERAL_TOTAL_DOSES = "anatomy with several total doses"
SKIP_NO_TARGET_NAME = "target without name"
SKIP_NO_DOSE_UNIT = "dose item without unit"
SKIP_DOSE_NOT_NUMERIC = "dose item not numeric"
SKIP_DOSE_OUT_OF_RANGE = "dose item out of range"
SKIP_DOSE_IMPLAUSIBLE = "dose item implausible"

TARGET_ANATOMY_ROLE = 2
TOTAL_DOSE_ITEM_TYPE = "total dose"
TARGET_DOSE_UNIT = "Gy"
_DOSE_UNITS = frozenset({"Gy", "cGy"})
DOSE_MAX_GY = Decimal("200")   # #230: above every EBRT, SRS and LDR seed prescription; catches cGy labelled Gy
_DOSE_INTEGER_DIGITS = 10      # O3 VolumeDose is decimal(19,9)
_DOSE_SCALE = 9
_DOSE_QUANTUM = Decimal(1).scaleb(-_DOSE_SCALE)
_DOSE_CONTEXT = Context(prec=_DOSE_INTEGER_DIGITS + _DOSE_SCALE + 1)   # 19 digits plus a carry
_PLAIN_DECIMAL = re.compile(r"[0-9]+(?:\.[0-9]*)?|\.[0-9]+")


class AmbiguousSourceRow(ValueError):
    """The DWH returned a source row twice with different content (spec 3.1; the group-1 review, wrong-dose guard).

    The load-aria runner refuses the patient (``ambiguous source row``). The message is fixed and carries no
    value, id or serial.
    """

    def __init__(self) -> None:
        super().__init__("ambiguous source row")


@dataclass(frozen=True)
class PrescriptionSelection:
    """The status split of a bundle's reached prescriptions (spec 3.2).

    Attributes
    ----------
    approved : tuple[PrescriptionRecord, ...]
        The Approved prescriptions, in bundle order.
    status_counts : tuple[tuple[str, int], ...]
        ``(label, count)`` of the reached prescriptions that are not Approved, sorted by label; the labels are
        ``Retired``, ``Draft``, ``ErrorOut``, ``Reviewed``, ``<null>`` and ``<other>``.
    unapproved : tuple[tuple[str, int], ...]
        ``(label, ctrPrescriptionSer)`` of each of those prescriptions, sorted by label then serial (the spec 6
        lookup).
    """

    approved: tuple[PrescriptionRecord, ...] = ()
    status_counts: tuple[tuple[str, int], ...] = ()
    unapproved: tuple[tuple[str, int], ...] = ()


def status_label(status: str | None) -> str:
    """The report label of a prescription ``Status`` (spec 3.2).

    Parameters
    ----------
    status : str | None
        ``DimPrescription.Status``; matched trimmed and case-insensitively.

    Returns
    -------
    str
        ``Approved``, ``Retired``, ``Draft``, ``ErrorOut`` or ``Reviewed`` (the canonical spelling); ``<null>``
        for NULL or a blank status; ``<other>`` for any other text (never the raw value).
    """
    key = _fold(status)
    if not key:
        return STATUS_NULL_LABEL
    if key == PRESCRIPTION_APPROVED.casefold():
        return PRESCRIPTION_APPROVED
    return _STATUS_LABELS.get(key, OTHER_LABEL)


def select_prescriptions(bundle: PatientBundle) -> PrescriptionSelection:
    """Split the bundle's reached prescriptions into the Approved ones and the counted rest (spec 3.2).

    Parameters
    ----------
    bundle : PatientBundle
        The patient's bundle.

    Returns
    -------
    PrescriptionSelection
        ``approved`` in bundle order, plus the status counts and ``(label, serial)`` list of the others.
    """
    approved: list[PrescriptionRecord] = []
    others: list[tuple[str, int]] = []
    seen: set[PrescriptionRecord] = set()
    for prescription in bundle.prescriptions:
        if prescription in seen:   # an exact repeat row: one prescription, built once (review-2 N5)
            continue
        seen.add(prescription)
        label = status_label(prescription.status)
        if label == PRESCRIPTION_APPROVED:
            approved.append(prescription)
        else:
            others.append((label, prescription.ctr_prescription_ser))
    counts: dict[str, int] = {}
    for label, _ in others:
        counts[label] = counts.get(label, 0) + 1
    return PrescriptionSelection(approved=tuple(approved), status_counts=tuple(sorted(counts.items())),
                                 unapproved=tuple(sorted(others)))


def check_unambiguous_sources(bundle: PatientBundle) -> None:
    """Raise ``AmbiguousSourceRow`` when a source row of the bundle is not unique (spec 3.1, review W2).

    Ambiguous are: two ``DimPrescription`` rows (distinct ``dim_prescription_id``) of one ``ctrPrescriptionSer``;
    one ``ctrPrescriptionAnatomySer`` under two prescriptions; one ``(ctrPrescriptionAnatomySer,
    ctrPrescriptionAnatomyItemSer)`` appearing with any differing field (``ItemValue``, ``ItemValueUnit`` and
    ``AnatomyName`` among them), because a differing value would write a wrong dose. Exact repeats are not
    ambiguous. Rows without an item serial are not keyed here (``target_doses`` counts them separately).

    Parameters
    ----------
    bundle : PatientBundle
        The patient's bundle (all statuses).

    Raises
    ------
    AmbiguousSourceRow
        Always with the fixed message; it carries no value.
    """
    dim_ids: dict[int, int] = {}
    for prescription in bundle.prescriptions:
        if dim_ids.setdefault(prescription.ctr_prescription_ser, prescription.dim_prescription_id) \
                != prescription.dim_prescription_id:
            raise AmbiguousSourceRow
    owner: dict[int, int] = {}
    items: dict[tuple[int, int], PrescriptionAnatomyRecord] = {}
    for anatomy in bundle.anatomies:
        if owner.setdefault(anatomy.ctr_prescription_anatomy_ser, anatomy.ctr_prescription_ser) \
                != anatomy.ctr_prescription_ser:
            raise AmbiguousSourceRow
        if anatomy.ctr_prescription_anatomy_item_ser is None:
            continue
        key = (anatomy.ctr_prescription_anatomy_ser, anatomy.ctr_prescription_anatomy_item_ser)
        if items.setdefault(key, anatomy) != anatomy:
            raise AmbiguousSourceRow


def linked_plans(bundle: PatientBundle, prescription: PrescriptionRecord) -> tuple[PlanRecord, ...]:
    """The linked plans of a prescription (spec 4).

    The bundle's treated plans with a delivered record (``is_delivered``) whose own ``ctr_prescription_ser`` is the
    prescription's, ordered by the plan's first delivered record (over all its records), tie lowest
    ``ctrPlanSetupSer``. A prescription reached only by the course link has none.

    Parameters
    ----------
    bundle : PatientBundle
        The patient's bundle.
    prescription : PrescriptionRecord
        The prescription.

    Returns
    -------
    tuple[PlanRecord, ...]
        The plans in order; empty for a course-only prescription.
    """
    found: list[tuple[datetime, int, PlanRecord]] = []
    for plan in bundle.plans:
        records = bundle.records_of(plan)
        if any(r.ctr_prescription_ser == prescription.ctr_prescription_ser for r in delivered_records(records)):
            first = first_delivered(records)
            found.append((first.record_time, plan.ctr_plan_setup_ser, plan))
    return tuple(plan for _, _, plan in sorted(found, key=lambda t: (t[0], t[1])))


def placed_courses(bundle: PatientBundle, prescription: PrescriptionRecord) -> tuple[CourseRecord, ...]:
    """The loaded courses a prescription is linked to, best first (spec 3.3).

    Order: when every linked plan (``linked_plans``) sits in one course and that course is one of the
    prescription's, that course first (#230); then the course whose first delivered record (over all plans of the
    course) is earliest, a course without a delivered record after those, ties by lowest ``ctrCourseSer``. The first element is the course the rows hang
    from; more than one element means the prescription is "linked from several courses" (a count, not a skip).

    Parameters
    ----------
    bundle : PatientBundle
        The patient's bundle.
    prescription : PrescriptionRecord
        The prescription; serials not in ``bundle.courses`` are ignored.

    Returns
    -------
    tuple[CourseRecord, ...]
        The courses; empty only when the prescription names no course of the bundle (the reader never produces
        that; a builder should raise ``ValueError`` for it).
    """
    wanted = set(prescription.ctr_course_sers)
    linked_courses = {plan.ctr_course_ser for plan in linked_plans(bundle, prescription)}
    preferred = next(iter(linked_courses)) if len(linked_courses) == 1 and linked_courses <= wanted else None

    def order(course: CourseRecord) -> tuple[bool, bool, datetime, int]:
        first = first_delivered([r for plan in bundle.plans_of(course) for r in bundle.records_of(plan)])
        return (course.ctr_course_ser != preferred, first is None,
                datetime.min if first is None else first.record_time, course.ctr_course_ser)

    return tuple(sorted((c for c in bundle.courses if c.ctr_course_ser in wanted), key=order))


def prescription_name(prescription: PrescriptionRecord, linked: Sequence[PlanRecord]) -> str | None:
    """The RTPrescription / RTPhase ``Name`` (spec 5).

    Parameters
    ----------
    prescription : PrescriptionRecord
        The prescription.
    linked : Sequence[PlanRecord]
        Its linked plans in ``linked_plans`` order.

    Returns
    -------
    str | None
        ``PrescriptionName`` trimmed; else the first non-blank ``PlanSetupId`` (trimmed) of ``linked``; else None
        (the skip ``prescription without name``).
    """
    name = (prescription.prescription_name or "").strip()
    if name:
        return name
    for plan in linked:
        plan_id = (plan.plan_setup_id or "").strip()
        if plan_id:
            return plan_id
    return None


def approval_date(prescription: PrescriptionRecord) -> date | None:
    """The date of ``ApprovedOn`` (the ``DateOfRecord`` source, a ``date`` without time zone conversion), or None."""
    return _to_date(prescription.approved_on)


def prescription_skip_reason(prescription: PrescriptionRecord, linked: Sequence[PlanRecord]) -> str | None:
    """The entity skip of a whole prescription (spec 3.4), or None when it is loaded.

    Checked in this order, the first that applies wins: ``NumberOfFractions`` NULL, 0 or negative
    (``SKIP_NO_FRACTIONS``), ``ApprovedOn`` NULL (``SKIP_NO_APPROVAL_DATE``), no name by ``prescription_name``
    (``SKIP_NO_NAME``). A skipped prescription skips its RTPrescription, RTPhase and every target-dose row.

    Parameters
    ----------
    prescription : PrescriptionRecord
        An Approved prescription.
    linked : Sequence[PlanRecord]
        Its linked plans in ``linked_plans`` order (the name fallback).

    Returns
    -------
    str | None
        One of the ``SKIP_*`` reasons, or None.
    """
    if prescription.number_of_fractions is None or prescription.number_of_fractions <= 0:
        return SKIP_NO_FRACTIONS
    if approval_date(prescription) is None:
        return SKIP_NO_APPROVAL_DATE
    if prescription_name(prescription, linked) is None:
        return SKIP_NO_NAME
    return None


@dataclass(frozen=True)
class TargetDose:
    """The decision for one role-2 anatomy with a total-dose item (spec 3.4, 5).

    Attributes
    ----------
    ctr_prescription_anatomy_ser : int
        The anatomy (the source key of both target-dose rows).
    volume_name : str | None
        ``AnatomyName`` of the total-dose item, trimmed; None when NULL or blank (then ``skip_reason`` is set).
    dose : Decimal | None
        The total dose in Gy (a ``cGy`` value divided by 100 exactly); None when ``skip_reason`` is set.
    skip_reason : str | None
        ``SKIP_SEVERAL_TOTAL_DOSES``, ``SKIP_NO_TARGET_NAME``, ``SKIP_NO_DOSE_UNIT``, ``SKIP_DOSE_NOT_NUMERIC``,
        ``SKIP_DOSE_OUT_OF_RANGE``, ``SKIP_DOSE_IMPLAUSIBLE`` or None.
    """

    ctr_prescription_anatomy_ser: int
    volume_name: str | None
    dose: Decimal | None
    skip_reason: str | None = None


def _plain_dose(text: str | None, unit: str) -> Decimal | None:
    """``text`` as a non-negative plain ``Decimal`` in Gy, or None (see ``target_doses``)."""
    value = (text or "").strip()
    if not _PLAIN_DECIMAL.fullmatch(value):
        return None
    dose = Decimal(value)
    if unit == "cGy":
        sign, digits, exponent = dose.as_tuple()
        dose = Decimal((sign, digits, exponent - 2))   # exact: no context rounding
    return dose


def _to_volume_dose(dose: Decimal) -> Decimal | None:
    """``dose`` in O3's decimal(19,9), or None when it has more than 10 integer digits.

    More than 9 decimals (trailing zeros aside) are rounded half up to 9: the real DWH holds float residue such as
    ``59.9999999999999`` Gy, stored as ``60.000000000`` (182 items with 12 to 14 decimals, full dry run 2026-12-10);
    rounding at the column's own scale changes a dose by less than 1E-9 Gy.
    """
    _, digits, exponent = dose.as_tuple()
    if not any(digits):
        return dose
    digits = list(digits)
    while digits[-1] == 0 and exponent < 0:   # no context arithmetic: exact for any number of digits
        digits.pop()
        exponent += 1
    if len(digits) + exponent > _DOSE_INTEGER_DIGITS:
        return None
    if -exponent <= _DOSE_SCALE:
        return dose
    return dose.quantize(_DOSE_QUANTUM, rounding=ROUND_HALF_UP, context=_DOSE_CONTEXT)


def target_doses(anatomies: Iterable[PrescriptionAnatomyRecord]) -> tuple[TargetDose, ...]:
    """The target-dose decisions of one prescription's anatomy rows (spec 3.4, 5).

    A target is a role-2 anatomy; its total-dose item is a role-2 row whose ``ItemType``, trimmed and
    case-insensitive, is ``TOTAL DOSE``. A role-2 anatomy without such an item yields nothing (no rows, no skip).
    Per anatomy, in this order: more than one distinct ``ctrPrescriptionAnatomyItemSer`` among its total-dose items
    (after de-duplication; rows without a serial count as distinct unless identical) gives
    ``SKIP_SEVERAL_TOTAL_DOSES``; an ``AnatomyName`` that is NULL or blank gives ``SKIP_NO_TARGET_NAME`` (a target
    is skipped rather than refusing the patient on the NOT NULL ``VolumeName``); a unit that, trimmed, is not exactly ``Gy`` or ``cGy`` (case-sensitive; NULL and
    blank included) gives ``SKIP_NO_DOSE_UNIT``; a value that, trimmed, is not a plain non-negative decimal
    (digits with an optional fraction: no sign, comma decimal, exponent, NaN or infinity) gives
    ``SKIP_DOSE_NOT_NUMERIC``; a dose in Gy with more than 10 integer digits (O3's decimal(19,9)) gives
    ``SKIP_DOSE_OUT_OF_RANGE``; more than 9 decimals (trailing zeros aside) are rounded half up to 9; a dose, after
    that rounding, above ``DOSE_MAX_GY`` gives ``SKIP_DOSE_IMPLAUSIBLE`` (#230). Otherwise ``dose`` is a ``Decimal`` in
    Gy (``cGy`` divided by 100 exactly, no float anywhere); the O3 unit is always ``TARGET_DOSE_UNIT`` (``Gy``), proton
    included.

    Parameters
    ----------
    anatomies : Iterable[PrescriptionAnatomyRecord]
        The anatomy rows of one prescription (``PatientBundle.anatomies_of``).

    Returns
    -------
    tuple[TargetDose, ...]
        One decision per role-2 anatomy with a total-dose item, ordered by ``ctrPrescriptionAnatomySer``.
    """
    by_anatomy: dict[int, dict[object, PrescriptionAnatomyRecord]] = {}
    for row in anatomies:
        if row.anatomy_role != TARGET_ANATOMY_ROLE or _fold(row.item_type) != TOTAL_DOSE_ITEM_TYPE:
            continue
        key = row.ctr_prescription_anatomy_item_ser if row.ctr_prescription_anatomy_item_ser is not None else row
        if by_anatomy.setdefault(row.ctr_prescription_anatomy_ser, {}).setdefault(key, row) != row:
            raise AmbiguousSourceRow   # one item serial with differing rows: never pick a dose (review-2 W1)
    decisions = []
    for serial in sorted(by_anatomy):
        items = list(by_anatomy[serial].values())
        item = items[0]
        name = (item.anatomy_name or "").strip() or None
        if len(items) > 1:
            decisions.append(TargetDose(serial, name, None, SKIP_SEVERAL_TOTAL_DOSES))
            continue
        if name is None:   # RTPhaseTargetDose.VolumeName is NOT NULL: skip the target, never refuse the patient
            decisions.append(TargetDose(serial, None, None, SKIP_NO_TARGET_NAME))
            continue
        unit = (item.item_value_unit or "").strip()
        if unit not in _DOSE_UNITS:
            decisions.append(TargetDose(serial, name, None, SKIP_NO_DOSE_UNIT))
            continue
        dose = _plain_dose(item.item_value, unit)
        if dose is None:
            decisions.append(TargetDose(serial, name, None, SKIP_DOSE_NOT_NUMERIC))
        elif (dose := _to_volume_dose(dose)) is None:
            decisions.append(TargetDose(serial, name, None, SKIP_DOSE_OUT_OF_RANGE))
        elif dose > DOSE_MAX_GY:
            decisions.append(TargetDose(serial, name, None, SKIP_DOSE_IMPLAUSIBLE))
        else:
            decisions.append(TargetDose(serial, name, dose))
    return tuple(decisions)


def _shared(values: Iterable[str | None]) -> str | None:
    """The one non-NULL value every element has; None for no element, a NULL element or differing values."""
    distinct = set(values)
    if len(distinct) != 1:
        return None
    return next(iter(distinct))


def phase_modality(bundle: PatientBundle, linked: Sequence[PlanRecord], maps: AriaMaps) -> str | None:
    """The RTPhase ``ModalityId`` (spec 5).

    ``plan_modality`` (the plan stage's function, machine overrides and brachy isotope rules included) of every
    linked plan; the value is shared when all have the same non-NULL modality. A NULL modality of any plan, mixed
    modalities or no linked plan give None.

    Parameters
    ----------
    bundle : PatientBundle
        The patient's bundle (the plans' records come from it).
    linked : Sequence[PlanRecord]
        The linked plans (``linked_plans``).
    maps : AriaMaps
        The coded maps.

    Returns
    -------
    str | None
        An O3 modality value, or None.
    """
    return _shared(plan_modality(p, bundle.records_of(p), bundle.brachy_of(p), maps) for p in linked)


@dataclass(frozen=True)
class PhaseTechnique:
    """The RTPhase technique and whether the rx label counts as unmapped.

    Attributes
    ----------
    technique : str | None
        The O3 technique value, or None.
    rx_unmapped : bool
        True when ``technique`` ends NULL from a non-blank ``DimPrescription.Technique`` that is not on the
        ``rx_technique`` map's allowed list (the caller counts ``<other>`` for it); False otherwise, in
        particular for an allowed label that maps to NULL.
    """

    technique: str | None
    rx_unmapped: bool = False


def phase_technique(
    bundle: PatientBundle, linked: Sequence[PlanRecord], prescription: PrescriptionRecord, maps: AriaMaps,
) -> PhaseTechnique:
    """The RTPhase ``TechniqueId`` (spec 5).

    Only linked plans of class ``ebrt`` (``classify_plan``) take part; brachy and RADPHARM plans do not. Each gives
    ``xrt_technique`` (machine overrides included). With at least one EBRT plan and every one the same non-NULL
    technique, that is the result. Otherwise (no EBRT plan, a NULL, or differing techniques) the
    ``rx_technique.json`` map of ``DimPrescription.Technique`` gives it, else None.

    Parameters
    ----------
    bundle : PatientBundle
        The patient's bundle.
    linked : Sequence[PlanRecord]
        The linked plans (``linked_plans``).
    prescription : PrescriptionRecord
        The prescription (its ``technique`` label).
    maps : AriaMaps
        The coded maps.

    Returns
    -------
    PhaseTechnique
        The value and the unmapped flag.
    """
    ebrt = [p for p in linked if classify_plan(p, bundle.records_of(p), maps) == "ebrt"]
    if ebrt:
        shared = _shared(xrt_technique(p, bundle.records_of(p), maps) for p in ebrt)
        if shared is not None:
            return PhaseTechnique(shared)
    label = prescription.technique
    technique = maps.rx_technique.lookup(label)
    unmapped = technique is None and bool(_fold(label)) and not maps.rx_technique.is_known(label)
    return PhaseTechnique(technique, unmapped)


if __name__ == "__main__":
    pass
