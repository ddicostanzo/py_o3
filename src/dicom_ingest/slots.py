"""Rx targets, ``--target`` targets and DVH slot assignment for one plan.

A slot is one DVH to compute: a template group member (``<group>``, ``<group> #2``, ...), an Rx target (named
after its ROI) or, when the Rx produced no target slot, a ``--target`` target (named after its ROI too).
``assign_slots`` only decides which ROI fills which slot and which objectives apply; the returned ``SlotResult``
objects carry no computed values yet. ``SlotResult.target_source`` tells the target kinds apart (``"rx"``,
``"cli"``; None for a group slot).

Log lines carry the plan ordinal, template group names, ROI numbers, the 1-based ``--target`` position and
counts only, never an ROI name or a ``--target`` value.
"""
from __future__ import annotations

import logging
from collections.abc import Callable, Collection, Sequence

from dicom_ingest.models import PlanFacts, RoiFacts, SlotResult
from dicom_ingest.templates import Template, resolve_groups

logger = logging.getLogger(__name__)

RX_TYPES = ("PTV", "CTV", "GTV")


def assign_slots(
    template: Template,
    facts: PlanFacts,
    dose_reference_rois: Sequence[int | None],
    nonempty_roi_numbers: Collection[int],
    *,
    cli_targets: Sequence[str] = (),
) -> list[SlotResult]:
    """Build the slot list for one plan.

    Group slots come first in template group order (members in member order, only members with a contour),
    then one slot per distinct Rx target ROI in dose-reference order (``target_source == "rx"``). Slot names are
    unique per plan, compared ignoring case. An Rx target named like an existing slot becomes
    ``<ROI name> (Rx)``; if that is taken too, the target is skipped with a warning.

    When the dose references produced no target slot for any reason (no dose references, no ROI number, an ROI
    not in the set, not typed PTV/CTV/GTV, without contours, or a slot name that cannot be made unique), each
    ``cli_targets`` name is looked up among the plan's ROIs, ignoring case and surrounding whitespace on both
    sides. A name matching exactly one ROI that is typed PTV, CTV or GTV and has contours adds a slot after the
    others (``target_source == "cli"``, slot name = ROI name, ``(target)`` appended on a collision, objectives
    from the template's targets for the ROI type). A name that matches no ROI or several, an untyped ROI, an ROI
    without contours or a slot name that is taken twice logs a fixed warning and adds no slot. When the Rx gave
    at least one target slot, ``cli_targets`` is ignored and one INFO line says so. Neither the ``cli_targets``
    values nor ROI names are ever logged: warnings carry the plan ordinal, the 1-based position of the value in
    ``cli_targets`` (a later value equal to an earlier one, ignoring case and whitespace, is dropped silently and
    positions are not renumbered) and ROI numbers.

    Parameters
    ----------
    template : Template
        The run's template.
    facts : PlanFacts
        Plan facts; ``structure_set`` supplies the ROIs. Without one the result is empty.
    dose_reference_rois : Sequence[int | None]
        ``ReferencedROINumber`` of each RTPLAN dose reference (None when it has none).
    nonempty_roi_numbers : Collection[int]
        ROI numbers with at least one contour.
    cli_targets : Sequence[str], optional
        ROI names from ``--target``, in command-line order (keyword only). Empty by default, which leaves the
        result and the log unchanged.

    Returns
    -------
    list[SlotResult]
        Slots with name, ROI, group (or target type), objectives and ``target_source`` set; every other field is
        unset.
    """
    if facts.structure_set is None:
        return []
    ordinal, rois = facts.plan_ordinal, facts.structure_set.rois
    nonempty = set(nonempty_roi_numbers)
    by_name: dict[str, list[RoiFacts]] = {}
    for roi in rois:
        by_name.setdefault(roi.name.lower(), []).append(roi)

    slots: list[SlotResult] = []
    used: set[str] = set()

    def add(name: str, roi: RoiFacts, group_name: str, objectives: Sequence[str],
            target_source: str | None = None) -> None:
        used.add(name.lower())
        slots.append(SlotResult(slot_name=name, roi_name=roi.name, roi_number=roi.number,
                                group_name=group_name, objectives=list(objectives), target_source=target_source))

    membership = resolve_groups(template.groups, [roi.name for roi in rois])
    for group, resolved in zip(template.groups, membership.groups, strict=True):
        # ROI names differing only by case collapse into one member; map back to every such ROI.
        fillers = [roi for member in resolved.members for roi in by_name.get(member.lower(), [])
                   if roi.number in nonempty]
        for index, roi in enumerate(fillers, start=1):
            add(group.name if index == 1 else f"{group.name} #{index}", roi, group.name, group.objectives)
        if len(fillers) > 1:
            logger.warning("plan #%d: group %s matched %d structures with contours (slots filled in member order)",
                           ordinal, group.name, len(fillers))

    by_number = {roi.number: roi for roi in rois}
    seen: set[int] = set()
    for number in dose_reference_rois:
        if number is None:
            logger.warning("plan #%d: Rx dose reference has no ROI (no target metrics)", ordinal)
            continue
        if number in seen:
            continue
        seen.add(number)
        roi = by_number.get(number)
        rx_type = ((roi.interpreted_type or "").strip().upper()) if roi else ""
        if roi is None:
            logger.warning("plan #%d: Rx target ROI %d not in the structure set (no target metrics)", ordinal, number)
        elif rx_type not in RX_TYPES:
            logger.warning("plan #%d: Rx target ROI %d is not typed PTV, CTV or GTV (no target metrics)",
                           ordinal, number)
        elif number not in nonempty:
            logger.warning("plan #%d: Rx target ROI %d has no contours (no target metrics)", ordinal, number)
        else:
            name = roi.name if roi.name.lower() not in used else f"{roi.name} (Rx)"
            if name.lower() in used:
                logger.warning("plan #%d: Rx target ROI %d skipped: slot name already in use", ordinal, number)
            else:
                add(name, roi, rx_type, template.target_objectives(rx_type), "rx")

    if cli_targets:
        if any(slot.target_source == "rx" for slot in slots):
            logger.info("plan #%d: Rx gave target slots; --target ignored", ordinal)
        else:
            _add_cli_targets(template, ordinal, rois, nonempty, cli_targets, used, add)
    return slots


def _add_cli_targets(template: Template, ordinal: int, rois: Sequence[RoiFacts], nonempty: set[int],
                     cli_targets: Sequence[str], used: set[str], add: Callable[..., None]) -> None:
    """Resolve ``--target`` names to ROIs and add one slot per target that qualifies (see ``assign_slots``)."""
    by_key: dict[str, list[RoiFacts]] = {}
    for roi in rois:
        by_key.setdefault(roi.name.strip().lower(), []).append(roi)
    added = 0
    seen_keys: set[str] = set()
    for position, value in enumerate(cli_targets, start=1):
        key = value.strip().lower()
        if key in seen_keys:
            continue
        seen_keys.add(key)
        matches = by_key.get(key, [])
        if not matches:
            logger.warning("plan #%d: --target #%d matched no ROI (no target metrics)", ordinal, position)
            continue
        if len(matches) > 1:
            logger.warning("plan #%d: --target #%d matched %d ROIs (no target metrics)",
                           ordinal, position, len(matches))
            continue
        roi = matches[0]
        roi_type = (roi.interpreted_type or "").strip().upper()
        if roi_type not in RX_TYPES:
            logger.warning("plan #%d: --target #%d ROI %d is not typed PTV, CTV or GTV (no target metrics)",
                           ordinal, position, roi.number)
        elif roi.number not in nonempty:
            logger.warning("plan #%d: --target #%d ROI %d has no contours (no target metrics)",
                           ordinal, position, roi.number)
        else:
            name = roi.name if roi.name.lower() not in used else f"{roi.name} (target)"
            if name.lower() in used:
                logger.warning("plan #%d: --target #%d ROI %d skipped: slot name already in use",
                               ordinal, position, roi.number)
            else:
                add(name, roi, roi_type, template.target_objectives(roi_type), "cli")
                added += 1
    if added:
        logger.info("plan #%d: %d target slot(s) from --target", ordinal, added)


if __name__ == "__main__":
    pass
