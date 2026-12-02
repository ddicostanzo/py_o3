"""Rx targets and DVH slot assignment for one plan.

A slot is one DVH to compute: a template group member (``<group>``, ``<group> #2``, ...) or an Rx target
(named after its ROI). ``assign_slots`` only decides which ROI fills which slot and which objectives apply;
the returned ``SlotResult`` objects carry no computed values yet.

Log lines carry the plan ordinal, template group names, ROI numbers and counts only, never an ROI name.
"""
from __future__ import annotations

import logging
from collections.abc import Collection, Sequence

from dicom_ingest.models import PlanFacts, RoiFacts, SlotResult
from dicom_ingest.templates import Template, resolve_groups

logger = logging.getLogger(__name__)

RX_TYPES = ("PTV", "CTV", "GTV")


def assign_slots(
    template: Template,
    facts: PlanFacts,
    dose_reference_rois: Sequence[int | None],
    nonempty_roi_numbers: Collection[int],
) -> list[SlotResult]:
    """Build the slot list for one plan.

    Group slots come first in template group order (members in member order, only members with a contour),
    then one slot per distinct Rx target ROI in dose-reference order. Slot names are unique per plan, compared
    ignoring case. An Rx target named like an existing slot becomes ``<ROI name> (Rx)``; if that is taken too,
    the target is skipped with a warning.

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

    Returns
    -------
    list[SlotResult]
        Slots with name, ROI, group (or Rx type) and objectives set; every other field is unset.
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

    def add(name: str, roi: RoiFacts, group_name: str, objectives: Sequence[str]) -> None:
        used.add(name.lower())
        slots.append(SlotResult(slot_name=name, roi_name=roi.name, roi_number=roi.number,
                                group_name=group_name, objectives=list(objectives)))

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
                add(name, roi, rx_type, template.target_objectives(rx_type))
    return slots


if __name__ == "__main__":
    pass
