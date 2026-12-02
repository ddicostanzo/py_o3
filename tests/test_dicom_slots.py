"""Tests for Rx targets and slot assignment (src/dicom_ingest/slots.py).

ROI name lists are synthetic; the template is a small hand-built one or a vendored shipped template.
"""
import logging

import pytest

from dicom_ingest import slots as S
from dicom_ingest.models import PlanFacts, RoiFacts, StructureSetFacts
from dicom_ingest.slots import assign_slots
from dicom_ingest.templates import Group, Rule, Template, load_shipped_template


def _rule(text):
    return Rule("Include", "Regex", text)


def _template(**targets):
    groups = (
        Group("Rectum", rules=(_rule("Rectum.*"),), objectives=("DMean[cGy]",)),
        Group("Bladder", rules=(_rule("Bladder"),), objectives=("D50%[cGy]", "V4000cGy[%]")),
    )
    return Template("SYNTHETIC_TEMPLATE", groups=groups,
                    targets=targets or {"PTV": ("D95%[cGy]",), "CTV": ("DMean[cGy]",), "GTV": ("D98%[cGy]",)})


def _facts(*rois, ordinal=1):
    """rois: (number, name, type) tuples."""
    ss = StructureSetFacts("SYNTHETIC_SS", "FAKE_UID", [RoiFacts(n, name, t) for n, name, t in rois])
    return PlanFacts(plan_ordinal=ordinal, patient_id="SYNTHETIC_PATIENT_A", rtplan_uid="FAKE_PLAN", structure_set=ss)


def _names(slots):
    return [(s.slot_name, s.roi_name) for s in slots]


@pytest.fixture(autouse=True)
def _debug(caplog):
    caplog.set_level(logging.DEBUG)


def test_ac13_rectum_and_rectum1_fill_two_slots_with_warning(caplog):
    facts = _facts((1, "Rectum", "ORGAN"), (2, "Rectum1", "ORGAN"))
    out = assign_slots(_template(), facts, [], {1, 2})
    assert _names(out) == [("Rectum", "Rectum"), ("Rectum #2", "Rectum1")]
    assert [s.group_name for s in out] == ["Rectum", "Rectum"]
    assert [s.roi_number for s in out] == [1, 2]
    assert [s.objectives for s in out] == [["DMean[cGy]"]] * 2
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    msg = warnings[0].getMessage()
    assert "plan #1" in msg and "Rectum" in msg and "2" in msg
    assert "Rectum1" not in msg and "SYNTHETIC" not in msg


def test_ac13_empty_rectum_with_rectum1_gives_single_slot_filled_by_rectum1(caplog):
    facts = _facts((1, "Rectum", "ORGAN"), (2, "Rectum1", "ORGAN"))
    out = assign_slots(_template(), facts, [], {2})
    assert _names(out) == [("Rectum", "Rectum1")]
    assert out[0].roi_number == 2
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


def test_group_without_nonempty_members_gets_no_slot():
    facts = _facts((1, "Rectum", "ORGAN"), (2, "Bladder", "ORGAN"))
    out = assign_slots(_template(), facts, [], {2})
    assert _names(out) == [("Bladder", "Bladder")]


def test_slots_follow_template_group_order_then_member_order():
    facts = _facts((1, "Bladder", "ORGAN"), (2, "Rectum2", "ORGAN"), (3, "Rectum1", "ORGAN"))
    out = assign_slots(_template(), facts, [], {1, 2, 3})
    assert _names(out) == [("Rectum", "Rectum1"), ("Rectum #2", "Rectum2"), ("Bladder", "Bladder")]


def test_roi_names_differing_only_by_case_each_get_a_slot():
    facts = _facts((1, "Bladder", "ORGAN"), (2, "BLADDER", "ORGAN"))
    out = assign_slots(_template(), facts, [], {1, 2})
    assert sorted(_names(out)) == [("Bladder", "Bladder"), ("Bladder #2", "BLADDER")]
    out = assign_slots(_template(), facts, [], {2})
    assert _names(out) == [("Bladder", "BLADDER")]


def test_ungrouped_roi_gets_no_slot():
    facts = _facts((1, "SYNTHETIC_UNMATCHED", "ORGAN"))
    assert assign_slots(_template(), facts, [], {1}) == []


def test_no_structure_set_gives_no_slots():
    facts = _facts()
    facts.structure_set = None
    assert assign_slots(_template(), facts, [1], {1}) == []


def test_slot_results_start_without_values():
    out = assign_slots(_template(), _facts((1, "Bladder", "ORGAN")), [], {1})
    s = out[0]
    assert s.skip_reason is None and s.curve is None and s.metrics == {} and s.mean_dose is None


# ------------------------------------------------------------------------------ Rx targets


def test_rx_target_slot_is_roi_name_with_type_objectives():
    facts = _facts((1, "SYNTHETIC_PTV_6000", "PTV"), (2, "Bladder", "ORGAN"))
    out = assign_slots(_template(), facts, [1], {1, 2})
    assert _names(out) == [("Bladder", "Bladder"), ("SYNTHETIC_PTV_6000", "SYNTHETIC_PTV_6000")]
    rx = out[1]
    assert rx.group_name == "PTV" and rx.roi_number == 1 and rx.objectives == ["D95%[cGy]"]


@pytest.mark.parametrize("rx_type", ["PTV", "CTV", "GTV"])
def test_rx_type_selects_template_targets_list(rx_type):
    t = _template()
    facts = _facts((7, "SYNTHETIC_TARGET", rx_type))
    out = assign_slots(t, facts, [7], {7})
    assert out[0].group_name == rx_type
    assert out[0].objectives == list(t.target_objectives(rx_type))


def test_rx_duplicates_are_deduplicated_by_roi_number():
    facts = _facts((1, "SYNTHETIC_PTV", "PTV"))
    out = assign_slots(_template(), facts, [1, 1, 1], {1})
    assert len(out) == 1


def test_rx_reference_without_roi_warns_and_gets_no_slot(caplog):
    facts = _facts((1, "SYNTHETIC_PTV", "PTV"))
    out = assign_slots(_template(), facts, [None, 1], {1})
    assert _names(out) == [("SYNTHETIC_PTV", "SYNTHETIC_PTV")]
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1 and "plan #1" in warnings[0] and "SYNTHETIC" not in warnings[0]


@pytest.mark.parametrize("rx_type", ["ORGAN", None, "ITV"])
def test_rx_reference_with_other_type_warns_and_gets_no_target_slot(caplog, rx_type):
    facts = _facts((5, "SYNTHETIC_OTHER_ROI", rx_type))
    out = assign_slots(_template(), facts, [5], {5})
    assert out == []
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1 and "plan #1" in warnings[0] and "ROI 5" in warnings[0]
    assert "SYNTHETIC" not in warnings[0]


def test_rx_type_is_trimmed_and_case_insensitive():
    facts = _facts((1, "SYNTHETIC_PTV", " ptv "))
    assert assign_slots(_template(), facts, [1], {1})[0].group_name == "PTV"


def test_rx_reference_to_unknown_or_empty_roi_warns_and_gets_no_slot(caplog):
    facts = _facts((1, "SYNTHETIC_PTV", "PTV"))
    assert assign_slots(_template(), facts, [99], {1}) == []
    assert assign_slots(_template(), facts, [1], set()) == []
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 2 and all("SYNTHETIC" not in w for w in warnings)


def test_rx_name_colliding_with_group_slot_gets_rx_suffix():
    facts = _facts((1, "Rectum", "PTV"))
    out = assign_slots(_template(), facts, [1], {1})
    assert _names(out) == [("Rectum", "Rectum"), ("Rectum (Rx)", "Rectum")]
    assert out[1].group_name == "PTV"


def test_rx_collision_is_case_insensitive():
    facts = _facts((1, "rectum", "PTV"))
    out = assign_slots(_template(), facts, [1], {1})
    assert [s.slot_name for s in out] == ["Rectum", "rectum (Rx)"]
    # the group slot is named after the group, the Rx slot after the ROI
    assert out[0].group_name == "Rectum"


def test_rx_target_that_is_also_a_group_member_gets_both_slots():
    facts = _facts((1, "Bladder", "PTV"))
    out = assign_slots(_template(), facts, [1], {1})
    assert [s.slot_name for s in out] == ["Bladder", "Bladder (Rx)"]


def test_slot_names_unique_per_plan():
    facts = _facts((1, "Rectum", "PTV"), (2, "Rectum1", "CTV"), (3, "Rectum #2", "GTV"))
    out = assign_slots(_template(), facts, [1, 2, 3], {1, 2, 3})
    names = [s.slot_name.lower() for s in out]
    assert len(names) == len(set(names))


def test_unresolvable_duplicate_rx_name_is_skipped_with_warning(caplog):
    facts = _facts((1, "SYNTHETIC_T (Rx)", "PTV"), (2, "SYNTHETIC_T", "PTV"), (3, "SYNTHETIC_T", "PTV"))
    out = assign_slots(_template(), facts, [1, 2, 3], {1, 2, 3})
    assert [s.roi_number for s in out] == [1, 2]
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1 and "ROI 3" in warnings[0] and "SYNTHETIC" not in warnings[0]


# --------------------------------------------------------------------- shipped template


def test_shipped_template_prostate_ac13_and_rx():
    t = load_shipped_template("Pelvis - Prostate")
    facts = _facts((1, "Bladder", "ORGAN"), (2, "PTV_6000", "PTV"), (3, "Rectum", "ORGAN"), (4, "Rectum1", "ORGAN"))
    out = assign_slots(t, facts, [2], {1, 2, 3, 4})
    assert _names(out) == [("Rectum", "Rectum"), ("Rectum #2", "Rectum1"), ("Bladder", "Bladder"),
                           ("PTV_6000", "PTV_6000")]
    assert out[-1].group_name == "PTV" and out[-1].objectives == list(t.target_objectives("PTV"))
    assert out[0].objectives == list(t.groups[0].objectives)


def test_default_template_has_no_group_slots_but_still_has_rx_targets():
    t = load_shipped_template("Default")
    out = assign_slots(t, _facts((1, "Bladder", "ORGAN"), (2, "PTV_6000", "PTV")), [2], {1, 2})
    assert _names(out) == [("PTV_6000", "PTV_6000")]


def test_module_exposes_assign_slots_only_publicly():
    assert callable(S.assign_slots)
