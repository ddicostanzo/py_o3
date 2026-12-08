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


# ------------------------------------------------------------------ target_source


def test_target_source_is_rx_for_rx_targets_and_none_for_group_slots():
    facts = _facts((1, "Bladder", "ORGAN"), (2, "SYNTHETIC_PTV", "PTV"))
    out = assign_slots(_template(), facts, [2], {1, 2})
    assert [(s.slot_name, s.target_source) for s in out] == [("Bladder", None), ("SYNTHETIC_PTV", "rx")]


def test_slot_result_target_source_is_the_last_field_and_defaults_to_none():
    import dataclasses

    from dicom_ingest.models import SlotResult

    fields = dataclasses.fields(SlotResult)
    assert fields[-1].name == "target_source" and fields[-1].default is None
    assert fields[-2].name == "skip_reason"
    assert SlotResult("a", "b", 1, "g").target_source is None


def test_cli_targets_is_keyword_only():
    import inspect

    param = inspect.signature(assign_slots).parameters["cli_targets"]
    assert param.kind is inspect.Parameter.KEYWORD_ONLY and param.default == ()


def test_no_cli_targets_logs_no_extra_record(caplog):
    facts = _facts((1, "SYNTHETIC_PTV", "PTV"))
    assign_slots(_template(), facts, [1], {1})
    assign_slots(_template(), facts, [1], {1}, cli_targets=())
    assert not [r for r in caplog.records if "--target" in r.getMessage()]


# ------------------------------------------------------------------ --target (cli_targets)


def _msgs(caplog, level):
    return [r.getMessage() for r in caplog.records if r.levelno == level]


def _assert_no_leak(caplog, capsys, *secrets):
    """No log record (message or args), stdout or stderr carries an ROI name or --target value."""
    captured = capsys.readouterr()
    texts = [r.getMessage() for r in caplog.records] + [str(r.args) for r in caplog.records]
    texts += [captured.out, captured.err]
    for secret in secrets:
        for text in texts:
            assert secret.strip().lower() not in text.lower()


def test_cli_target_fills_slot_after_group_slots_when_no_dose_references(caplog):
    t = _template()
    facts = _facts((1, "Bladder", "ORGAN"), (2, "SYNTHETIC_PTV_HIGH", "PTV"))
    out = assign_slots(t, facts, [], {1, 2}, cli_targets=["SYNTHETIC_PTV_HIGH"])
    assert _names(out) == [("Bladder", "Bladder"), ("SYNTHETIC_PTV_HIGH", "SYNTHETIC_PTV_HIGH")]
    cli = out[1]
    assert cli.group_name == "PTV" and cli.roi_number == 2
    assert cli.objectives == list(t.target_objectives("PTV")) and cli.target_source == "cli"
    assert out[0].target_source is None
    assert _msgs(caplog, logging.INFO) == ["plan #1: 1 target slot(s) from --target"]
    assert not _msgs(caplog, logging.WARNING)


@pytest.mark.parametrize("roi_type", ["PTV", "CTV", "GTV"])
def test_cli_target_group_name_is_the_roi_type(roi_type):
    t = _template()
    out = assign_slots(t, _facts((3, "SYNTHETIC_T", roi_type)), [], {3}, cli_targets=["SYNTHETIC_T"])
    assert out[0].group_name == roi_type and out[0].objectives == list(t.target_objectives(roi_type))


def test_cli_target_type_is_trimmed_and_case_insensitive():
    out = assign_slots(_template(), _facts((3, "SYNTHETIC_T", " ctv ")), [], {3}, cli_targets=["SYNTHETIC_T"])
    assert out[0].group_name == "CTV"


@pytest.mark.parametrize("value", ["synthetic_ptv_high", "  SYNTHETIC_PTV_HIGH\t", "Synthetic_Ptv_High"])
def test_cli_target_matches_ignoring_case_and_surrounding_whitespace(value):
    facts = _facts((2, "SYNTHETIC_PTV_HIGH", "PTV"))
    out = assign_slots(_template(), facts, [], {2}, cli_targets=[value])
    assert [(s.slot_name, s.target_source) for s in out] == [("SYNTHETIC_PTV_HIGH", "cli")]


def test_cli_target_matching_also_ignores_whitespace_around_the_roi_name():
    facts = _facts((2, "  SYNTHETIC_PTV_HIGH ", "PTV"))
    out = assign_slots(_template(), facts, [], {2}, cli_targets=["synthetic_ptv_high"])
    assert len(out) == 1 and out[0].roi_name == "  SYNTHETIC_PTV_HIGH "


def test_cli_targets_fill_several_slots_in_order():
    facts = _facts((1, "SYNTHETIC_PTV_A", "PTV"), (2, "SYNTHETIC_CTV_A", "CTV"), (3, "SYNTHETIC_GTV_A", "GTV"))
    out = assign_slots(_template(), facts, [], {1, 2, 3},
                       cli_targets=["SYNTHETIC_GTV_A", "SYNTHETIC_PTV_A", "SYNTHETIC_CTV_A"])
    assert [s.roi_number for s in out] == [3, 1, 2]


def test_rx_with_a_target_slot_ignores_cli_targets_and_logs_info_once(caplog):
    facts = _facts((1, "SYNTHETIC_PTV_RX", "PTV"), (2, "SYNTHETIC_PTV_CLI", "PTV"))
    out = assign_slots(_template(), facts, [1], {1, 2}, cli_targets=["SYNTHETIC_PTV_CLI", "SYNTHETIC_OTHER"])
    assert [(s.slot_name, s.target_source) for s in out] == [("SYNTHETIC_PTV_RX", "rx")]
    assert _msgs(caplog, logging.INFO) == ["plan #1: Rx gave target slots; --target ignored"]
    assert not _msgs(caplog, logging.WARNING)


def test_rx_with_a_target_slot_and_empty_cli_targets_logs_nothing_new(caplog):
    facts = _facts((1, "SYNTHETIC_PTV_RX", "PTV"))
    assign_slots(_template(), facts, [1], {1})
    assert not [r for r in caplog.records if "--target" in r.getMessage()]
    assert not _msgs(caplog, logging.INFO)


@pytest.mark.parametrize("case", ["no_refs", "none_number", "missing_roi", "untyped", "no_contours", "collision"])
def test_every_no_target_reason_lets_cli_targets_fill(case):
    rois = [(2, "SYNTHETIC_PTV_CLI", "PTV")]
    refs: list[int | None] = []
    nonempty = {2}
    t = _template()
    if case == "none_number":
        refs = [None]
    elif case == "missing_roi":
        refs = [99]
    elif case == "untyped":
        rois.append((5, "SYNTHETIC_ORGAN", "ORGAN"))
        refs, nonempty = [5], {2, 5}
    elif case == "no_contours":
        rois.append((6, "SYNTHETIC_PTV_EMPTY", "PTV"))
        refs = [6]
    elif case == "collision":
        # Group slots take both "Rectum" and "Rectum (Rx)", so the Rx target ROI 1 cannot get a slot name.
        rois += [(1, "Rectum", "PTV"), (10, "SYNTHETIC_G1", "ORGAN"), (11, "SYNTHETIC_G2", "ORGAN")]
        refs, nonempty = [1], {1, 2, 10, 11}
        t = Template("SYNTHETIC_TEMPLATE", groups=(
            Group("Rectum", rules=(_rule("SYNTHETIC_G1"),), objectives=()),
            Group("Rectum (Rx)", rules=(_rule("SYNTHETIC_G2"),), objectives=()),
        ), targets={"PTV": ("D95%[cGy]",)})
    out = assign_slots(t, _facts(*rois), refs, nonempty, cli_targets=["SYNTHETIC_PTV_CLI"])
    assert [s.roi_number for s in out if s.target_source == "cli"] == [2]
    assert not [s for s in out if s.target_source == "rx"]


def test_cli_target_with_no_dose_reference_still_logs_rx_warning_for_none_ref(caplog):
    facts = _facts((2, "SYNTHETIC_PTV_CLI", "PTV"))
    assign_slots(_template(), facts, [None], {2}, cli_targets=["SYNTHETIC_PTV_CLI"])
    assert _msgs(caplog, logging.WARNING) == ["plan #1: Rx dose reference has no ROI (no target metrics)"]


def test_no_match_warns_with_position_and_creates_no_slot(caplog, capsys):
    facts = _facts((1, "SYNTHETIC_PTV_A", "PTV"))
    out = assign_slots(_template(), facts, [], {1}, cli_targets=["SYNTHETIC_PTV_A", "SYNTHETIC_NOSUCH_ROI"])
    assert [s.roi_number for s in out] == [1]
    assert _msgs(caplog, logging.WARNING) == ["plan #1: --target #2 matched no ROI (no target metrics)"]
    _assert_no_leak(caplog, capsys, "SYNTHETIC_NOSUCH_ROI", "SYNTHETIC_PTV_A")


def test_no_match_at_all_logs_no_info_line(caplog):
    out = assign_slots(_template(), _facts((1, "SYNTHETIC_PTV_A", "PTV")), [], {1}, cli_targets=["SYNTHETIC_NOPE"])
    assert out == []
    assert not _msgs(caplog, logging.INFO)


def test_more_than_one_match_warns_with_count_and_creates_no_slot(caplog, capsys):
    facts = _facts((1, "SYNTHETIC_PTV_DUP", "PTV"), (2, "synthetic_ptv_dup", "PTV"), (3, "SYNTHETIC_Ptv_Dup", "PTV"))
    out = assign_slots(_template(), facts, [], {1, 2, 3}, cli_targets=["SYNTHETIC_PTV_DUP"])
    assert out == []
    assert _msgs(caplog, logging.WARNING) == ["plan #1: --target #1 matched 3 ROIs (no target metrics)"]
    _assert_no_leak(caplog, capsys, "SYNTHETIC_PTV_DUP")


def test_untyped_match_warns_with_roi_number_and_creates_no_slot(caplog, capsys):
    facts = _facts((7, "SYNTHETIC_BOOST_ORGAN", "ORGAN"))
    out = assign_slots(_template(), facts, [], {7}, cli_targets=["SYNTHETIC_BOOST_ORGAN"])
    assert out == []
    assert _msgs(caplog, logging.WARNING) == [
        "plan #1: --target #1 ROI 7 is not typed PTV, CTV or GTV (no target metrics)"]
    _assert_no_leak(caplog, capsys, "SYNTHETIC_BOOST_ORGAN")


def test_no_contours_match_warns_with_roi_number_and_creates_no_slot(caplog, capsys):
    facts = _facts((8, "SYNTHETIC_PTV_EMPTY", "PTV"))
    out = assign_slots(_template(), facts, [], set(), cli_targets=["SYNTHETIC_PTV_EMPTY"])
    assert out == []
    assert _msgs(caplog, logging.WARNING) == ["plan #1: --target #1 ROI 8 has no contours (no target metrics)"]
    _assert_no_leak(caplog, capsys, "SYNTHETIC_PTV_EMPTY")


def test_plan_ordinal_appears_in_cli_target_lines(caplog):
    facts = _facts((1, "SYNTHETIC_PTV_A", "PTV"), ordinal=4)
    assign_slots(_template(), facts, [], {1}, cli_targets=["SYNTHETIC_PTV_A", "SYNTHETIC_NOPE"])
    assert _msgs(caplog, logging.INFO) == ["plan #4: 1 target slot(s) from --target"]
    assert _msgs(caplog, logging.WARNING) == ["plan #4: --target #2 matched no ROI (no target metrics)"]


def test_cli_target_colliding_with_group_slot_gets_target_suffix(caplog, capsys):
    facts = _facts((1, "Rectum", "PTV"))
    out = assign_slots(_template(), facts, [], {1}, cli_targets=["rectum"])
    assert _names(out) == [("Rectum", "Rectum"), ("Rectum (target)", "Rectum")]
    assert out[1].target_source == "cli" and out[1].group_name == "PTV" and out[0].target_source is None
    assert not _msgs(caplog, logging.WARNING)


def test_cli_target_collision_is_case_insensitive():
    out = assign_slots(_template(), _facts((1, "rectum", "PTV")), [], {1}, cli_targets=["Rectum"])
    assert [s.slot_name for s in out] == ["Rectum", "rectum (target)"]


def test_cli_target_skipped_when_suffixed_name_is_also_taken(caplog, capsys):
    t = Template("SYNTHETIC_TEMPLATE", groups=(
        Group("Rectum", rules=(_rule("SYNTHETIC_G1"),), objectives=()),
        Group("Rectum (target)", rules=(_rule("SYNTHETIC_G2"),), objectives=()),
    ), targets={"PTV": ("D95%[cGy]",)})
    facts = _facts((1, "Rectum", "PTV"), (10, "SYNTHETIC_G1", "ORGAN"), (11, "SYNTHETIC_G2", "ORGAN"))
    out = assign_slots(t, facts, [], {1, 10, 11}, cli_targets=["Rectum"])
    assert [(s.slot_name, s.target_source) for s in out] == [("Rectum", None), ("Rectum (target)", None)]
    assert _msgs(caplog, logging.WARNING) == ["plan #1: --target #1 ROI 1 skipped: slot name already in use"]
    assert not _msgs(caplog, logging.INFO)
    _assert_no_leak(caplog, capsys, "Rectum")


def test_duplicate_cli_values_ignoring_case_and_whitespace_make_one_slot(caplog):
    facts = _facts((1, "SYNTHETIC_PTV_A", "PTV"))
    out = assign_slots(_template(), facts, [], {1},
                       cli_targets=["SYNTHETIC_PTV_A", " synthetic_ptv_a ", "SYNTHETIC_PTV_A"])
    assert len(out) == 1
    assert not _msgs(caplog, logging.WARNING)
    assert _msgs(caplog, logging.INFO) == ["plan #1: 1 target slot(s) from --target"]


def test_dropped_duplicate_does_not_renumber_positions(caplog, capsys):
    facts = _facts((1, "SYNTHETIC_A", "PTV"))
    out = assign_slots(_template(), facts, [], {1}, cli_targets=["SYNTHETIC_A", "synthetic_a", "SYNTHETIC_B"])
    assert len(out) == 1
    assert _msgs(caplog, logging.WARNING) == ["plan #1: --target #3 matched no ROI (no target metrics)"]
    _assert_no_leak(caplog, capsys, "SYNTHETIC_A", "SYNTHETIC_B")


def test_duplicate_of_a_failed_target_warns_once(caplog):
    out = assign_slots(_template(), _facts((1, "SYNTHETIC_A", "PTV")), [], {1},
                       cli_targets=["SYNTHETIC_NOPE", "synthetic_nope"])
    assert out == []
    assert _msgs(caplog, logging.WARNING) == ["plan #1: --target #1 matched no ROI (no target metrics)"]


def test_info_counts_only_slots_added(caplog):
    facts = _facts((1, "SYNTHETIC_PTV_A", "PTV"), (2, "SYNTHETIC_CTV_A", "CTV"))
    out = assign_slots(_template(), facts, [], {1, 2},
                       cli_targets=["SYNTHETIC_PTV_A", "SYNTHETIC_NOPE", "SYNTHETIC_CTV_A"])
    assert len(out) == 2
    assert _msgs(caplog, logging.INFO) == ["plan #1: 2 target slot(s) from --target"]
    assert len(_msgs(caplog, logging.WARNING)) == 1


def test_cli_targets_without_structure_set_gives_no_slots():
    facts = _facts()
    facts.structure_set = None
    assert assign_slots(_template(), facts, [], set(), cli_targets=["SYNTHETIC_A"]) == []


def test_cli_targets_accepts_any_sequence_not_just_lists():
    facts = _facts((1, "SYNTHETIC_PTV_A", "PTV"))
    assert len(assign_slots(_template(), facts, [], {1}, cli_targets=("SYNTHETIC_PTV_A",))) == 1


def test_module_and_function_docstrings_describe_cli_targets():
    for doc in (S.__doc__, assign_slots.__doc__):
        assert "cli_targets" in doc or "--target" in doc
    assert "cli_targets" in assign_slots.__doc__
    assert "never an ROI name" in S.__doc__


def test_slot_result_docstring_describes_target_source_and_cli_targets():
    from dicom_ingest.models import SlotResult

    doc = SlotResult.__doc__
    assert "target_source" in doc and "--target" in doc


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
