"""Tests for the decisions file draft writer and validator (src/migrations/decisions.py)."""
from __future__ import annotations

import copy
import dataclasses
import json
import warnings
from pathlib import Path

import pytest

import migrations.decisions as decisions_module
from api.data_model import O3DataModel
from migrations.decisions import (
    DecisionsError,
    check_decisions,
    draft_decisions,
    dumps_decisions,
    load_decisions,
    sha256_of,
    write_decisions,
)
from migrations.diff import MigrationDiff, Toggle, TypeChange, classify_diff, compare_columns, snapshot_model
from tests.schema_builders import _attr, _ke

RESOURCES = Path(__file__).resolve().parent.parent / "src" / "Resources"
OLD_REAL = RESOURCES / "O3_20250128_Fixed.json"
NEW_REAL = RESOURCES / "O3_20261106_Fixed.json"
EXPECTED_DRAFT = Path(__file__).resolve().parent / "fixtures" / "migrations" / "expected_draft_20250128_to_20261106.json"

T = "SYNTHETICT"
LIST = ("Yes", "No", "Not Specified", "unknown", "Other")


# ---------------------------------------------------------------- builders


def _snap(*elements: dict):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return snapshot_model(O3DataModel.from_dict(list(elements)))


def _pair(old_attrs: list[dict], new_attrs: list[dict]):
    """Snapshots of one synthetic table before and after."""
    return _snap(_ke(T, "O3_1", old_attrs)), _snap(_ke(T, "O3_1", new_attrs))


def _a(name: str, n: str, dtype: str = "String", values: tuple[str, ...] = (), allow: str = "No",
       codes: tuple[str, ...] | None = None) -> dict:
    return _attr(f"{T}_{name}", f"O3_1_{n}", dtype, values, allow, codes)


def _dec(tables=(), columns=(), toggles=(), type_changes=(), removals=(), backfills=()) -> dict:
    return {"version": 1, "from": {"file": "a.json", "sha256": "0"}, "to": {"file": "b.json", "sha256": "1"},
            "renames": {"tables": list(tables), "columns": list(columns)}, "toggles": list(toggles),
            "type_changes": list(type_changes), "removals": list(removals), "backfills": list(backfills)}


def _ren(a: str, b: str, decision: str = "rename", reason: str = "r", table: str = T) -> dict:
    return {"table": table, "from": a, "to": b, "decision": decision, "reason": reason}


def _tog(a: str, b: str, decision: str = "copy", reason: str = "r") -> dict:
    return _ren(a, b, decision, reason)


def _rem(column: str | None, decision: str = "drop", reason: str = "r", table: str = T) -> dict:
    return {"table": table, "column": column, "decision": decision, "reason": reason}


def _bf(column: str, value: str = "x", reason: str = "r") -> dict:
    return {"table": T, "column": column, "value": value, "reason": reason}


def _nb(column: str, reason: str = "r") -> dict:
    return {"table": T, "column": column, "nullable": True, "reason": reason}


def _tc(column: str, from_type: str, to_type: str, decision: str = "convert", reason: str = "r") -> dict:
    return {"table": T, "column": column, "from_type": from_type, "to_type": to_type, "decision": decision,
            "note": "", "reason": reason}


def _refused(decisions: dict, old, new, *fragments: str) -> DecisionsError:
    with pytest.raises(DecisionsError) as info:
        check_decisions(decisions, old, new)
    for fragment in fragments:
        assert fragment in str(info.value), (fragment, str(info.value))
    return info.value


# Scenario: a column "Old" becomes "New" with one NumericCode (a rename candidate).
def _rename_pair(**kw):
    return _pair([_a("Old", 1, **kw)], [_a("New", 1, **kw)])


# Scenario: a coded column LevelId becomes the plain column Level (a toggle); target nullability via `allow`.
def _toggle_pair(allow: str = "No"):
    return _pair([_a("Level", 1, values=("Low", "High"), allow="Yes")], [_a("Level", 1, allow=allow)])


# ---------------------------------------------------------------- the real pair (AC1)


class TestRealPairDraft:
    @pytest.fixture(scope="class")
    def draft(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            return draft_decisions(OLD_REAL, NEW_REAL, phi_allowed=True)

    def test_equals_committed_expected_draft(self, draft):
        assert dumps_decisions(draft) == EXPECTED_DRAFT.read_text(encoding="utf-8")

    def test_records_basenames_and_sha(self, draft):
        assert draft["from"] == {"file": OLD_REAL.name, "sha256": sha256_of(OLD_REAL)}
        assert draft["to"] == {"file": NEW_REAL.name, "sha256": sha256_of(NEW_REAL)}

    def test_counts_and_numeric_code_pairs_only_in_renames_and_toggles(self, draft):
        assert len(draft["renames"]["columns"]) == 7 and len(draft["toggles"]) == 11
        assert len(draft["type_changes"]) == 7 and len(draft["removals"]) == 14 and len(draft["backfills"]) == 9
        paired = {(e["table"], c) for e in draft["renames"]["columns"] + draft["toggles"] for c in (e["from"], e["to"])}
        listed = {(e["table"], e["column"]) for e in draft["removals"] + draft["backfills"]}
        assert not paired & listed

    def test_everything_starts_todo_except_sentinel_values(self, draft):
        entries = (draft["renames"]["columns"] + draft["toggles"] + draft["type_changes"] + draft["removals"])
        assert all(e["decision"] == "TODO" and e["reason"] == "TODO" for e in entries)
        assert all(b["reason"] == "TODO" for b in draft["backfills"])

    def test_draft_is_refused_by_validation_and_nothing_is_written(self, tmp_path):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            draft = draft_decisions(OLD_REAL, NEW_REAL, phi_allowed=True)
        with pytest.raises(DecisionsError, match="TODO"):
            load_decisions(draft, RESOURCES, phi_allowed=True)
        assert list(tmp_path.iterdir()) == []

    def test_writer_is_byte_stable(self, tmp_path):
        decisions = {"version": 1, "b": [1], "a": None}
        write_decisions(decisions, tmp_path / "d.json")
        text = (tmp_path / "d.json").read_bytes().decode()
        assert text == '{\n  "version": 1,\n  "b": [\n    1\n  ],\n  "a": null\n}\n'
        assert json.loads(text) == decisions


# ---------------------------------------------------------------- draft rules on synthetic pairs


class TestDraftRules:
    def _draft(self, tmp_path, old_attrs, new_attrs):
        paths = []
        for name, attrs in (("old.json", old_attrs), ("new.json", new_attrs)):
            (tmp_path / name).write_text(json.dumps([_ke(T, "O3_1", attrs)]), encoding="utf-8")
            paths.append(tmp_path / name)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            return draft_decisions(*paths)

    @pytest.mark.parametrize("values, expected", [
        (("Other", "Not specified", "UNKNOWN", "x"), "UNKNOWN"),
        (("Other", "Not specified", "Not documented"), "Not documented"),
        (("Other", "Not Specified"), "Not Specified"),
        (("A", "OTHER"), "OTHER"),
        (("A", "Other thing", "Unknown value"), "TODO"),
    ])
    def test_coded_backfill_sentinel_priority(self, tmp_path, values, expected):
        draft = self._draft(tmp_path, [_a("Keep", 1)], [_a("Keep", 1), _a("Level", 2, values=values)])
        assert draft["backfills"] == [{"table": T, "column": "LevelId", "value": expected, "reason": "TODO"}]

    def test_plain_backfill_is_todo_and_nothing_else_is_listed(self, tmp_path):
        draft = self._draft(
            tmp_path, [_a("Keep", 1, dtype="Integer")],
            [_a("Keep", 1, dtype="Decimal"), _a("Plain", 2), _a("Nullable", 3, allow="Yes")])
        assert draft["backfills"] == [{"table": T, "column": "Plain", "value": "TODO", "reason": "TODO"}]
        assert draft["type_changes"] == [] and draft["removals"] == []  # int -> decimal is a widening

    def test_convert_to_text_note_states_the_text_form(self, tmp_path):
        draft = self._draft(tmp_path, [_a("D", 1, dtype="Decimal"), _a("I", 2, dtype="Integer")],
                            [_a("D", 1), _a("I", 2)])
        notes = {e["column"]: e["note"] for e in draft["type_changes"]}
        assert "decimal(19,9) 1 -> '1.000000000'" in notes["D"]
        assert "int 1 -> '1'" in notes["I"]

    def test_non_text_target_has_empty_note(self, tmp_path):
        draft = self._draft(tmp_path, [_a("S", 1)], [_a("S", 1, dtype="Integer")])
        assert draft["type_changes"][0]["note"] == ""

    def test_added_table_is_not_listed(self, tmp_path):
        paths = []
        for name, els in (("o.json", [_ke(T, "O3_1", [_a("A", 1)])]),
                          ("n.json", [_ke(T, "O3_1", [_a("A", 1)]), _ke("SYNTHETICNew", "O3_2", [_attr("SYNTHETICNew_X", "O3_2_1")])])):
            (tmp_path / name).write_text(json.dumps(els), encoding="utf-8")
            paths.append(tmp_path / name)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            draft = draft_decisions(*paths)
        assert draft["backfills"] == [] and draft["removals"] == [] and draft["renames"]["tables"] == []

    def test_removed_table_is_listed_with_null_column(self, tmp_path):
        paths = []
        for name, els in (("o.json", [_ke(T, "O3_1", [_a("A", 1)]), _ke("SYNTHETICGone", "O3_2", [])]),
                          ("n.json", [_ke(T, "O3_1", [_a("A", 1)])])):
            (tmp_path / name).write_text(json.dumps(els), encoding="utf-8")
            paths.append(tmp_path / name)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            draft = draft_decisions(*paths)
        assert draft["removals"] == [{"table": "SYNTHETICGone", "column": None, "decision": "TODO", "reason": "TODO"}]


# ---------------------------------------------------------------- validator: accepted cases


class TestAccepted:
    def test_rename_of_not_null_column_needs_no_backfill_or_removal(self):
        old, new = _rename_pair()
        result = check_decisions(_dec(columns=[_ren("Old", "New")]), old, new)
        assert result.diff.rename_candidates

    def test_copy_toggle_of_not_null_target_needs_no_backfill_or_type_change(self):
        old, new = _toggle_pair(allow="No")
        check_decisions(_dec(toggles=[_tog("LevelId", "Level")]), old, new)

    def test_rename_with_cross_family_change_and_type_changes_entry(self):
        old, new = _pair([_a("Old", 1)], [_a("New", 1, dtype="Integer")])
        check_decisions(_dec(columns=[_ren("Old", "New")], type_changes=[_tc("New", "varchar(max)", "int")]), old, new)

    def test_not_rename_with_removal_and_backfill(self):
        old, new = _rename_pair()
        check_decisions(_dec(columns=[_ren("Old", "New", "not_rename")], removals=[_rem("Old")],
                             backfills=[_bf("New")]), old, new)

    def test_new_empty_toggle_with_removal_and_backfill(self):
        old, new = _toggle_pair()
        check_decisions(_dec(toggles=[_tog("LevelId", "Level", "new_empty")], removals=[_rem("LevelId", "keep")],
                             backfills=[_bf("Level")]), old, new)

    def test_nullable_addition_and_widening_need_no_decision(self):
        old, new = _pair([_a("A", 1, dtype="Integer")], [_a("A", 1, dtype="Decimal"), _a("N", 2, allow="Yes")])
        check_decisions(_dec(), old, new)

    def test_narrowing_with_type_changes_entry(self):
        old, new = _pair([_a("A", 1, dtype="Decimal")], [_a("A", 1, dtype="Integer")])
        check_decisions(_dec(type_changes=[_tc("A", "decimal(19,9)", "int", "new_empty")], backfills=[_bf("A", "0")]),
                        old, new)

    def test_coded_backfill_inside_target_list(self):
        old, new = _pair([_a("K", 1)], [_a("K", 1), _a("Level", 2, values=LIST)])
        check_decisions(_dec(backfills=[_bf("LevelId", "unknown")]), old, new)

    def test_accepted_table_rename_merges_column_changes_under_new_name(self):
        old = _snap(_ke("SYNTHETICOld", "O3_5", [_attr("SYNTHETICOld_X", "O3_5_1")]))
        new = _snap(_ke("SYNTHETICNew", "O3_5", [_attr("SYNTHETICNew_X", "O3_5_1"),
                                                 _attr("SYNTHETICNew_Y", "O3_5_2", allow="Yes")]))
        rename = {"from": "SYNTHETICOld", "to": "SYNTHETICNew", "decision": "rename", "reason": "r"}
        result = check_decisions(_dec(tables=[rename]), old, new)
        assert result.diff.removed_tables == () and result.diff.added_tables == ()
        assert [(c.table, c.column) for c in result.diff.added_columns] == [("SYNTHETICNew", "Y")]

    def test_table_rename_carries_its_child_fk_column(self):
        # dev-review-2-1: the child's SYNTHETICOldId -> SYNTHETICNewId is part of the rename, not drop + backfill
        old = _snap(_ke("SYNTHETICOld", "O3_5", []), _ke("SYNTHETICC", "O3_6", [], parents=("SYNTHETICOld",)))
        new = _snap(_ke("SYNTHETICNew", "O3_5", []), _ke("SYNTHETICC", "O3_6", [], parents=("SYNTHETICNew",)))
        assert decisions_module.implied_fk_renames(old, new, {"SYNTHETICOld": "SYNTHETICNew"}) == [
            ("SYNTHETICC", "SYNTHETICOldId", "SYNTHETICNewId")]
        rename = {"from": "SYNTHETICOld", "to": "SYNTHETICNew", "decision": "rename", "reason": "r"}
        result = check_decisions(_dec(tables=[rename]), old, new)
        assert result.diff.removed_columns == () and result.diff.added_columns == ()
        stale = _rem("SYNTHETICOldId", table="SYNTHETICC")
        _refused(_dec(tables=[rename], removals=[stale]), old, new, "stale decision: removals entry SYNTHETICC")

    def test_table_rename_candidate_draft_omits_child_fk_columns(self, tmp_path):
        old = [_ke("SYNTHETICOld", "O3_5", []), _ke("SYNTHETICC", "O3_6", [], parents=("SYNTHETICOld",))]
        new = [_ke("SYNTHETICNew", "O3_5", []), _ke("SYNTHETICC", "O3_6", [], parents=("SYNTHETICNew",))]
        (tmp_path / "a.json").write_text(json.dumps(old))
        (tmp_path / "b.json").write_text(json.dumps(new))
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            draft = draft_decisions(tmp_path / "a.json", tmp_path / "b.json")
        assert draft["removals"] == [] and draft["backfills"] == []
        assert [(e["from"], e["to"]) for e in draft["renames"]["tables"]] == [("SYNTHETICOld", "SYNTHETICNew")]

    def test_not_renamed_table_needs_a_removal_entry(self):
        old = _snap(_ke("SYNTHETICOld", "O3_5", []))
        new = _snap(_ke("SYNTHETICNew", "O3_5", []))
        no = {"from": "SYNTHETICOld", "to": "SYNTHETICNew", "decision": "not_rename", "reason": "r"}
        _refused(_dec(tables=[no]), old, new, "removals entry for table SYNTHETICOld")
        check_decisions(_dec(tables=[no], removals=[_rem(None, table="SYNTHETICOld")]), old, new)


# ---------------------------------------------------------------- validator: refusals (AC2)


class TestRefusals:
    def test_todo_decision(self):
        old, new = _rename_pair()
        _refused(_dec(columns=[_ren("Old", "New", "TODO")]), old, new, "TODO decision", f"{T}.Old -> New")

    def test_todo_reason(self):
        old, new = _rename_pair()
        _refused(_dec(columns=[_ren("Old", "New", reason="TODO")]), old, new, "TODO reason", f"{T}.Old -> New")

    @pytest.mark.parametrize("todo", ["todo", " TODO", "Todo "])
    def test_todo_in_any_case_or_spacing(self, todo):
        old, new = _rename_pair()
        _refused(_dec(columns=[_ren("Old", "New", reason=todo)]), old, new, "TODO reason")

    def test_todo_backfill_value(self):
        old, new = _pair([_a("K", 1)], [_a("K", 1), _a("P", 2)])
        _refused(_dec(backfills=[_bf("P", "TODO")]), old, new, "TODO value", f"{T}.P")

    def test_todo_reason_in_pre_filled_backfill(self):
        old, new = _pair([_a("K", 1)], [_a("K", 1), _a("Level", 2, values=LIST)])
        _refused(_dec(backfills=[_bf("LevelId", "unknown", reason="TODO")]), old, new, "TODO reason", f"{T}.LevelId")

    def test_missing_decision_for_candidate(self):
        old, new = _rename_pair()
        _refused(_dec(), old, new, "missing decision", f"{T}.Old -> New")

    def test_missing_decision_for_toggle(self):
        old, new = _toggle_pair()
        _refused(_dec(), old, new, "missing decision", f"{T}.LevelId -> Level")

    def test_missing_decision_for_type_change(self):
        old, new = _pair([_a("A", 1, dtype="Decimal")], [_a("A", 1, dtype="Integer")])
        _refused(_dec(), old, new, "missing decision", f"type_changes entry for {T}.A")

    def test_missing_decision_for_plain_removal(self):
        old, new = _pair([_a("A", 1), _a("Gone", 2)], [_a("A", 1)])
        _refused(_dec(), old, new, "missing decision", f"removals entry for {T}.Gone")

    def test_stale_decision_naming_a_change_not_in_the_diff(self):
        old, new = _pair([_a("A", 1)], [_a("A", 1)])
        _refused(_dec(columns=[_ren("A", "B")]), old, new, "stale decision", f"{T}.A -> B")

    def test_stale_removal_of_a_column_not_removed(self):
        old, new = _pair([_a("A", 1)], [_a("A", 1)])
        _refused(_dec(removals=[_rem("A")]), old, new, "stale decision", f"{T}.A")

    def test_stale_type_change_on_a_widening(self):
        old, new = _pair([_a("A", 1, dtype="Integer")], [_a("A", 1, dtype="Decimal")])
        _refused(_dec(type_changes=[_tc("A", "int", "decimal(19,9)")]), old, new, "stale decision", f"{T}.A")

    def test_new_empty_toggle_on_not_null_target_without_backfill(self):
        old, new = _toggle_pair(allow="No")
        _refused(_dec(toggles=[_tog("LevelId", "Level", "new_empty")], removals=[_rem("LevelId")]), old, new,
                 f"backfills entry for {T}.Level")

    def test_not_renamed_not_null_addition_without_backfill(self):
        old, new = _pair([_a("K", 1)], [_a("K", 1), _a("P", 2)])
        _refused(_dec(), old, new, "missing decision", f"backfills entry for {T}.P")

    def test_new_empty_type_change_on_not_null_target_without_backfill(self):
        old, new = _pair([_a("A", 1, dtype="Decimal")], [_a("A", 1, dtype="Integer")])
        _refused(_dec(type_changes=[_tc("A", "decimal(19,9)", "int", "new_empty")]), old, new,
                 f"backfills entry for {T}.A")

    def test_coded_backfill_outside_the_target_list(self):
        old, new = _pair([_a("K", 1)], [_a("K", 1), _a("Level", 2, values=LIST)])
        _refused(_dec(backfills=[_bf("LevelId", "Maybe")]), old, new, "not in the target value list", f"{T}.LevelId")

    def test_nullable_backfill_on_coded_column_without_sentinel_validates(self):
        old, new = _pair([_a("K", 1)], [_a("K", 1), _a("Margin", 2, values=("Negative", "Positive"))])
        check_decisions(_dec(backfills=[_nb("MarginId")]), old, new)

    def test_nullable_backfill_on_coded_column_with_sentinel_is_refused(self):
        old, new = _pair([_a("K", 1)], [_a("K", 1), _a("Level", 2, values=LIST)])
        _refused(_dec(backfills=[_nb("LevelId")]), old, new, "nullable is only for a coded column", f"{T}.LevelId")

    def test_nullable_backfill_on_plain_column_is_refused(self):
        old, new = _pair([_a("K", 1)], [_a("K", 1), _a("P", 2)])
        _refused(_dec(backfills=[_nb("P")]), old, new, "nullable is only for a coded column", f"{T}.P")

    def test_nullable_backfill_with_a_value_is_refused(self):
        old, new = _pair([_a("K", 1)], [_a("K", 1), _a("Margin", 2, values=("Negative", "Positive"))])
        _refused(_dec(backfills=[{**_nb("MarginId"), "value": "Negative"}]), old, new, "value or nullable, not both")

    @pytest.mark.parametrize("flag", [False, "true", 1, None])
    def test_nullable_backfill_must_be_exactly_true(self, flag):
        old, new = _pair([_a("K", 1)], [_a("K", 1), _a("Margin", 2, values=("Negative", "Positive"))])
        _refused(_dec(backfills=[{**_nb("MarginId"), "nullable": flag}]), old, new, "nullable must be true")

    def test_nullable_backfill_with_todo_reason_is_refused(self):
        old, new = _pair([_a("K", 1)], [_a("K", 1), _a("Margin", 2, values=("Negative", "Positive"))])
        _refused(_dec(backfills=[_nb("MarginId", reason="TODO")]), old, new, "TODO reason", f"{T}.MarginId")

    def test_todo_value_on_coded_column_without_sentinel_points_to_nullable(self):
        old, new = _pair([_a("K", 1)], [_a("K", 1), _a("Margin", 2, values=("Negative", "Positive"))])
        _refused(_dec(backfills=[_bf("MarginId", "TODO")]), old, new, "TODO value", '"nullable": true')

    def test_coded_backfill_is_exact_not_case_insensitive(self):
        old, new = _pair([_a("K", 1)], [_a("K", 1), _a("Level", 2, values=("Unknown", "No"))])
        _refused(_dec(backfills=[_bf("LevelId", "unknown")]), old, new, "not in the target value list")

    @pytest.mark.parametrize("table", ["Patient", "DVHCurve"])
    def test_table_rename_of_a_protected_table(self, table):
        old = _snap(_ke(table, "O3_7", []))
        new = _snap(_ke(table + "Renamed", "O3_7", []))
        entry = {"from": table, "to": table + "Renamed", "decision": "rename", "reason": "r"}
        _refused(_dec(tables=[entry]), old, new, f"table rename of {table} is refused")

    @pytest.mark.parametrize("table", ["Patient", "DVHCurve"])
    def test_table_drop_of_a_protected_table(self, table):
        old = _snap(_ke(table, "O3_7", []))
        new = _snap()
        _refused(_dec(removals=[_rem(None, table=table)]), old, new, f"table drop of {table} is refused")

    def test_new_not_null_fk_column_is_never_backfilled(self):
        # cr-1 / dev-review-2-2: parent and child both renamed, or a not_rename parent: no backfill may invent links
        old = _snap(_ke("SYNTHETICP", "O3_5", []), _ke("SYNTHETICC", "O3_6", [], parents=("SYNTHETICP",)))
        new = _snap(_ke("SYNTHETICP2", "O3_5", []), _ke("SYNTHETICC", "O3_6", [], parents=("SYNTHETICP2",)))
        no = {"from": "SYNTHETICP", "to": "SYNTHETICP2", "decision": "not_rename", "reason": "r"}
        removals = [_rem(None, table="SYNTHETICP"), _rem("SYNTHETICPId", table="SYNTHETICC")]
        backfill = {"table": "SYNTHETICC", "column": "SYNTHETICP2Id", "value": "1", "reason": "r"}
        _refused(_dec(tables=[no], removals=removals, backfills=[backfill]), old, new,
                 "new NOT NULL foreign key column' has no safe mapping: SYNTHETICC.SYNTHETICP2Id")

    def test_change_kind_with_no_ddl_mapping(self, monkeypatch):
        old, new = _pair([_a("A", 1)], [_a("A", 1)])
        odd = MigrationDiff(type_changes=(TypeChange(T, "A", "xml", "geometry", "spatial_remap"),))
        monkeypatch.setattr(decisions_module, "classify_diff", lambda o, n: odd)
        _refused(_dec(), old, new, "spatial_remap", "no DDL mapping", f"{T}.A")

    def test_same_name_toggle_has_no_ddl_mapping(self, monkeypatch):
        old, new = _pair([_a("A", 1)], [_a("A", 1)])
        cmp = compare_columns(old.tables[T].columns[0], new.tables[T].columns[0])
        odd = MigrationDiff(toggles=(Toggle(T, "O3_1_1", "A", "A", "plain_to_coded", cmp),))
        monkeypatch.setattr(decisions_module, "classify_diff", lambda o, n: odd)
        _refused(_dec(toggles=[_tog("A", "A")]), old, new, "same-name toggle", "no DDL mapping", f"{T}.A")

    def test_same_name_toggle_without_a_multi_side_stays_refused_even_with_new_empty(self, monkeypatch):
        # only a plain <-> multi toggle decided new_empty is scriptable (#270 D11); a single coded <-> plain one is not
        old, new = _pair([_a("A", 1)], [_a("A", 1)])
        cmp = compare_columns(old.tables[T].columns[0], new.tables[T].columns[0])
        odd = MigrationDiff(toggles=(Toggle(T, "O3_1_1", "A", "A", "plain_to_coded", cmp),))
        monkeypatch.setattr(decisions_module, "classify_diff", lambda o, n: odd)
        _refused(_dec(toggles=[_tog("A", "A", "new_empty")]), old, new, "same-name toggle", "no DDL mapping", f"{T}.A")

    # --- NumericCode pair: removal / backfill follow the decision (each case names the entry to add)

    def test_not_rename_without_removal_entry(self):
        old, new = _rename_pair()
        _refused(_dec(columns=[_ren("Old", "New", "not_rename")], backfills=[_bf("New")]), old, new,
                 f"removals entry for {T}.Old")

    def test_not_rename_not_null_new_column_without_backfill(self):
        old, new = _rename_pair()
        _refused(_dec(columns=[_ren("Old", "New", "not_rename")], removals=[_rem("Old")]), old, new,
                 f"backfills entry for {T}.New")

    def test_new_empty_toggle_without_removal_entry(self):
        old, new = _toggle_pair()
        _refused(_dec(toggles=[_tog("LevelId", "Level", "new_empty")], backfills=[_bf("Level")]), old, new,
                 f"removals entry for {T}.LevelId")

    def test_rename_with_removal_entry_is_stale(self):
        old, new = _rename_pair()
        _refused(_dec(columns=[_ren("Old", "New")], removals=[_rem("Old")]), old, new, "stale decision",
                 f"removals entry {T}.Old")

    def test_rename_with_backfill_entry_is_stale(self):
        old, new = _rename_pair()
        _refused(_dec(columns=[_ren("Old", "New")], backfills=[_bf("New")]), old, new, "stale decision",
                 f"backfills entry {T}.New")

    def test_copy_toggle_with_removal_entry_is_stale(self):
        old, new = _toggle_pair()
        _refused(_dec(toggles=[_tog("LevelId", "Level")], removals=[_rem("LevelId")]), old, new, "stale decision",
                 f"removals entry {T}.LevelId")

    def test_copy_toggle_with_backfill_entry_is_stale(self):
        old, new = _toggle_pair()
        _refused(_dec(toggles=[_tog("LevelId", "Level")], backfills=[_bf("Level")]), old, new, "stale decision",
                 f"backfills entry {T}.Level")

    def test_backfill_entry_on_an_unchanged_column_is_stale_with_the_catch_all_reason(self):
        old, new = _pair([_a("K", 1)], [_a("K", 1)])
        error = _refused(_dec(backfills=[_bf("K")]), old, new)
        assert error.problems == [
            f"stale decision: backfills entry {T}.K: it is not a new NOT NULL column (or a new_empty type change, or "
            f"the NOT NULL target of a multi -> single flip or multi -> plain toggle) in the diff"]

    # --- rename / copy with a definition change

    def test_rename_with_cross_family_change_needs_type_changes_entry(self):
        old, new = _pair([_a("Old", 1)], [_a("New", 1, dtype="Integer")])
        _refused(_dec(columns=[_ren("Old", "New")]), old, new, f"type_changes entry for {T}.New")

    def test_copy_toggle_needs_no_type_changes_entry_and_one_is_stale(self):
        old, new = _pair([_a("Level", 1, values=("Low", "High"))], [_a("Level", 1, dtype="Integer")])
        check_decisions(_dec(toggles=[_tog("LevelId", "Level")]), old, new)
        _refused(_dec(toggles=[_tog("LevelId", "Level")], type_changes=[_tc("Level", "varchar(max)", "int")]), old,
                 new, "stale decision", "copy toggle implies convert")

    def test_type_changes_entry_with_wrong_types_is_refused(self):
        old, new = _pair([_a("A", 1, dtype="Decimal")], [_a("A", 1, dtype="Integer")])
        _refused(_dec(type_changes=[_tc("A", "int", "decimal(19,9)")]), old, new, f"{T}.A", "but the diff has")

    # --- conflicts

    def test_two_renames_sharing_a_source(self):
        old, new = _pair([_a("Old", 1)], [_a("NewA", 1), _a("NewB", 1)])
        _refused(_dec(columns=[_ren("Old", "NewA"), _ren("Old", "NewB")]), old, new, "share a source",
                 f"{T}.Old -> NewA", f"{T}.Old -> NewB")

    def test_two_renames_sharing_a_target(self):
        old, new = _pair([_a("OldA", 1), _a("OldB", 1)], [_a("New", 1)])
        _refused(_dec(columns=[_ren("OldA", "New"), _ren("OldB", "New")]), old, new, "share a target",
                 f"{T}.OldA -> New", f"{T}.OldB -> New")

    def test_rename_and_copy_toggle_sharing_a_source(self):
        old, new = _pair([_a("Level", 1, values=("Low",))], [_a("LevelB", 1, values=("Low",)), _a("Level", 1)])
        diff = classify_diff(old, new)
        assert len(diff.rename_candidates) == 1 and len(diff.toggles) == 1
        _refused(_dec(columns=[_ren("LevelId", "LevelBId")], toggles=[_tog("LevelId", "Level")]), old, new,
                 "share a source")

    def test_not_renames_sharing_a_source_do_not_conflict(self):
        old, new = _pair([_a("Old", 1)], [_a("NewA", 1), _a("NewB", 1)])
        check_decisions(_dec(columns=[_ren("Old", "NewA", "not_rename"), _ren("Old", "NewB", "not_rename")],
                             removals=[_rem("Old")], backfills=[_bf("NewA"), _bf("NewB")]), old, new)

    def test_two_table_renames_sharing_a_target(self):
        old = _snap(_ke("SYNTHETICA", "O3_5", []), _ke("SYNTHETICB", "O3_5", []))
        new = _snap(_ke("SYNTHETICC", "O3_5", []))
        entries = [{"from": f, "to": "SYNTHETICC", "decision": "rename", "reason": "r"}
                   for f in ("SYNTHETICA", "SYNTHETICB")]
        _refused(_dec(tables=entries), old, new, "share a target", "SYNTHETICA", "SYNTHETICB")

    def test_invalid_decision_word_is_refused(self):
        old, new = _rename_pair()
        _refused(_dec(columns=[_ren("Old", "New", "copy")]), old, new, "invalid decision 'copy'")


# ---------------------------------------------------------------- load_decisions (files, SHA-256)


class TestLoad:
    def _schemas(self, tmp_path: Path):
        old, new = tmp_path / "O3_A.json", tmp_path / "O3_B.json"
        old.write_text(json.dumps([_ke(T, "O3_1", [_a("A", 1)])]), encoding="utf-8")
        new.write_text(json.dumps([_ke(T, "O3_1", [_a("A", 1), _a("N", 2, allow="Yes")])]), encoding="utf-8")
        dec = _dec()
        dec["from"], dec["to"] = ({"file": p.name, "sha256": sha256_of(p)} for p in (old, new))
        return dec

    def test_valid_file_loads_from_dict_and_path(self, tmp_path):
        dec = self._schemas(tmp_path)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            assert load_decisions(dec, tmp_path).diff.added_columns
            (tmp_path / "0001.json").write_text(json.dumps(dec), encoding="utf-8")
            assert load_decisions(tmp_path / "0001.json", tmp_path).decisions == dec

    def test_sha_mismatch_names_the_file_and_writes_nothing(self, tmp_path):
        dec = self._schemas(tmp_path)
        before = sorted(p.name for p in tmp_path.iterdir())
        bad = copy.deepcopy(dec)
        bad["to"]["sha256"] = "0" * 64
        with pytest.raises(DecisionsError, match="SHA-256 mismatch for 'to' schema file O3_B.json"):
            load_decisions(bad, tmp_path)
        assert sorted(p.name for p in tmp_path.iterdir()) == before

    def test_edited_schema_file_is_a_sha_mismatch(self, tmp_path):
        dec = self._schemas(tmp_path)
        (tmp_path / "O3_A.json").write_text(json.dumps([_ke(T, "O3_1", [])]), encoding="utf-8")
        with pytest.raises(DecisionsError, match="SHA-256 mismatch for 'from'"):
            load_decisions(dec, tmp_path)

    @pytest.mark.parametrize("committed_eol, checked_out_eol", [("\n", "\r\n"), ("\r\n", "\n")],
                             ids=["lf_blob_checked_out_crlf", "crlf_blob_checked_out_lf"])
    def test_line_ending_only_mismatch_is_explained(self, tmp_path, committed_eol, checked_out_eol):
        dec = self._schemas(tmp_path)
        old = tmp_path / "O3_A.json"
        lines = json.dumps(json.loads(old.read_text(encoding="utf-8")), indent=2).split("\n")
        old.write_bytes((committed_eol.join(lines) + committed_eol).encode("utf-8"))
        dec["from"]["sha256"] = sha256_of(old)
        old.write_bytes((checked_out_eol.join(lines) + checked_out_eol).encode("utf-8"))
        with pytest.raises(DecisionsError) as info:
            load_decisions(dec, tmp_path)
        msg = str(info.value)
        assert "SHA-256 mismatch for 'from'" in msg
        assert "differs from the recorded SHA-256 only in line endings (CRLF/LF)" in msg
        assert "committed file" not in msg

    def test_mismatched_schema_file_is_read_once(self, tmp_path, monkeypatch):
        dec = self._schemas(tmp_path)
        dec["from"]["sha256"] = "0" * 64
        reads = []
        real = Path.read_bytes
        monkeypatch.setattr(Path, "read_bytes", lambda self: reads.append(self.name) or real(self))
        with pytest.raises(DecisionsError):
            load_decisions(dec, tmp_path)
        assert reads.count("O3_A.json") == 1

    def test_content_mismatch_has_no_line_ending_hint(self, tmp_path):
        dec = self._schemas(tmp_path)
        (tmp_path / "O3_A.json").write_text(json.dumps([_ke(T, "O3_1", [])]), encoding="utf-8")
        with pytest.raises(DecisionsError) as info:
            load_decisions(dec, tmp_path)
        assert "line endings" not in str(info.value)

    def test_missing_schema_file_and_path_traversal_are_refused(self, tmp_path):
        dec = self._schemas(tmp_path)
        dec["from"]["file"] = "missing.json"
        dec["to"]["file"] = "../O3_B.json"
        with pytest.raises(DecisionsError) as info:
            load_decisions(dec, tmp_path)
        assert "missing.json not found" in str(info.value) and "basename" in str(info.value)

    def test_unsupported_version_and_unreadable_file(self, tmp_path):
        with pytest.raises(DecisionsError, match="version"):
            load_decisions({"version": 2}, tmp_path)
        with pytest.raises(DecisionsError, match="cannot read decisions file"):
            load_decisions(tmp_path / "nope.json", tmp_path)


# ---------------------------------------------------------------- coded values and relabels (#253)

SYNTH = Path(__file__).resolve().parent / "fixtures" / "migrations" / "synthetic"
HAND_DECIDED = (Path(__file__).resolve().parent / "fixtures" / "migrations" / "real"
                / "0001_O3_20250128_Fixed_to_O3_20261106_Fixed.json", SYNTH / "0001_SYNTHETIC_O3_A_to_SYNTHETIC_O3_B.json")


class TestCodedBackfill:
    def test_a_backfill_names_the_value_and_validates_against_the_target_list(self):
        old, new = _pair([_a("Note", 1)], [_a("Note", 1), _a("Level", 2, values=("Low", "High"), codes=("c1", "c2"))])
        assert check_decisions(_dec(backfills=[_bf("LevelId", "High")]), old, new)
        _refused(_dec(backfills=[_bf("LevelId", "c2")]), old, new, "not in the target value list")  # a code is not a name

    def test_a_name_listed_under_two_codes_is_a_validation_problem(self):
        old, new = _pair([_a("Note", 1)], [_a("Note", 1), _a("Level", 2, values=("Low", "Low", "High"),
                                                              codes=("c1", "c2", "c3"))])
        _refused(_dec(backfills=[_bf("LevelId", "Low")]), old, new, "backfills entry", "LevelId", "ambiguous")
        assert check_decisions(_dec(backfills=[_bf("LevelId", "High")]), old, new)

    def test_the_same_name_and_code_listed_twice_is_not_ambiguous(self):
        old, new = _pair([_a("Note", 1)], [_a("Note", 1), _a("Level", 2, values=("Low", "Low"), codes=("c1", "c1"))])
        assert check_decisions(_dec(backfills=[_bf("LevelId", "Low")]), old, new)


def _one_code_short(snapshot, table: str = T):
    """``snapshot`` with every coded column of ``table`` one code short of its values (a damaged definition)."""
    tbl = snapshot.tables[table]
    columns = tuple(dataclasses.replace(c, codes=c.codes[:-1]) if c.coded else c for c in tbl.columns)
    return dataclasses.replace(snapshot, tables={**snapshot.tables, table: dataclasses.replace(tbl, columns=columns)})


class TestSnapshotErrors:
    def test_a_backfill_against_a_damaged_coded_column_is_a_problem_naming_the_column_and_no_code(self):
        old, new = _pair([_a("Note", 1)], [_a("Note", 1), _a("Level", 2, values=("FAKE_Low", "FAKE_High"),
                                                              codes=("FAKE_c1", "FAKE_c2"))])
        error = _refused(_dec(backfills=[_bf("LevelId", "FAKE_High")]), old, _one_code_short(new),
                         "backfills entry", "LevelId", "has 2 value(s) but 1 code(s)")
        assert "FAKE_" not in "\n".join(error.problems) and "not in the target value list" not in str(error)

    def test_draft_decisions_raises_a_decisions_error_when_a_snapshot_is_damaged(self, monkeypatch):
        old, new = _pair([_a("Level", 1, values=("FAKE_Low", "FAKE_High"), codes=("FAKE_c1", "FAKE_c2"))],
                         [_a("Level", 1, values=("FAKE_Low", "FAKE_High"), codes=("FAKE_c1", "FAKE_c2"))])
        snapshots = iter([old, _one_code_short(new)])
        monkeypatch.setattr(decisions_module, "snapshot_schema", lambda *a, **k: next(snapshots))
        with pytest.raises(DecisionsError) as info:
            draft_decisions("FAKE_from.json", "FAKE_to.json")
        assert len(info.value.problems) == 1
        assert "LevelId has 2 value(s) but 1 code(s)" in info.value.problems[0]
        assert "FAKE_" not in str(info.value).replace("FAKE_from", "").replace("FAKE_to", "")


class TestRelabelsAreInformation:
    def test_a_relabel_needs_no_decision_and_a_relabels_section_is_ignored(self):
        old, new = _pair([_a("Level", 1, values=("Low", "High"), codes=("c1", "c2"))],
                         [_a("Level", 1, values=("Lower", "High"), codes=("c1", "c2"))])
        assert check_decisions(_dec(), old, new).diff.value_list_changes == ()
        with_section = {**_dec(), "relabels": [{"code": "c1", "from_label": "Low", "to_label": "Lower"}]}
        assert check_decisions(with_section, old, new)

    def test_the_draft_lists_every_relabel_with_code_old_and_new_label_and_no_decision(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            draft = draft_decisions(SYNTH / "SYNTHETIC_O3_A.json", SYNTH / "SYNTHETIC_O3_B.json", phi_allowed=True,
                                    include_patient_hash=True)
        assert draft["relabels"], "the synthetic pair relabels a code"
        for entry in draft["relabels"]:
            assert {"code", "table", "column", "from_label", "to_label"} <= set(entry)
            assert "decision" not in entry and "reason" not in entry
        assert any(e["from_label"] != e["to_label"] for e in draft["relabels"])
        assert list(draft)[-1] == "relabels"

    def test_a_relabel_is_in_the_draft_but_not_in_the_decision_sections(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            draft = draft_decisions(OLD_REAL, NEW_REAL, phi_allowed=True)
        assert draft["relabels"]
        listed = {e["code"] for e in draft["relabels"]}
        assert len(listed) == len(draft["relabels"])

    @pytest.mark.parametrize("path", HAND_DECIDED, ids=lambda p: p.parent.name)
    def test_the_hand_decided_0001_files_carry_no_relabels_section(self, path):
        assert "relabels" not in json.loads(path.read_text(encoding="utf-8"))
