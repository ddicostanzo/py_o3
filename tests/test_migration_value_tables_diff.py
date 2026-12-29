"""Migration snapshot, diff and decisions for multi-coded attributes and flips (#270 task-03, spec D11, AC16, AC19).

Every test builds its models and snapshots inside the test. SYNTHETIC data only.
"""
from __future__ import annotations

import dataclasses
import json
import warnings
from pathlib import Path

import pytest

from api.data_model import O3DataModel
from helpers.enums import SupportedSQLServers
from migrations.decisions import (
    DecisionsError,
    check_decisions,
    draft_decisions,
    dumps_decisions,
    load_decisions,
)
from migrations.diff import (
    ColumnDef,
    Flip,
    classify_diff,
    compare_columns,
    diff_table_pair,
    snapshot_model,
    snapshot_schema,
)
from sql.data_model_to_sql.foreign_keys import (
    CodedForeignKey,
    coded_columns,
    parent_foreign_key_name,
    parent_foreign_key_text,
    value_table_name,
)
from tests.schema_builders import _attr, _ke

RESOURCES = Path(__file__).resolve().parent.parent / "src" / "Resources"
OLD_REAL = RESOURCES / "O3_20250128_Fixed.json"
NEW_REAL = RESOURCES / "O3_20261106_Fixed.json"
FIXTURES = Path(__file__).resolve().parent / "fixtures" / "migrations"
EXPECTED_DRAFT = FIXTURES / "expected_draft_20250128_to_20261106.json"
REAL = FIXTURES / "real" / "0001_O3_20250128_Fixed_to_O3_20261106_Fixed.json"
REAL_FLAGS = dict(phi_allowed=True, include_patient_hash=True)

T = "SYNTHETICT"
LIST = ("Yes", "No", "Not Specified", "unknown", "Other")
OTHER_LIST = ("Yes", "No", "Maybe")  # no Unknown-like member
PLACEHOLDER = ("Reference System(s) for Values: SYNTHETIC_ICD",)  # a placeholder-only list: plain text, `Id` suffix
MSSQL = SupportedSQLServers.MSSQL


# ---------------------------------------------------------------- builders


def _a(name: str, n: str, values: tuple[str, ...] = (), *, multi: bool = False, allow: str = "Yes",
       dtype: str = "String", codes: tuple[str, ...] | None = None) -> dict:
    """An attribute of table T; ``name`` ``Foo`` gives the column ``Foo`` (or ``FooId`` with values)."""
    attribute = _attr(f"{T}_{name}", f"O3_1_{n}", dtype, values, allow, codes)
    if multi:
        attribute["MoreThanOneValueAllowed"] = "Yes"
    return attribute


def _snap(attrs: list[dict], *, phi_allowed: bool = False, extra: tuple[dict, ...] = ()):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        model = O3DataModel.from_dict([_ke(T, "O3_1", attrs), *extra])
        return snapshot_model(model, phi_allowed=phi_allowed)


def _pair(old_attrs: list[dict], new_attrs: list[dict]):
    return _snap(old_attrs), _snap(new_attrs)


def _dec(*, tables=(), columns=(), toggles=(), type_changes=(), removals=(), backfills=(), flips=None) -> dict:
    decisions = {"version": 1, "from": {"file": "a.json", "sha256": "0"}, "to": {"file": "b.json", "sha256": "1"},
                 "renames": {"tables": list(tables), "columns": list(columns)}, "toggles": list(toggles),
                 "type_changes": list(type_changes), "removals": list(removals), "backfills": list(backfills)}
    if flips is not None:
        decisions["flips"] = list(flips)
    return decisions


def _flip(column: str, decision: str = "new_empty", reason: str = "r", table: str = T) -> dict:
    return {"table": table, "column": column, "decision": decision, "reason": reason}


def _refused(decisions: dict, old, new) -> str:
    with pytest.raises(DecisionsError) as caught:
        check_decisions(decisions, old, new)
    return "\n".join(caught.value.problems)


def _column(snapshot, table: str, name: str) -> ColumnDef:
    return next(c for c in snapshot.tables[table].columns if c.name == name)


# ---------------------------------------------------------------- snapshot


class TestColumnDefFields:
    def test_multi_and_required_default_to_false(self):
        names = {f.name: f for f in dataclasses.fields(ColumnDef)}
        assert names["multi"].default is False and names["required"].default is False
        column = ColumnDef(name="C", text="", sql_type="int", family="number", length=None, precision=10, scale=0,
                           nullable=True, default=None, numeric_code=None, coded=False, values=(), source="x")
        assert column.multi is False and column.required is False


class TestSnapshotMulti:
    def test_multi_entry_is_a_nullable_column_of_the_parent_at_its_position(self):
        snap = _snap([_a("First", "1", LIST), _a("Plan", "2", LIST, multi=True, allow="No"), _a("Last", "3")])
        assert [c.name for c in snap.tables[T].columns] == ["FirstId", "PlanId", "Last"]
        entry = _column(snap, T, "PlanId")
        assert (entry.multi, entry.nullable, entry.required, entry.coded) == (True, True, True, True)
        assert entry.text.rstrip().endswith("NULL") and "NOT NULL" not in entry.text
        assert entry.sql_type == "varchar(32)" and entry.values == LIST and len(entry.codes) == 5

    def test_foreign_key_columns_come_first_and_the_entry_keeps_its_attribute_position(self):
        parent = _ke("SYNTHETICP", "O3_2", [])
        child = _ke(T, "O3_1", [_a("Plan", "1", LIST, multi=True), _a("Last", "2")], parents=("SYNTHETICP",))
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            snap = snapshot_model(O3DataModel.from_dict([parent, child]))
        assert [c.name for c in snap.tables[T].columns] == ["SYNTHETICPId", "PlanId", "Last"]

    @pytest.mark.parametrize("allow, phi, required", [("No", False, True), ("Yes", False, False),
                                                      ("Yes for systems allowing PHI. No for systems not allowing PHI",
                                                       True, False),
                                                      ("Yes for systems allowing PHI. No for systems not allowing PHI",
                                                       False, True)])
    def test_required_follows_the_attribute_nullability_rule(self, allow, phi, required):
        snap = _snap([_a("Plan", "1", LIST, multi=True, allow=allow)], phi_allowed=phi)
        entry = _column(snap, T, "PlanId")
        assert entry.required is required and entry.nullable is True

    def test_required_reads_attribute_to_sql_column(self, monkeypatch):
        from sql.data_model_to_sql.attribute_to_column import AttributeToSQLColumn

        monkeypatch.setattr(AttributeToSQLColumn, "required", property(lambda self: True))
        snap = _snap([_a("Plan", "1", LIST, multi=True, allow="Yes"), _a("Other", "2", LIST, allow="Yes")])
        assert _column(snap, T, "PlanId").required is True
        assert _column(snap, T, "OtherId").required is False  # only a multi entry carries it

    def test_required_is_false_on_every_non_multi_entry(self):
        snap = _snap([_a("Plain", "1", LIST, allow="No"), _a("Free", "2", allow="No"),
                      _a("Plan", "3", LIST, multi=True, allow="No")])
        assert [(c.name, c.required) for c in snap.tables[T].columns] == [("PlainId", False), ("Free", False),
                                                                          ("PlanId", True)]

    def test_each_multi_entry_adds_a_lookup_and_a_parent_foreign_key_on_its_value_table(self):
        attrs = [_a("Plain", "1", LIST), _a("Plan", "2", LIST, multi=True)]
        snap = _snap(attrs)
        value_table = value_table_name(T, "PlanId")
        lookup = CodedForeignKey(value_table, "PlanId", MSSQL)
        parent_name = parent_foreign_key_name(value_table, T, MSSQL)
        by_name = {fk.name: fk for fk in snap.tables[T].foreign_keys}
        assert by_name[lookup.fk_name].table == value_table
        assert by_name[lookup.fk_name].referenced_table == "StandardValuesLookup"
        assert by_name[lookup.fk_name].text == lookup.column_creation_text
        assert by_name[parent_name].table == value_table and by_name[parent_name].referenced_table == T
        assert by_name[parent_name].text == parent_foreign_key_text(value_table, T, MSSQL)
        assert by_name[CodedForeignKey(T, "PlainId", MSSQL).fk_name].table == T  # single column untouched
        assert len(by_name) == 3

    def test_foreign_key_pair_is_the_pair_coded_columns_returns(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            model = O3DataModel.from_dict([_ke(T, "O3_1", [_a("Plain", "1", LIST), _a("Plan", "2", LIST, multi=True)])])
            snap = snapshot_model(model)
            pairs = coded_columns(model, MSSQL)
        lookup_fks = {fk.name for fk in snap.tables[T].foreign_keys if fk.referenced_table == "StandardValuesLookup"}
        assert lookup_fks == {CodedForeignKey(t, c, MSSQL).fk_name for t, c in pairs}

    def test_real_2026_schema_has_79_multi_entries_each_with_two_foreign_keys(self):
        snap = snapshot_schema(NEW_REAL, phi_allowed=True)
        multi = [(t.name, c.name) for t in snap.tables.values() for c in t.columns if c.multi]
        assert len(multi) == 79
        for table, column in multi:
            vt = value_table_name(table, column)
            assert {fk.table for fk in snap.tables[table].foreign_keys if fk.table == vt} == {vt}
            assert sum(fk.table == vt for fk in snap.tables[table].foreign_keys) == 2
        assert all(not c.required for t in snap.tables.values() for c in t.columns if not c.multi)


# ---------------------------------------------------------------- diff


class TestDiffMulti:
    def test_multi_to_multi_never_gives_a_nullability_type_or_backfill_item(self):
        old, new = _pair([_a("Plan", "1", LIST, multi=True, allow="Yes")],
                         [_a("Plan", "1", LIST, multi=True, allow="No")])
        assert _column(old, T, "PlanId").required is False and _column(new, T, "PlanId").required is True
        assert not classify_diff(old, new).has_changes  # required alone is not a diff item

    def test_compare_columns_ignores_nullability_and_type_when_a_side_is_multi(self):
        old, new = _pair([_a("Plan", "1", LIST, allow="No")], [_a("Plan", "1", LIST, multi=True)])
        cmp = compare_columns(_column(old, T, "PlanId"), _column(new, T, "PlanId"))
        assert cmp.type_category is None and not cmp.nullability_changed

    def test_added_multi_column_is_listed_without_a_backfill_in_the_draft(self, tmp_path):
        old, new = _pair([_a("Keep", "1")], [_a("Keep", "1"), _a("Plan", "2", LIST, multi=True, allow="No")])
        diff = classify_diff(old, new)
        assert [(r.table, r.column) for r in diff.added_columns] == [(T, "PlanId")]
        assert not diff.nullability_changes and not diff.type_changes and not diff.flips
        decisions = _dec()
        check_decisions(decisions, old, new)  # no backfills entry is asked for

    def test_value_list_change_of_a_multi_entry_is_reported_by_code(self):
        new_codes = ("O3_1_1_0", "O3_1_1_1", "O3_1_1_9")
        old, new = _pair([_a("Plan", "1", LIST, multi=True)],
                         [_a("Plan", "1", OTHER_LIST, multi=True, codes=new_codes)])
        change, = classify_diff(old, new).value_list_changes
        assert (change.table, change.column) == (T, "PlanId")
        assert change.added == ("O3_1_1_9",) and change.removed == ("O3_1_1_2", "O3_1_1_3", "O3_1_1_4")

    def test_rename_candidate_between_two_multi_entries_is_a_plain_candidate(self):
        old, new = _pair([_a("Old", "1", LIST, multi=True)], [_a("New", "1", LIST, multi=True)])
        candidate, = classify_diff(old, new).rename_candidates
        assert (candidate.old, candidate.new) == ("OldId", "NewId")
        assert (candidate.old_multi, candidate.new_multi) == (True, True)


class TestFlips:
    def test_single_to_multi_is_a_flip_and_nothing_else(self):
        old, new = _pair([_a("Plan", "1", LIST, allow="No")], [_a("Plan", "1", OTHER_LIST, multi=True)])
        diff = classify_diff(old, new)
        flip, = diff.flips
        assert isinstance(flip, Flip)
        assert (flip.table, flip.column, flip.direction) == (T, "PlanId", "single_to_multi")
        assert len(flip.old_codes) == 5 and len(flip.new_codes) == 3
        assert not diff.nullability_changes and not diff.type_changes and not diff.value_list_changes
        assert not diff.toggles and not diff.rename_candidates and not diff.added_columns

    def test_multi_to_single_is_a_flip(self):
        old, new = _pair([_a("Plan", "1", LIST, multi=True)], [_a("Plan", "1", LIST)])
        flip, = classify_diff(old, new).flips
        assert flip.direction == "multi_to_single" and flip.old_codes == flip.new_codes

    def test_a_flip_counts_as_a_change(self):
        old, new = _pair([_a("Plan", "1", LIST)], [_a("Plan", "1", LIST, multi=True)])
        assert classify_diff(old, new).has_changes

    def test_flip_in_a_table_pair_carries_the_new_table_name(self):
        old, new = _pair([_a("Plan", "1", LIST)], [_a("Plan", "1", LIST, multi=True)])
        part = diff_table_pair(old.tables[T], new.tables[T])
        assert [(f.table, f.column) for f in part.flips] == [(T, "PlanId")]

    def test_plain_to_multi_with_a_new_name_is_a_toggle_with_a_multi_side(self):
        old, new = _pair([_a("Plan", "1")], [_a("Plan", "1", LIST, multi=True)])
        toggle, = classify_diff(old, new).toggles
        assert (toggle.old, toggle.new, toggle.direction) == ("Plan", "PlanId", "plain_to_coded")
        assert (toggle.old_multi, toggle.new_multi) == (False, True)


# ---------------------------------------------------------------- draft


class TestDraft:
    def _write(self, tmp_path, name: str, attrs: list[dict]) -> Path:
        path = tmp_path / name
        path.write_text(json.dumps([_ke(T, "O3_1", attrs)]), encoding="utf-8")
        return path

    def _draft(self, tmp_path, old_attrs, new_attrs) -> dict:
        old = self._write(tmp_path, "OLD.json", old_attrs)
        new = self._write(tmp_path, "NEW.json", new_attrs)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            return draft_decisions(old, new)

    def test_flips_key_is_written_only_for_a_flip_after_backfills_before_relabels(self, tmp_path):
        draft = self._draft(tmp_path, [_a("Plan", "1", LIST)], [_a("Plan", "1", LIST, multi=True)])
        assert list(draft) == ["version", "from", "to", "renames", "toggles", "type_changes", "removals", "backfills",
                               "flips", "relabels"]
        entry, = draft["flips"]
        assert entry["table"] == T and entry["column"] == "PlanId"
        assert entry["decision"] == "TODO" and entry["reason"] == "TODO"

    def test_a_flip_lists_its_old_and_new_value_lists_by_code(self, tmp_path):
        old_attrs, new_attrs = [_a("Plan", "1", LIST)], [_a("Plan", "1", OTHER_LIST, multi=True)]
        draft = self._draft(tmp_path, old_attrs, new_attrs)
        entry, = draft["flips"]
        old, new = _pair(old_attrs, new_attrs)
        assert entry["from_codes"] == list(_column(old, T, "PlanId").codes)
        assert entry["to_codes"] == list(_column(new, T, "PlanId").codes)
        assert entry["direction"] == "single_to_multi"
        assert not any(label in json.dumps(entry) for label in LIST)  # codes only

    def test_no_flips_key_without_a_flip(self, tmp_path):
        draft = self._draft(tmp_path, [_a("Plan", "1", LIST, multi=True)], [_a("Plan", "1", LIST, multi=True)])
        assert "flips" not in draft

    def test_draft_lists_no_nullability_type_or_backfill_for_a_multi_entry(self, tmp_path):
        draft = self._draft(tmp_path, [_a("Keep", "1")],
                            [_a("Keep", "1"), _a("Plan", "2", LIST, multi=True, allow="No")])
        assert draft["backfills"] == [] and draft["type_changes"] == []

    def test_a_not_null_multi_to_single_flip_and_multi_to_plain_toggle_are_listed_after_the_added_columns(
            self, tmp_path):
        # table order: the toggle column, the flip column, then the added column; the draft order is added, flip, toggle
        old = [_a("Keep", "1"), _a("Tog", "2", LIST, multi=True, allow="No"),
               _a("Flip", "3", LIST, multi=True, allow="No")]
        new = [_a("Keep", "1"), _a("Tog", "2", PLACEHOLDER, allow="No"), _a("Flip", "3", LIST, allow="No"),
               _a("Added", "4", allow="No")]
        draft = self._draft(tmp_path, old, new)
        assert draft["backfills"] == [
            {"table": T, "column": "Added", "value": "TODO", "reason": "TODO"},
            {"table": T, "column": "FlipId", "value": "unknown", "reason": "TODO"},  # the first Unknown-like member
            {"table": T, "column": "TogId", "value": "TODO", "reason": "TODO"},  # a plain target: no list to pick from
        ]
        assert [(f["table"], f["column"]) for f in draft["flips"]] == [(T, "FlipId")]
        assert [(t["from"], t["to"]) for t in draft["toggles"]] == [("TogId", "TogId")]

    def test_a_renamed_not_null_multi_to_plain_toggle_lists_its_toggle_and_its_backfill(self, tmp_path):
        # a multi side allows only new_empty, so validation always asks for Plan2Id's backfill: the draft pre-fills it
        draft = self._draft(tmp_path, [_a("Plan", "1", LIST, multi=True, allow="No")],
                            [_a("Plan2", "1", PLACEHOLDER, allow="No")])
        assert [(t["from"], t["to"]) for t in draft["toggles"]] == [("PlanId", "Plan2Id")]
        assert draft["backfills"] == [{"table": T, "column": "Plan2Id", "value": "TODO", "reason": "TODO"}]
        assert draft["removals"] == []

    def test_a_coded_flip_target_with_no_unknown_like_member_is_drafted_with_todo(self, tmp_path):
        draft = self._draft(tmp_path, [_a("Plan", "1", LIST, multi=True, allow="No")],
                            [_a("Plan", "1", OTHER_LIST, allow="No")])
        assert draft["backfills"] == [{"table": T, "column": "PlanId", "value": "TODO", "reason": "TODO"}]

    @pytest.mark.parametrize(("old_attrs", "new_attrs"), [
        pytest.param([_a("Plan", "1", LIST, multi=True)], [_a("Plan", "1", LIST)], id="nullable flip target"),
        pytest.param([_a("Plan", "1", LIST, multi=True)], [_a("Plan", "1", PLACEHOLDER)], id="nullable toggle target"),
        pytest.param([_a("Plan", "1", LIST, allow="No")], [_a("Plan", "1", LIST, multi=True, allow="No")],
                     id="single to multi flip"),
        pytest.param([_a("Plan", "1", PLACEHOLDER, allow="No")], [_a("Plan", "1", LIST, multi=True, allow="No")],
                     id="plain to multi same-name toggle"),
    ])
    def test_no_backfill_entry_for_a_nullable_target_a_multi_target_or_a_plain_to_multi_step(
            self, tmp_path, old_attrs, new_attrs):
        draft = self._draft(tmp_path, old_attrs, new_attrs)
        assert draft.get("flips") or draft["toggles"]  # the step is in the draft
        assert draft["backfills"] == []

    def test_2025_to_2026_draft_is_byte_identical_to_the_expected_fixture(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            draft = draft_decisions(OLD_REAL, NEW_REAL, phi_allowed=True)
        assert dumps_decisions(draft) == EXPECTED_DRAFT.read_text(encoding="utf-8")
        assert "flips" not in draft


# ---------------------------------------------------------------- validation


class TestValidationFlips:
    def _flip_pair(self):
        return _pair([_a("Plan", "1", LIST)], [_a("Plan", "1", LIST, multi=True)])

    @pytest.mark.parametrize("decision", ["new_empty", "copy"])
    def test_a_decided_flip_validates(self, decision):
        old, new = self._flip_pair()
        checked = check_decisions(_dec(flips=[_flip("PlanId", decision)]), old, new)
        assert [(f.table, f.column) for f in checked.diff.flips] == [(T, "PlanId")]

    def test_a_flip_without_an_entry_is_refused_naming_table_and_column(self):
        old, new = self._flip_pair()
        for decisions in (_dec(), _dec(flips=[])):
            message = _refused(decisions, old, new)
            assert "missing decision" in message and f"{T}.PlanId" in message and "flips" in message

    def test_todo_on_a_flip_is_refused_naming_the_entry(self):
        old, new = self._flip_pair()
        message = _refused(_dec(flips=[_flip("PlanId", "TODO")]), old, new)
        assert f"TODO decision in flips entry {T}.PlanId" in message

    def test_todo_reason_on_a_flip_is_refused(self):
        old, new = self._flip_pair()
        assert f"TODO reason in flips entry {T}.PlanId" in _refused(
            _dec(flips=[_flip("PlanId", "new_empty", "TODO")]), old, new)

    def test_an_unknown_flip_decision_is_refused(self):
        old, new = self._flip_pair()
        assert "invalid decision 'convert' in flips entry" in _refused(_dec(flips=[_flip("PlanId", "convert")]), old,
                                                                       new)

    def test_a_flip_entry_with_no_flip_in_the_diff_is_stale(self):
        old, new = _pair([_a("Plan", "1", LIST, multi=True)], [_a("Plan", "1", LIST, multi=True)])
        assert f"stale decision: flips entry {T}.PlanId" in _refused(_dec(flips=[_flip("PlanId")]), old, new)

    def test_a_malformed_and_a_duplicate_flip_entry_are_refused(self):
        old, new = self._flip_pair()
        message = _refused(_dec(flips=[{"table": T}, _flip("PlanId"), _flip("PlanId")]), old, new)
        assert "malformed flips entry" in message and f"duplicate flips entry {T}.PlanId" in message

    def test_a_file_without_the_flips_key_has_no_flips(self):
        old, new = _pair([_a("Plan", "1", LIST, multi=True)], [_a("Plan", "1", LIST, multi=True)])
        assert "flips" not in _dec()
        check_decisions(_dec(), old, new)

    def test_a_flip_in_a_renamed_table_is_keyed_by_the_new_table_name(self):
        old = _snap([_a("Plan", "1", LIST)])
        multi = _attr("SYNTHETICU_Plan", "O3_1_1", "String", LIST, "Yes") | {"MoreThanOneValueAllowed": "Yes"}
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            new = snapshot_model(O3DataModel.from_dict([_ke("SYNTHETICU", "O3_1", [multi])]))
        table_rename = {"from": T, "to": "SYNTHETICU", "decision": "rename", "reason": "r"}
        message = _refused(_dec(tables=[table_rename]), old, new)
        assert "missing decision" in message and "SYNTHETICU.PlanId" in message
        checked = check_decisions(_dec(tables=[table_rename], flips=[_flip("PlanId", table="SYNTHETICU")]), old, new)
        assert [(f.table, f.column) for f in checked.diff.flips] == [("SYNTHETICU", "PlanId")]

    @staticmethod
    def _multi_to_single_under_a_table_rename_candidate():
        """T.PlanId multi, NOT NULL -> SYNTHETICU.PlanId single, NOT NULL (one NumericCode: table rename candidate)."""
        old = _snap([_a("Plan", "1", LIST, multi=True, allow="No")])
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            new = snapshot_model(O3DataModel.from_dict(
                [_ke("SYNTHETICU", "O3_1", [_attr("SYNTHETICU_Plan", "O3_1_1", "String", LIST, "No")])]))
        return old, new

    @pytest.mark.parametrize("decision", ["TODO", "convert"])
    def test_a_flip_and_its_backfill_under_an_undecided_table_rename_are_allowed_not_required(self, decision):
        old, new = self._multi_to_single_under_a_table_rename_candidate()
        tables = [{"from": T, "to": "SYNTHETICU", "decision": decision, "reason": "r"}]
        backfill = {"table": "SYNTHETICU", "column": "PlanId", "value": "Not Specified", "reason": "r"}
        for decisions in (_dec(tables=tables), _dec(tables=tables, flips=[_flip("PlanId", table="SYNTHETICU")],
                                                    backfills=[backfill])):
            problems = _problems(decisions, old, new)
            assert not [p for p in problems if "flips" in p or "backfills" in p], problems
        # an allowed entry is still checked
        problems = _problems(_dec(tables=tables, flips=[_flip("PlanId", "TODO", table="SYNTHETICU")],
                                  backfills=[{**backfill, "value": "Maybe"}]), old, new)
        assert "TODO decision in flips entry SYNTHETICU.PlanId" in problems
        assert "backfills entry SYNTHETICU.PlanId: value 'Maybe' is not in the target value list" in problems

    def test_a_flip_entry_under_a_not_renamed_table_is_stale_naming_the_table_rename(self):
        old, new = self._multi_to_single_under_a_table_rename_candidate()
        tables = [{"from": T, "to": "SYNTHETICU", "decision": "not_rename", "reason": "r"}]
        problems = _problems(_dec(tables=tables, flips=[_flip("PlanId", table="SYNTHETICU")]), old, new)
        assert (f"stale decision: flips entry SYNTHETICU.PlanId: the table rename {T} -> SYNTHETICU is not_rename, so "
                f"no column of it survives") in problems


def _problems(decisions: dict, old, new) -> list[str]:
    """Every problem of a refused decisions file, one message per element."""
    with pytest.raises(DecisionsError) as caught:
        check_decisions(decisions, old, new)
    return list(caught.value.problems)


def _same_name_toggle(decision: str = "new_empty", reason: str = "r") -> dict:
    return {"table": T, "from": "PlanId", "to": "PlanId", "decision": decision, "reason": reason}


def _backfill(value="Not Specified", reason: str = "r") -> dict:
    return {"table": T, "column": "PlanId", "value": value, "reason": reason}


def _nullable_backfill() -> dict:
    return {"table": T, "column": "PlanId", "nullable": True, "reason": "r"}


FLIP_MISSING = (f"missing decision: add a backfills entry for {T}.PlanId "
                f"(NOT NULL; the multi -> single flip adds the column empty)")
TOGGLE_MISSING = (f"missing decision: add a backfills entry for {T}.PlanId "
                  f"(NOT NULL; the multi -> plain toggle adds the column empty)")
TOGGLE_ENTRY_MISSING = f"missing decision: add a toggles entry for {T}.PlanId -> PlanId (copy or new_empty)"
NULLABLE_TARGET = f"stale decision: backfills entry {T}.PlanId: the target is nullable and needs no backfill"
MULTI_TARGET = (f"stale decision: backfills entry {T}.PlanId: it is a multi column (value-table storage): a backfill "
                f"cannot apply to it")


class TestBackfillForANotNullMultiToSingleFlip:
    """A multi -> single flip onto a NOT NULL column needs a backfill entry, whatever the flip decision (#278)."""

    def _pair(self, values=LIST, *, allow: str = "No"):
        return _pair([_a("Plan", "1", LIST, multi=True, allow=allow)], [_a("Plan", "1", values, allow=allow)])

    @pytest.mark.parametrize("decision", ["new_empty", "copy", "TODO", "convert"])
    def test_the_entry_is_required_whatever_the_flip_decision(self, decision):
        old, new = self._pair()
        assert FLIP_MISSING in _problems(_dec(flips=[_flip("PlanId", decision)]), old, new)

    def test_the_entry_is_required_when_the_flip_has_no_entry_either(self):
        old, new = self._pair()
        problems = _problems(_dec(), old, new)
        assert FLIP_MISSING in problems
        assert f"missing decision: add a flips entry for {T}.PlanId (multi -> single; new_empty or copy)" in problems

    @pytest.mark.parametrize("decision", ["new_empty", "copy"])
    def test_a_valid_entry_validates(self, decision):
        old, new = self._pair()
        checked = check_decisions(_dec(flips=[_flip("PlanId", decision)], backfills=[_backfill()]), old, new)
        assert [(f.table, f.column) for f in checked.diff.flips] == [(T, "PlanId")]

    def test_a_valid_nullable_entry_validates_for_a_coded_target_with_no_unknown_like_member(self):
        old, new = self._pair(OTHER_LIST)
        check_decisions(_dec(flips=[_flip("PlanId")], backfills=[_nullable_backfill()]), old, new)

    @pytest.mark.parametrize("decision", ["TODO", "convert"])
    def test_the_entry_is_never_stale_whatever_the_flip_decision(self, decision):
        old, new = self._pair()
        problems = _problems(_dec(flips=[_flip("PlanId", decision)], backfills=[_backfill()]), old, new)
        assert not [p for p in problems if "stale" in p or "backfills" in p], problems

    def test_a_todo_value_is_refused(self):
        old, new = self._pair()
        assert f"TODO value in backfills entry {T}.PlanId" in _problems(
            _dec(flips=[_flip("PlanId")], backfills=[_backfill("TODO")]), old, new)

    def test_a_todo_value_on_a_list_with_no_unknown_like_member_points_to_nullable(self):
        old, new = self._pair(OTHER_LIST)
        hint = ' (the list has no Unknown-like member: pick a value or set "nullable": true)'
        assert f"TODO value in backfills entry {T}.PlanId{hint}" in _problems(
            _dec(flips=[_flip("PlanId")], backfills=[_backfill("TODO")]), old, new)

    def test_a_todo_reason_is_refused(self):
        old, new = self._pair()
        assert f"TODO reason in backfills entry {T}.PlanId" in _problems(
            _dec(flips=[_flip("PlanId")], backfills=[_backfill(reason="TODO")]), old, new)

    def test_a_value_that_is_not_text_is_refused(self):
        old, new = self._pair()
        assert f"backfills entry {T}.PlanId needs a text value, got 5" in _problems(
            _dec(flips=[_flip("PlanId")], backfills=[_backfill(5)]), old, new)

    def test_a_value_outside_the_target_list_is_refused(self):
        old, new = self._pair()
        assert f"backfills entry {T}.PlanId: value 'Maybe' is not in the target value list" in _problems(
            _dec(flips=[_flip("PlanId")], backfills=[_backfill("Maybe")]), old, new)

    def test_a_value_the_list_gives_two_codes_is_refused(self):
        old = _snap([_a("Plan", "1", ("Low", "High"), multi=True, allow="No", codes=("c1", "c3"))])
        new = _snap([_a("Plan", "1", ("Low", "Low", "High"), allow="No", codes=("c1", "c2", "c3"))])
        assert (f"backfills entry {T}.PlanId: value 'Low' is ambiguous: the target value list gives it more than "
                f"one code") in _problems(_dec(flips=[_flip("PlanId")], backfills=[_backfill("Low")]), old, new)

    def test_nullable_is_refused_for_a_list_with_an_unknown_like_member(self):
        old, new = self._pair()
        assert (f"backfills entry {T}.PlanId: nullable is only for a coded column whose value list has no Unknown, "
                f"Not documented, Not specified or Other member") in _problems(
            _dec(flips=[_flip("PlanId")], backfills=[_nullable_backfill()]), old, new)

    def test_nullable_together_with_a_value_and_a_nullable_that_is_not_true_are_refused(self):
        old, new = self._pair(OTHER_LIST)
        both = _problems(_dec(flips=[_flip("PlanId")], backfills=[{**_nullable_backfill(), "value": "Yes"}]), old, new)
        assert f"backfills entry {T}.PlanId: set value or nullable, not both" in both
        text = _problems(_dec(flips=[_flip("PlanId")], backfills=[{**_nullable_backfill(), "nullable": "true"}]),
                         old, new)
        assert f"backfills entry {T}.PlanId: nullable must be true, got 'true'" in text

    def test_a_nullable_target_needs_no_entry_and_an_entry_on_it_is_stale(self):
        old, new = self._pair(allow="Yes")
        check_decisions(_dec(flips=[_flip("PlanId")]), old, new)
        assert NULLABLE_TARGET in _problems(_dec(flips=[_flip("PlanId")], backfills=[_backfill()]), old, new)

    def test_a_single_to_multi_flip_needs_no_entry_and_an_entry_on_it_is_stale(self):
        old, new = _pair([_a("Plan", "1", LIST, allow="No")], [_a("Plan", "1", LIST, multi=True, allow="No")])
        check_decisions(_dec(flips=[_flip("PlanId")]), old, new)
        assert MULTI_TARGET in _problems(_dec(flips=[_flip("PlanId")], backfills=[_backfill()]), old, new)

    def test_a_flip_in_a_renamed_table_is_keyed_by_the_new_table_name(self):
        old = _snap([_a("Plan", "1", LIST, multi=True, allow="No")])
        single = _attr("SYNTHETICU_Plan", "O3_1_1", "String", LIST, "No")
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            new = snapshot_model(O3DataModel.from_dict([_ke("SYNTHETICU", "O3_1", [single])]))
        rename = {"from": T, "to": "SYNTHETICU", "decision": "rename", "reason": "r"}
        flip = _flip("PlanId", table="SYNTHETICU")
        assert ("missing decision: add a backfills entry for SYNTHETICU.PlanId "
                "(NOT NULL; the multi -> single flip adds the column empty)") in _problems(
            _dec(tables=[rename], flips=[flip]), old, new)
        entry = {"table": "SYNTHETICU", "column": "PlanId", "value": "Not Specified", "reason": "r"}
        check_decisions(_dec(tables=[rename], flips=[flip], backfills=[entry]), old, new)


class TestBackfillForANotNullMultiToPlainToggle:
    """A same-name multi -> plain toggle onto a NOT NULL column: required once new_empty, optional before (#278)."""

    def _pair(self, *, allow: str = "No"):
        return _pair([_a("Plan", "1", LIST, multi=True, allow=allow)], [_a("Plan", "1", PLACEHOLDER, allow=allow)])

    def test_the_entry_is_required_for_a_new_empty_toggle(self):
        old, new = self._pair()
        assert TOGGLE_MISSING in _problems(_dec(toggles=[_same_name_toggle()]), old, new)

    def test_the_entry_is_required_when_there_is_no_toggles_entry_at_all(self):
        old, new = self._pair()
        problems = _problems(_dec(), old, new)
        assert TOGGLE_MISSING in problems and TOGGLE_ENTRY_MISSING in problems

    @pytest.mark.parametrize(("decision", "own"), [
        ("TODO", f"TODO decision in toggles entry {T}.PlanId -> PlanId"),
        ("convert", f"invalid decision 'convert' in toggles entry {T}.PlanId -> PlanId; use one of copy, new_empty"),
        ("copy", f"copy toggle {T}.PlanId -> PlanId is refused: its old side is multi (value-table storage) and a copy "
                 f"would write data; use new_empty"),
    ])
    def test_an_undecided_or_copy_toggle_gets_no_backfill_message(self, decision, own):
        old, new = self._pair()
        problems = _problems(_dec(toggles=[_same_name_toggle(decision)]), old, new)
        assert not [p for p in problems if "backfills" in p], problems
        assert own in problems  # the toggle's own problem is still reported

    @pytest.mark.parametrize("decision", ["TODO", "convert", "copy"])
    def test_an_entry_on_an_undecided_or_copy_toggle_is_not_stale(self, decision):
        old, new = self._pair()
        problems = _problems(_dec(toggles=[_same_name_toggle(decision)], backfills=[_backfill()]), old, new)
        assert not [p for p in problems if "stale" in p or "backfills" in p], problems

    def test_a_valid_entry_validates_with_a_plain_value_as_written(self):
        old, new = self._pair()
        checked = check_decisions(_dec(toggles=[_same_name_toggle()], backfills=[_backfill("SYNTHETIC_none")]), old,
                                  new)
        assert [(t.old, t.new, t.old_multi, t.new_multi) for t in checked.diff.toggles] == [
            ("PlanId", "PlanId", True, False)]

    def test_a_todo_value_and_a_value_that_is_not_text_are_refused(self):
        old, new = self._pair()
        todo = _problems(_dec(toggles=[_same_name_toggle()], backfills=[_backfill("TODO")]), old, new)
        assert f"TODO value in backfills entry {T}.PlanId" in todo  # a plain target: no nullable hint
        text = _problems(_dec(toggles=[_same_name_toggle()], backfills=[_backfill(["x"])]), old, new)
        assert f"backfills entry {T}.PlanId needs a text value, got ['x']" in text

    def test_nullable_is_refused_for_a_plain_target(self):
        old, new = self._pair()
        assert (f"backfills entry {T}.PlanId: nullable is only for a coded column whose value list has no Unknown, "
                f"Not documented, Not specified or Other member") in _problems(
            _dec(toggles=[_same_name_toggle()], backfills=[_nullable_backfill()]), old, new)

    def test_a_nullable_target_needs_no_entry_and_an_entry_on_it_is_stale(self):
        old, new = self._pair(allow="Yes")
        check_decisions(_dec(toggles=[_same_name_toggle()]), old, new)
        assert NULLABLE_TARGET in _problems(_dec(toggles=[_same_name_toggle()], backfills=[_backfill()]), old, new)

    def test_a_plain_to_multi_toggle_needs_no_entry_and_an_entry_on_it_is_stale(self):
        old, new = _pair([_a("Plan", "1", PLACEHOLDER, allow="No")], [_a("Plan", "1", LIST, multi=True, allow="No")])
        check_decisions(_dec(toggles=[_same_name_toggle()]), old, new)
        assert MULTI_TARGET in _problems(_dec(toggles=[_same_name_toggle()], backfills=[_backfill()]), old, new)

    def test_a_renamed_new_empty_toggle_gets_the_added_column_message_not_the_toggle_one(self):
        # PlanId -> Plan2Id: the target is an added column, so the added-column loop names it (W1-W2, #287)
        old, new = _pair([_a("Plan", "1", LIST, multi=True, allow="No")], [_a("Plan2", "1", PLACEHOLDER, allow="No")])
        toggle = {"table": T, "from": "PlanId", "to": "Plan2Id", "decision": "new_empty", "reason": "r"}
        problems = _problems(_dec(toggles=[toggle]), old, new)
        assert [p for p in problems if "backfills" in p] == [
            f"missing decision: add a backfills entry for {T}.Plan2Id (NOT NULL; value and reason)"]


class TestValidationRefusals:
    def test_copy_toggle_with_a_multi_new_side_is_refused_naming_the_entry(self):
        old, new = _pair([_a("Plan", "1")], [_a("Plan", "1", LIST, multi=True)])
        toggle = {"table": T, "from": "Plan", "to": "PlanId", "decision": "copy", "reason": "r"}
        message = _refused(_dec(toggles=[toggle]), old, new)
        assert f"{T}.Plan -> PlanId" in message and "copy" in message and "multi" in message

    def test_copy_toggle_with_a_multi_old_side_is_refused(self):
        old, new = _pair([_a("Plan", "1", LIST, multi=True)], [_a("Plan", "1")])
        toggle = {"table": T, "from": "PlanId", "to": "Plan", "decision": "copy", "reason": "r"}
        message = _refused(_dec(toggles=[toggle]), old, new)
        assert f"{T}.PlanId -> Plan" in message and "copy" in message and "multi" in message

    @pytest.mark.parametrize("old_multi, new_multi", [(False, True), (True, False)])
    def test_new_empty_toggle_with_a_multi_side_is_accepted(self, old_multi, new_multi):
        old_name, new_name = ("PlanId", "Plan") if old_multi else ("Plan", "PlanId")
        old, new = _pair([_a(old_name.removesuffix("Id"), "1", LIST if old_multi else (), multi=old_multi)],
                         [_a(new_name.removesuffix("Id"), "1", LIST if new_multi else (), multi=new_multi)])
        toggle = {"table": T, "from": old_name, "to": new_name, "decision": "new_empty", "reason": "r"}
        check_decisions(_dec(toggles=[toggle], removals=[{"table": T, "column": old_name, "decision": "drop",
                                                          "reason": "r"}]), old, new)

    def test_copy_toggle_between_two_single_columns_is_still_accepted(self):
        old, new = _pair([_a("Plan", "1")], [_a("Plan", "1", LIST)])
        toggle = {"table": T, "from": "Plan", "to": "PlanId", "decision": "copy", "reason": "r"}
        check_decisions(_dec(toggles=[toggle]), old, new)

    def test_a_backfill_on_a_multi_column_is_refused_naming_the_entry(self):
        old, new = _pair([_a("Keep", "1")], [_a("Keep", "1"), _a("Plan", "2", LIST, multi=True, allow="No")])
        backfill = {"table": T, "column": "PlanId", "value": "Yes", "reason": "r"}
        message = _refused(_dec(backfills=[backfill]), old, new)
        assert f"backfills entry {T}.PlanId" in message and "multi" in message

    def test_a_nullable_backfill_on_a_multi_column_is_refused(self):
        old, new = _pair([_a("Keep", "1")], [_a("Keep", "1"), _a("Plan", "2", LIST[:2], multi=True)])
        backfill = {"table": T, "column": "PlanId", "nullable": True, "reason": "r"}
        assert "multi" in _refused(_dec(backfills=[backfill]), old, new)

    def test_accepting_a_rename_between_a_single_and_a_multi_column_is_refused(self):
        old, new = _pair([_a("Old", "1", LIST)], [_a("New", "1", LIST, multi=True)])
        rename = {"table": T, "from": "OldId", "to": "NewId", "decision": "rename", "reason": "r"}
        message = _refused(_dec(columns=[rename]), old, new)
        assert f"{T}.OldId -> NewId" in message and "flip" in message

    def test_not_rename_between_a_single_and_a_multi_column_is_accepted(self):
        old, new = _pair([_a("Old", "1", LIST)], [_a("New", "1", LIST, multi=True)])
        rename = {"table": T, "from": "OldId", "to": "NewId", "decision": "not_rename", "reason": "r"}
        removal = {"table": T, "column": "OldId", "decision": "drop", "reason": "r"}
        check_decisions(_dec(columns=[rename], removals=[removal]), old, new)

    def test_renaming_a_multi_column_to_a_multi_column_is_accepted(self):
        old, new = _pair([_a("Old", "1", LIST, multi=True)], [_a("New", "1", LIST, multi=True)])
        rename = {"table": T, "from": "OldId", "to": "NewId", "decision": "rename", "reason": "r"}
        check_decisions(_dec(columns=[rename]), old, new)

    def test_removal_of_a_multi_column_is_keyed_by_table_and_column(self):
        old, new = _pair([_a("Keep", "1"), _a("Plan", "2", LIST, multi=True)], [_a("Keep", "1")])
        assert "missing decision" in _refused(_dec(), old, new)
        removal = {"table": T, "column": "PlanId", "decision": "keep", "reason": "r"}
        check_decisions(_dec(removals=[removal]), old, new)


class TestRealFixtures:
    def test_real_0001_validates_unchanged(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            checked = load_decisions(REAL, RESOURCES, **REAL_FLAGS)
        assert not checked.diff.flips
        assert "flips" not in checked.decisions

    def test_a_change_in_required_alone_gives_no_diff_item_for_the_5_columns(self):
        old = snapshot_schema(OLD_REAL, phi_allowed=True, include_patient_hash=True)
        new = snapshot_schema(NEW_REAL, phi_allowed=True, include_patient_hash=True)
        diff = classify_diff(old, new)
        changed = [(t, c.name) for t, table in new.tables.items() if t in old.tables for c in table.columns
                   if (o := next((x for x in old.tables[t].columns if x.name == c.name), None)) is not None
                   and o.multi and c.multi and o.required != c.required]
        assert len(changed) == 5
        touched = {(i.table, i.column) for kind in (diff.nullability_changes, diff.type_changes) for i in kind}
        assert not touched & set(changed)
