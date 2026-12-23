"""Migration snapshot, diff and decisions for multi-coded attributes and flips (#270 task-03, spec D11, AC16, AC19).

Every new-path test turns the temporary switch on with the ``multi_value_storage`` fixture and builds its models and
snapshots inside the test. SYNTHETIC data only.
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
from tests.test_migration_diff import _attr, _ke

RESOURCES = Path(__file__).resolve().parent.parent / "src" / "Resources"
OLD_REAL = RESOURCES / "O3_20250128_Fixed.json"
NEW_REAL = RESOURCES / "O3_20261106_Fixed.json"
FIXTURES = Path(__file__).resolve().parent / "fixtures" / "migrations"
EXPECTED_DRAFT = FIXTURES / "expected_draft_20250128_to_20261106.json"
REAL = FIXTURES / "real" / "0001_O3_20250128_Fixed_to_O3_20261106_Fixed.json"
REAL_FLAGS = dict(phi_allowed=True, include_patient_hash=True)

T = "SYNTHETICT"
LIST = ("Yes", "No", "Not Specified", "unknown", "Other")
OTHER_LIST = ("Yes", "No", "Maybe")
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

    def test_switch_off_leaves_a_multi_flagged_attribute_a_plain_coded_column(self):
        snap = _snap([_a("Plan", "1", LIST, multi=True, allow="No")])
        column = _column(snap, T, "PlanId")
        assert (column.multi, column.required, column.nullable) == (False, False, False)
        assert [fk.table for fk in snap.tables[T].foreign_keys] == [T]


class TestSnapshotMulti:
    def test_multi_entry_is_a_nullable_column_of_the_parent_at_its_position(self, multi_value_storage):
        snap = _snap([_a("First", "1", LIST), _a("Plan", "2", LIST, multi=True, allow="No"), _a("Last", "3")])
        assert [c.name for c in snap.tables[T].columns] == ["FirstId", "PlanId", "Last"]
        entry = _column(snap, T, "PlanId")
        assert (entry.multi, entry.nullable, entry.required, entry.coded) == (True, True, True, True)
        assert entry.text.rstrip().endswith("NULL") and "NOT NULL" not in entry.text
        assert entry.sql_type == "varchar(32)" and entry.values == LIST and len(entry.codes) == 5

    def test_foreign_key_columns_come_first_and_the_entry_keeps_its_attribute_position(self, multi_value_storage):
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
    def test_required_follows_the_attribute_nullability_rule(self, multi_value_storage, allow, phi, required):
        snap = _snap([_a("Plan", "1", LIST, multi=True, allow=allow)], phi_allowed=phi)
        entry = _column(snap, T, "PlanId")
        assert entry.required is required and entry.nullable is True

    def test_required_reads_attribute_to_sql_column(self, multi_value_storage, monkeypatch):
        from sql.data_model_to_sql.attribute_to_column import AttributeToSQLColumn

        monkeypatch.setattr(AttributeToSQLColumn, "required", property(lambda self: True))
        snap = _snap([_a("Plan", "1", LIST, multi=True, allow="Yes"), _a("Other", "2", LIST, allow="Yes")])
        assert _column(snap, T, "PlanId").required is True
        assert _column(snap, T, "OtherId").required is False  # only a multi entry carries it

    def test_required_is_false_on_every_non_multi_entry(self, multi_value_storage):
        snap = _snap([_a("Plain", "1", LIST, allow="No"), _a("Free", "2", allow="No"),
                      _a("Plan", "3", LIST, multi=True, allow="No")])
        assert [(c.name, c.required) for c in snap.tables[T].columns] == [("PlainId", False), ("Free", False),
                                                                          ("PlanId", True)]

    def test_each_multi_entry_adds_a_lookup_and_a_parent_foreign_key_on_its_value_table(self, multi_value_storage):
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

    def test_foreign_key_pair_is_the_pair_coded_columns_returns(self, multi_value_storage):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            model = O3DataModel.from_dict([_ke(T, "O3_1", [_a("Plain", "1", LIST), _a("Plan", "2", LIST, multi=True)])])
            snap = snapshot_model(model)
            pairs = coded_columns(model, MSSQL)
        lookup_fks = {fk.name for fk in snap.tables[T].foreign_keys if fk.referenced_table == "StandardValuesLookup"}
        assert lookup_fks == {CodedForeignKey(t, c, MSSQL).fk_name for t, c in pairs}

    def test_real_2026_schema_has_79_multi_entries_each_with_two_foreign_keys(self, multi_value_storage):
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
    def test_multi_to_multi_never_gives_a_nullability_type_or_backfill_item(self, multi_value_storage):
        old, new = _pair([_a("Plan", "1", LIST, multi=True, allow="Yes")],
                         [_a("Plan", "1", LIST, multi=True, allow="No")])
        assert _column(old, T, "PlanId").required is False and _column(new, T, "PlanId").required is True
        assert not classify_diff(old, new).has_changes  # required alone is not a diff item

    def test_compare_columns_ignores_nullability_and_type_when_a_side_is_multi(self, multi_value_storage):
        old, new = _pair([_a("Plan", "1", LIST, allow="No")], [_a("Plan", "1", LIST, multi=True)])
        cmp = compare_columns(_column(old, T, "PlanId"), _column(new, T, "PlanId"))
        assert cmp.type_category is None and not cmp.nullability_changed

    def test_added_multi_column_is_listed_without_a_backfill_in_the_draft(self, multi_value_storage, tmp_path):
        old, new = _pair([_a("Keep", "1")], [_a("Keep", "1"), _a("Plan", "2", LIST, multi=True, allow="No")])
        diff = classify_diff(old, new)
        assert [(r.table, r.column) for r in diff.added_columns] == [(T, "PlanId")]
        assert not diff.nullability_changes and not diff.type_changes and not diff.flips
        decisions = _dec()
        check_decisions(decisions, old, new)  # no backfills entry is asked for

    def test_value_list_change_of_a_multi_entry_is_reported_by_code(self, multi_value_storage):
        new_codes = ("O3_1_1_0", "O3_1_1_1", "O3_1_1_9")
        old, new = _pair([_a("Plan", "1", LIST, multi=True)],
                         [_a("Plan", "1", OTHER_LIST, multi=True, codes=new_codes)])
        change, = classify_diff(old, new).value_list_changes
        assert (change.table, change.column) == (T, "PlanId")
        assert change.added == ("O3_1_1_9",) and change.removed == ("O3_1_1_2", "O3_1_1_3", "O3_1_1_4")

    def test_rename_candidate_between_two_multi_entries_is_a_plain_candidate(self, multi_value_storage):
        old, new = _pair([_a("Old", "1", LIST, multi=True)], [_a("New", "1", LIST, multi=True)])
        candidate, = classify_diff(old, new).rename_candidates
        assert (candidate.old, candidate.new) == ("OldId", "NewId")
        assert (candidate.old_multi, candidate.new_multi) == (True, True)


class TestFlips:
    def test_single_to_multi_is_a_flip_and_nothing_else(self, multi_value_storage):
        old, new = _pair([_a("Plan", "1", LIST, allow="No")], [_a("Plan", "1", OTHER_LIST, multi=True)])
        diff = classify_diff(old, new)
        flip, = diff.flips
        assert isinstance(flip, Flip)
        assert (flip.table, flip.column, flip.direction) == (T, "PlanId", "single_to_multi")
        assert len(flip.old_codes) == 5 and len(flip.new_codes) == 3
        assert not diff.nullability_changes and not diff.type_changes and not diff.value_list_changes
        assert not diff.toggles and not diff.rename_candidates and not diff.added_columns

    def test_multi_to_single_is_a_flip(self, multi_value_storage):
        old, new = _pair([_a("Plan", "1", LIST, multi=True)], [_a("Plan", "1", LIST)])
        flip, = classify_diff(old, new).flips
        assert flip.direction == "multi_to_single" and flip.old_codes == flip.new_codes

    def test_a_flip_counts_as_a_change(self, multi_value_storage):
        old, new = _pair([_a("Plan", "1", LIST)], [_a("Plan", "1", LIST, multi=True)])
        assert classify_diff(old, new).has_changes

    def test_flip_in_a_table_pair_carries_the_new_table_name(self, multi_value_storage):
        old, new = _pair([_a("Plan", "1", LIST)], [_a("Plan", "1", LIST, multi=True)])
        part = diff_table_pair(old.tables[T], new.tables[T])
        assert [(f.table, f.column) for f in part.flips] == [(T, "PlanId")]

    def test_plain_to_multi_with_a_new_name_is_a_toggle_with_a_multi_side(self, multi_value_storage):
        old, new = _pair([_a("Plan", "1")], [_a("Plan", "1", LIST, multi=True)])
        toggle, = classify_diff(old, new).toggles
        assert (toggle.old, toggle.new, toggle.direction) == ("Plan", "PlanId", "plain_to_coded")
        assert (toggle.old_multi, toggle.new_multi) == (False, True)

    def test_without_the_switch_the_same_schemas_have_no_flip(self):
        old, new = _pair([_a("Plan", "1", LIST)], [_a("Plan", "1", LIST, multi=True)])
        assert not classify_diff(old, new).has_changes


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

    def test_flips_key_is_written_only_for_a_flip_after_backfills_before_relabels(self, multi_value_storage, tmp_path):
        draft = self._draft(tmp_path, [_a("Plan", "1", LIST)], [_a("Plan", "1", LIST, multi=True)])
        assert list(draft) == ["version", "from", "to", "renames", "toggles", "type_changes", "removals", "backfills",
                               "flips", "relabels"]
        entry, = draft["flips"]
        assert entry["table"] == T and entry["column"] == "PlanId"
        assert entry["decision"] == "TODO" and entry["reason"] == "TODO"

    def test_a_flip_lists_its_old_and_new_value_lists_by_code(self, multi_value_storage, tmp_path):
        old_attrs, new_attrs = [_a("Plan", "1", LIST)], [_a("Plan", "1", OTHER_LIST, multi=True)]
        draft = self._draft(tmp_path, old_attrs, new_attrs)
        entry, = draft["flips"]
        old, new = _pair(old_attrs, new_attrs)
        assert entry["from_codes"] == list(_column(old, T, "PlanId").codes)
        assert entry["to_codes"] == list(_column(new, T, "PlanId").codes)
        assert entry["direction"] == "single_to_multi"
        assert not any(label in json.dumps(entry) for label in LIST)  # codes only

    def test_no_flips_key_without_a_flip(self, multi_value_storage, tmp_path):
        draft = self._draft(tmp_path, [_a("Plan", "1", LIST, multi=True)], [_a("Plan", "1", LIST, multi=True)])
        assert "flips" not in draft

    def test_draft_lists_no_nullability_type_or_backfill_for_a_multi_entry(self, multi_value_storage, tmp_path):
        draft = self._draft(tmp_path, [_a("Keep", "1")],
                            [_a("Keep", "1"), _a("Plan", "2", LIST, multi=True, allow="No")])
        assert draft["backfills"] == [] and draft["type_changes"] == []

    @pytest.mark.parametrize("on", [False, True])
    def test_2025_to_2026_draft_is_byte_identical_to_the_expected_fixture(self, monkeypatch, on):
        from base import o3_standard_value

        monkeypatch.setattr(o3_standard_value, "_MULTI_VALUE_STORAGE", on)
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
    def test_a_decided_flip_validates(self, multi_value_storage, decision):
        old, new = self._flip_pair()
        checked = check_decisions(_dec(flips=[_flip("PlanId", decision)]), old, new)
        assert [(f.table, f.column) for f in checked.diff.flips] == [(T, "PlanId")]

    def test_a_flip_without_an_entry_is_refused_naming_table_and_column(self, multi_value_storage):
        old, new = self._flip_pair()
        for decisions in (_dec(), _dec(flips=[])):
            message = _refused(decisions, old, new)
            assert "missing decision" in message and f"{T}.PlanId" in message and "flips" in message

    def test_todo_on_a_flip_is_refused_naming_the_entry(self, multi_value_storage):
        old, new = self._flip_pair()
        message = _refused(_dec(flips=[_flip("PlanId", "TODO")]), old, new)
        assert f"TODO decision in flips entry {T}.PlanId" in message

    def test_todo_reason_on_a_flip_is_refused(self, multi_value_storage):
        old, new = self._flip_pair()
        assert f"TODO reason in flips entry {T}.PlanId" in _refused(
            _dec(flips=[_flip("PlanId", "new_empty", "TODO")]), old, new)

    def test_an_unknown_flip_decision_is_refused(self, multi_value_storage):
        old, new = self._flip_pair()
        assert "invalid decision 'convert' in flips entry" in _refused(_dec(flips=[_flip("PlanId", "convert")]), old,
                                                                       new)

    def test_a_flip_entry_with_no_flip_in_the_diff_is_stale(self, multi_value_storage):
        old, new = _pair([_a("Plan", "1", LIST, multi=True)], [_a("Plan", "1", LIST, multi=True)])
        assert f"stale decision: flips entry {T}.PlanId" in _refused(_dec(flips=[_flip("PlanId")]), old, new)

    def test_a_malformed_and_a_duplicate_flip_entry_are_refused(self, multi_value_storage):
        old, new = self._flip_pair()
        message = _refused(_dec(flips=[{"table": T}, _flip("PlanId"), _flip("PlanId")]), old, new)
        assert "malformed flips entry" in message and f"duplicate flips entry {T}.PlanId" in message

    def test_a_file_without_the_flips_key_has_no_flips(self, multi_value_storage):
        old, new = _pair([_a("Plan", "1", LIST, multi=True)], [_a("Plan", "1", LIST, multi=True)])
        assert "flips" not in _dec()
        check_decisions(_dec(), old, new)

    def test_a_flip_in_a_renamed_table_is_keyed_by_the_new_table_name(self, multi_value_storage):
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


class TestValidationRefusals:
    def test_copy_toggle_with_a_multi_new_side_is_refused_naming_the_entry(self, multi_value_storage):
        old, new = _pair([_a("Plan", "1")], [_a("Plan", "1", LIST, multi=True)])
        toggle = {"table": T, "from": "Plan", "to": "PlanId", "decision": "copy", "reason": "r"}
        message = _refused(_dec(toggles=[toggle]), old, new)
        assert f"{T}.Plan -> PlanId" in message and "copy" in message and "multi" in message

    def test_copy_toggle_with_a_multi_old_side_is_refused(self, multi_value_storage):
        old, new = _pair([_a("Plan", "1", LIST, multi=True)], [_a("Plan", "1")])
        toggle = {"table": T, "from": "PlanId", "to": "Plan", "decision": "copy", "reason": "r"}
        message = _refused(_dec(toggles=[toggle]), old, new)
        assert f"{T}.PlanId -> Plan" in message and "copy" in message and "multi" in message

    @pytest.mark.parametrize("old_multi, new_multi", [(False, True), (True, False)])
    def test_new_empty_toggle_with_a_multi_side_is_accepted(self, multi_value_storage, old_multi, new_multi):
        old_name, new_name = ("PlanId", "Plan") if old_multi else ("Plan", "PlanId")
        old, new = _pair([_a(old_name.removesuffix("Id"), "1", LIST if old_multi else (), multi=old_multi)],
                         [_a(new_name.removesuffix("Id"), "1", LIST if new_multi else (), multi=new_multi)])
        toggle = {"table": T, "from": old_name, "to": new_name, "decision": "new_empty", "reason": "r"}
        check_decisions(_dec(toggles=[toggle], removals=[{"table": T, "column": old_name, "decision": "drop",
                                                          "reason": "r"}]), old, new)

    def test_copy_toggle_between_two_single_columns_is_still_accepted(self, multi_value_storage):
        old, new = _pair([_a("Plan", "1")], [_a("Plan", "1", LIST)])
        toggle = {"table": T, "from": "Plan", "to": "PlanId", "decision": "copy", "reason": "r"}
        check_decisions(_dec(toggles=[toggle]), old, new)

    def test_a_backfill_on_a_multi_column_is_refused_naming_the_entry(self, multi_value_storage):
        old, new = _pair([_a("Keep", "1")], [_a("Keep", "1"), _a("Plan", "2", LIST, multi=True, allow="No")])
        backfill = {"table": T, "column": "PlanId", "value": "Yes", "reason": "r"}
        message = _refused(_dec(backfills=[backfill]), old, new)
        assert f"backfills entry {T}.PlanId" in message and "multi" in message

    def test_a_nullable_backfill_on_a_multi_column_is_refused(self, multi_value_storage):
        old, new = _pair([_a("Keep", "1")], [_a("Keep", "1"), _a("Plan", "2", LIST[:2], multi=True)])
        backfill = {"table": T, "column": "PlanId", "nullable": True, "reason": "r"}
        assert "multi" in _refused(_dec(backfills=[backfill]), old, new)

    def test_accepting_a_rename_between_a_single_and_a_multi_column_is_refused(self, multi_value_storage):
        old, new = _pair([_a("Old", "1", LIST)], [_a("New", "1", LIST, multi=True)])
        rename = {"table": T, "from": "OldId", "to": "NewId", "decision": "rename", "reason": "r"}
        message = _refused(_dec(columns=[rename]), old, new)
        assert f"{T}.OldId -> NewId" in message and "flip" in message

    def test_not_rename_between_a_single_and_a_multi_column_is_accepted(self, multi_value_storage):
        old, new = _pair([_a("Old", "1", LIST)], [_a("New", "1", LIST, multi=True)])
        rename = {"table": T, "from": "OldId", "to": "NewId", "decision": "not_rename", "reason": "r"}
        removal = {"table": T, "column": "OldId", "decision": "drop", "reason": "r"}
        check_decisions(_dec(columns=[rename], removals=[removal]), old, new)

    def test_renaming_a_multi_column_to_a_multi_column_is_accepted(self, multi_value_storage):
        old, new = _pair([_a("Old", "1", LIST, multi=True)], [_a("New", "1", LIST, multi=True)])
        rename = {"table": T, "from": "OldId", "to": "NewId", "decision": "rename", "reason": "r"}
        check_decisions(_dec(columns=[rename]), old, new)

    def test_removal_of_a_multi_column_is_keyed_by_table_and_column(self, multi_value_storage):
        old, new = _pair([_a("Keep", "1"), _a("Plan", "2", LIST, multi=True)], [_a("Keep", "1")])
        assert "missing decision" in _refused(_dec(), old, new)
        removal = {"table": T, "column": "PlanId", "decision": "keep", "reason": "r"}
        check_decisions(_dec(removals=[removal]), old, new)


class TestRealFixtures:
    def test_real_0001_validates_unchanged_with_the_switch_on(self, multi_value_storage):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            checked = load_decisions(REAL, RESOURCES, **REAL_FLAGS)
        assert not checked.diff.flips
        assert "flips" not in checked.decisions

    def test_a_change_in_required_alone_gives_no_diff_item_for_the_5_columns(self, multi_value_storage):
        old = snapshot_schema(OLD_REAL, phi_allowed=True, include_patient_hash=True)
        new = snapshot_schema(NEW_REAL, phi_allowed=True, include_patient_hash=True)
        diff = classify_diff(old, new)
        changed = [(t, c.name) for t, table in new.tables.items() if t in old.tables for c in table.columns
                   if (o := next((x for x in old.tables[t].columns if x.name == c.name), None)) is not None
                   and o.multi and c.multi and o.required != c.required]
        assert len(changed) == 5
        touched = {(i.table, i.column) for kind in (diff.nullability_changes, diff.type_changes) for i in kind}
        assert not touched & set(changed)
