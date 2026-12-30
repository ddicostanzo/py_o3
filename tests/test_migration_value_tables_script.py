"""MSSQL migration script for multi-coded attributes: create, keep and drop value tables (#270 task-04, spec D11, AC17,
AC18 create/keep/drop half, AC20).

Every test builds its models, snapshots and script inside the test (nothing is cached across tests). Renames, flips
and set-aside are task-12's. SYNTHETIC data only.
"""
from __future__ import annotations

import copy
import dataclasses
import json
import re
import warnings
from pathlib import Path

import pytest

import migrations.mssql_script as mssql_script
import sql.data_model_to_sql.foreign_keys as fk_module
from api.data_model import O3DataModel
from api.workflow import canonical_build_flags, ddl_commands
from helpers.enums import SupportedSQLServers
from migrations.decisions import DecisionsError, ValidatedDecisions, load_decisions, sha256_of
from migrations.diff import ColumnDef, value_codes
from migrations.mssql_script import PREFIX, MigrationScriptError, migration_script
from sql.data_model_to_sql.foreign_keys import (
    LOOKUP_TABLE_NAME,
    coded_columns,
    coded_foreign_key_name,
    parent_foreign_key_name,
    value_table_name,
    value_table_primary_key_name,
)
from sql.data_model_to_sql.table_generator import ValueTableCreator
from tests.schema_builders import _attr, _ke

ROOT = Path(__file__).resolve().parent.parent
REAL_FILE = ROOT / "tests" / "fixtures" / "migrations" / "real" / "0001_O3_20250128_Fixed_to_O3_20261106_Fixed.json"
REAL_DIR = ROOT / "src" / "Resources"
REAL_FLAGS = dict(phi_allowed=True, include_patient_hash=True)
MSSQL = SupportedSQLServers.MSSQL
LIST = ("Yes", "No", "Not Specified", "Other")
P = "SYNTHETICP"  # the parent table of the synthetic steps
Q = "SYNTHETICQ"  # a second table


# ---------------------------------------------------------------- builders


def _attribute(table: str, name: str, n: int, values: tuple[str, ...] = (), *, multi: bool = False,
               allow: str = "Yes") -> dict:
    """Attribute ``<table>_<name>``; with values its column is ``<name>Id``."""
    attribute = _attr(f"{table}_{name}", f"O3_{n}_{n}", "String", values, allow)
    if multi:
        attribute["MoreThanOneValueAllowed"] = "Yes"
    return attribute


def _table(table: str, n: int, *attributes: dict) -> dict:
    return _ke(table, f"O3_{n}", list(attributes))


def _write(path: Path, *elements: dict) -> Path:
    path.write_text(json.dumps(list(elements)), encoding="utf-8")
    return path


def _removal(table: str, column: str | None, decision: str) -> dict:
    return {"table": table, "column": column, "decision": decision, "reason": "SYNTHETIC reason"}


def _step(tmp_path: Path, old: list[dict], new: list[dict], removals: tuple[dict, ...] = (),
          flags: dict | None = None) -> tuple[ValidatedDecisions, str]:
    """Validate and script a synthetic step (real schema files in ``tmp_path``, so the MERGE and its 253 check run)."""
    flags = flags or {}
    old_path, new_path = _write(tmp_path / "SYN_OLD.json", *old), _write(tmp_path / "SYN_NEW.json", *new)
    decisions = {"version": 1, "from": {"file": old_path.name, "sha256": sha256_of(old_path)},
                 "to": {"file": new_path.name, "sha256": sha256_of(new_path)},
                 "renames": {"tables": [], "columns": []}, "toggles": [], "type_changes": [],
                 "removals": list(removals), "backfills": []}
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        validated = load_decisions(decisions, tmp_path, **flags)
        return validated, migration_script(validated, canonical_build_flags(**flags), schemas_dir=tmp_path)


def _real() -> tuple[ValidatedDecisions, str]:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        validated = load_decisions(REAL_FILE, REAL_DIR, **REAL_FLAGS)
        return validated, migration_script(validated, canonical_build_flags(**REAL_FLAGS), schemas_dir=REAL_DIR)


def _batches(script: str) -> list[str]:
    parts = script.split("\nGO\n")
    assert parts[-2:] == ["SET NOEXEC OFF;", ""]  # the closing batch of every script
    return parts[:-2]


def _statements(script: str) -> list[str]:
    """Every line of the post-guard batches (one statement per line in the generated DDL, apart from CREATE TABLE)."""
    return [line for batch in _batches(script)[2:] for line in batch.splitlines()]


def _multi(snapshot) -> dict[tuple[str, str], ColumnDef]:
    return {(t.name, c.name): c for t in snapshot.tables.values() for c in t.columns if c.multi}


def _dropped_constraints(script: str) -> list[tuple[str, str]]:
    return re.findall(r"^ALTER TABLE \[dbo\]\.\[(\w+)\] DROP CONSTRAINT IF EXISTS \[(\w+)\];$", script, re.M)


def _added_constraints(script: str) -> list[tuple[str, str, str]]:
    """``(table, constraint, referenced table)`` of every FK add."""
    return re.findall(r"^ALTER TABLE (\w+) ADD CONSTRAINT (\w+) FOREIGN KEY \(\w+\) REFERENCES (\w+)", script, re.M)


def _create_blocks(script: str) -> dict[str, str]:
    """Every ``CREATE TABLE`` statement of the text by table name (a statement ends at the first line ending ``);``)."""
    return {m.group(1): m.group(0) for m in re.finditer(r"^CREATE TABLE (\w+) \(\n.*?\);$", script, re.M | re.S)}


def _table_actions(script: str, table: str) -> list[str]:
    """
    Post-guard DDL lines that CREATE, DROP or ALTER the table or its history, apart from its constraints (a drift
    read is not one; the FK drops and adds are asserted by name).
    """
    pattern = rf"^(?:CREATE TABLE|DROP TABLE|ALTER TABLE)\s+(?:\[dbo\]\.)?\[?{re.escape(table)}(?:History)?\]?\b"
    return [line for line in _statements(script) if re.match(pattern, line) and " CONSTRAINT " not in line]


# ---------------------------------------------------------------- the real 2025 -> 2026 step (AC17)


class TestRealStep:
    def _sets(self, validated):
        old, new = _multi(validated.old), _multi(validated.new)
        vt = lambda keys: {value_table_name(t, c) for t, c in keys}  # noqa: E731
        return old, new, vt(old.keys() & new.keys()), vt(new.keys() - old.keys()), vt(old.keys() - new.keys())

    def test_creates_the_24_value_tables_with_both_foreign_keys_and_leaves_the_55_kept_alone(self):
        validated, script = _real()
        old, new, kept, created, gone = self._sets(validated)
        assert (len(old), len(new), len(kept), len(created), len(gone)) == (56, 79, 55, 24, 1)
        on_existing = {value_table_name(t, c) for t, c in new.keys() - old.keys() if t in validated.old.tables}
        on_added = {value_table_name(t, c) for t, c in new.keys() - old.keys() if t in validated.diff.added_tables}
        assert (len(on_existing), len(on_added)) == (6, 18) and on_existing | on_added == created
        assert "HCO_SiteStaff_SiteStaffSubspecialization" in on_existing
        blocks = _create_blocks(script)
        assert {name for name in blocks if name in created | kept} == created
        for name in created:
            assert "SYSTEM_VERSIONING = ON" in blocks[name] and f"{name}History" in blocks[name]
        adds = {(table, constraint) for table, constraint, _ in _added_constraints(script)}
        for table, column in new.keys() - old.keys():
            name = value_table_name(table, column)
            assert (name, parent_foreign_key_name(name, table, MSSQL)) in adds
            assert (name, coded_foreign_key_name(name, column, MSSQL)) in adds
        # no parent column is added for a multi attribute
        for table, column in new.keys() - old.keys():
            assert not re.search(rf"^ALTER TABLE \[dbo\]\.\[{table}\] ADD {column}\b", script, re.M)
        touched_fks = {t for t, _ in _dropped_constraints(script)} | {t for t, _, _ in _added_constraints(script)}
        for name in kept:
            assert _table_actions(script, name) == [], name
            assert name not in touched_fks, name  # neither FK of a kept value table is dropped or re-added

    def test_keeps_the_removed_multi_column_with_history_and_parent_fk_and_drops_only_its_lookup_fk(self):
        validated, script = _real()
        name = "DiagStaging_PathologyMolecularTestName"
        assert _table_actions(script, name) == []
        assert f"[dbo].[{name}] SET (SYSTEM_VERSIONING = OFF)" not in script and f"DROP TABLE [dbo].[{name}" not in script
        lookup_fk = coded_foreign_key_name(name, "PathologyMolecularTestNameId", MSSQL)
        parent_fk = parent_foreign_key_name(name, "DiagStaging", MSSQL)
        dropped = _dropped_constraints(script)
        assert (name, lookup_fk) in dropped and (name, parent_fk) not in dropped
        assert not any(table == name for table, _, _ in _added_constraints(script))
        # the only value-table constraint the step drops
        _, _, kept, created, gone = self._sets(validated)
        assert [(t, c) for t, c in dropped if t in kept | created | gone] == [(name, lookup_fk)]
        guard = _batches(script)[1]
        assert f"('{name}', NULL, NULL, NULL, NULL, NULL, NULL)" in guard

    def test_emits_no_alter_column_for_the_five_columns_that_were_not_null_in_2025(self):
        validated, script = _real()
        old, new = _multi(validated.old), _multi(validated.new)
        changed = [key for key in old.keys() & new.keys() if old[key].required != new[key].required]
        assert len(changed) == 5
        for table, column in changed:
            name = value_table_name(table, column)
            assert not re.search(rf"ALTER TABLE \[dbo\]\.\[({table}|{name})\] ALTER COLUMN \[{column}\]", script)
            assert _table_actions(script, name) == [], name

    def test_drift_runs_against_the_value_table_and_its_history_never_the_parent(self):
        validated, script = _real()
        old, new = _multi(validated.old), _multi(validated.new)
        for table, column in old.keys() & new.keys():
            name = value_table_name(table, column)
            cond = rf"WHERE \[{column}\] IS NOT NULL AND \[{column}\] COLLATE Latin1_General_BIN2 NOT IN \("
            for scope, read in (("current", name), ("history", f"{name}History")):
                reads = rf"SELECT @n = COUNT\(\*\) FROM \[dbo\]\.\[{read}\] {cond}"
                assert re.search(reads, script), (name, scope)
                assert f"warning drift: {name}.{column} ({scope}): " in script, (name, scope)
            assert not re.search(rf"FROM \[dbo\]\.\[{table}(History)?\] {cond}", script), (table, column)
        # a multi column that is no longer in the schema is not a drift target
        assert "warning drift: DiagStaging_PathologyMolecularTestName" not in script

    def test_the_catalog_guard_has_a_row_for_every_from_schema_value_table_and_its_two_id_columns(self):
        validated, script = _real()
        guard = _batches(script)[1]
        old = _multi(validated.old)
        assert len(old) == 56
        for (table, column), definition in old.items():
            name = value_table_name(table, column)
            assert guard.count(f"('{name}', NULL, NULL, NULL, NULL, NULL, NULL)") == 1, name
            assert guard.count(f"('{name}', '{table}Id', 'int', NULL, NULL, NULL, 0)") == 1, name
            assert guard.count(f"('{name}', '{column}', 'varchar', 32, NULL, NULL, 0)") == 1, name
            # the value column is NOT NULL in the value table although the snapshot entry is nullable
            assert definition.nullable
            # the multi column is not a column of its parent: no guard row on the parent
            assert f"('{table}', '{column}'," not in guard, (table, column)

    def test_the_253_count_after_the_step_is_the_to_models_coded_foreign_keys_and_within_the_limit(self):
        validated, script = _real()
        before = {fk.name for t in validated.old.tables.values() for fk in t.foreign_keys
                  if fk.referenced_table == LOOKUP_TABLE_NAME}
        dropped = {name for _, name in _dropped_constraints(script)}
        added = {name for _, name, referenced in _added_constraints(script) if referenced == LOOKUP_TABLE_NAME}
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            model = O3DataModel(str(REAL_DIR / "O3_20261106_Fixed.json"))
            target = {coded_foreign_key_name(t, c, MSSQL) for t, c in coded_columns(model, MSSQL, True)}
        after = (before - dropped) | added
        assert len(before) <= 253 and len(after) <= fk_module.MSSQL_MAX_LOOKUP_FOREIGN_KEYS
        assert after == target and len(after) == 218  # the database holds exactly the to model's coded FKs
        last = _batches(script)[-1]
        assert "THROW 50002" in last and last.index("THROW 50002") < last.index("COMMIT TRANSACTION;")

    def test_the_script_is_ddl_only_apart_from_the_lookup_merge(self):
        _, script = _real()
        for batch in _batches(script)[2:]:
            if "MERGE [dbo].[StandardValuesLookup]" in batch:
                continue
            text = batch.replace("ON DELETE NO ACTION", "").replace("ON UPDATE NO ACTION", "")
            assert not re.search(r"\b(UPDATE|DELETE)\b", text, re.IGNORECASE), batch[:200]
            inserts = re.findall(r"\bINSERT\s+INTO\s+(\S+)", text, re.IGNORECASE)
            assert set(inserts) <= {"[dbo].[O3SchemaVersion]"}, inserts

    def test_each_created_value_table_is_rendered_by_value_table_creator_and_equals_the_ddl_block(
            self, monkeypatch):
        validated, script = _real()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            model = O3DataModel(str(REAL_DIR / "O3_20261106_Fixed.json"))
            ddl = "".join(ddl_commands(model, MSSQL, str(REAL_DIR / "O3_20261106_Fixed.json"), **REAL_FLAGS))
        _, _, kept, created, _ = self._sets(validated)
        in_ddl, in_script = _create_blocks(ddl), _create_blocks(script)
        assert len(created) == 24
        for name in sorted(created):
            assert in_script[name] == in_ddl[name], name
        # and it is the creator that renders them: a marker returned by sql_table reaches the script
        monkeypatch.setattr(ValueTableCreator, "sql_table", lambda self: f"-- CREATOR {self.table_name}\n")
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            marked = migration_script(validated, canonical_build_flags(**REAL_FLAGS), schemas_dir=REAL_DIR)
        assert set(re.findall(r"^-- CREATOR (\w+)$", marked, re.M)) == created
        assert not (set(_create_blocks(marked)) & created)

    def test_pre_check_and_warning_texts_name_only_tables_columns_and_counts(self):
        _, script = _real()
        messages = re.findall(r"CONCAT\('((?:warning drift|pre-check)[^']*)'", script)
        assert messages
        for message in messages:
            assert re.fullmatch(r"(?:warning drift|pre-check [\w-]+ failed): [\w]+\.[\w]+ \((?:current|history)\): ",
                                message), message


# ---------------------------------------------------------------- synthetic steps (AC18)


def _plan_attrs(table: str = P):
    return (_attribute(table, "Plan", 1, LIST, multi=True), _attribute(table, "Kind", 2, LIST),
            _attribute(table, "Note", 3))


class TestRemovalDrop:
    def test_dropping_a_multi_column_turns_versioning_off_then_drops_the_table_and_its_history(
            self, tmp_path):
        old = [_table(P, 1, *_plan_attrs())]
        new = [_table(P, 1, *_plan_attrs()[1:])]
        validated, script = _step(tmp_path, old, new, (_removal(P, "PlanId", "drop"),))
        name = value_table_name(P, "PlanId")
        batches = [b[len(PREFIX) + 1:] if b.startswith(PREFIX) else b for b in _batches(script)[2:]]
        off = next(i for i, b in enumerate(batches) if b == f"ALTER TABLE [dbo].[{name}] SET (SYSTEM_VERSIONING = OFF);")
        assert batches[off + 1] == f"DROP TABLE [dbo].[{name}];\nDROP TABLE [dbo].[{name}History];"
        fks = next(i for i, b in enumerate(batches) if "DROP CONSTRAINT IF EXISTS" in b)
        assert fks < off  # the value table's foreign keys go first
        dropped = {(t, c) for t, c in _dropped_constraints(script)}
        assert {(name, parent_foreign_key_name(name, P, MSSQL)), (name, coded_foreign_key_name(name, "PlanId", MSSQL))} \
            <= dropped
        assert "DROP COLUMN" not in script and f"[{P}] DROP COLUMN [PlanId]" not in script
        guard = _batches(script)[1]
        assert f"('{P}', 'PlanId'," not in guard  # a multi column is not a column of the parent
        assert f"('{name}', 'PlanId', 'varchar', 32, NULL, NULL, 0)" in guard
        assert f"('{name}', '{P}Id', 'int', NULL, NULL, NULL, 0)" in guard

    def test_the_drop_leaves_the_other_value_tables_and_the_parent_alone(self, tmp_path):
        other = _attribute(P, "Mode", 4, LIST, multi=True)
        old = [_table(P, 1, *_plan_attrs(), other)]
        new = [_table(P, 1, *_plan_attrs()[1:], other)]
        _, script = _step(tmp_path, old, new, (_removal(P, "PlanId", "drop"),))
        assert _table_actions(script, value_table_name(P, "ModeId")) == []
        assert _table_actions(script, P) == []
        assert (value_table_name(P, "ModeId"), coded_foreign_key_name(value_table_name(P, "ModeId"), "ModeId", MSSQL)) \
            not in set(_dropped_constraints(script))


class TestRemovalKeep:
    def test_keeping_a_multi_column_on_a_touched_parent_keeps_table_history_and_parent_fk(
            self, tmp_path):
        old = [_table(P, 1, *_plan_attrs())]
        new = [_table(P, 1, _attribute(P, "Kind", 2, LIST), _attribute(P, "Fresh", 5))]  # Plan removed, Note removed
        removals = (_removal(P, "PlanId", "keep"), _removal(P, "Note", "drop"))
        validated, script = _step(tmp_path, old, new, removals)
        name = value_table_name(P, "PlanId")
        assert f"ALTER TABLE [dbo].[{P}] DROP COLUMN [Note];" in script  # the parent is touched
        assert _table_actions(script, name) == []
        assert "SYSTEM_VERSIONING = OFF" not in script
        lookup_fk, parent_fk = coded_foreign_key_name(name, "PlanId", MSSQL), parent_foreign_key_name(name, P, MSSQL)
        dropped = _dropped_constraints(script)
        assert (name, lookup_fk) in dropped and (name, parent_fk) not in dropped
        assert not any(table == name for table, _, _ in _added_constraints(script))
        assert (P, coded_foreign_key_name(P, "KindId", MSSQL)) in dropped  # the parent's own FKs still churn
        guard = _batches(script)[1]
        assert f"('{name}', NULL, NULL, NULL, NULL, NULL, NULL)" in guard

    def test_keeping_a_multi_column_on_an_untouched_parent_also_keeps_the_parent_fk(self, tmp_path):
        old = [_table(P, 1, *_plan_attrs())]
        new = [_table(P, 1, *_plan_attrs()[1:])]
        _, script = _step(tmp_path, old, new, (_removal(P, "PlanId", "keep"),))
        name = value_table_name(P, "PlanId")
        assert _dropped_constraints(script) == [(name, coded_foreign_key_name(name, "PlanId", MSSQL))]
        assert _added_constraints(script) == []
        assert _table_actions(script, name) == [] and _table_actions(script, P) == []

    def test_a_kept_value_table_has_no_lookup_fk_in_the_253_count(self, tmp_path, monkeypatch):
        old = [_table(P, 1, *_plan_attrs())]
        new = [_table(P, 1, *_plan_attrs()[1:])]
        monkeypatch.setattr(mssql_script, "coded_columns",
                            lambda *a, **k: [(f"FAKETable{i}", f"FAKEColumn{i}Id") for i in range(253)])
        _, script = _step(tmp_path, old, new, (_removal(P, "PlanId", "keep"),))  # 253 + 0: the lookup FK is dropped
        assert "MERGE [dbo].[StandardValuesLookup]" in script

    def test_keeping_a_whole_table_keeps_its_value_tables_with_both_fks_and_counts_their_lookup_fks(
            self, tmp_path, monkeypatch):
        old = [_table(P, 1, *_plan_attrs()), _table(Q, 2, _attribute(Q, "Other", 9, LIST))]
        new = [_table(Q, 2, _attribute(Q, "Other", 9, LIST))]
        validated, script = _step(tmp_path, old, new, (_removal(P, None, "keep"),))
        name = value_table_name(P, "PlanId")
        assert validated.diff.removed_tables == (P,)
        assert [t for t, _ in _dropped_constraints(script) if t in (P, name)] == []  # both FKs of the value table stay
        assert all(t not in (P, name) for t, _, _ in _added_constraints(script))
        assert _table_actions(script, name) == [] and _table_actions(script, P) == []
        # KindId (the kept table's own coded column) and the value table's lookup FK both count
        assert mssql_script._kept_lookup_fks(validated.old, {P}) == 2
        monkeypatch.setattr(mssql_script, "coded_columns",
                            lambda *a, **k: [(f"FAKETable{i}", f"FAKEColumn{i}Id") for i in range(252)])
        with pytest.raises(MigrationScriptError, match=r"254 foreign keys.*253 foreign keys"):
            _step(tmp_path, old, new, (_removal(P, None, "keep"),))
        monkeypatch.setattr(mssql_script, "coded_columns",
                            lambda *a, **k: [(f"FAKETable{i}", f"FAKEColumn{i}Id") for i in range(251)])
        assert "MERGE" in _step(tmp_path, old, new, (_removal(P, None, "keep"),))[1]


class TestParentTableDrop:
    def test_dropping_a_parent_table_drops_its_value_tables_too(self, tmp_path):
        old = [_table(P, 1, *_plan_attrs()), _table(Q, 2, _attribute(Q, "Other", 9, LIST))]
        new = [_table(Q, 2, _attribute(Q, "Other", 9, LIST))]
        _, script = _step(tmp_path, old, new, (_removal(P, None, "drop"),))
        name = value_table_name(P, "PlanId")
        batches = [b[len(PREFIX) + 1:] for b in _batches(script)[2:]]
        off = next(i for i, b in enumerate(batches) if "SET (SYSTEM_VERSIONING = OFF)" in b)
        assert batches[off].splitlines() == [f"ALTER TABLE [dbo].[{name}] SET (SYSTEM_VERSIONING = OFF);",
                                             f"ALTER TABLE [dbo].[{P}] SET (SYSTEM_VERSIONING = OFF);"]
        assert batches[off + 1].splitlines() == [f"DROP TABLE [dbo].[{name}];", f"DROP TABLE [dbo].[{name}History];",
                                                 f"DROP TABLE [dbo].[{P}];", f"DROP TABLE [dbo].[{P}History];"]
        dropped = set(_dropped_constraints(script))
        assert {(name, parent_foreign_key_name(name, P, MSSQL)), (name, coded_foreign_key_name(name, "PlanId", MSSQL))} \
            <= dropped
        guard = _batches(script)[1]
        assert f"('{name}', NULL, NULL, NULL, NULL, NULL, NULL)" in guard


class TestCreate:
    def test_an_added_multi_column_creates_its_value_table_not_a_parent_column(self, tmp_path):
        old = [_table(P, 1, _attribute(P, "Note", 3))]
        new = [_table(P, 1, _attribute(P, "Note", 3), _attribute(P, "Plan", 1, LIST, multi=True, allow="No"))]
        validated, script = _step(tmp_path, old, new)
        name = value_table_name(P, "PlanId")
        assert not re.search(rf"ALTER TABLE \[dbo\]\.\[{P}\] ADD", script)
        assert list(_create_blocks(script)) == [name]
        assert {(t, c) for t, c, _ in _added_constraints(script)} == {
            (name, parent_foreign_key_name(name, P, MSSQL)), (name, coded_foreign_key_name(name, "PlanId", MSSQL))}
        batches = _batches(script)
        assert _first(batches, f"CREATE TABLE {name}") < _first(batches, "ADD CONSTRAINT")  # tables before FKs
        assert f"('{name}'," not in batches[1]  # not in the from schema: no guard row

    def test_an_added_table_brings_its_value_tables_and_both_fks_of_each(self, tmp_path):
        old = [_table(Q, 2, _attribute(Q, "Other", 9, LIST))]
        new = [_table(Q, 2, _attribute(Q, "Other", 9, LIST)), _table(P, 1, *_plan_attrs())]
        validated, script = _step(tmp_path, old, new)
        name = value_table_name(P, "PlanId")
        assert set(_create_blocks(script)) == {P, name}
        assert list(_create_blocks(script)).index(P) < list(_create_blocks(script)).index(name)
        assert "PlanId" not in _create_blocks(script)[P] and "NoteId" not in _create_blocks(script)[P]
        assert {(t, c) for t, c, _ in _added_constraints(script) if t == name} == {
            (name, parent_foreign_key_name(name, P, MSSQL)), (name, coded_foreign_key_name(name, "PlanId", MSSQL))}

    def test_the_create_block_equals_the_ddl_commands_block(self, tmp_path):
        old = [_table(Q, 2, _attribute(Q, "Other", 9, LIST))]
        new = [_table(Q, 2, _attribute(Q, "Other", 9, LIST)), _table(P, 1, *_plan_attrs())]
        _, script = _step(tmp_path, old, new)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            model = O3DataModel(str(tmp_path / "SYN_NEW.json"))
            ddl = "".join(ddl_commands(model, MSSQL, str(tmp_path / "SYN_NEW.json")))
        name = value_table_name(P, "PlanId")
        assert _create_blocks(script)[name] == _create_blocks(ddl)[name]
        assert _create_blocks(script)[P] == _create_blocks(ddl)[P]

    def test_the_script_is_ddl_only_and_pure_ascii(self, tmp_path):
        old = [_table(P, 1, *_plan_attrs()), _table(Q, 2, _attribute(Q, "Other", 9, LIST, multi=True))]
        new = [_table(P, 1, *_plan_attrs()[1:], _attribute(P, "Fresh", 6, LIST, multi=True))]
        _, script = _step(tmp_path, old, new, (_removal(P, "PlanId", "keep"), _removal(Q, None, "drop")))
        assert script.isascii() and "\r" not in script
        for batch in _batches(script)[2:]:
            if "MERGE [dbo].[StandardValuesLookup]" in batch or "DELETE FROM [dbo].[AriaSourceKey]" in batch:
                continue
            text = batch.replace("ON DELETE NO ACTION", "").replace("ON UPDATE NO ACTION", "")
            assert not re.search(r"\b(UPDATE|DELETE)\b", text, re.IGNORECASE)
            assert set(re.findall(r"\bINSERT\s+INTO\s+(\S+)", text, re.IGNORECASE)) <= {"[dbo].[O3SchemaVersion]"}


def _first(batches: list[str], needle: str) -> int:
    return next(i for i, batch in enumerate(batches) if needle in batch)


# ---------------------------------------------------------------- the catalog guard (AC20)


def _guard_rows(script: str) -> list[tuple[str, str | None, str | None, str, str, str, str]]:
    rows = []
    for line in _batches(script)[1].splitlines():
        m = re.fullmatch(r"\('([^']*)', (NULL|'[^']*'), (NULL|'[^']*'), (NULL|-?\d+), (NULL|\d+), (NULL|\d+), "
                         r"(NULL|[01])\)[,;]", line)
        if m:
            rows.append(tuple(None if g == "NULL" else g.strip("'") for g in m.groups()))
    return rows


def _refused(rows, catalog: dict[str, dict[str, tuple[str, int | None, int]]], tables: set[str]) -> list[str]:
    """What the catalog guard's SQL does for the rows of ``tables``: the names it reports (a Python mirror of it)."""
    bad = []
    for table, column, ty, length, _prec, _scale, nullable in rows:
        if table not in tables:
            continue
        if column is None:
            if table not in catalog:
                bad.append(table)
            continue
        found = catalog.get(table, {}).get(column)
        if found is None or found[0] != ty or (length is not None and found[1] != int(length)) \
                or found[2] != int(nullable):
            bad.append(f"{table}.{column}")
    return bad


class TestCatalogGuard:
    def _setup(self, tmp_path):
        old = [_table(P, 1, *_plan_attrs()), _table(Q, 2, _attribute(Q, "Other", 9, LIST, multi=True))]
        new = [_table(P, 1, _attribute(P, "Kind", 2, LIST)), _table(Q, 2, _attribute(Q, "Other", 9, LIST, multi=True))]
        validated, script = _step(tmp_path, old, new, (_removal(P, "PlanId", "keep"), _removal(P, "Note", "drop")))
        tables = {value_table_name(t, c) for t, c in _multi(validated.old)}
        catalog = {name: {f"{name.split('_')[0]}Id": ("int", None, 0)} for name in tables}
        catalog[value_table_name(P, "PlanId")]["PlanId"] = ("varchar", 32, 0)
        catalog[value_table_name(Q, "OtherId")]["OtherId"] = ("varchar", 32, 0)
        return script, tables, catalog

    def test_a_catalog_with_every_value_table_passes(self, tmp_path):
        script, tables, catalog = self._setup(tmp_path)
        assert tables == {"SYNTHETICP_Plan", "SYNTHETICQ_Other"}
        assert _refused(_guard_rows(script), catalog, tables) == []

    def test_a_catalog_without_a_value_table_or_one_of_its_id_columns_is_refused(self, tmp_path):
        script, tables, catalog = self._setup(tmp_path)
        rows = _guard_rows(script)
        for name in tables:
            without = {k: v for k, v in catalog.items() if k != name}
            assert name in _refused(rows, without, tables)
            for column in catalog[name]:
                short = {**catalog, name: {k: v for k, v in catalog[name].items() if k != column}}
                assert f"{name}.{column}" in _refused(rows, short, tables)
        wrong = {**catalog, "SYNTHETICP_Plan": {**catalog["SYNTHETICP_Plan"], "PlanId": ("varchar", 32, 1)}}
        assert _refused(rows, wrong, tables) == ["SYNTHETICP_Plan.PlanId"]  # NOT NULL is part of the row

    def test_the_guard_text_checks_system_versioning_and_the_history_name_of_every_table_level_row(self, tmp_path):
        script, tables, _ = self._setup(tmp_path)
        guard = _batches(script)[1]
        condition = [line for line in guard.splitlines() if line.lstrip().startswith("WHERE e.C IS NULL")]
        assert len(condition) == 1
        expected = ("WHERE e.C IS NULL AND (t.object_id IS NULL OR t.temporal_type <> 2 OR h.name COLLATE "
                    "Latin1_General_BIN2 <> (e.T + N'History') COLLATE Latin1_General_BIN2);")
        assert condition[0].strip() == expected
        assert "LEFT JOIN sys.tables h ON h.object_id = t.history_table_id" in guard
        # the rows the condition reads: a row with no column is a table-level row, one per value table (and per table)
        table_rows = {table for table, column, *_ in _guard_rows(script) if column is None}
        assert tables <= table_rows
        for name in tables:
            assert guard.count(f"('{name}', NULL, NULL, NULL, NULL, NULL, NULL)") == 1, name

    def test_a_pre_270_database_has_no_value_table_and_stops_at_the_guard(self, tmp_path):
        script, tables, _ = self._setup(tmp_path)
        assert set(_refused(_guard_rows(script), {}, tables)) >= tables

    def test_guard_text_still_ends_with_the_transaction_and_names_no_value(self, tmp_path):
        script, _, _ = self._setup(tmp_path)
        guard = _batches(script)[1]
        assert guard.rstrip().endswith("BEGIN TRANSACTION;")
        for line in re.findall(r"THROW \d+, N'([^']*)'", guard):
            assert "'" not in line


# ---------------------------------------------------------------- routing of pre-checks to the value table


class TestPreCheckRouting:
    def _builder(self, tmp_path):
        old = [_table(P, 1, *_plan_attrs())]
        new = [_table(P, 1, *_plan_attrs())]
        old_path, new_path = _write(tmp_path / "SYN_OLD.json", *old), _write(tmp_path / "SYN_NEW.json", *new)
        decisions = {"version": 1, "from": {"file": old_path.name, "sha256": sha256_of(old_path)},
                     "to": {"file": new_path.name, "sha256": sha256_of(new_path)},
                     "renames": {"tables": [], "columns": []}, "toggles": [], "type_changes": [], "removals": [],
                     "backfills": []}
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            validated = load_decisions(decisions, tmp_path)
        return mssql_script._Builder(validated, canonical_build_flags(), tmp_path), validated

    def test_a_multi_columns_pre_check_reads_and_locks_the_value_table_and_its_history(
            self, tmp_path):
        builder, validated = self._builder(tmp_path)
        column = next(c for c in validated.old.tables[P].columns if c.name == "PlanId")
        assert column.multi
        name = value_table_name(P, "PlanId")
        builder.checks.clear(), builder.locked.clear()
        builder._convert(P, column, column, copy=True)  # a membership check on a coded copy
        assert builder.locked == [name]
        reads = re.findall(r"FROM \[dbo\]\.\[(\w+)\] WHERE", "\n".join(builder.checks))
        assert reads == [name, f"{name}History"]
        assert f"{P}." not in "".join(builder.checks)
        assert all(f"{name}.PlanId (" in line for line in builder.checks if "THROW" in line)

    def test_a_single_columns_pre_check_still_reads_its_own_table(self, tmp_path):
        builder, validated = self._builder(tmp_path)
        column = next(c for c in validated.old.tables[P].columns if c.name == "KindId")
        builder.checks.clear(), builder.locked.clear()
        builder._convert(P, column, column, copy=True)
        assert builder.locked == [P]
        assert re.findall(r"FROM \[dbo\]\.\[(\w+)\] WHERE", "\n".join(builder.checks)) == [P, f"{P}History"]


# ---------------------------------------------------------------- task-12: renames, flips, set-aside, name refusals

R = "SYNTHETICR"  # the new name of P in a rename step
STEM = "SYN_NEW"  # the to-stem of the synthetic steps (the to file is SYN_NEW.json)


def _entry(**fields) -> dict:
    return {**fields, "reason": "SYNTHETIC reason"}


def _run(tmp_path: Path, old: list[dict], new: list[dict], *, new_file: str = "SYN_NEW.json", **sections):
    """
    Validate and script a synthetic step with any decision sections (``removals``, ``tables``, ``columns``,
    ``toggles``, ``flips``, ``backfills``, ``type_changes``); returns ``(validated, script)``.
    """
    old_path, new_path = _write(tmp_path / "SYN_OLD.json", *old), _write(tmp_path / new_file, *new)
    decisions = {"version": 1, "from": {"file": old_path.name, "sha256": sha256_of(old_path)},
                 "to": {"file": new_path.name, "sha256": sha256_of(new_path)},
                 "renames": {"tables": sections.get("tables", []), "columns": sections.get("columns", [])},
                 "toggles": sections.get("toggles", []), "type_changes": sections.get("type_changes", []),
                 "removals": sections.get("removals", []), "backfills": sections.get("backfills", [])}
    if "flips" in sections:
        decisions["flips"] = sections["flips"]
    flags = sections.get("flags") or {}
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        validated = load_decisions(decisions, tmp_path, **flags)
        return validated, migration_script(validated, canonical_build_flags(**flags), schemas_dir=tmp_path)


def _renames(script: str) -> list[tuple[str, str, str | None]]:
    """``(object, new name, type)`` of every ``sp_rename`` of the script, objects without the ``[dbo].`` prefix."""
    found = re.findall(r"^EXEC @rc = sp_rename '([^']*)', '([^']*)'(?:, N'(\w+)')?;$", script, re.M)
    bare = lambda text: text.replace("[dbo].", "").replace("[", "").replace("]", "")  # noqa: E731
    return [(bare(old), new, kind or None) for old, new, kind in found]


def _vt_renames(script: str, name: str) -> list[tuple[str, str, str | None]]:
    """The ``sp_rename`` statements that name the value table or its history (as the table or as the container)."""
    return [r for r in _renames(script) if r[0].split(".")[0] in (name, f"{name}History", f"PK_{name}")]


def _plan_value_table(table: str, n: int = 1) -> dict:
    return _table(table, n, _attribute(table, "Plan", 1, LIST, multi=True), _attribute(table, "Kind", 2, LIST))


class TestParentRename:
    def _step(self, tmp_path, **sections):
        return _run(tmp_path, [_plan_value_table(P), _table(Q, 2, _attribute(Q, "Other", 9, LIST))],
                    [_plan_value_table(R), _table(Q, 2, _attribute(Q, "Other", 9, LIST))],
                    tables=[_entry(**{"from": P, "to": R, "decision": "rename"})], **sections)

    def test_renames_the_value_table_its_history_pk_and_parent_id_column_with_versioning_on(
            self, tmp_path):
        validated, script = self._step(tmp_path)
        old, new = value_table_name(P, "PlanId"), value_table_name(R, "PlanId")
        assert _vt_renames(script, old) == [
            (old, new, None), (f"{old}History", f"{new}History", None), (f"PK_{old}", f"PK_{new}", "OBJECT")]
        assert (f"{new}.{P}Id", f"{R}Id", "COLUMN") in _renames(script)
        assert "SYSTEM_VERSIONING = OFF" not in script and "DROP TABLE" not in script
        # the whole rename batch runs before the column and FK-add batches
        batches = _batches(script)
        assert _first(batches, f"sp_rename '[dbo].[{old}]'") < _first(batches, "ADD CONSTRAINT")

    def test_foreign_keys_are_dropped_and_re_added_never_renamed(self, tmp_path):
        _, script = self._step(tmp_path)
        old, new = value_table_name(P, "PlanId"), value_table_name(R, "PlanId")
        dropped = set(_dropped_constraints(script))
        assert {(old, parent_foreign_key_name(old, P, MSSQL)), (old, coded_foreign_key_name(old, "PlanId", MSSQL))} \
            <= dropped
        added = {(t, c) for t, c, _ in _added_constraints(script)}
        assert {(new, parent_foreign_key_name(new, R, MSSQL)), (new, coded_foreign_key_name(new, "PlanId", MSSQL))} \
            <= added
        assert not [r for r in _renames(script) if r[1].startswith("fk_") or r[0].startswith("fk_")]
        assert not [r for r in _renames(script) if r[2] == "OBJECT" and not r[1].startswith("PK_")]

    def test_the_guard_checks_the_from_schema_names(self, tmp_path):
        _, script = self._step(tmp_path)
        old = value_table_name(P, "PlanId")
        guard = _batches(script)[1]
        assert f"('{old}', NULL, NULL, NULL, NULL, NULL, NULL)" in guard
        assert f"('{old}', '{P}Id', 'int', NULL, NULL, NULL, 0)" in guard
        assert f"('{old}', 'PlanId', 'varchar', 32, NULL, NULL, 0)" in guard
        assert R not in guard and value_table_name(R, "PlanId") not in guard

    def test_a_dropped_value_table_under_a_renamed_parent_is_dropped_under_its_old_name(
            self, tmp_path):
        new = [_table(R, 1, _attribute(R, "Kind", 2, LIST))]
        validated, script = _run(tmp_path, [_plan_value_table(P)], new,
                                 tables=[_entry(**{"from": P, "to": R, "decision": "rename"})],
                                 removals=[_removal(R, "PlanId", "drop")])
        old = value_table_name(P, "PlanId")
        assert _vt_renames(script, old) == []  # a table that is dropped is not renamed first
        batches = [b[len(PREFIX) + 1:] for b in _batches(script)[2:]]
        off = next(i for i, b in enumerate(batches) if f"[dbo].[{old}] SET (SYSTEM_VERSIONING = OFF)" in b)
        assert batches[off + 1].splitlines()[:2] == [f"DROP TABLE [dbo].[{old}];", f"DROP TABLE [dbo].[{old}History];"]
        assert value_table_name(R, "PlanId") not in script

    def test_a_kept_value_table_under_a_renamed_parent_follows_its_parent(self, tmp_path):
        new = [_table(R, 1, _attribute(R, "Kind", 2, LIST))]
        _, script = _run(tmp_path, [_plan_value_table(P)], new,
                         tables=[_entry(**{"from": P, "to": R, "decision": "rename"})],
                         removals=[_removal(R, "PlanId", "keep")])
        old, new_name = value_table_name(P, "PlanId"), value_table_name(R, "PlanId")
        assert (old, new_name, None) in _vt_renames(script, old) and (f"PK_{old}", f"PK_{new_name}", "OBJECT") \
            in _vt_renames(script, old)
        dropped, added = set(_dropped_constraints(script)), {(t, c) for t, c, _ in _added_constraints(script)}
        assert (old, parent_foreign_key_name(old, P, MSSQL)) in dropped  # the old-named FK is dropped ...
        assert (new_name, parent_foreign_key_name(new_name, R, MSSQL)) in added  # ... and re-added under the new names
        assert (old, coded_foreign_key_name(old, "PlanId", MSSQL)) in dropped
        assert not any(t == new_name and c.startswith("fk_") and "PlanId" in c for t, c in added)  # no lookup FK back
        assert "SYSTEM_VERSIONING = OFF" not in script


class TestColumnRename:
    def _step(self, tmp_path, *, parent_renamed=False):
        table = R if parent_renamed else P
        old = [_table(P, 1, _attribute(P, "Plan", 1, LIST, multi=True), _attribute(P, "Kind", 2, LIST))]
        new = [_table(table, 1, _attribute(table, "Sched", 1, LIST, multi=True), _attribute(table, "Kind", 2, LIST))]
        tables = [_entry(**{"from": P, "to": R, "decision": "rename"})] if parent_renamed else []
        return _run(tmp_path, old, new, tables=tables,
                    columns=[_entry(table=table, **{"from": "PlanId", "to": "SchedId", "decision": "rename"})])

    def test_renames_the_value_table_history_pk_and_value_column(self, tmp_path):
        validated, script = self._step(tmp_path)
        old, new = value_table_name(P, "PlanId"), value_table_name(P, "SchedId")
        assert _vt_renames(script, old) == [
            (old, new, None), (f"{old}History", f"{new}History", None), (f"PK_{old}", f"PK_{new}", "OBJECT")]
        assert (f"{new}.PlanId", "SchedId", "COLUMN") in _renames(script)
        assert not [r for r in _renames(script) if r[0].startswith(f"{P}.")]  # the parent's columns are not renamed
        assert "SYSTEM_VERSIONING = OFF" not in script
        added = {(t, c) for t, c, _ in _added_constraints(script)}
        assert {(new, parent_foreign_key_name(new, P, MSSQL)), (new, coded_foreign_key_name(new, "SchedId", MSSQL))} \
            <= added
        assert (old, coded_foreign_key_name(old, "PlanId", MSSQL)) in set(_dropped_constraints(script))
        assert not [r for r in _renames(script) if r[1].startswith("fk_") or r[0].startswith("fk_")]

    def test_the_guard_has_no_row_for_a_parent_column_that_does_not_exist(self, tmp_path):
        _, script = self._step(tmp_path)
        guard = _batches(script)[1]
        old = value_table_name(P, "PlanId")
        assert f"('{P}', 'PlanId'," not in guard and f"('{P}', 'SchedId'," not in guard
        assert f"('{old}', 'PlanId', 'varchar', 32, NULL, NULL, 0)" in guard
        assert f"('{old}', '{P}Id', 'int', NULL, NULL, NULL, 0)" in guard

    def test_the_parent_is_not_touched_by_a_multi_column_rename(self, tmp_path):
        _, script = self._step(tmp_path)
        assert _table_actions(script, P) == []
        assert (P, coded_foreign_key_name(P, "KindId", MSSQL)) not in set(_dropped_constraints(script))

    def test_a_parent_rename_and_a_column_rename_rename_the_value_table_once_to_its_final_name(
            self, tmp_path):
        _, script = self._step(tmp_path, parent_renamed=True)
        old, final = value_table_name(P, "PlanId"), value_table_name(R, "SchedId")
        assert _vt_renames(script, old) == [
            (old, final, None), (f"{old}History", f"{final}History", None), (f"PK_{old}", f"PK_{final}", "OBJECT")]
        assert [r for r in _renames(script) if r[0].startswith(f"{final}.")] == [
            (f"{final}.{P}Id", f"{R}Id", "COLUMN"), (f"{final}.PlanId", "SchedId", "COLUMN")]
        assert not [r for r in _renames(script) if value_table_name(R, "PlanId") in r[0] + r[1]]  # no middle name


def _flip_step(tmp_path, direction: str, decision: str, *, parent_renamed: bool = False, allow: str = "Yes",
               new_file: str = "SYN_NEW.json", backfills: list[dict] | None = None, values: tuple[str, ...] = LIST):
    """
    A one-column flip (``PlanId``), optionally under a renamed parent; ``direction``: single_to_multi or reverse.

    ``backfills`` are the entries of a NOT NULL multi -> single flip (``allow="No"``); ``values`` is the list of the
    flipped attribute.
    """
    to_multi = direction == "single_to_multi"
    table = R if parent_renamed else P

    def make(name: str, multi: bool) -> dict:
        return _table(name, 1, _attribute(name, "Plan", 1, values, multi=multi, allow=allow),
                      _attribute(name, "Kind", 2, LIST))

    tables = [_entry(**{"from": P, "to": R, "decision": "rename"})] if parent_renamed else []
    return _run(tmp_path, [make(P, not to_multi)], [make(table, to_multi)], tables=tables, new_file=new_file,
                flips=[_entry(table=table, column="PlanId", decision=decision)], backfills=backfills or [])


class TestFlipSingleToMulti:
    def test_new_empty_sets_the_column_aside_nullable_and_creates_the_value_table(self, tmp_path):
        validated, script = _flip_step(tmp_path, "single_to_multi", "new_empty", allow="No")
        name = value_table_name(P, "PlanId")
        assert [f.direction for f in validated.diff.flips] == ["single_to_multi"]
        assert f"EXEC @rc = sp_rename '[dbo].[{P}].[PlanId]', 'PlanId_pre_{STEM}', N'COLUMN';" in script
        assert f"ALTER TABLE [dbo].[{P}] ALTER COLUMN [PlanId_pre_{STEM}] varchar(32) NULL;" in script  # now nullable
        assert list(_create_blocks(script)) == [name]
        assert {(t, c) for t, c, _ in _added_constraints(script)} >= {
            (name, parent_foreign_key_name(name, P, MSSQL)), (name, coded_foreign_key_name(name, "PlanId", MSSQL))}
        assert (P, coded_foreign_key_name(P, "PlanId", MSSQL)) in set(_dropped_constraints(script))  # the old lookup FK
        assert not re.search(r"DROP COLUMN \[PlanId", script)  # nothing is destroyed
        assert f"('{P}', 'PlanId', 'varchar', 32, NULL, NULL, 0)" in _batches(script)[1]  # the old column is expected

    def test_new_empty_of_a_nullable_column_needs_no_alter(self, tmp_path):
        _, script = _flip_step(tmp_path, "single_to_multi", "new_empty")
        assert f"EXEC @rc = sp_rename '[dbo].[{P}].[PlanId]', 'PlanId_pre_{STEM}', N'COLUMN';" in script
        assert "ALTER COLUMN [PlanId_pre" not in script

    def test_copy_aborts_on_any_value_in_the_current_or_history_table_then_drops_the_column(
            self, tmp_path):
        _, script = _flip_step(tmp_path, "single_to_multi", "copy")
        name = value_table_name(P, "PlanId")
        pre = _batches(script)[2]  # the first post-guard batch
        assert f"SELECT @n = COUNT(*) FROM [dbo].[{P}] WITH (TABLOCKX, HOLDLOCK);" in pre
        for scope, table in (("current", P), ("history", f"{P}History")):
            assert f"SELECT @n = COUNT(*) FROM [dbo].[{table}] WHERE [PlanId] IS NOT NULL;" in pre
            assert f"pre-check flip-copy failed: {P}.PlanId ({scope}): " in pre
        assert pre.count("THROW 50002, @msg, 1;") >= 2
        assert f"ALTER TABLE [dbo].[{P}] DROP COLUMN [PlanId];" in script
        assert "_pre_" not in script  # dropped, not set aside
        assert list(_create_blocks(script)) == [name]

    def test_no_data_statement_and_pure_ascii(self, tmp_path):
        for decision in ("new_empty", "copy"):
            _, script = _flip_step(tmp_path, "single_to_multi", decision)
            assert script.isascii()
            for batch in _batches(script)[2:]:
                if "MERGE [dbo].[StandardValuesLookup]" in batch:
                    continue
                text = batch.replace("ON DELETE NO ACTION", "").replace("ON UPDATE NO ACTION", "")
                assert not re.search(r"\b(UPDATE|DELETE)\b", text, re.IGNORECASE)


class TestFlipMultiToSingle:
    def test_new_empty_sets_the_table_history_and_pk_aside_and_re_adds_the_parent_fk(
            self, tmp_path):
        validated, script = _flip_step(tmp_path, "multi_to_single", "new_empty")
        name = value_table_name(P, "PlanId")
        aside = f"{name}_pre_{STEM}"
        assert [f.direction for f in validated.diff.flips] == ["multi_to_single"]
        assert _vt_renames(script, name) == [
            (name, aside, None), (f"{name}History", f"{aside}History", None), (f"PK_{name}", f"PK_{aside}", "OBJECT")]
        dropped = set(_dropped_constraints(script))
        assert {(name, coded_foreign_key_name(name, "PlanId", MSSQL)),
                (name, parent_foreign_key_name(name, P, MSSQL))} <= dropped
        added = {(t, c, r) for t, c, r in _added_constraints(script)}
        assert (aside, parent_foreign_key_name(aside, P, MSSQL), P) in added  # re-added under the set-aside name
        assert not [a for a in added if a[0] == aside and a[2] == LOOKUP_TABLE_NAME]  # the lookup FK is gone
        assert (P, coded_foreign_key_name(P, "PlanId", MSSQL), LOOKUP_TABLE_NAME) in added  # the single column's FK
        assert f"ALTER TABLE [dbo].[{P}] ADD [PlanId] varchar(32) NULL;" in script.replace("ADD PlanId", "ADD [PlanId]")
        assert "SYSTEM_VERSIONING = OFF" not in script and "DROP TABLE" not in script
        assert not [r for r in _renames(script) if r[1].startswith("fk_") or r[0].startswith("fk_")]
        # the guard still expects the from-schema value table and no parent column
        guard = _batches(script)[1]
        assert f"('{name}', NULL, NULL, NULL, NULL, NULL, NULL)" in guard and f"('{P}', 'PlanId'," not in guard

    def test_the_rename_batch_runs_before_the_column_is_added_and_the_foreign_keys(self, tmp_path):
        _, script = _flip_step(tmp_path, "multi_to_single", "new_empty")
        name = value_table_name(P, "PlanId")
        batches = _batches(script)
        lookup_fk = f"ALTER TABLE {P} ADD CONSTRAINT {coded_foreign_key_name(P, 'PlanId', MSSQL)} FOREIGN KEY"
        assert _first(batches, f"sp_rename '[dbo].[{name}]'") < _first(batches, f"ALTER TABLE [dbo].[{P}] ADD") \
            < _first(batches, lookup_fk)

    def test_copy_aborts_on_any_value_row_in_the_current_or_history_table_then_drops_the_table(
            self, tmp_path):
        _, script = _flip_step(tmp_path, "multi_to_single", "copy")
        name = value_table_name(P, "PlanId")
        pre = _batches(script)[2]
        assert f"SELECT @n = COUNT(*) FROM [dbo].[{name}] WITH (TABLOCKX, HOLDLOCK);" in pre  # the value table, not P
        assert f"[dbo].[{P}] WITH (TABLOCKX" not in pre
        for scope, table in (("current", name), ("history", f"{name}History")):
            assert f"SELECT @n = COUNT(*) FROM [dbo].[{table}] WHERE 1 = 1;" in pre
            assert f"pre-check flip-copy failed: {name}.PlanId ({scope}): " in pre
        assert _vt_renames(script, name) == [] and "_pre_" not in script
        batches = [b[len(PREFIX) + 1:] for b in _batches(script)[2:]]
        off_text = f"ALTER TABLE [dbo].[{name}] SET (SYSTEM_VERSIONING = OFF);"
        off = next(i for i, b in enumerate(batches) if b == off_text)
        assert batches[off + 1] == f"DROP TABLE [dbo].[{name}];\nDROP TABLE [dbo].[{name}History];"
        assert f"ALTER TABLE [dbo].[{P}] ADD" in script
        assert not [a for a in _added_constraints(script) if a[0] == name]

    def test_a_not_null_single_column_asks_for_a_backfills_entry_at_validation(self, tmp_path):
        with pytest.raises(DecisionsError) as raised:
            _flip_step(tmp_path, "multi_to_single", "new_empty", allow="No")
        assert (f"missing decision: add a backfills entry for {P}.PlanId "
                f"(NOT NULL; the multi -> single flip adds the column empty)") in raised.value.problems


class TestFlipUnderRenamedParent:
    def test_single_to_multi_sets_the_column_aside_in_the_renamed_table_and_creates_the_new_value_table(
            self, tmp_path):
        _, script = _flip_step(tmp_path, "single_to_multi", "new_empty", parent_renamed=True)
        new = value_table_name(R, "PlanId")
        assert f"EXEC @rc = sp_rename '[dbo].[{P}]', '{R}';" in script
        assert f"EXEC @rc = sp_rename '[dbo].[{R}].[PlanId]', 'PlanId_pre_{STEM}', N'COLUMN';" in script
        assert list(_create_blocks(script)) == [new]
        batches = _batches(script)
        assert _first(batches, f"EXEC @rc = sp_rename '[dbo].[{P}]'") < _first(batches, f"sp_rename '[dbo].[{R}].[PlanId]'")
        guard = _batches(script)[1]
        assert f"('{P}', 'PlanId'," in guard and f"('{R}'," not in guard  # the from-schema names

    def test_single_to_multi_copy_reads_the_old_table_name_before_the_rename(self, tmp_path):
        _, script = _flip_step(tmp_path, "single_to_multi", "copy", parent_renamed=True)
        pre = _batches(script)[2]
        assert f"FROM [dbo].[{P}] WHERE [PlanId] IS NOT NULL;" in pre and f"FROM [dbo].[{P}History] WHERE" in pre
        assert f"ALTER TABLE [dbo].[{R}] DROP COLUMN [PlanId];" in script

    def test_multi_to_single_renames_the_value_table_straight_to_the_set_aside_name_of_the_new_parent(
            self, tmp_path):
        _, script = _flip_step(tmp_path, "multi_to_single", "new_empty", parent_renamed=True)
        old = value_table_name(P, "PlanId")
        aside = f"{value_table_name(R, 'PlanId')}_pre_{STEM}"
        assert _vt_renames(script, old) == [
            (old, aside, None), (f"{old}History", f"{aside}History", None), (f"PK_{old}", f"PK_{aside}", "OBJECT")]
        assert (f"{aside}.{P}Id", f"{R}Id", "COLUMN") in _renames(script)
        assert (aside, parent_foreign_key_name(aside, R, MSSQL), R) in set(_added_constraints(script))
        assert (old, parent_foreign_key_name(old, P, MSSQL)) in set(_dropped_constraints(script))
        assert (old, coded_foreign_key_name(old, "PlanId", MSSQL)) in set(_dropped_constraints(script))

    def test_multi_to_single_copy_drops_the_value_table_under_its_old_name(self, tmp_path):
        _, script = _flip_step(tmp_path, "multi_to_single", "copy", parent_renamed=True)
        old = value_table_name(P, "PlanId")
        assert _vt_renames(script, old) == []
        assert f"DROP TABLE [dbo].[{old}];" in script and f"[dbo].[{old}] WITH (TABLOCKX" in _batches(script)[2]
        assert f"ALTER TABLE [dbo].[{R}] ADD" in script


class TestFlipDriftExclusion:
    """A flip is not a drift (#279 W3-N4): the ``old_col.multi != col.multi`` exclusion of ``_drift`` is pinned."""

    @pytest.mark.parametrize("direction", ["single_to_multi", "multi_to_single"])
    def test_the_flipped_column_gets_no_drift_warning_and_the_other_coded_column_does(self, tmp_path, direction):
        _, script = _flip_step(tmp_path, direction, "new_empty")
        # _stored reads the old location: the column of the parent, or the value table of the multi column
        for spelling in (f"{P}.PlanId", f"{value_table_name(P, 'PlanId')}.PlanId"):
            assert f"warning drift: {spelling} " not in script, spelling
        for scope in ("current", "history"):
            assert f"warning drift: {P}.KindId ({scope}): " in script


# a placeholder-only list is plain text with an Id suffix; the same attribute with real values and the flag is multi
PLACEHOLDER = ("Reference System(s) for Values: SYNTHETIC_ICD",)


def _toggle_step(tmp_path, direction: str, decision: str, *, allow: str = "No", new_file: str = "SYN_NEW.json",
                 backfills: list[dict] | None = None):
    """
    A same-name toggle of ``PlanId``: ``plain_to_multi`` or ``multi_to_plain`` (``allow``: the plain nulls).

    ``backfills`` are the entries of a NOT NULL multi -> plain toggle (``allow="No"``).
    """
    plain = _table(P, 1, _attribute(P, "Plan", 1, PLACEHOLDER, allow=allow), _attribute(P, "Kind", 2, LIST))
    multi = _table(P, 1, _attribute(P, "Plan", 1, LIST, multi=True), _attribute(P, "Kind", 2, LIST))
    old, new = ([plain], [multi]) if direction == "plain_to_multi" else ([multi], [plain])
    return _run(tmp_path, old, new, new_file=new_file,
                toggles=[_entry(table=P, **{"from": "PlanId", "to": "PlanId", "decision": decision})],
                backfills=backfills or [])


class TestSameNameToggle:
    def test_plain_to_multi_with_new_empty_sets_the_old_column_aside_as_a_flip_does(
            self, tmp_path):
        validated, script = _toggle_step(tmp_path, "plain_to_multi", "new_empty")
        name = value_table_name(P, "PlanId")
        assert [(t.old, t.new, t.new_multi) for t in validated.diff.toggles] == [("PlanId", "PlanId", True)]
        assert f"EXEC @rc = sp_rename '[dbo].[{P}].[PlanId]', 'PlanId_pre_{STEM}', N'COLUMN';" in script
        assert f"ALTER TABLE [dbo].[{P}] ALTER COLUMN [PlanId_pre_{STEM}] " in script  # NOT NULL plain: now nullable
        assert list(_create_blocks(script)) == [name]
        assert "DROP COLUMN" not in script
        added = {(t, c) for t, c, _ in _added_constraints(script)}
        assert {(name, parent_foreign_key_name(name, P, MSSQL)),
                (name, coded_foreign_key_name(name, "PlanId", MSSQL))} <= added

    def test_multi_to_plain_with_new_empty_sets_the_value_table_aside(self, tmp_path):
        validated, script = _toggle_step(tmp_path, "multi_to_plain", "new_empty", allow="Yes")
        name = value_table_name(P, "PlanId")
        aside = f"{name}_pre_{STEM}"
        assert [(t.old_multi, t.new_multi) for t in validated.diff.toggles] == [(True, False)]
        assert _vt_renames(script, name)[0] == (name, aside, None)
        assert (aside, parent_foreign_key_name(aside, P, MSSQL), P) in set(_added_constraints(script))

    @pytest.mark.parametrize(("direction", "side"), [("plain_to_multi", "new"), ("multi_to_plain", "old")])
    def test_copy_with_a_multi_side_is_refused_at_validation(self, tmp_path, direction, side):
        with pytest.raises(DecisionsError) as raised:
            _toggle_step(tmp_path, direction, "copy")
        assert (f"copy toggle {P}.PlanId -> PlanId is refused: its {side} side is multi (value-table storage) and a "
                f"copy would write data; use new_empty") in str(raised.value)

    def test_multi_to_plain_onto_a_not_null_column_asks_for_a_backfills_entry_at_validation(self, tmp_path):
        with pytest.raises(DecisionsError) as raised:
            _toggle_step(tmp_path, "multi_to_plain", "new_empty", allow="No")
        assert (f"missing decision: add a backfills entry for {P}.PlanId "
                f"(NOT NULL; the multi -> plain toggle adds the column empty)") in raised.value.problems


# ---------------------------------------------------------------- a NOT NULL single target backfilled (#278)


def _target(validated: ValidatedDecisions, table: str, column: str = "PlanId") -> ColumnDef:
    return next(c for c in validated.new.tables[table].columns if c.name == column)


def _backfill_code(validated: ValidatedDecisions, table: str, value: str) -> str:
    """The code the script stores for the named value of ``table.PlanId``, from the target's own value list."""
    (code,) = value_codes(_target(validated, table), value)
    return code


def _default_names(script: str, table: str, column: str = "PlanId") -> list[str]:
    """The ``DF_mig_<n>`` names the script gives ``table.column``: the ADD ... WITH VALUES or an ADD CONSTRAINT."""
    pattern = (rf"^ALTER TABLE \[dbo\]\.\[{table}\] (?:ADD \[{column}\] \S+ NOT NULL CONSTRAINT|ADD CONSTRAINT) "
               rf"(DF_mig_\d+) DEFAULT")
    return re.findall(pattern, script, re.M)


def _with_target_default(validated: ValidatedDecisions, table: str, default: str) -> ValidatedDecisions:
    """The same validated step with a fresh-build DEFAULT on ``table.PlanId`` (no synthetic attribute has one)."""
    columns = tuple(dataclasses.replace(c, default=default) if c.name == "PlanId" else c
                    for c in validated.new.tables[table].columns)
    tables = {**validated.new.tables, table: dataclasses.replace(validated.new.tables[table], columns=columns)}
    return ValidatedDecisions(validated.decisions, validated.old, dataclasses.replace(validated.new, tables=tables),
                              validated.diff)


def _script_of(tmp_path: Path, validated: ValidatedDecisions) -> str:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return migration_script(validated, canonical_build_flags(), schemas_dir=tmp_path)


def _without_backfills(validated: ValidatedDecisions) -> ValidatedDecisions:
    """As ``tests/test_migration_script.py`` rebuilds one: the entries gone, validation bypassed."""
    patched = copy.deepcopy(validated.decisions)
    patched["backfills"] = []
    return ValidatedDecisions(patched, validated.old, validated.new, validated.diff)


class TestBackfillOfANotNullFlip:
    def test_new_empty_sets_the_value_table_aside_and_adds_the_column_with_the_code_of_the_named_value(
            self, tmp_path):
        value = "Not Specified"
        validated, script = _flip_step(tmp_path, "multi_to_single", "new_empty", allow="No",
                                       backfills=[_entry(table=P, column="PlanId", value=value)])
        name = value_table_name(P, "PlanId")
        aside = f"{name}_pre_{STEM}"
        code = _backfill_code(validated, P, value)
        assert code != value  # the code is stored, not the name
        (df,) = _default_names(script, P)
        assert (f"ALTER TABLE [dbo].[{P}] ADD [PlanId] varchar(32) NOT NULL CONSTRAINT {df} DEFAULT '{code}' "
                f"WITH VALUES;") in script.splitlines()
        assert f"ALTER TABLE [dbo].[{P}] DROP CONSTRAINT {df};" in script.splitlines()  # the fresh build has none
        assert _vt_renames(script, name)[0] == (name, aside, None)  # the old codes stay in <VT>_pre_<stem>
        assert "DROP TABLE" not in script and script.isascii()

    def test_the_column_is_added_after_the_value_table_is_set_aside(self, tmp_path):
        _, script = _flip_step(tmp_path, "multi_to_single", "new_empty", allow="No",
                               backfills=[_entry(table=P, column="PlanId", value="Not Specified")])
        batches = _batches(script)
        name = value_table_name(P, "PlanId")
        lookup_fk = f"ALTER TABLE {P} ADD CONSTRAINT {coded_foreign_key_name(P, 'PlanId', MSSQL)} FOREIGN KEY"
        assert _first(batches, f"sp_rename '[dbo].[{name}]'") < _first(batches, f"ALTER TABLE [dbo].[{P}] ADD") \
            < _first(batches, lookup_fk)

    def test_copy_keeps_its_pre_check_and_adds_the_column_the_same_way(self, tmp_path):
        value = "Other"
        validated, script = _flip_step(tmp_path, "multi_to_single", "copy", allow="No",
                                       backfills=[_entry(table=P, column="PlanId", value=value)])
        name = value_table_name(P, "PlanId")
        code = _backfill_code(validated, P, value)
        pre = _batches(script)[2]
        for scope, table in (("current", name), ("history", f"{name}History")):
            assert f"SELECT @n = COUNT(*) FROM [dbo].[{table}] WHERE 1 = 1;" in pre
            assert f"pre-check flip-copy failed: {name}.PlanId ({scope}): " in pre
        (df,) = _default_names(script, P)
        assert (f"ALTER TABLE [dbo].[{P}] ADD [PlanId] varchar(32) NOT NULL CONSTRAINT {df} DEFAULT '{code}' "
                f"WITH VALUES;") in script.splitlines()
        assert f"DROP TABLE [dbo].[{name}];" in script and "_pre_" not in script

    def test_a_fresh_build_default_equal_to_the_backfill_is_added_unnamed(self, tmp_path):
        value = "Not Specified"
        validated, _ = _flip_step(tmp_path, "multi_to_single", "new_empty", allow="No",
                                  backfills=[_entry(table=P, column="PlanId", value=value)])
        code = _backfill_code(validated, P, value)
        script = _script_of(tmp_path, _with_target_default(validated, P, f"'{code}'"))
        assert f"ALTER TABLE [dbo].[{P}] ADD [PlanId] varchar(32) NOT NULL DEFAULT '{code}' WITH VALUES;" \
            in script.splitlines()
        assert _default_names(script, P) == [] and "DF_mig_" not in script  # #284: no DF_mig_ outlives the step

    def test_a_different_fresh_build_default_replaces_the_temporary_one(self, tmp_path):
        validated, _ = _flip_step(tmp_path, "multi_to_single", "new_empty", allow="No",
                                  backfills=[_entry(table=P, column="PlanId", value="Not Specified")])
        script = _script_of(tmp_path, _with_target_default(validated, P, "'FAKE_default'"))
        (temporary,) = _default_names(script, P)
        assert f"ALTER TABLE [dbo].[{P}] DROP CONSTRAINT {temporary};" in script.splitlines()
        assert f"ALTER TABLE [dbo].[{P}] ADD DEFAULT 'FAKE_default' FOR [PlanId];" in script.splitlines()

    @pytest.mark.parametrize("decision", ["new_empty", "copy"])
    def test_nullable_true_adds_the_column_null_without_values_and_without_a_default(self, tmp_path, decision):
        validated, script = _flip_step(tmp_path, "multi_to_single", decision, allow="No", values=("Yes", "No"),
                                       backfills=[_entry(table=P, column="PlanId", nullable=True)])
        assert not _target(validated, P).nullable  # the target is NOT NULL in the schema; the entry relaxes the add
        assert f"ALTER TABLE [dbo].[{P}] ADD [PlanId] varchar(32) NULL;" in script.splitlines()
        assert "WITH VALUES" not in script and "DF_mig_" not in script

    def test_nullable_true_restores_the_fresh_build_default_when_the_target_has_one(self, tmp_path):
        validated, _ = _flip_step(tmp_path, "multi_to_single", "new_empty", allow="No", values=("Yes", "No"),
                                  backfills=[_entry(table=P, column="PlanId", nullable=True)])
        script = _script_of(tmp_path, _with_target_default(validated, P, "'FAKE_default'"))
        assert f"ALTER TABLE [dbo].[{P}] ADD [PlanId] varchar(32) NULL;" in script.splitlines()
        assert f"ALTER TABLE [dbo].[{P}] ADD DEFAULT 'FAKE_default' FOR [PlanId];" in script.splitlines()
        assert "WITH VALUES" not in script and "DF_mig_" not in script

    @pytest.mark.parametrize("decision", ["new_empty", "copy"])
    def test_generation_without_the_entry_fails_closed(self, tmp_path, decision):
        validated, _ = _flip_step(tmp_path, "multi_to_single", decision, allow="No",
                                  backfills=[_entry(table=P, column="PlanId", value="Not Specified")])
        with pytest.raises(MigrationScriptError) as raised:
            _script_of(tmp_path, _without_backfills(validated))
        assert str(raised.value) == f"NOT NULL column {P}.PlanId is added without a backfill value"


class TestBackfillOfANotNullFlipUnderARenamedParent:
    def test_the_entry_is_keyed_by_the_new_table_name_and_the_column_is_added_after_the_rename(self, tmp_path):
        value = "Not Specified"
        with pytest.raises(DecisionsError) as raised:  # keyed by the old name: not the new table's column
            _flip_step(tmp_path, "multi_to_single", "new_empty", parent_renamed=True, allow="No",
                       backfills=[_entry(table=P, column="PlanId", value=value)])
        assert (f"missing decision: add a backfills entry for {R}.PlanId "
                f"(NOT NULL; the multi -> single flip adds the column empty)") in raised.value.problems
        validated, script = _flip_step(tmp_path, "multi_to_single", "new_empty", parent_renamed=True, allow="No",
                                       backfills=[_entry(table=R, column="PlanId", value=value)])
        code = _backfill_code(validated, R, value)
        (df,) = _default_names(script, R)
        add = (f"ALTER TABLE [dbo].[{R}] ADD [PlanId] varchar(32) NOT NULL CONSTRAINT {df} DEFAULT '{code}' "
               f"WITH VALUES;")
        assert add in script.splitlines()
        batches = _batches(script)
        assert _first(batches, f"EXEC @rc = sp_rename '[dbo].[{P}]', '{R}';") < _first(batches, add)


class TestBackfillOfANotNullToggle:
    def test_multi_to_plain_adds_the_column_with_the_plain_value_literal(self, tmp_path):
        validated, script = _toggle_step(tmp_path, "multi_to_plain", "new_empty", allow="No",
                                         backfills=[_entry(table=P, column="PlanId", value="SYNTHETIC_filler")])
        name = value_table_name(P, "PlanId")
        assert not _target(validated, P).coded
        (df,) = _default_names(script, P)
        assert (f"ALTER TABLE [dbo].[{P}] ADD [PlanId] varchar(max) NOT NULL CONSTRAINT {df} DEFAULT "
                f"'SYNTHETIC_filler' WITH VALUES;") in script.splitlines()
        assert f"ALTER TABLE [dbo].[{P}] DROP CONSTRAINT {df};" in script.splitlines()
        assert _vt_renames(script, name)[0] == (name, f"{name}_pre_{STEM}", None)

    def test_generation_without_the_entry_fails_closed(self, tmp_path):
        validated, _ = _toggle_step(tmp_path, "multi_to_plain", "new_empty", allow="No",
                                    backfills=[_entry(table=P, column="PlanId", value="SYNTHETIC_filler")])
        with pytest.raises(MigrationScriptError) as raised:
            _script_of(tmp_path, _without_backfills(validated))
        assert str(raised.value) == f"NOT NULL column {P}.PlanId is added without a backfill value"


class TestNameRefusals:
    def _kept(self, tmp_path, added: str):
        """A step that keeps the value table of P.PlanId and adds a table named ``added``."""
        old = [_plan_value_table(P)]
        new = [_table(P, 1, _attribute(P, "Kind", 2, LIST)), _table(added, 5, _attribute(added, "Note", 6))]
        return _run(tmp_path, old, new, removals=[_removal(P, "PlanId", "keep")])

    def test_a_kept_value_table_named_like_an_added_table_is_refused(self, tmp_path):
        with pytest.raises(MigrationScriptError, match=rf"kept value table {value_table_name(P, 'PlanId')} .* added "
                                                       rf"table {value_table_name(P, 'PlanId')}"):
            self._kept(tmp_path, value_table_name(P, "PlanId"))

    def test_a_kept_value_tables_history_pk_or_parent_fk_named_like_an_added_table_is_refused(
            self, tmp_path):
        name = value_table_name(P, "PlanId")
        for clash in (f"{name}History", f"PK_{name}", parent_foreign_key_name(name, P, MSSQL)):
            with pytest.raises(MigrationScriptError, match=re.escape(clash.lower())):
                self._kept(tmp_path, clash)

    def test_the_comparison_ignores_case(self, tmp_path):
        with pytest.raises(MigrationScriptError, match="same object name"):
            self._kept(tmp_path, value_table_name(P, "PlanId").lower())

    def test_a_kept_value_table_of_a_kept_whole_table_is_checked_too(self, tmp_path):
        old = [_plan_value_table(P), _table(Q, 2, _attribute(Q, "Other", 9, LIST))]
        new = [_table(Q, 2, _attribute(Q, "Other", 9, LIST)), _table(value_table_name(P, "PlanId"), 5)]
        with pytest.raises(MigrationScriptError, match=r"kept value table SYNTHETICP_Plan "):
            _run(tmp_path, old, new, removals=[_removal(P, None, "keep")])

    def test_a_set_aside_value_table_named_like_an_added_table_is_refused(self, tmp_path):
        aside = f"{value_table_name(P, 'PlanId')}_pre_{STEM}"
        for clash in (aside, f"{aside}History", f"PK_{aside}", parent_foreign_key_name(aside, P, MSSQL)):
            old = [_plan_value_table(P)]
            new = [_table(P, 1, _attribute(P, "Plan", 1, LIST), _attribute(P, "Kind", 2, LIST)),
                   _table(clash, 5, _attribute(clash, "Note", 6))]
            pattern = rf"set-aside value table {aside} .*{re.escape(clash.lower())}"
            with pytest.raises(MigrationScriptError, match=pattern):
                _run(tmp_path, old, new, flips=[_entry(table=P, column="PlanId", decision="new_empty")])

    def test_a_set_aside_value_table_name_over_128_characters_is_refused_naming_the_object(
            self, tmp_path):
        base = len(value_table_name(P, "PlanId")) + len("_pre_")
        # the table fits in 128 characters; its history table (7 more) does not
        fits = "S" * (128 - base)
        with pytest.raises(MigrationScriptError, match=rf"set-aside history table name for {P}\.PlanId exceeds 128"):
            _flip_step(tmp_path, "multi_to_single", "new_empty", new_file=f"{fits}.json", allow="Yes")
        over = "S" * (129 - base)
        with pytest.raises(MigrationScriptError, match=rf"set-aside table name for {P}\.PlanId exceeds 128"):
            _flip_step(tmp_path, "multi_to_single", "new_empty", new_file=f"{over}.json")
        # the same step with a short stem is fine
        assert "sp_rename" in _flip_step(tmp_path, "multi_to_single", "new_empty")[1]

    def _kept_under_renamed_parent(self, tmp_path, parent_length: int):
        """A step that renames P to a parent of ``parent_length`` characters and keeps P's value table."""
        renamed = R.ljust(parent_length, "X")
        old = [_plan_value_table(P)]
        new = [_table(renamed, 1, _attribute(renamed, "Kind", 2, LIST))]
        result = _run(tmp_path, old, new, tables=[_entry(**{"from": P, "to": renamed, "decision": "rename"})],
                      removals=[_removal(renamed, "PlanId", "keep")])
        return renamed, result

    @staticmethod
    def _lengths(parent: str) -> dict[str, int]:
        """The length of each object a kept value table gets under the renamed parent, by the kind the message names."""
        table = value_table_name(parent, "PlanId")
        names = {"table": table, "history table": f"{table}History",
                 "primary key": value_table_primary_key_name(table, MSSQL),
                 "foreign key": parent_foreign_key_name(table, parent, MSSQL)}
        return {what: len(name) for what, name in names.items()}

    def test_a_kept_value_table_under_a_renamed_parent_with_an_over_long_table_name_is_refused(self, tmp_path):
        parent = R.ljust(124, "X")
        lengths = self._lengths(parent)
        assert lengths["table"] == 129 and lengths["history table"] > 128  # the table is the first over-long object
        with pytest.raises(MigrationScriptError, match=rf"kept table name for {parent}\.PlanId exceeds 128 char"):
            self._kept_under_renamed_parent(tmp_path, 124)

    def test_a_kept_value_table_under_a_renamed_parent_with_an_over_long_history_name_is_refused(self, tmp_path):
        parent = R.ljust(120, "X")
        lengths = self._lengths(parent)
        assert lengths["table"] <= 128 < lengths["history table"]  # the history table is the first over-long object
        assert lengths["primary key"] <= 128 < lengths["foreign key"]  # later objects are over-long too
        with pytest.raises(MigrationScriptError, match=rf"kept history table name for {parent}\.PlanId exceeds 128"):
            self._kept_under_renamed_parent(tmp_path, 120)

    def test_the_primary_key_is_never_the_first_over_long_object(self):
        # PK_<table> is 4 characters shorter than <table>History, so the history table is over-long no later than it
        for length in range(40, 130):
            lengths = self._lengths(R.ljust(length, "X"))
            assert lengths["primary key"] < lengths["history table"]
            if lengths["primary key"] > 128:
                assert lengths["history table"] > 128

    def test_a_kept_value_table_under_a_renamed_parent_with_an_over_long_foreign_key_name_is_refused(self, tmp_path):
        parent = R.ljust(60, "X")
        lengths = self._lengths(parent)
        assert max(lengths["table"], lengths["history table"], lengths["primary key"]) <= 128 < lengths["foreign key"]
        with pytest.raises(MigrationScriptError, match=rf"kept foreign key name for {parent}\.PlanId exceeds 128"):
            self._kept_under_renamed_parent(tmp_path, 60)

    def test_the_longest_kept_value_table_names_that_fit_are_not_refused(self, tmp_path):
        parent = R.ljust(59, "X")
        assert max(self._lengths(parent).values()) == 127
        renamed, (_, script) = self._kept_under_renamed_parent(tmp_path, 59)
        assert parent_foreign_key_name(value_table_name(renamed, "PlanId"), renamed, MSSQL) in script

    def test_a_non_kept_renamed_value_table_is_not_checked_for_length(self, tmp_path):
        # it takes the names of the to-schema, as a fresh build does (spec M1): the same names, no 128 check
        parent = R.ljust(60, "X")
        old = [_plan_value_table(P)]
        new = [_plan_value_table(parent)]
        _, script = _run(tmp_path, old, new, tables=[_entry(**{"from": P, "to": parent, "decision": "rename"})])
        assert (value_table_name(P, "PlanId"), value_table_name(parent, "PlanId"), None) in _renames(script)

    def test_a_set_aside_message_still_names_the_old_parent(self, tmp_path):
        base = len(value_table_name(P, "PlanId")) + len("_pre_")
        over = "S" * (129 - base)
        with pytest.raises(MigrationScriptError, match=rf"set-aside table name for {P}\.PlanId exceeds 128"):
            _flip_step(tmp_path, "multi_to_single", "new_empty", new_file=f"{over}.json")

    def test_a_set_aside_value_table_needs_a_to_stem_of_letters_digits_and_underscores(
            self, tmp_path):
        # the set-aside parent FK is written unquoted, so a space or a hyphen in the stem would break the FK batch
        for stem in ("O3 2027", "O3-2027"):
            with pytest.raises(MigrationScriptError,
                               match=rf"cannot set aside the value table of {P}\.PlanId: the to-schema file name stem"):
                _flip_step(tmp_path, "multi_to_single", "new_empty", new_file=f"{stem}.json")

    def test_a_set_aside_column_name_over_128_characters_is_refused_for_a_single_to_multi_flip(
            self, tmp_path):
        stem = "S" * (129 - len("PlanId_pre_"))
        with pytest.raises(MigrationScriptError, match=r"aside column name for SYNTHETICP\.PlanId exceeds 128"):
            _flip_step(tmp_path, "single_to_multi", "new_empty", new_file=f"{stem}.json")

    def test_a_table_renamed_to_the_name_of_a_kept_value_table_is_refused(self, tmp_path):
        kept = value_table_name(Q, "PlanId")
        old = [_plan_value_table(Q, 2), _table(P, 1, _attribute(P, "Mode", 7, LIST))]
        new = [_table(Q, 2, _attribute(Q, "Kind", 2, LIST)), _table(kept, 1, _attribute("X", "Mode", 7, LIST))]
        with pytest.raises(MigrationScriptError, match=rf"kept value table {kept} .*renamed table {kept}"):
            _run(tmp_path, old, new, tables=[_entry(**{"from": P, "to": kept, "decision": "rename"})],
                 removals=[_removal(Q, "PlanId", "keep")])

    def test_the_real_step_has_no_collision(self):
        _real()  # raises on any kept or set-aside name that an added object shares


# ---------------------------------------------------------------- rename-target collisions (#272 M2)

X = "SYNTHETICX"  # a table that a step renames


def _plain_table(table: str, n: int) -> dict:
    """A table with one text column ``Note`` whatever the table name (a name with ``_`` would change the column)."""
    return _table(table, n, _attribute(f"T{n}", "Note", n + 20))


def _renamed(tmp_path: Path, old: list[dict], new: list[dict], *pairs: tuple[str, str], **sections):
    """A step that renames each ``(from, to)`` table pair."""
    entries = [_entry(**{"from": a, "to": b, "decision": "rename"}) for a, b in pairs]
    return _run(tmp_path, old, new, tables=entries, **sections)


SAME = "would have the same object name"
GONE = "SyntheticGone"  # a table a step drops (renamed targets use its upper-case spelling)


def _vt_p() -> dict:
    return _table(P, 1, _attribute(P, "Plan", 1, LIST, multi=True), _attribute(P, "Kind", 2, LIST))


def _owned_cases() -> list:
    return [pytest.param(kind, name, id=f"{kind}-{name}") for kind, name in mssql_script._owned_object_names()]


class TestRenameTargetCollisions:
    """A rename target equal, ignoring case, to an object present when the renames start is refused (#272 M2)."""

    def test_a_target_equal_to_a_table_the_step_later_drops_is_refused(self, tmp_path):
        # SQL Server compares names ignoring case: SyntheticGone is still there when the rename batch runs
        old = [_plain_table(X, 1), _plain_table(GONE, 2)]
        new = [_plain_table(GONE.upper(), 1)]
        pattern = rf"renamed table {GONE.upper()} and existing table {GONE} {SAME}"
        with pytest.raises(MigrationScriptError, match=pattern):
            _renamed(tmp_path, old, new, (X, GONE.upper()), removals=[_removal(GONE, None, "drop")])

    def test_the_history_table_of_a_renamed_table_is_compared_too(self, tmp_path):
        old = [_plain_table(X, 1), _plain_table("SYNTHETICYHistory", 2)]
        new = [_plain_table("SyntheticY", 1)]  # X -> SyntheticY: its history table SyntheticYHistory is taken
        pattern = rf"history table of renamed table SyntheticY and existing table SYNTHETICYHistory {SAME}"
        with pytest.raises(MigrationScriptError, match=pattern):
            _renamed(tmp_path, old, new, (X, "SyntheticY"), removals=[_removal("SYNTHETICYHistory", None, "drop")])

    @pytest.mark.parametrize("make", [
        pytest.param(lambda name: f"{name}History", id="history table"),
        pytest.param(lambda name: f"PK_{name}", id="primary key"),
        pytest.param(lambda name: name, id="table"),
        pytest.param(lambda name: f"{name}History".lower(), id="history table, case variant"),
    ])
    def test_a_target_equal_to_an_unchanged_value_tables_object_is_refused(self, tmp_path, make):
        vt = value_table_name(Q, "OtherId")
        target = make(vt)
        old = [_plain_table(X, 1), _table(Q, 2, _attribute(Q, "Other", 9, LIST, multi=True))]
        new = [_plain_table(target, 1), _table(Q, 2, _attribute(Q, "Other", 9, LIST, multi=True))]
        with pytest.raises(MigrationScriptError, match=rf"renamed table {target} and existing .*{vt}.* {SAME}"):
            _renamed(tmp_path, old, new, (X, target))

    def test_a_target_equal_to_a_foreign_key_that_stays_is_refused_and_one_that_is_dropped_is_not(self, tmp_path):
        # Q is unchanged: its coded FK stays; P is renamed: its coded FK is dropped before the renames
        stays, dropped = coded_foreign_key_name(Q, "KindId", MSSQL), coded_foreign_key_name(P, "KindId", MSSQL)
        old = [_vt_p(), _table(Q, 2, _attribute(Q, "Kind", 3, LIST)), _plain_table(X, 4)]
        step = lambda target: (  # noqa: E731
            old, [_table(R, 1, _attribute(R, "Plan", 1, LIST, multi=True), _attribute(R, "Kind", 2, LIST)),
                  _table(Q, 2, _attribute(Q, "Kind", 3, LIST)), _plain_table(target, 4)])
        validated, script = _renamed(tmp_path, *step(f"{X}_ok"), (P, R), (X, f"{X}_ok"))
        assert stays in {fk.name for fk in validated.old.tables[Q].foreign_keys}
        assert dropped in {fk.name for fk in validated.old.tables[P].foreign_keys}
        assert (Q, stays) not in _dropped_constraints(script) and (P, dropped) in _dropped_constraints(script)
        pattern = rf"renamed table {stays} and existing foreign key {stays} {SAME}"
        with pytest.raises(MigrationScriptError, match=pattern):
            _renamed(tmp_path, *step(stays), (P, R), (X, stays))
        _, script = _renamed(tmp_path, *step(dropped), (P, R), (X, dropped))  # gone before the renames: no clash
        assert (X, dropped, None) in [(a, b, c) for a, b, c in _renames(script)]

    def test_a_target_equal_to_another_renamed_objects_old_name_is_refused(self, tmp_path):
        # P is renamed and its value table P_Plan follows it; X is renamed to P_Plan, the value table's old name
        old_vt = value_table_name(P, "PlanId")
        old = [_vt_p(), _plain_table(X, 4)]
        new = [_table(R, 1, _attribute(R, "Plan", 1, LIST, multi=True), _attribute(R, "Kind", 2, LIST)),
               _plain_table(old_vt, 4)]
        pattern = rf"renamed table {old_vt} and existing value table {old_vt} {SAME}"
        with pytest.raises(MigrationScriptError, match=pattern):
            _renamed(tmp_path, old, new, (P, R), (X, old_vt))

    def test_a_renamed_value_tables_target_equal_to_an_existing_table_is_refused(self, tmp_path):
        # P is renamed to R: its value table is renamed to R_Plan, which a table the step drops spells in upper case
        target = value_table_name(R, "PlanId")
        old = [_vt_p(), _plain_table(target.upper(), 4)]
        new = [_table(R, 1, _attribute(R, "Plan", 1, LIST, multi=True), _attribute(R, "Kind", 2, LIST))]
        pattern = rf"renamed value table {target} and existing table {target.upper()} {SAME}"
        with pytest.raises(MigrationScriptError, match=pattern):
            _renamed(tmp_path, old, new, (P, R), removals=[_removal(target.upper(), None, "drop")])

    def test_a_set_aside_or_kept_value_tables_targets_are_compared_too(self, tmp_path):
        # a flip sets P_Plan aside as P_Plan_pre_SYN_NEW; a table the step drops already spells that in upper case
        aside = f"{value_table_name(P, 'PlanId')}_pre_{STEM}"
        old = [_vt_p(), _plain_table(aside.upper(), 4)]
        new = [_table(P, 1, _attribute(P, "Plan", 1, LIST), _attribute(P, "Kind", 2, LIST))]
        pattern = rf"set-aside value table {aside} and existing table {aside.upper()} {SAME}"
        with pytest.raises(MigrationScriptError, match=pattern):
            _run(tmp_path, old, new, flips=[_entry(table=P, column="PlanId", decision="new_empty")],
                 removals=[_removal(aside.upper(), None, "drop")])

    @pytest.mark.parametrize(("kind", "name"), _owned_cases())
    def test_a_target_equal_to_an_owned_object_is_refused_whatever_the_build_flags(self, tmp_path, kind, name):
        target = name.upper()
        assert target != name
        old, new = [_plain_table(X, 1)], [_plain_table(target, 1)]
        with pytest.raises(MigrationScriptError, match=rf"renamed table {target} and py_o3 {kind} {name} {SAME}"):
            _renamed(tmp_path, old, new, (X, target))  # no include_patient_hash flag, yet PatientIdentifierHash counts

    def test_two_targets_equal_to_each_other_are_refused(self, tmp_path):
        old = [_plain_table(X, 1), _plain_table("SYNTHETICY", 2)]
        new = [_plain_table("SyntheticZ", 1), _plain_table("SYNTHETICZ", 2)]
        pattern = rf"renamed table SYNTHETICZ and renamed table SyntheticZ {SAME}"
        with pytest.raises(MigrationScriptError, match=pattern):
            _renamed(tmp_path, old, new, (X, "SyntheticZ"), ("SYNTHETICY", "SYNTHETICZ"))

    @pytest.mark.parametrize(("kind", "make"), [
        pytest.param("history table of ", lambda name: f"{name}History", id="history table"),
        pytest.param("primary key of ", lambda name: f"PK_{name}", id="primary key"),
    ])
    def test_a_table_target_equal_to_a_renamed_value_tables_other_target_is_refused(self, tmp_path, kind, make):
        new_vt = value_table_name(R, "PlanId")
        target = make(new_vt)
        old = [_vt_p(), _plain_table(X, 4)]
        new = [_table(R, 1, _attribute(R, "Plan", 1, LIST, multi=True), _attribute(R, "Kind", 2, LIST)),
               _plain_table(target, 4)]
        pattern = rf"{kind}renamed value table {new_vt} and renamed table {target} {SAME}"
        with pytest.raises(MigrationScriptError, match=pattern):
            _renamed(tmp_path, old, new, (X, target), (P, R))

    def test_the_first_collision_in_the_fixed_order_is_the_one_reported(self, tmp_path):
        old = [_plain_table(X, 1), _plain_table("SYNTHETICY", 2), _plain_table("SyntheticA", 3),
               _plain_table("SyntheticB", 4)]
        new = [_plain_table("SYNTHETICA", 1), _plain_table("SYNTHETICB", 2)]
        drops = [_removal("SyntheticA", None, "drop"), _removal("SyntheticB", None, "drop")]
        for pairs, first in (([(X, "SYNTHETICA"), ("SYNTHETICY", "SYNTHETICB")], "SYNTHETICA"),
                             ([("SYNTHETICY", "SYNTHETICB"), (X, "SYNTHETICA")], "SYNTHETICB")):
            messages = set()
            for _ in range(2):
                with pytest.raises(MigrationScriptError) as raised:
                    _renamed(tmp_path, old, new, *pairs, removals=drops)
                messages.add(str(raised.value))
            assert len(messages) == 1 and f"renamed table {first} and" in messages.pop()


class TestRenameTargetsThatAreNotCollisions:
    """The steps a conservative check must not refuse (#272 AC6)."""

    def test_a_case_only_table_rename_that_carries_a_value_table(self, tmp_path):
        old = [_table("SyntheticFoo", 1, _attribute("SyntheticFoo", "Plan", 1, LIST, multi=True))]
        new = [_table("SYNTHETICFOO", 1, _attribute("SYNTHETICFOO", "Plan", 1, LIST, multi=True))]
        _, script = _renamed(tmp_path, old, new, ("SyntheticFoo", "SYNTHETICFOO"))
        renames = _renames(script)
        assert ("SyntheticFoo", "SYNTHETICFOO", None) in renames
        assert ("SyntheticFoo_Plan", "SYNTHETICFOO_Plan", None) in renames
        assert ("PK_SyntheticFoo_Plan", "PK_SYNTHETICFOO_Plan", "OBJECT") in renames

    def test_a_parent_rename_whose_value_table_follows_it(self, tmp_path):
        new = [_table(R, 1, _attribute(R, "Plan", 1, LIST, multi=True), _attribute(R, "Kind", 2, LIST))]
        _, script = _renamed(tmp_path, [_vt_p()], new, (P, R))
        old_vt, new_vt = value_table_name(P, "PlanId"), value_table_name(R, "PlanId")
        assert (old_vt, new_vt, None) in _vt_renames(script, old_vt)

    def test_a_kept_value_table_under_a_renamed_parent(self, tmp_path):
        new = [_table(R, 1, _attribute(R, "Kind", 2, LIST))]
        _, script = _renamed(tmp_path, [_vt_p()], new, (P, R), removals=[_removal(R, "PlanId", "keep")])
        old_vt, new_vt = value_table_name(P, "PlanId"), value_table_name(R, "PlanId")
        assert (old_vt, new_vt, None) in _vt_renames(script, old_vt)

    def test_a_table_renamed_to_a_name_no_object_has(self, tmp_path):
        _, script = _renamed(tmp_path, [_plain_table(X, 1)], [_plain_table("SYNTHETICNEW", 1)], (X, "SYNTHETICNEW"))
        assert (X, "SYNTHETICNEW", None) in _renames(script)


TAIL = ("SQL Server object names are schema-wide and compare ignoring case, and the step adds that object after "
        "the renames")


def _added_message(target: str, added: str, name: str) -> str:
    return f"{target} and {added} would have the same object name {name.lower()!r}: {TAIL}"


def _added_refusal(tmp_path: Path, old: list[dict], new: list[dict], *pairs: tuple[str, str], **sections) -> str:
    """The message of the refusal a step raises (the step must raise)."""
    with pytest.raises(MigrationScriptError) as raised:
        _renamed(tmp_path, old, new, *pairs, **sections)
    return str(raised.value)


class TestRenameTargetsVersusAddedObjects:
    """A rename target equal, ignoring case, to an object the step adds after the renames is refused (#279 M2)."""

    def test_a_renamed_table_and_an_added_table_in_another_case(self, tmp_path):
        old = [_plain_table(X, 1)]
        new = [_plain_table("SYNTHETICNEW", 1), _plain_table("SyntheticNew", 2)]
        message = _added_refusal(tmp_path, old, new, (X, "SYNTHETICNEW"))
        assert message == _added_message("renamed table SYNTHETICNEW", "added table SyntheticNew", "syntheticnew")

    def test_the_history_table_of_a_renamed_table_and_an_added_table(self, tmp_path):
        old = [_plain_table(X, 1)]
        new = [_plain_table("SyntheticZ", 1), _plain_table("SYNTHETICZHISTORY", 2)]
        message = _added_refusal(tmp_path, old, new, (X, "SyntheticZ"))
        assert message == _added_message("history table of renamed table SyntheticZ",
                                         "added table SYNTHETICZHISTORY", "syntheticzhistory")

    def test_a_renamed_table_and_the_history_table_of_an_added_table(self, tmp_path):
        old = [_plain_table(X, 1)]
        new = [_plain_table("SYNTHETICNEWHISTORY", 1), _plain_table("SyntheticNew", 2)]
        message = _added_refusal(tmp_path, old, new, (X, "SYNTHETICNEWHISTORY"))
        assert message == _added_message("renamed table SYNTHETICNEWHISTORY",
                                         "history table of added table SyntheticNew", "syntheticnewhistory")

    def test_a_renamed_value_table_and_the_history_table_of_a_created_value_table(self, tmp_path):
        # P is renamed to R: its value table P_XHistory becomes R_XHistory, which is the history table of R_X (new)
        old = [_table(P, 1, _attribute(P, "XHistory", 1, LIST, multi=True))]
        new = [_table(R, 1, _attribute(R, "XHistory", 1, LIST, multi=True), _attribute(R, "X", 2, LIST, multi=True))]
        message = _added_refusal(tmp_path, old, new, (P, R))
        assert message == _added_message(f"renamed value table {R}_XHistory",
                                         f"history table of added value table {R}_X", f"{R}_XHistory")

    def test_a_target_equal_to_the_primary_key_of_a_created_value_table(self, tmp_path):
        created = value_table_name(P, "PlanId")
        target = value_table_primary_key_name(created, MSSQL).lower()
        old = [_table(P, 1, _attribute(P, "Kind", 2, LIST)), _plain_table(X, 3)]
        new = [_table(P, 1, _attribute(P, "Kind", 2, LIST), _attribute(P, "Plan", 1, LIST, multi=True)),
               _plain_table(target, 3)]
        message = _added_refusal(tmp_path, old, new, (X, target))
        assert message == _added_message(f"renamed table {target}", f"primary key of added value table {created}",
                                         target)

    def test_a_target_equal_to_an_added_foreign_key(self, tmp_path):
        fk = coded_foreign_key_name(P, "KindId", MSSQL)
        old = [_table(P, 1, _attribute(P, "Note", 9)), _plain_table(X, 3)]
        grown = _table(P, 1, _attribute(P, "Note", 9), _attribute(P, "Kind", 2, LIST))
        step = lambda target: (old, [grown, _plain_table(target, 3)])  # noqa: E731
        validated, _ = _renamed(tmp_path, *step(f"{X}_ok"), (X, f"{X}_ok"))
        assert fk in {added.name for added in validated.diff.fk_added}
        message = _added_refusal(tmp_path, *step(fk.upper()), (X, fk.upper()))
        assert message == _added_message(f"renamed table {fk.upper()}", f"added foreign key {fk}", fk)

    def test_a_target_equal_to_the_re_added_foreign_key_of_a_touched_kept_table(self, tmp_path):
        # K is kept and references P; P gains a nullable column, so K's FK is dropped and re-added under its old name
        kept = "SYNTHETICK"
        old = [_table(P, 1, _attribute(P, "Note", 9)),
               _ke(kept, "O3_3", [_attribute(kept, "Note", 4)], parents=(P,)), _plain_table(X, 5)]
        step = lambda target: (old, [_table(P, 1, _attribute(P, "Note", 9), _attribute(P, "Extra", 8)),  # noqa: E731
                                     _plain_table(target, 5)])
        removals = [_removal(kept, None, "keep")]
        validated, script = _renamed(tmp_path, *step(f"{X}_ok"), (X, f"{X}_ok"), removals=removals)
        [fk] = [f.name for f in validated.old.tables[kept].foreign_keys]
        assert fk not in {added.name for added in validated.diff.fk_added}  # the diff does not know it
        assert (kept, fk) in _dropped_constraints(script) and fk in {c for _, c, _ in _added_constraints(script)}
        message = _added_refusal(tmp_path, *step(fk.upper()), (X, fk.upper()), removals=removals)
        assert message == _added_message(f"renamed table {fk.upper()}", f"added foreign key {fk}", fk)

    def test_a_table_renamed_to_a_default_constraint_the_step_adds(self, tmp_path):
        extra = _attribute(Q, "Extra", 8, allow="No")
        backfills = [_entry(table=Q, column="Extra", value="SYNTHETIC_x")]
        old = [_plain_table(X, 1), _table(Q, 2, _attribute(Q, "Note", 9))]
        grown = _table(Q, 2, _attribute(Q, "Note", 9), extra)
        step = lambda target: (old, [_plain_table(target, 1), grown])  # noqa: E731
        _, script = _renamed(tmp_path, *step(f"{X}_ok"), (X, f"{X}_ok"), backfills=backfills)
        assert "CONSTRAINT DF_mig_1 DEFAULT" in script
        message = _added_refusal(tmp_path, *step("DF_MIG_1"), (X, "DF_MIG_1"), backfills=backfills)
        assert message == _added_message("renamed table DF_MIG_1", "added default constraint DF_mig_1", "DF_mig_1")

    def test_a_table_renamed_to_the_default_constraint_of_a_backfilled_flip(self, tmp_path):
        # a NOT NULL multi -> single flip adds its column WITH VALUES under DF_mig_1, after the renames (#287 W2-N2)
        old = [_plain_table(X, 1), _table(Q, 2, _attribute(Q, "Plan", 9, LIST, multi=True, allow="No"))]
        flipped = _table(Q, 2, _attribute(Q, "Plan", 9, LIST, allow="No"))
        step = lambda target: (old, [_plain_table(target, 1), flipped])  # noqa: E731
        sections = dict(flips=[_entry(table=Q, column="PlanId", decision="new_empty")],
                        backfills=[_entry(table=Q, column="PlanId", value="Not Specified")])
        _, script = _renamed(tmp_path, *step(f"{X}_ok"), (X, f"{X}_ok"), **sections)
        assert _default_names(script, Q) == ["DF_mig_1"]
        message = _added_refusal(tmp_path, *step("DF_MIG_1"), (X, "DF_MIG_1"), **sections)
        assert message == _added_message("renamed table DF_MIG_1", "added default constraint DF_mig_1", "DF_mig_1")

    def test_the_first_target_in_the_fixed_order_is_reported_whatever_it_hits(self, tmp_path):
        old = [_plain_table(X, 1), _plain_table("SYNTHETICY", 2), _plain_table(GONE, 3)]
        new = [_plain_table("SYNTHETICNEW", 1), _plain_table(GONE.upper(), 2), _plain_table("SyntheticNew", 4)]
        drops = [_removal(GONE, None, "drop")]
        added = _added_message("renamed table SYNTHETICNEW", "added table SyntheticNew", "syntheticnew")
        present = (f"renamed table {GONE.upper()} and existing table {GONE} {SAME} {GONE.lower()!r}: "
                   f"SQL Server object names are schema-wide and compare ignoring case, and the renames run "
                   f"before any table is dropped")
        both = ((X, "SYNTHETICNEW"), ("SYNTHETICY", GONE.upper()))
        assert _added_refusal(tmp_path, old, new, *both, removals=drops) == added  # the added one comes first
        assert _added_refusal(tmp_path, old, new, *both[::-1], removals=drops) == present

    def test_one_target_hitting_a_present_and_an_added_object_reports_the_present_one(self, tmp_path):
        # X -> syntheticgone matches the dropped SyntheticGone (present) and the added SYNTHETICGONE (#284 W1-W1)
        old = [_plain_table(X, 1), _plain_table(GONE, 2)]
        new = [_plain_table(GONE.lower(), 1), _plain_table(GONE.upper(), 3)]
        message = _added_refusal(tmp_path, old, new, (X, GONE.lower()), removals=[_removal(GONE, None, "drop")])
        assert message == (f"renamed table {GONE.lower()} and existing table {GONE} {SAME} {GONE.lower()!r}: "
                           f"SQL Server object names are schema-wide and compare ignoring case, and the renames run "
                           f"before any table is dropped")

    def test_a_case_only_rename_is_still_compared_with_the_added_objects(self, tmp_path):
        # its own old name is excluded only from the present objects: Foo -> FOO next to an added foo (#284 W1-W2)
        old = [_plain_table("SyntheticFoo", 1)]
        new = [_plain_table("SYNTHETICFOO", 1), _plain_table("syntheticfoo", 2)]
        message = _added_refusal(tmp_path, old, new, ("SyntheticFoo", "SYNTHETICFOO"))
        assert message == _added_message("renamed table SYNTHETICFOO", "added table syntheticfoo", "syntheticfoo")

    def test_a_case_only_rename_of_a_table_with_coded_foreign_keys_still_generates(self, tmp_path):
        old = [_table("SyntheticFoo", 1, _attribute("SyntheticFoo", "Kind", 2, LIST))]
        new = [_table("SYNTHETICFOO", 1, _attribute("SYNTHETICFOO", "Kind", 2, LIST))]
        _, script = _renamed(tmp_path, old, new, ("SyntheticFoo", "SYNTHETICFOO"))
        assert ("SyntheticFoo", "SYNTHETICFOO", None) in _renames(script)
        assert ("SyntheticFoo", coded_foreign_key_name("SyntheticFoo", "KindId", MSSQL)) in _dropped_constraints(script)
        assert coded_foreign_key_name("SYNTHETICFOO", "KindId", MSSQL) in {c for _, c, _ in _added_constraints(script)}

    def test_a_rename_next_to_an_unrelated_added_table_still_generates(self, tmp_path):
        old = [_plain_table(X, 1)]
        new = [_plain_table("SYNTHETICNEW", 1), _plain_table("SYNTHETICOTHER", 2)]
        _, script = _renamed(tmp_path, old, new, (X, "SYNTHETICNEW"))
        assert (X, "SYNTHETICNEW", None) in _renames(script)
        assert "CREATE TABLE SYNTHETICOTHER (" in script


class TestOwnedNames:
    """The literals and constructors behind the owned-object set equal what the generated DDL emits."""

    def test_each_owned_name_is_in_the_generated_ddl(self):
        schema = REAL_DIR / "O3_20261106_Fixed.json"
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            ddl = "\n".join(ddl_commands(O3DataModel(str(schema)), MSSQL, str(schema), include_patient_hash=True))
        patterns = {
            "table": r"^CREATE TABLE {name} \(",
            "history table": r"HISTORY_TABLE = dbo\.{name}\)",
            "foreign key": r"^ALTER TABLE \w+ ADD CONSTRAINT {name} FOREIGN KEY",
            "constraint": r"CONSTRAINT {name} unique",
        }
        owned = mssql_script._owned_object_names()
        assert len(owned) == len(set(owned)) == 13
        for kind, name in owned:
            assert re.search(patterns[kind].format(name=name), ddl, re.M | re.I), (kind, name)

    def test_the_owned_set_covers_the_three_literals_and_the_patient_hash_objects(self):
        owned = set(mssql_script._owned_object_names())
        assert {("table", "O3SchemaVersion"), ("table", "AriaSourceKey"), ("constraint", "AK_NumericCode")} <= owned
        assert {("table", "PatientIdentifierHash"), ("history table", "PatientIdentifierHashHistory"),
                ("foreign key", "fk_PatientIdentifierHash_Patient")} <= owned
        assert {("table", LOOKUP_TABLE_NAME), ("constraint", "UQ_AriaSourceKey_Source"),
                ("constraint", "UQ_AriaSourceKey_O3Row"), ("foreign key", "fk_DVHIngestSource_DVHCurve")} <= owned

    def test_the_script_module_does_not_import_aria_load(self):
        source = Path(mssql_script.__file__).read_text(encoding="utf-8")
        assert not re.search(r"^\s*(?:from|import)\s+aria_load\b", source, re.M)
