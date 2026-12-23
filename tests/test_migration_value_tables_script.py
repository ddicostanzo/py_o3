"""MSSQL migration script for multi-coded attributes: create, keep and drop value tables (#270 task-04, spec D11, AC17,
AC18 create/keep/drop half, AC20).

Every test turns the temporary switch on with the ``multi_value_storage`` fixture and builds its models, snapshots and
script inside the test (nothing is cached across tests). Renames, flips and set-aside are task-12's. SYNTHETIC data
only.
"""
from __future__ import annotations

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
from migrations.decisions import ValidatedDecisions, load_decisions, sha256_of
from migrations.diff import ColumnDef
from migrations.mssql_script import PREFIX, MigrationScriptError, migration_script
from sql.data_model_to_sql.foreign_keys import (
    LOOKUP_TABLE_NAME,
    coded_columns,
    coded_foreign_key_name,
    parent_foreign_key_name,
    value_table_name,
)
from sql.data_model_to_sql.table_generator import ValueTableCreator
from tests.test_migration_diff import _attr, _ke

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
    assert parts[-1] == ""
    return parts[:-1]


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

    def test_creates_the_24_value_tables_with_both_foreign_keys_and_leaves_the_55_kept_alone(self, multi_value_storage):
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

    def test_keeps_the_removed_multi_column_with_history_and_parent_fk_and_drops_only_its_lookup_fk(
            self, multi_value_storage):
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

    def test_emits_no_alter_column_for_the_five_columns_that_were_not_null_in_2025(self, multi_value_storage):
        validated, script = _real()
        old, new = _multi(validated.old), _multi(validated.new)
        changed = [key for key in old.keys() & new.keys() if old[key].required != new[key].required]
        assert len(changed) == 5
        for table, column in changed:
            name = value_table_name(table, column)
            assert not re.search(rf"ALTER TABLE \[dbo\]\.\[({table}|{name})\] ALTER COLUMN \[{column}\]", script)
            assert _table_actions(script, name) == [], name

    def test_drift_runs_against_the_value_table_and_its_history_never_the_parent(self, multi_value_storage):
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

    def test_the_catalog_guard_has_a_row_for_every_from_schema_value_table_and_its_two_id_columns(
            self, multi_value_storage):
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

    def test_the_253_count_after_the_step_is_the_to_models_coded_foreign_keys_and_within_the_limit(
            self, multi_value_storage):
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
        assert mssql_script._kept_lookup_fks(validated.old, set()) == 0
        last = _batches(script)[-1]
        assert "THROW 50002" in last and last.index("THROW 50002") < last.index("COMMIT TRANSACTION;")

    def test_the_script_is_ddl_only_apart_from_the_lookup_merge(self, multi_value_storage):
        _, script = _real()
        for batch in _batches(script)[2:]:
            if "MERGE [dbo].[StandardValuesLookup]" in batch:
                continue
            text = batch.replace("ON DELETE NO ACTION", "").replace("ON UPDATE NO ACTION", "")
            assert not re.search(r"\b(UPDATE|DELETE)\b", text, re.IGNORECASE), batch[:200]
            inserts = re.findall(r"\bINSERT\s+INTO\s+(\S+)", text, re.IGNORECASE)
            assert set(inserts) <= {"[dbo].[O3SchemaVersion]"}, inserts

    def test_each_created_value_table_is_rendered_by_value_table_creator_and_equals_the_ddl_block(
            self, multi_value_storage, monkeypatch):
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

    def test_pre_check_and_warning_texts_name_only_tables_columns_and_counts(self, multi_value_storage):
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
            self, multi_value_storage, tmp_path):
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

    def test_the_drop_leaves_the_other_value_tables_and_the_parent_alone(self, multi_value_storage, tmp_path):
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
            self, multi_value_storage, tmp_path):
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

    def test_keeping_a_multi_column_on_an_untouched_parent_also_keeps_the_parent_fk(self, multi_value_storage, tmp_path):
        old = [_table(P, 1, *_plan_attrs())]
        new = [_table(P, 1, *_plan_attrs()[1:])]
        _, script = _step(tmp_path, old, new, (_removal(P, "PlanId", "keep"),))
        name = value_table_name(P, "PlanId")
        assert _dropped_constraints(script) == [(name, coded_foreign_key_name(name, "PlanId", MSSQL))]
        assert _added_constraints(script) == []
        assert _table_actions(script, name) == [] and _table_actions(script, P) == []

    def test_a_kept_value_table_has_no_lookup_fk_in_the_253_count(self, multi_value_storage, tmp_path, monkeypatch):
        old = [_table(P, 1, *_plan_attrs())]
        new = [_table(P, 1, *_plan_attrs()[1:])]
        monkeypatch.setattr(mssql_script, "coded_columns",
                            lambda *a, **k: [(f"FAKETable{i}", f"FAKEColumn{i}Id") for i in range(253)])
        _, script = _step(tmp_path, old, new, (_removal(P, "PlanId", "keep"),))  # 253 + 0: the lookup FK is dropped
        assert "MERGE [dbo].[StandardValuesLookup]" in script

    def test_keeping_a_whole_table_keeps_its_value_tables_with_both_fks_and_counts_their_lookup_fks(
            self, multi_value_storage, tmp_path, monkeypatch):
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
    def test_dropping_a_parent_table_drops_its_value_tables_too(self, multi_value_storage, tmp_path):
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
    def test_an_added_multi_column_creates_its_value_table_not_a_parent_column(self, multi_value_storage, tmp_path):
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

    def test_an_added_table_brings_its_value_tables_and_both_fks_of_each(self, multi_value_storage, tmp_path):
        old = [_table(Q, 2, _attribute(Q, "Other", 9, LIST))]
        new = [_table(Q, 2, _attribute(Q, "Other", 9, LIST)), _table(P, 1, *_plan_attrs())]
        validated, script = _step(tmp_path, old, new)
        name = value_table_name(P, "PlanId")
        assert set(_create_blocks(script)) == {P, name}
        assert list(_create_blocks(script)).index(P) < list(_create_blocks(script)).index(name)
        assert "PlanId" not in _create_blocks(script)[P] and "NoteId" not in _create_blocks(script)[P]
        assert {(t, c) for t, c, _ in _added_constraints(script) if t == name} == {
            (name, parent_foreign_key_name(name, P, MSSQL)), (name, coded_foreign_key_name(name, "PlanId", MSSQL))}

    def test_the_create_block_equals_the_ddl_commands_block(self, multi_value_storage, tmp_path):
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

    def test_the_script_is_ddl_only_and_pure_ascii(self, multi_value_storage, tmp_path):
        old = [_table(P, 1, *_plan_attrs()), _table(Q, 2, _attribute(Q, "Other", 9, LIST, multi=True))]
        new = [_table(P, 1, *_plan_attrs()[1:], _attribute(P, "Fresh", 6, LIST, multi=True))]
        _, script = _step(tmp_path, old, new, (_removal(P, "PlanId", "keep"), _removal(Q, None, "drop")))
        assert script.isascii() and "\r" not in script
        for batch in _batches(script)[2:]:
            if "MERGE [dbo].[StandardValuesLookup]" in batch:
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

    def test_a_catalog_with_every_value_table_passes(self, multi_value_storage, tmp_path):
        script, tables, catalog = self._setup(tmp_path)
        assert tables == {"SYNTHETICP_Plan", "SYNTHETICQ_Other"}
        assert _refused(_guard_rows(script), catalog, tables) == []

    def test_a_catalog_without_a_value_table_or_one_of_its_id_columns_is_refused(self, multi_value_storage, tmp_path):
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

    def test_a_pre_270_database_has_no_value_table_and_stops_at_the_guard(self, multi_value_storage, tmp_path):
        script, tables, _ = self._setup(tmp_path)
        assert set(_refused(_guard_rows(script), {}, tables)) >= tables

    def test_guard_text_still_ends_with_the_transaction_and_names_no_value(self, multi_value_storage, tmp_path):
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
            self, multi_value_storage, tmp_path):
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

    def test_a_single_columns_pre_check_still_reads_its_own_table(self, multi_value_storage, tmp_path):
        builder, validated = self._builder(tmp_path)
        column = next(c for c in validated.old.tables[P].columns if c.name == "KindId")
        builder.checks.clear(), builder.locked.clear()
        builder._convert(P, column, column, copy=True)
        assert builder.locked == [P]
        assert re.findall(r"FROM \[dbo\]\.\[(\w+)\] WHERE", "\n".join(builder.checks)) == [P, f"{P}History"]
