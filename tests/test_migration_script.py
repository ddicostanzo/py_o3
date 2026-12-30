"""Tests for the MSSQL migration script generator (src/migrations/mssql_script.py).

The two fixture decisions files (real 2025 -> 2026 pair, synthetic pair) are generated once and parsed into GO
batches; criteria that neither fixture exercises (NOT NULL pre-check, membership pre-check, bounded text target,
widening, rename with a type change, kept tables, default handling, touched ``Patient``) use small hand-built pairs.
"""
from __future__ import annotations

import copy
import dataclasses
import re
import warnings
from functools import cache
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

import migrations.mssql_script as mssql_script
import sql.data_model_to_sql.foreign_keys as fk_module
from api.data_model import O3DataModel
from api.workflow import canonical_build_flags, create_standard_value_lookup_table, value_table_creators
from helpers.enums import SupportedSQLServers
from migrations.decisions import ValidatedDecisions, check_decisions, load_decisions, sha256_of
from migrations.diff import (
    CROSS_FAMILY,
    NARROWING,
    ColumnDef,
    ForeignKey,
    SnapshotError,
    compare_columns,
    parse_sql_type,
    snapshot_schema,
)
from migrations.mssql_script import (
    PREFIX,
    MigrationScriptError,
    add_indexes_script,
    adopt_build_flags_script,
    lookup_refresh_script,
    migration_script,
)
from sql.data_model_to_sql.foreign_keys import foreign_key_columns, foreign_key_index_text, value_table_name
from sql.data_model_to_sql.table_generator import KeyElementTableCreator, LookupTableCreator
from tests.schema_builders import _attr, _ke
from tests.test_migration_decisions import T, _a, _bf, _dec, _nb, _pair, _rem, _ren, _snap, _tc, _tog

ROOT = Path(__file__).resolve().parent.parent
FIXTURES = ROOT / "tests" / "fixtures" / "migrations"
REAL_FILE = FIXTURES / "real" / "0001_O3_20250128_Fixed_to_O3_20261106_Fixed.json"
SYN_FILE = FIXTURES / "synthetic" / "0001_SYNTHETIC_O3_A_to_SYNTHETIC_O3_B.json"
REAL_DIR = ROOT / "src" / "Resources"
SYN_DIR = FIXTURES / "synthetic"
REAL_FLAGS = dict(phi_allowed=True, include_patient_hash=True)
SYN_FLAGS = dict(phi_allowed=True, include_patient_hash=True)
STEM = "SYNTHETIC_O3_B"


# ---------------------------------------------------------------- helpers


@cache
def _generated(name: str):
    path, schemas, flags = ((REAL_FILE, REAL_DIR, REAL_FLAGS) if name == "real" else (SYN_FILE, SYN_DIR, SYN_FLAGS))
    validated = load_decisions(path, schemas, **flags)
    return validated, migration_script(validated, canonical_build_flags(**flags), schemas_dir=schemas)


def _batches(script: str) -> list[str]:
    """The script split on GO lines, without the closing batch that every script ends with."""
    parts = script.split("\nGO\n")
    assert parts[-2:] == ["SET NOEXEC OFF;", ""]  # unprefixed: a stopped script must not leave the session in NOEXEC
    return parts[:-2]


def _first(batches: list[str], needle: str, start: int = 0) -> int:
    return next(i for i, b in enumerate(batches) if i >= start and needle in b)


def _kept_temp_defaults(text: str) -> set[str]:
    """The ``DF_mig_<n>`` names a script adds and does not drop again: a later step would add them again (#284)."""
    return set(re.findall(r"CONSTRAINT (DF_mig_\d+) DEFAULT", text)) - set(re.findall(r"DROP CONSTRAINT (DF_mig_\d+);",
                                                                                     text))


def _body(batch: str) -> str:
    """A post-guard batch without its NOEXEC prefix line."""
    assert batch.startswith(PREFIX + "\n")
    return batch[len(PREFIX) + 1:]


def _is_source_key_batch(batch: str) -> bool:
    """Whether every statement of the batch changes ``AriaSourceKey`` only."""
    return batch.startswith(PREFIX + "\n") and all(
        re.fullmatch(r"IF OBJECT_ID\(N'dbo\.AriaSourceKey', N'U'\) IS NOT NULL "
                     r"(UPDATE \[dbo\]\.\[AriaSourceKey\] SET O3Table = '\w+'|DELETE FROM \[dbo\]\.\[AriaSourceKey\]) "
                     r"WHERE O3Table = '\w+';", line) for line in _body(batch).splitlines())


RENAME_CHECK = "IF @rc <> 0 THROW 50002, N'a rename failed (see the message above); the step is rolled back', 1;"


def _lines(batches: list[str]) -> list[str]:
    return [line for b in batches for line in b.splitlines()]


def _tidy(validated: ValidatedDecisions, flags: str = "include_lookup", **kw) -> list[str]:
    # every script has the StandardValuesLookup MERGE now, and it reads the "to" schema file; a hand-built snapshot has
    # none, so its MERGE is stubbed here (TestLookupMerge and TestRefreshLookup cover the real one)
    with patch.object(mssql_script._Builder, "lookup_merge", return_value=["-- StandardValuesLookup MERGE (stub)"]):
        return _batches(migration_script(validated, flags, **kw))


def _small(old, new, flags: str = "include_lookup", **decisions) -> list[str]:
    """Batches for a hand-built one-table pair with the given decisions."""
    return _tidy(check_decisions(_dec(**decisions), old, new), flags)


def _retype(snapshot, table: str, column: str, sql_type: str, **changes):
    """A snapshot copy with one column's type (and other fields) replaced."""
    family, length, precision, scale = parse_sql_type(sql_type)
    tbl = snapshot.tables[table]
    cols = tuple(dataclasses.replace(c, sql_type=sql_type, family=family, length=length, precision=precision,
                                     scale=scale, **changes) if c.name == column else c for c in tbl.columns)
    return dataclasses.replace(snapshot, tables={**snapshot.tables, table: dataclasses.replace(tbl, columns=cols)})


def _col(**changes) -> ColumnDef:
    """A hand-built column ``C`` (varchar(32), NOT NULL) for the unit tests of the literal helpers."""
    base = ColumnDef(name="C", text="", sql_type="varchar(32)", family="text", length=32, precision=None, scale=None,
                     nullable=False, default=None, numeric_code="O3_1", coded=False, values=(), source="attribute")
    return dataclasses.replace(base, **changes)


def _precheck(batches: list[str]) -> str:
    return "\n".join(b for b in batches if "DECLARE @n int" in b)


@pytest.fixture(scope="module")
def real():
    validated, script = _generated("real")
    return validated, script, _batches(script)


@pytest.fixture(scope="module")
def syn():
    validated, script = _generated("syn")
    return validated, script, _batches(script)


@pytest.fixture(params=["real", "syn"])
def both(request):
    validated, script = _generated(request.param)
    return validated, script, _batches(script)


# ---------------------------------------------------------------- order and batch shape (AC3)


class TestOrderAndShape:
    def test_header_guard_precheck_changes_version_commit_in_order(self, both):
        _, _, b = both
        assert b[0].splitlines()[0] == ":on error exit"
        assert "take a full backup first" in b[0].lower()
        guard = b[1]
        assert guard.startswith("SET XACT_ABORT ON;") and guard.rstrip().endswith("BEGIN TRANSACTION;")
        pre = _first(b, "DECLARE @n int", 2)
        fk_drop = _first(b, "DROP CONSTRAINT IF EXISTS", pre)
        change = _first(b, "ALTER TABLE", fk_drop + 1)
        last = len(b) - 1
        assert 1 < pre < fk_drop < change < last
        assert "INSERT INTO [dbo].[O3SchemaVersion] (SchemaFile, SchemaSha256, BuildFlags)" in b[last]
        assert b[last].rstrip().endswith("COMMIT TRANSACTION;")
        assert b[last].index("INSERT INTO") < b[last].index("COMMIT TRANSACTION;")

    def test_version_insert_records_the_to_file_sha_and_flags(self, both):
        validated, _, b = both
        d = validated.decisions
        flags = ",".join(validated.new.build_flags)
        assert (f"VALUES ('{d['to']['file']}', '{d['to']['sha256']}', '{flags}');") in b[-1]

    def test_every_batch_after_the_guard_starts_with_the_trancount_prefix(self, both):
        _, _, b = both
        assert all(batch.startswith(PREFIX + "\n") for batch in b[2:])
        assert PREFIX == "IF @@TRANCOUNT = 0 SET NOEXEC ON;"

    def test_no_noexec_in_the_guard_or_header_and_only_as_the_prefix_elsewhere(self, both):
        _, _, b = both
        assert "NOEXEC" not in b[0] and "NOEXEC" not in b[1]
        for batch in b[2:]:
            assert _body(batch).count("NOEXEC") == 0

    def test_a_login_with_another_default_schema_is_stopped_in_the_guard(self, both):
        guard = both[2][1]
        line = "IF SCHEMA_NAME() <> N'dbo'\n    THROW 50001, N'guard: the default schema of this login is not dbo', 1;"
        assert guard.count(line) == 1 and guard.index(line) < guard.index("BEGIN TRANSACTION;")

    def test_the_guard_throws_are_plain_and_before_begin_transaction(self, both):
        _, _, b = both
        guard = b[1]
        assert guard.count("THROW 50001") >= 5
        assert guard.rindex("THROW") < guard.index("BEGIN TRANSACTION;")
        assert guard.count("BEGIN TRANSACTION") == 1

    def test_script_is_ascii_with_unix_line_ends_and_go_alone_on_a_line(self, both):
        _, script, _ = both
        assert script.isascii() and "\r" not in script and script.endswith("\nGO\n")
        assert [ln for ln in script.splitlines() if ln.strip().upper() == "GO" and ln != "GO"] == []

    def test_versioning_off_appears_only_for_the_table_drop(self, real, syn):
        assert "SYSTEM_VERSIONING" not in real[1].replace("SYSTEM_VERSIONING = ON (HISTORY_TABLE", "")  # new tables
        assert "SYSTEM_VERSIONING = OFF" not in real[1]
        b = syn[2]
        offs = [i for i, batch in enumerate(b) if "SYSTEM_VERSIONING = OFF" in batch]
        assert len(offs) == 1
        assert _body(b[offs[0]]) == "ALTER TABLE [dbo].[SYNTHETIC_Legacy] SET (SYSTEM_VERSIONING = OFF);"
        assert _body(b[offs[0] + 1]) == ("DROP TABLE [dbo].[SYNTHETIC_Legacy];\n"
                                         "DROP TABLE [dbo].[SYNTHETIC_LegacyHistory];")

    def test_no_update_or_delete_statement_outside_the_lookup_merge_and_aria_source_key(self, both):
        _, _, b = both
        for batch in b:
            if "MERGE [dbo].[StandardValuesLookup]" in batch or _is_source_key_batch(batch):
                continue
            text = batch.replace("ON DELETE NO ACTION", "").replace("ON UPDATE NO ACTION", "")
            assert not re.search(r"\b(UPDATE|DELETE)\b", text, re.IGNORECASE), batch[:200]

    def test_a_statement_naming_a_column_renamed_or_added_earlier_is_in_a_later_batch(self, both):
        _, _, b = both
        for batch in b[2:]:
            introduced: dict[str, tuple[str, str]] = {}
            for line in batch.splitlines():
                m = re.match(r"EXEC @rc = sp_rename '\[dbo\]\.\[(\w+)\]\.\[\w+\]', '(\w+)', N'COLUMN';", line)
                if m:
                    introduced[line] = (m.group(1), m.group(2))
                m = re.match(r"ALTER TABLE \[dbo\]\.\[(\w+)\] ADD \[?(\w+)\]? ", line)
                if m:
                    introduced[line] = (m.group(1), m.group(2))
            for source, (table, column) in introduced.items():
                for line in batch.splitlines():
                    if line == source or not line.startswith(("ALTER TABLE", "SELECT", "EXEC @rc = sp_rename")):
                        continue
                    named = f"[dbo].[{table}] " in line or f"[dbo].[{table}]." in line
                    assert not (named and re.search(rf"\[{column}\](?!\w)", line)), (source, line)


# ---------------------------------------------------------------- the guard


class TestGuard:
    def test_checks_the_newest_row_for_the_from_sha_and_flags(self, both):
        validated, _, b = both
        guard = b[1]
        assert "ORDER BY O3SchemaVersionId DESC" in guard and "TOP (1)" in guard
        assert f"@sha <> '{validated.decisions['from']['sha256']}'" in guard
        assert f"@flags <> '{','.join(validated.new.build_flags)}'" in guard

    def test_missing_version_table_or_column_hits_the_guards_own_throw(self, both):
        _, _, b = both
        guard = b[1]
        assert "sys.tables WHERE name = N'O3SchemaVersion'" in guard and "sys.columns" in guard
        # BuildFlags is read only through dynamic SQL, after the sys.columns check: a static reference to a missing
        # column fails at compile time, before any THROW can run
        assert guard.index("N'guard: table O3SchemaVersion not found'") < guard.index("sp_executesql")
        assert guard.index("N'guard: O3SchemaVersion has no BuildFlags column") < guard.index("sp_executesql")
        outside = guard.replace(next(ln for ln in guard.splitlines() if "sp_executesql" in ln), "")
        assert "FROM dbo.O3SchemaVersion" not in outside and "SELECT TOP" not in outside

    def test_expected_catalog_covers_every_renamed_altered_or_dropped_column_with_the_from_definition(self, syn):
        _, _, b = syn
        guard = b[1]
        assert "('SYNTHETIC_Course', NULL, NULL, NULL, NULL, NULL, NULL)" in guard  # renamed table, OLD name
        assert "('SYNTHETIC_Legacy', NULL, NULL, NULL, NULL, NULL, NULL)" in guard  # dropped table
        assert "('StandardValuesLookup', NULL, NULL, NULL, NULL, NULL, NULL)" in guard
        expected = [
            "('SYNTHETIC_Course', 'CourseIntent', 'varchar', -1, NULL, NULL, 1)",  # rename: OLD table and column
            "('SYNTHETIC_Plan', 'PlanDose', 'decimal', NULL, 19, 9, 0)",  # convert
            "('SYNTHETIC_Plan', 'PlanFractions', 'varchar', -1, NULL, NULL, 0)",  # convert
            "('SYNTHETIC_Plan', 'PlanFlagged', 'varchar', -1, NULL, NULL, 1)",  # new_empty type change
            "('SYNTHETIC_Plan', 'PlanKindId', 'varchar', 32, NULL, NULL, 0)",  # dropped; coded, so varchar(32) (#253)
            "('SYNTHETIC_Plan', 'PlanObsolete', 'varchar', -1, NULL, NULL, 1)",  # dropped
            "('SYNTHETIC_Plan', 'PlanOldNote', 'varchar', -1, NULL, NULL, 0)",  # kept
            "('SYNTHETIC_Plan', 'SYNTHETIC_CourseId', 'int', NULL, NULL, NULL, 0)",  # implied child FK column
            "('SYNTHETIC_Course', 'SYNTHETIC_CourseId', 'int', NULL, NULL, NULL, 0)",  # the renamed table's PK column
        ]
        for row in expected:
            assert row in guard, row
        assert "SYNTHETIC_RTCourse" not in guard

    def test_real_guard_lists_every_decided_column_with_old_type_and_nullability(self, real):
        validated, _, b = real
        d = validated.decisions
        guard = b[1]
        wanted = [(e["table"], e["from"]) for e in d["renames"]["columns"] if e["decision"] == "rename"]
        wanted += [(e["table"], e["from"]) for e in d["toggles"] if e["decision"] == "copy"]
        wanted += [(e["table"], e["column"]) for e in d["type_changes"]]
        wanted += [(e["table"], e["column"]) for e in d["removals"] if e["column"]]
        assert len(wanted) == 7 + 10 + 7 + len([e for e in d["removals"] if e["column"]])
        old_cols = {(t.name, c.name): c for t in validated.old.tables.values() for c in t.columns}
        for table, column in wanted:
            col = old_cols[(table, column)]
            if col.multi:
                # a multi column is stored in its value table (#270): the guard checks that table's two columns and
                # no guard row names the column on its parent (AC20)
                value_table = value_table_name(table, column)
                assert f"('{table}', '{column}'," not in guard, (table, column)
                assert guard.count(f"('{value_table}', '{column}', 'varchar', 32, NULL, NULL, 0)") == 1, value_table
                assert guard.count(f"('{value_table}', '{table}Id', 'int', NULL, NULL, NULL, 0)") == 1, value_table
                continue
            base = re.match(r"\w+", col.sql_type).group().lower()
            assert f"('{table}', '{column}', '{base}'," in guard, (table, column)
            assert guard.count(f"('{table}', '{column}',") == 1
            assert re.search(rf"\('{table}', '{column}', '\w+', [-\w]+, [-\w]+, [-\w]+, {int(col.nullable)}\)", guard)

    def test_guard_names_only_tables_and_columns_in_its_messages(self, both):
        _, _, b = both
        for line in re.findall(r"THROW \d+, N'([^']*)'", b[1]):
            assert "'" not in line


# ---------------------------------------------------------------- pre-checks (AC4)


def _expected_precheck(old: ColumnDef, new: ColumnDef) -> str | None:
    """The spec's per-family rule, written independently of the generator."""
    e = f"[{old.name}]"
    if new.family == "text":
        return None if new.length == -1 else "DATALENGTH(CONVERT("
    if old.family == "text" and new.family == "guid":
        return f"TRY_CONVERT(uniqueidentifier, {e}) IS NULL OR LEN(LTRIM(RTRIM({e}))) <> 36"
    trimmed = f"TRIM(CHAR(9) + CHAR(10) + CHAR(13) + CHAR(32) FROM {e})"
    if old.family == "text" and new.family == "bit":
        return f"UPPER({trimmed}) NOT IN ('0', '1', 'TRUE', 'FALSE') OR TRY_CONVERT(bit, {e}) IS NULL"
    if old.family == "text" and new.family == "number":
        return (f"TRY_CONVERT(decimal(38,18), {trimmed}) IS NULL OR TRY_CONVERT({new.sql_type}, {e}) IS NULL OR "
                f"TRY_CONVERT(decimal(38,18), {trimmed}) <> CONVERT(decimal(38,18), TRY_CONVERT({new.sql_type}, {e}))")
    if old.family == "text":
        return f"TRY_CONVERT({new.sql_type}, {e}) IS NULL OR LEN({trimmed}) = 0"
    return f"TRY_CONVERT({new.sql_type}, {e}) IS NULL OR CONVERT({old.sql_type}, TRY_CONVERT({new.sql_type}, {e})) <> {e}"


def _conversions(validated: ValidatedDecisions):
    """``(table, old column, new column, toggle copy)`` for every conversion the decisions accept."""
    d = validated.decisions
    old_table = {e["to"]: e["from"] for e in d["renames"]["tables"] if e["decision"] == "rename"}
    old_cols = {(t.name, c.name): c for t in validated.old.tables.values() for c in t.columns}
    new_cols = {(t.name, c.name): c for t in validated.new.tables.values() for c in t.columns}
    out = []
    for e in d["renames"]["columns"]:
        if e["decision"] == "rename":
            old = old_cols[(old_table.get(e["table"], e["table"]), e["from"])]
            out.append((e["table"], old, new_cols[(e["table"], e["to"])], False))
    for e in d["toggles"]:
        if e["decision"] == "copy":
            old = old_cols[(old_table.get(e["table"], e["table"]), e["from"])]
            out.append((e["table"], old, new_cols[(e["table"], e["to"])], True))
    for e in d["type_changes"]:
        if e["decision"] == "convert":
            old = old_cols[(old_table.get(e["table"], e["table"]), e["column"])]
            out.append((e["table"], old, new_cols[(e["table"], e["column"])], False))
    return out


class TestPreChecks:
    def test_every_conversion_has_its_family_check_on_current_and_history(self, both):
        validated, _, b = both
        pre = _precheck(b)
        checked = 0
        for table, old, new, is_copy in _conversions(validated):
            category = compare_columns(old, new).type_category
            if category not in (CROSS_FAMILY, NARROWING) or (is_copy and old.coded != new.coded):
                continue  # a coded <-> plain copy has the all-NULL abort instead (TestCodedPlainCopy)
            want = _expected_precheck(old, new)
            if want is None:
                assert f"-- {table}.{old.name}: converts to {new.sql_type}, which has no length limit" in pre
                continue
            checked += 1
            for name in (table, table + "History"):
                assert re.search(rf"FROM \[dbo\]\.\[{name}\] WHERE .*{re.escape(want)}", pre), (name, old.name)
        assert checked >= 1

    def test_every_converted_column_is_altered_after_the_checks(self, both):
        validated, _, b = both
        changes = "\n".join(b[_first(b, "DROP CONSTRAINT IF EXISTS"):])
        for table, old, new, _copy in _conversions(validated):
            if compare_columns(old, new).type_category is None:
                continue
            null = "NULL" if new.nullable else "NOT NULL"
            assert f"ALTER TABLE [dbo].[{table}] ALTER COLUMN [{new.name}] {new.sql_type} {null};" in changes

    def test_real_pair_counts_of_conversion_checks(self, real):
        validated, _, b = real
        conv = [c for c in _conversions(validated) if compare_columns(c[1], c[2]).type_category in (CROSS_FAMILY, NARROWING)]
        assert len(conv) == 16  # 9 copy toggles to int + 7 type changes
        pre = _precheck(b)
        assert pre.count("pre-check convert-text-to-number failed") == 2 * 1  # YearOfInstallation; the 9 coded -> int copies abort first
        assert pre.count("pre-check convert-text-to-guid failed") == 2 * 2
        assert pre.count("converts to varchar(max), which has no length limit") == 4

    def test_checks_name_table_column_check_and_count_only(self, both):
        _, _, b = both
        pre = _precheck(b)
        messages = re.findall(r"CONCAT\('([^']*)', @n, N' row\(s\)'\)", pre)
        assert messages
        for message in messages:
            assert re.fullmatch(r"pre-check [a-z-]+ failed: \w+\.\w+ \((current|history)\): ", message), message
        assert pre.count("THROW 50002, @msg, 1;") == len(messages)

    def test_membership_and_not_null_have_no_instance_in_the_fixtures(self, both):
        _, _, b = both
        pre = _precheck(b)
        assert "pre-check membership" not in pre and "pre-check not-null" not in pre

    def test_drift_warning_for_every_surviving_or_renamed_coded_column(self, both):
        validated, _, b = both
        pre = _precheck(b)
        d = validated.decisions
        renamed = {(e["table"], e["to"]): e["from"] for e in d["renames"]["columns"] if e["decision"] == "rename"}
        old_cols = {(t.name, c.name): c for t in validated.old.tables.values() for c in t.columns}
        expected = set()
        for table in validated.new.tables.values():
            for col in table.columns:
                source = renamed.get((table.name, col.name), col.name)
                old = old_cols.get((table.name, source))
                if col.coded and old is not None and old.coded:
                    # no fixture flips a column between single and multi storage (a flip is not a drift), so every
                    # coded column that survives is a drift target; this makes the filter an assertion
                    assert old.multi == col.multi, (table.name, col.name)
                    # a multi column is read from its value table (#270)
                    expected.add((value_table_name(table.name, source), source) if col.multi
                                 else (table.name, source))
        assert expected
        found = set(re.findall(r"PRINT CONCAT\('warning drift: (\w+)\.(\w+) \(current\): '", pre))
        assert found == expected
        assert set(re.findall(r"PRINT CONCAT\('warning drift: (\w+)\.(\w+) \(history\): '", pre)) == expected
        assert all("PRINT" in ln for ln in pre.splitlines() if ln.startswith("IF @n > 0 PRINT"))
        assert pre.count("NOT IN (") == 2 * len(expected)

    def test_drift_lists_are_inlined_from_the_target_as_codes_not_names(self, real):
        pre = _precheck(real[2])
        assert " COLLATE Latin1_General_BIN2 NOT IN (" in pre
        assert "Bachelor" not in pre  # a column stores codes (#253): the drift list holds codes, never value names
        lists = re.findall(r"NOT IN \(([^)]*)\);", pre)
        assert lists and all(re.fullmatch(r"'O3_\d{7}_\d{5}'(, 'O3_\d{7}_\d{5}')*", items) for items in lists)

    def test_membership_lists_the_target_codes_of_a_coded_pair(self):
        coded = _col(coded=True, values=("Low", "O'High"), codes=("c1", "c2"))
        assert mssql_script._membership(coded, coded) == (
            "[C] IS NOT NULL AND [C] COLLATE Latin1_General_BIN2 NOT IN ('c1', 'c2')")
        number = _col(coded=True, family="number", sql_type="int", values=("Low",), codes=("c9",))
        text = mssql_script._membership(number, coded)
        assert "CONVERT(varchar(max), [C])" in text and "NOT IN ('c1', 'c2')" in text
        assert "'Low'" not in text and "O''High" not in text  # never the names

    def test_membership_has_no_plain_source_branch_and_refuses_one(self):
        coded = _col(coded=True, values=("Low", "O'High"), codes=("c1", "c2"))
        plain = _col(coded=False, family="number", sql_type="int")
        with pytest.raises(MigrationScriptError, match="not coded"):
            mssql_script._membership(plain, coded)
        with pytest.raises(MigrationScriptError, match="not coded"):  # refused whatever the target holds
            mssql_script._membership(plain, plain)
        with pytest.raises(MigrationScriptError) as info:  # the message names the column and no value or code
            mssql_script._membership(_col(coded=False, values=("FAKE_Value",), codes=("FAKE_code",)), coded)
        assert "column C is not coded" in str(info.value) and "FAKE_" not in str(info.value)

    def test_a_coded_definition_without_one_code_per_value_is_refused(self):
        broken = _col(coded=True, values=("Low", "High"), codes=("c1",))
        with pytest.raises(MigrationScriptError, match="one code per value"):
            mssql_script._membership(broken, broken)
        with pytest.raises(MigrationScriptError, match="one code per value"):
            mssql_script._membership(_col(coded=True), _col(coded=True))
        with pytest.raises(MigrationScriptError):
            mssql_script._backfill_literal(broken, "Nope")

    def test_not_null_membership_and_drift_on_a_coded_column_becoming_not_null(self):
        old, new = _pair([_a("Level", 1, values=("Low", "High"), allow="Yes")],
                         [_a("Level", 1, values=("Low", "High"), allow="No")])
        b = _small(old, new)
        pre = _precheck(b)
        for name in (T, T + "History"):
            assert f"SELECT @n = COUNT(*) FROM [dbo].[{name}] WHERE [LevelId] IS NULL;" in pre
        assert pre.count("pre-check not-null failed: SYNTHETICT.LevelId") == 2
        assert "warning drift: SYNTHETICT.LevelId (current): " in pre and "warning drift: SYNTHETICT.LevelId (history): " in pre
        assert f"ALTER TABLE [dbo].[{T}] ALTER COLUMN [LevelId] varchar(32) NOT NULL;" in "\n".join(b)
        assert "NOT IN ('O3_1_1_0', 'O3_1_1_1')" in pre  # the drift lists are the target's codes, not 'Low', 'High'
        assert "'Low'" not in pre

    def test_copy_into_a_coded_column_aborts_on_any_value_instead_of_a_membership_check(self):
        old, new = _pair([_a("Level", 1, "Integer")], [_a("Level", 1, values=("Low", "O'High"))])
        b = _small(old, new, toggles=[_tog("Level", "LevelId")])
        pre = _precheck(b)
        assert pre.count("pre-check coded-plain-copy failed: SYNTHETICT.Level (") == 2
        assert "membership" not in pre and "convert-length" not in pre and "'Low'" not in pre
        assert pre.count("THROW 50002") == 2
        # the rename comes first; the ALTER (int -> text) names the new column in a later batch
        rename = _first(b, f"EXEC @rc = sp_rename '[dbo].[{T}].[Level]', 'LevelId', N'COLUMN';")
        alter = _first(b, "ALTER COLUMN [LevelId] varchar(32) NOT NULL;")
        assert _first(b, "DECLARE @n int") < rename < alter

    def test_same_type_copy_into_a_coded_column_aborts_and_needs_no_alter(self):
        old, new = _pair([_a("Level", 1)], [_a("Level", 1, values=("Low", "High"))])
        old = _retype(old, T, "Level", "varchar(32)")  # the coded column's own type (#253)
        b = _small(old, new, toggles=[_tog("Level", "LevelId")])
        assert "pre-check coded-plain-copy failed" in _precheck(b)
        assert "ALTER COLUMN" not in "\n".join(b)

    def test_bounded_text_target_checks_the_converted_length_on_both_tables(self):
        old, new = _pair([_a("Note", 1)], [_a("Note", 1)])
        new = _retype(new, T, "Note", "varchar(10)")
        b = _small(old, new, type_changes=[_tc("Note", "varchar(max)", "varchar(10)")])
        pre = _precheck(b)
        for name in (T, T + "History"):
            assert f"FROM [dbo].[{name}] WHERE [Note] IS NOT NULL AND DATALENGTH(CONVERT(varchar(max), [Note])) > 10;" in pre
        assert f"ALTER TABLE [dbo].[{T}] ALTER COLUMN [Note] varchar(10) NOT NULL;" in "\n".join(b)

    def test_nvarchar_capacity_counts_bytes(self):
        old, new = _pair([_a("Note", 1)], [_a("Note", 1)])
        new = _retype(new, T, "Note", "nvarchar(10)")
        b = _small(old, new, type_changes=[_tc("Note", "varchar(max)", "nvarchar(10)")])
        assert "DATALENGTH(CONVERT(nvarchar(max), [Note])) > 20" in _precheck(b)

    def test_guid_and_narrower_number_and_date_families(self):
        old, new = _pair([_a("Note", 1), _a("Amt", 2, "Decimal"), _a("When", 3)],
                         [_a("Note", 1), _a("Amt", 2, "Decimal"), _a("When", 3)])
        new = _retype(_retype(_retype(new, T, "Note", "uniqueidentifier"), T, "Amt", "decimal(9,2)"),
                      T, "When", "datetime2")
        b = _small(old, new, type_changes=[_tc("Note", "varchar(max)", "uniqueidentifier"),
                                           _tc("Amt", "decimal(19,9)", "decimal(9,2)"),
                                           _tc("When", "varchar(max)", "datetime2")])
        pre = _precheck(b)
        assert "TRY_CONVERT(uniqueidentifier, [Note]) IS NULL OR LEN(LTRIM(RTRIM([Note]))) <> 36" in pre
        assert ("TRY_CONVERT(decimal(9,2), [Amt]) IS NULL OR "
                "CONVERT(decimal(19,9), TRY_CONVERT(decimal(9,2), [Amt])) <> [Amt]") in pre
        assert "TRY_CONVERT(datetime2, [When]) IS NULL OR LEN(TRIM(" in pre
        assert pre.count("FROM [dbo].[SYNTHETICTHistory]") == 3

    def test_widening_alters_without_a_precheck(self):
        old, new = _pair([_a("Note", 1)], [_a("Note", 1)])
        old = _retype(old, T, "Note", "varchar(10)")
        b = _small(old, new)
        assert not [x for x in b if "DECLARE @n int" in x]
        assert f"ALTER TABLE [dbo].[{T}] ALTER COLUMN [Note] varchar(max) NOT NULL;" in "\n".join(b)
        assert f"('{T}', 'Note', 'varchar', 10, NULL, NULL, 0)" in b[1]

    def test_rename_with_a_type_change_checks_the_old_column_then_alters_after_the_rename(self):
        old, new = _pair([_a("Old", 1)], [_a("New", 1, "Integer")])
        b = _small(old, new, columns=[_ren("Old", "New")], type_changes=[_tc("New", "varchar(max)", "int")])
        pre = _precheck(b)
        for name in (T, T + "History"):
            assert re.search(rf"FROM \[dbo\]\.\[{name}\] WHERE \[Old\] IS NOT NULL AND \(TRY_CONVERT\(decimal\(38,18\), TRIM\(.*\[Old\]\)\) IS NULL OR TRY_CONVERT\(int, \[Old\]\) IS NULL", pre)
        assert "[New]" not in pre
        rename = _first(b, f"EXEC @rc = sp_rename '[dbo].[{T}].[Old]', 'New', N'COLUMN';")
        alter = _first(b, f"ALTER TABLE [dbo].[{T}] ALTER COLUMN [New] int NOT NULL;")
        assert _first(b, "DECLARE @n int") < rename < alter

    def test_renamed_table_pairs_check_the_old_table_and_old_history(self):
        old = _snap(_ke("SYNTHETICOldT", "O3_1", [_attr("SYNTHETICOldT_Note", "O3_1_1")]))
        new = _snap(_ke("SYNTHETICNewT", "O3_1", [_attr("SYNTHETICNewT_Note", "O3_1_1", "Integer")]))
        decisions = _dec(tables=[{"from": "SYNTHETICOldT", "to": "SYNTHETICNewT", "decision": "rename", "reason": "r"}],
                         type_changes=[{"table": "SYNTHETICNewT", "column": "Note", "from_type": "varchar(max)",
                                        "to_type": "int", "decision": "convert", "note": "", "reason": "r"}])
        b = _tidy(check_decisions(decisions, old, new))
        pre = _precheck(b)
        assert "FROM [dbo].[SYNTHETICOldT] WHERE" in pre and "FROM [dbo].[SYNTHETICOldTHistory] WHERE" in pre
        assert "SYNTHETICNewT" not in pre and "SYNTHETICNewT" not in b[1]
        assert "('SYNTHETICOldT', 'Note', 'varchar', -1, NULL, NULL, 0)" in b[1]


# ---------------------------------------------------------------- decision-to-DDL mapping


class TestDdlMapping:
    def test_column_rename_uses_sp_rename_and_nothing_else(self, real):
        _, script, b = real
        assert "EXEC @rc = sp_rename '[dbo].[DVHCurve].[CummulativeDVH]', 'CumulativeDVH', N'COLUMN';" in script
        assert "EXEC @rc = sp_rename '[dbo].[PatientInformation].[AlchoholDrinksPerWeekId]', 'HistoryOfTobaccoUseId', " \
               "N'COLUMN';" in script
        # case-only renames
        assert "'[dbo].[RTCourse].[InvolvesReirradiation]', 'InvolvesReIrradiation'" in script
        # rule 6: the 2026 column is nullable, so the case-only rename is followed by a relaxation
        assert "ALTER TABLE [dbo].[RTCourse] ALTER COLUMN [InvolvesReIrradiation] bit NULL;" in script

    def test_copy_toggle_is_a_rename_plus_alter_in_a_later_batch(self, real):
        _, _, b = real
        rename = "EXEC @rc = sp_rename '[dbo].[HCO_SiteCount].[SiteCountValueId]', 'SiteCountValue', N'COLUMN';"
        alter = "ALTER TABLE [dbo].[HCO_SiteCount] ALTER COLUMN [SiteCountValue] int NOT NULL;"
        assert _first(b, rename) < _first(b, alter)
        # coded varchar(32) -> plain varchar(max) (#253): the rename is followed by a widening ALTER
        rename = ("EXEC @rc = sp_rename '[dbo].[HCO_SiteUnitUtilizationCount].[SiteUnitUtilizationCountNameOfUnitId]', "
                  "'SiteUnitUtilizationCountNameOfUnit', N'COLUMN';")
        widen = ("ALTER TABLE [dbo].[HCO_SiteUnitUtilizationCount] "
                 "ALTER COLUMN [SiteUnitUtilizationCountNameOfUnit] varchar(max) NOT NULL;")
        assert rename in real[1] and widen in real[1]
        assert _first(b, rename) < _first(b, widen)

    def test_the_placeholder_only_pair_is_a_bare_rename_with_no_type_change_and_no_abort(self, real):
        """#258: PrimaryICD was a coded varchar(32) before; as a placeholder-only list it is varchar(max) both sides."""
        _, script, b = real
        rename = "EXEC @rc = sp_rename '[dbo].[DiagStaging].[PrimaryICDCodesWhenTreatingSecondaryId]', " \
                 "'PrimaryICDCodesWhenTreatingSecondary', N'COLUMN';"
        assert rename in script
        assert "ALTER COLUMN [PrimaryICDCodesWhenTreatingSecondary]" not in script
        assert "DiagStaging.PrimaryICDCodesWhenTreatingSecondaryId" not in _precheck(b)

    def test_the_catalog_guard_lists_the_placeholder_only_column_as_varchar_max_null(self, real):
        """#258: a #257-built database holds this column as varchar(32) with an FK; the guard stops it."""
        _, _, b = real
        guard = b[1]
        assert "('DiagStaging', 'PrimaryICDCodesWhenTreatingSecondaryId', 'varchar', -1, NULL, NULL, 1)" in guard

    def test_convert_is_alter_column(self, real):
        _, script, _ = real
        assert "ALTER TABLE [dbo].[DiagStagingHN] ALTER COLUMN [HPVStatus] varchar(max) NOT NULL;" in script
        assert "ALTER COLUMN [KeyElementGUID1] uniqueidentifier" in script

    def test_keep_relaxes_to_null_and_drop_drops_the_column(self, syn):
        _, _, b = syn
        text = "\n".join(b)
        assert "ALTER TABLE [dbo].[SYNTHETIC_Plan] ALTER COLUMN [PlanOldNote] varchar(max) NULL;" in text
        assert "ALTER TABLE [dbo].[SYNTHETIC_Plan] DROP COLUMN [PlanObsolete];" in text
        assert "ALTER TABLE [dbo].[SYNTHETIC_Plan] DROP COLUMN [PlanKindId];" in text
        assert "[PlanObsolete] varchar" not in text.split("DROP COLUMN [PlanObsolete]")[1]

    def test_real_keep_of_nullable_columns_needs_no_alter(self, real):
        _, script, _ = real
        assert "ALTER COLUMN [PathologyMolecularTestResult]" not in script  # already nullable
        assert "DROP COLUMN" not in script

    def test_type_change_new_empty_renames_aside_makes_nullable_and_adds_the_new_column(self, real, syn):
        _, _, b = syn
        text = "\n".join(b)
        aside = f"PlanFlagged_pre_{STEM}"
        rename = _first(b, f"EXEC @rc = sp_rename '[dbo].[SYNTHETIC_Plan].[PlanFlagged]', '{aside}', N'COLUMN';")
        add = _first(b, "ALTER TABLE [dbo].[SYNTHETIC_Plan] ADD PlanFlagged bit NULL;")
        assert rename < add
        assert f"ALTER COLUMN [{aside}]" not in text  # PlanFlagged was already nullable
        # real pair: the new_empty toggle keeps the old decimal column; no aside rename is needed there
        assert "_pre_" not in real[1]

    def test_aside_column_that_was_not_null_becomes_nullable(self):
        old, new = _pair([_a("Note", 1)], [_a("Note", 1, "Integer")])
        b = _small(old, new, type_changes=[_tc("Note", "varchar(max)", "int", decision="new_empty")],
                   backfills=[_bf("Note", "0")])
        text = "\n".join(b)
        aside = "Note_pre_b"
        assert f"EXEC @rc = sp_rename '[dbo].[{T}].[Note]', '{aside}', N'COLUMN';" in text
        assert f"ALTER TABLE [dbo].[{T}] ALTER COLUMN [{aside}] varchar(max) NULL;" in text
        assert f"ALTER TABLE [dbo].[{T}] ADD [Note] int NOT NULL CONSTRAINT DF_mig_1 DEFAULT '0' WITH VALUES;" in text

    def test_new_empty_toggle_adds_the_new_column_and_leaves_the_old_to_its_removal(self, syn):
        _, _, b = syn
        text = "\n".join(b)
        assert ("ALTER TABLE [dbo].[SYNTHETIC_Plan] ADD [PlanKindCount] int NOT NULL CONSTRAINT DF_mig_1 "
                "DEFAULT '0' WITH VALUES;") in text
        assert "sp_rename '[dbo].[SYNTHETIC_Plan].[PlanKindId]'" not in text

    def test_backfill_adds_with_values_then_drops_the_temporary_default(self, syn, real):
        _, _, b = syn
        site = ("ALTER TABLE [dbo].[SYNTHETIC_Plan] ADD [PlanSite] varchar(max) NOT NULL CONSTRAINT DF_mig_2 "
                "DEFAULT 'Unknown' WITH VALUES;")
        add = _first(b, site)
        drop = _first(b, "ALTER TABLE [dbo].[SYNTHETIC_Plan] DROP CONSTRAINT DF_mig_2;")
        assert add < drop
        assert real[1].count("WITH VALUES;") == 8 and real[1].count("DROP CONSTRAINT DF_mig_") == 8
        assert _kept_temp_defaults("\n".join(b)) == set() and _kept_temp_defaults(real[1]) == set()

    def test_backfill_equal_to_the_fresh_build_default_adds_it_unnamed(self):
        old, new = _pair([_a("Note", 1)], [_a("Note", 1), _a("Site", 2)])
        new = _retype(new, T, "Site", "varchar(max)", default="'Unknown'")
        text = "\n".join(_small(old, new, backfills=[_bf("Site", "Unknown")]))
        assert f"ALTER TABLE [dbo].[{T}] ADD [Site] varchar(max) NOT NULL DEFAULT 'Unknown' WITH VALUES;" in text
        assert "DF_mig_" not in text and "DROP CONSTRAINT" not in text  # #284: a kept DF_mig_1 broke a later step

    def test_backfill_differing_from_the_fresh_default_drops_the_temp_and_restores_the_default(self):
        old, new = _pair([_a("Note", 1)], [_a("Note", 1), _a("Site", 2)])
        new = _retype(new, T, "Site", "varchar(max)", default="'='")
        text = "\n".join(_small(old, new, backfills=[_bf("Site", "x")]))
        assert "DROP CONSTRAINT DF_mig_1;" in text
        assert f"ALTER TABLE [dbo].[{T}] ADD DEFAULT '=' FOR [Site];" in text
        assert "DF_mig_2" not in text and _kept_temp_defaults(text) == set()

    def test_nullable_backfill_adds_the_column_null_without_values_or_temp_default(self):
        old, new = _pair([_a("Note", 1)], [_a("Note", 1), _a("Margin", 2, values=("Negative", "Positive"))])
        text = "\n".join(_small(old, new, backfills=[_nb("MarginId")]))
        assert f"ALTER TABLE [dbo].[{T}] ADD [MarginId] varchar(32) NULL;" in text
        assert "WITH VALUES" not in text and "DF_mig_" not in text

    def test_nullable_backfill_restores_the_fresh_build_default_separately(self):
        old, new = _pair([_a("Note", 1)], [_a("Note", 1), _a("Margin", 2, values=("Negative", "Positive"))])
        new = _retype(new, T, "MarginId", "varchar(32)", default="'Negative'")
        text = "\n".join(_small(old, new, backfills=[_nb("MarginId")]))
        assert f"ALTER TABLE [dbo].[{T}] ADD [MarginId] varchar(32) NULL;" in text
        assert f"ALTER TABLE [dbo].[{T}] ADD DEFAULT 'Negative' FOR [MarginId];" in text
        assert "WITH VALUES" not in text and "DF_mig_" not in text

    def test_nullable_addition_uses_the_generator_column_text(self):
        old, new = _pair([_a("Note", 1)], [_a("Note", 1), _a("Extra", 2, allow="Yes")])
        text = "\n".join(_small(old, new))
        assert f"ALTER TABLE [dbo].[{T}] ADD Extra varchar(max) NULL;" in text

    def test_table_rename_renames_table_history_pk_and_every_child_fk_column(self, syn):
        _, _, b = syn
        i = _first(b, "EXEC @rc = sp_rename '[dbo].[SYNTHETIC_Course]', 'SYNTHETIC_RTCourse';")
        lines = _body(b[i]).splitlines()
        assert lines[0] == "DECLARE @rc int;" and set(lines[2::2]) == {RENAME_CHECK}  # each rename is checked
        assert lines[1::2] == [
            "EXEC @rc = sp_rename '[dbo].[SYNTHETIC_Course]', 'SYNTHETIC_RTCourse';",
            "EXEC @rc = sp_rename '[dbo].[SYNTHETIC_CourseHistory]', 'SYNTHETIC_RTCourseHistory';",
            "EXEC @rc = sp_rename '[dbo].[SYNTHETIC_RTCourse].[SYNTHETIC_CourseId]', 'SYNTHETIC_RTCourseId', N'COLUMN';",
            "EXEC @rc = sp_rename '[dbo].[SYNTHETIC_Plan].[SYNTHETIC_CourseId]', 'SYNTHETIC_RTCourseId', N'COLUMN';",
        ]
        # the inner column rename uses the NEW table name and comes after the table rename
        inner = _first(b, "EXEC @rc = sp_rename '[dbo].[SYNTHETIC_RTCourse].[CourseIntent]', 'RTCourseIntent', N'COLUMN';")
        assert i < inner

    def test_table_drop_comes_after_its_fks_are_dropped(self, syn):
        _, _, b = syn
        drop_fk = _first(b, "[fk_SYNTHETIC_Legacy_Patient]")
        assert drop_fk < _first(b, "SET (SYSTEM_VERSIONING = OFF)")

    def test_new_tables_are_the_generators_fresh_build_ddl_before_the_fks(self, real):
        validated, _, b = real
        model = O3DataModel(str(REAL_DIR / validated.new.schema_file))
        creators = {c.table_name: c for c in (KeyElementTableCreator(SupportedSQLServers.MSSQL, ke, phi_allowed=True)
                                              for ke in model.key_elements.values())}
        assert len(validated.diff.added_tables) == 19
        new_batch = _first(b, "CREATE TABLE")
        for name in validated.diff.added_tables:
            assert creators[name].sql_table().rstrip("\n") in b[new_batch]
        # the value tables of the new multi columns and of the added tables are created in the same batch (#270):
        # each is the fresh build's ValueTableCreator text, and a value table the old schema already had is not
        old_multi = {(t.name, c.name) for t in validated.old.tables.values() for c in t.columns if c.multi}
        value_tables = value_table_creators(model, SupportedSQLServers.MSSQL, True)
        created = [vt for vt in value_tables if (vt.parent_table_name, vt.column_name) not in old_multi]
        assert len(created) == 24
        for vt in value_tables:
            assert (vt.table_name in b[new_batch]) == (vt in created), vt.table_name
        for vt in created:
            assert vt.sql_table().rstrip("\n") in b[new_batch]
        assert b[new_batch].count("CREATE TABLE") == 19 + len(created)
        assert new_batch < _first(b, "ADD CONSTRAINT fk_")

    def test_missing_schemas_dir_refuses_when_the_to_schema_is_needed(self):
        for name in ("real", "syn"):
            validated, _ = _generated(name)
            with pytest.raises(MigrationScriptError, match="schemas_dir"):
                migration_script(validated, ",".join(validated.new.build_flags))

    def test_schema_file_that_differs_from_the_decisions_sha_is_refused(self, tmp_path):
        validated, _ = _generated("syn")
        (tmp_path / validated.new.schema_file).write_text("[]", encoding="utf-8")
        with pytest.raises(MigrationScriptError, match="SHA-256"):
            migration_script(validated, ",".join(validated.new.build_flags), schemas_dir=tmp_path)

    def test_schema_file_with_converted_line_endings_is_refused_with_a_hint(self, tmp_path):
        validated, _ = _generated("syn")
        committed = (SYN_DIR / validated.new.schema_file).read_bytes()
        converted = committed.replace(b"\n", b"\r\n") if b"\r\n" not in committed else committed.replace(b"\r\n", b"\n")
        (tmp_path / validated.new.schema_file).write_bytes(converted)
        with pytest.raises(MigrationScriptError, match=r"SHA-256.*only in line endings \(CRLF/LF\)"):
            migration_script(validated, ",".join(validated.new.build_flags), schemas_dir=tmp_path)

    def test_mismatched_to_schema_file_is_read_once(self, tmp_path, monkeypatch):
        validated, _ = _generated("syn")
        (tmp_path / validated.new.schema_file).write_text("[]", encoding="utf-8")
        reads = []
        real = Path.read_bytes
        monkeypatch.setattr(Path, "read_bytes", lambda self: reads.append(self.name) or real(self))
        with pytest.raises(MigrationScriptError, match="SHA-256"):
            migration_script(validated, ",".join(validated.new.build_flags), schemas_dir=tmp_path)
        assert reads.count(validated.new.schema_file) == 1

    def test_flags_must_be_canonical_and_equal_the_validated_flags(self):
        validated, _ = _generated("syn")
        with pytest.raises(ValueError, match="not canonical"):
            migration_script(validated, "phi_allowed,include_lookup", schemas_dir=SYN_DIR)
        with pytest.raises(ValueError, match="differ"):
            migration_script(validated, "include_lookup,phi_allowed", schemas_dir=SYN_DIR)

    def test_the_flag_check_runs_before_the_differ_check(self):
        validated, _ = _generated("syn")  # validated with include_lookup,include_patient_hash,phi_allowed
        for bad in ("phi_allowed", "include_patient_hash,phi_allowed", ""):
            with pytest.raises(ValueError, match="not canonical: include_lookup is required") as info:
                migration_script(validated, bad, schemas_dir=SYN_DIR)
            assert "differ" not in str(info.value)

    def test_a_column_with_a_default_that_must_change_is_refused(self):
        old, new = _pair([_a("Note", 1)], [_a("Note", 1)])
        old = _retype(old, T, "Note", "varchar(10)", default="'x'")
        with pytest.raises(MigrationScriptError, match="DEFAULT"):
            _small(old, new)

    @pytest.mark.parametrize("schemas", ["real", "syn"])
    def test_every_rename_is_checked_and_its_batch_declares_the_return_code(self, schemas):
        b = _batches(_generated(schemas)[1])
        for batch in b:
            lines = batch.splitlines()
            renames = [i for i, line in enumerate(lines) if "sp_rename" in line]
            assert all(lines[i].startswith("EXEC @rc = sp_rename ") and lines[i + 1] == RENAME_CHECK for i in renames)
            assert not renames or lines[1] == "DECLARE @rc int;"
        assert any("sp_rename" in batch for batch in b)

    def test_aria_source_key_rows_are_deleted_for_a_dropped_and_renamed_for_a_renamed_table(self, syn):
        (batch,) = [x for x in syn[2] if "AriaSourceKey" in x]
        found = "IF OBJECT_ID(N'dbo.AriaSourceKey', N'U') IS NOT NULL"
        assert _body(batch).splitlines() == [
            f"{found} DELETE FROM [dbo].[AriaSourceKey] WHERE O3Table = 'SYNTHETIC_Legacy';",
            f"{found} UPDATE [dbo].[AriaSourceKey] SET O3Table = 'SYNTHETIC_RTCourse' WHERE O3Table = 'SYNTHETIC_Course';",
        ]


class TestDefaultOfASurvivingColumn:
    """A column that stays takes the to schema's DEFAULT; the old constraint is unnamed, so its name is looked up."""

    ADD = f"ALTER TABLE [dbo].[{T}] ADD DEFAULT '=' FOR [Note];"

    @staticmethod
    def _drop(table: str = T, column: str = "Note") -> list[str]:
        return ["SET @df = NULL;",
                f"SELECT @df = 'ALTER TABLE [dbo].[{table}] DROP CONSTRAINT ' + QUOTENAME(d.name) "
                f"FROM sys.default_constraints d JOIN sys.columns c ON c.default_object_id = d.object_id "
                f"WHERE c.object_id = OBJECT_ID('[dbo].[{table}]') AND c.name = '{column}';",
                "IF @df IS NOT NULL EXEC sp_executesql @df;"]

    @staticmethod
    def _script(old_default: str | None, new_default: str | None) -> list[str]:
        old, new = _pair([_a("Note", 1)], [_a("Note", 1)])
        return _small(_retype(old, T, "Note", "varchar(max)", default=old_default),
                      _retype(new, T, "Note", "varchar(max)", default=new_default))

    def _swap(self, batches: list[str]) -> list[str]:
        (batch,) = [b for b in batches if "DEFAULT" in b or "@df" in b]
        return _body(batch).splitlines()

    def test_a_changed_default_drops_the_old_one_by_its_looked_up_name_then_adds_the_new_one(self):
        b = self._script("'<'", "'='")
        assert self._swap(b) == ["DECLARE @df nvarchar(max);", *self._drop(), self.ADD]
        assert f"('{T}', 'Note', 'varchar', -1, NULL, NULL, 0)" in b[1]  # the catalog guard expects the column

    def test_a_default_only_the_from_schema_has_is_dropped(self):
        assert self._swap(self._script("'<'", None)) == ["DECLARE @df nvarchar(max);", *self._drop()]

    def test_a_default_only_the_to_schema_has_is_added(self):
        assert self._swap(self._script(None, "'='")) == [self.ADD]

    @pytest.mark.parametrize("default", [None, "'='"])
    def test_an_unchanged_default_is_left_alone(self, default):
        text = "\n".join(self._script(default, default))
        assert "DEFAULT" not in text and "@df" not in text

    def test_a_renamed_column_swaps_under_its_new_name(self):
        old, new = _pair([_a("Old", 1)], [_a("New", 1)])
        old = _retype(old, T, "Old", "varchar(max)", default="'<'")
        new = _retype(new, T, "New", "varchar(max)", default="'='")
        b = _small(old, new, columns=[_ren("Old", "New")])
        assert self._swap(b) == ["DECLARE @df nvarchar(max);", *self._drop(column="New"),
                                 f"ALTER TABLE [dbo].[{T}] ADD DEFAULT '=' FOR [New];"]
        assert _first(b, "sp_rename") < _first(b, "@df")

    def test_a_default_added_before_two_are_dropped_still_declares_the_variable_once(self):
        columns = [_a("Note", 1), _a("Second", 2), _a("Third", 3)]
        old, new = _pair(columns, columns)
        new = _retype(new, T, "Note", "varchar(max)", default="'='")
        for name in ("Second", "Third"):
            old = _retype(old, T, name, "varchar(max)", default="'<'")
        assert self._swap(_small(old, new)) == [
            self.ADD, "DECLARE @df nvarchar(max);", *self._drop(column="Second"), *self._drop(column="Third")]

    def test_the_2025_07_to_2026_step_moves_the_comparison_type_default(self):
        """The one packaged DEFAULT that changes: the ``=`` member has another code in the 2026 release."""
        table = "ReirradiationEvaluation_DVHMetric"
        pair = []
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            for name in ("O3_20250709", "O3_20261106_Fixed"):
                snapshot = snapshot_schema(REAL_DIR / f"{name}.json", phi_allowed=True)
                keep = dataclasses.replace(snapshot.tables[table], columns=tuple(
                    c for c in snapshot.tables[table].columns if c.name == "DVHMetricComparisonTypeId"))
                pair.append(dataclasses.replace(snapshot, tables={table: keep}))
        b = _tidy(check_decisions(_dec(), *pair), "include_lookup,phi_allowed")
        assert self._swap(b) == [
            "DECLARE @df nvarchar(max);", *self._drop(table, "DVHMetricComparisonTypeId"),
            f"ALTER TABLE [dbo].[{table}] ADD DEFAULT 'O3_0560040_00011' FOR [DVHMetricComparisonTypeId];"]


# ---------------------------------------------------------------- foreign keys


class TestForeignKeys:
    def test_dropped_fks_are_re_added_with_on_update_no_action(self, real):
        validated, script, b = real
        drops = [ln for ln in _lines(b) if "DROP CONSTRAINT IF EXISTS" in ln]
        assert drops
        add_batch = _first(b, "ADD CONSTRAINT fk_")
        adds = [ln for ln in b[add_batch].splitlines() if ln.startswith("ALTER TABLE")]
        assert all(ln.endswith("ON DELETE NO ACTION ON UPDATE NO ACTION;") for ln in adds)
        added = {re.search(r"ADD CONSTRAINT (\w+)", ln).group(1) for ln in adds}
        dropped = {re.search(r"\[(fk_\w+)\]", ln).group(1) for ln in drops}
        assert added >= {fk.name for fk in validated.diff.fk_added}
        assert dropped <= added | {fk.name for fk in validated.diff.fk_removed}
        # a relationship FK is never lost; the FKs that go are the lookup FKs of coded columns that stop being coded
        # or are renamed (their replacements are added under the new name)
        lost = dropped - added
        by_name = {fk.name: fk for t in validated.old.tables.values() for fk in t.foreign_keys}
        assert lost and all(by_name[n].referenced_table == "StandardValuesLookup" for n in lost)
        assert _first(b, "DROP CONSTRAINT IF EXISTS") < add_batch

    def test_target_fks_come_from_the_generator_verbatim(self, both):
        validated, script, _ = both
        for fk in validated.diff.fk_added:
            assert fk.text.rstrip("\n") in script

    def test_real_pair_touches_dvhcurve_so_its_py_o3_fk_is_dropped_and_re_added(self, real):
        _, script, _ = real
        assert "ALTER TABLE [dbo].[DVHIngestSource] DROP CONSTRAINT IF EXISTS [fk_DVHIngestSource_DVHCurve];" in script
        assert re.search(r"ALTER TABLE DVHIngestSource ADD CONSTRAINT fk_DVHIngestSource_DVHCurve FOREIGN KEY "
                         r"\(DVHCurveId\) REFERENCES DVHCurve \(DVHCurveId\) ON DELETE NO ACTION ON UPDATE NO ACTION;",
                         script)
        # Patient has relaxed columns (rule 6), so its py_o3 FK is dropped and re-added too
        assert "ALTER TABLE [dbo].[PatientIdentifierHash] DROP CONSTRAINT IF EXISTS " \
               "[fk_PatientIdentifierHash_Patient];" in script
        assert re.search(r"ADD CONSTRAINT fk_PatientIdentifierHash_Patient FOREIGN KEY \(PatientId\) REFERENCES "
                         r"Patient \(PatientId\) ON DELETE NO ACTION ON UPDATE NO ACTION;", script)

    def test_synthetic_pair_leaves_the_untouched_py_o3_fks_alone(self, syn):
        _, script, _ = syn
        assert "fk_PatientIdentifierHash_Patient" not in script and "fk_DVHIngestSource_DVHCurve" not in script

    def test_renamed_table_fks_are_dropped_by_old_name_and_added_by_new_name(self, syn):
        _, script, b = syn
        assert "[fk_SYNTHETIC_Course_Patient]" in script and "[fk_SYNTHETIC_Plan_SYNTHETIC_Course]" in script
        assert "ADD CONSTRAINT fk_SYNTHETIC_Plan_SYNTHETIC_RTCourse FOREIGN KEY (SYNTHETIC_RTCourseId)" in script
        assert "ADD CONSTRAINT fk_SYNTHETIC_RTCourse_Patient FOREIGN KEY (PatientId)" in script
        assert "ADD CONSTRAINT fk_SYNTHETIC_Legacy_Patient" not in script

    @staticmethod
    def _touched_patient(flags: str, build_flags: tuple[str, ...]):
        validated, _ = _generated("syn")
        extra = ColumnDef(name="SYNTHETICExtra", text="SYNTHETICExtra varchar(max) NULL", sql_type="varchar(max)",
                          family="text", length=-1, precision=None, scale=None, nullable=True, default=None,
                          numeric_code="SYNTHETIC_9", coded=False, values=(), source="attribute")
        patient = validated.new.tables["Patient"]
        new = dataclasses.replace(validated.new, build_flags=build_flags, tables={
            **validated.new.tables, "Patient": dataclasses.replace(patient, columns=patient.columns + (extra,))})
        old = dataclasses.replace(validated.old, build_flags=build_flags)
        return migration_script(check_decisions(validated.decisions, old, new), flags, schemas_dir=SYN_DIR)

    def test_a_changed_patient_drops_and_re_adds_the_patient_identifier_hash_fk(self):
        script = self._touched_patient("include_lookup,include_patient_hash,phi_allowed",
                                       ("include_lookup", "include_patient_hash", "phi_allowed"))
        assert "ALTER TABLE [dbo].[PatientIdentifierHash] DROP CONSTRAINT IF EXISTS " \
               "[fk_PatientIdentifierHash_Patient];" in script
        assert re.search(r"ADD CONSTRAINT fk_PatientIdentifierHash_Patient FOREIGN KEY \(PatientId\) REFERENCES "
                         r"Patient \(PatientId\) ON DELETE NO ACTION ON UPDATE NO ACTION;", script)
        assert "ALTER TABLE [dbo].[Patient] ADD SYNTHETICExtra varchar(max) NULL;" in script

    def test_without_the_patient_hash_flag_that_fk_is_not_emitted(self):
        script = self._touched_patient("include_lookup,phi_allowed", ("include_lookup", "phi_allowed"))
        assert "PatientIdentifierHash" not in script
        assert "fk_DVHIngestSource_DVHCurve" not in script  # DVHCurve is not changed here
        assert "fk_SYNTHETIC_RTCourse_Patient" in script

    def test_kept_table_fk_to_a_dropped_parent_is_dropped_and_not_re_added(self):
        keep = [_ke(T, "O3_1", [_a("X", 1)])]
        old = _snap(*keep, _ke("SYNTHETICPA", "O3_2", [_attr("SYNTHETICPA_V", "O3_2_1")]),
                    _ke("SYNTHETICKid", "O3_3", [_attr("SYNTHETICKid_W", "O3_3_1")], parents=("SYNTHETICPA",)))
        new = _snap(*keep)
        text = "\n".join(_tidy(check_decisions(_dec(removals=[_rem(None, "drop", table="SYNTHETICPA"),
                                                              _rem(None, "keep", table="SYNTHETICKid")]), old, new)))
        assert "ALTER TABLE [dbo].[SYNTHETICKid] DROP CONSTRAINT IF EXISTS [fk_SYNTHETICKid_SYNTHETICPA];" in text
        assert "ADD CONSTRAINT fk_SYNTHETICKid_SYNTHETICPA" not in text
        assert "DROP TABLE [dbo].[SYNTHETICPA];" in text and "DROP TABLE [dbo].[SYNTHETICKid]" not in text
        assert text.count("SYSTEM_VERSIONING = OFF") == 1

    def test_kept_table_fk_to_a_surviving_changed_parent_is_re_added(self):
        old = _snap(_ke(T, "O3_1", [_a("X", 1)]),
                    _ke("SYNTHETICKid", "O3_3", [_attr("SYNTHETICKid_W", "O3_3_1")], parents=(T,)))
        new = _snap(_ke(T, "O3_1", [_a("X", 1), _a("Extra", 2, allow="Yes")]))
        text = "\n".join(_tidy(check_decisions(_dec(removals=[_rem(None, "keep", table="SYNTHETICKid")]), old, new)))
        assert f"ALTER TABLE [dbo].[SYNTHETICKid] DROP CONSTRAINT IF EXISTS [fk_SYNTHETICKid_{T}];" in text
        assert f"ADD CONSTRAINT fk_SYNTHETICKid_{T} FOREIGN KEY ({T}Id) REFERENCES {T} ({T}Id)" in text

    def test_untouched_kept_table_keeps_its_fk_without_a_drop(self):
        old = _snap(_ke(T, "O3_1", [_a("X", 1)]),
                    _ke("SYNTHETICKid", "O3_3", [_attr("SYNTHETICKid_W", "O3_3_1")], parents=(T,)))
        new = _snap(_ke(T, "O3_1", [_a("X", 1)]))
        text = "\n".join(_tidy(check_decisions(_dec(removals=[_rem(None, "keep", table="SYNTHETICKid")]), old, new)))
        assert "SYNTHETICKid" not in text.split("BEGIN TRANSACTION;")[1]


# ---------------------------------------------------------------- StandardValuesLookup MERGE


def _merge_rows(script: str) -> list[tuple[str, ...]]:
    """(KeyElement, Attribute, label as written, NumericCode); the label is a raw value name through ``_lit`` (#19)."""
    return [tuple(m) for m in re.findall(r"^\('([^']*)', '([^']*)', (.+), '([^']*)'\)[,;]$", script, re.M)]


class TestLookupMerge:
    def test_merge_shape(self, syn):
        _, _, b = syn
        merge = b[_first(b, "MERGE [dbo].[StandardValuesLookup]")]
        assert "USING @src AS s ON t.NumericCode = s.NumericCode" in merge
        matched = re.search(r"WHEN MATCHED AND \((.*)\) THEN", merge).group(1)
        for column in ("KeyElement", "Attribute", "StandardValueItemName"):
            assert f"t.{column} COLLATE Latin1_General_BIN2 <> s.{column} COLLATE Latin1_General_BIN2" in matched
        assert "t.ActiveFlag = 0" in matched
        assert "ActiveFlag = 1, HistoryUser = 'py-o3 migrate'" in merge
        assert "WHEN NOT MATCHED BY TARGET THEN" in merge and "INSERT (KeyElement, Attribute, StandardValueItemName, " \
                                                                "NumericCode, HistoryUser)" in merge
        assert "WHEN NOT MATCHED BY SOURCE AND t.ActiveFlag = 1 THEN" in merge
        assert "UPDATE SET ActiveFlag = 0, HistoryUser = 'py-o3 migrate';" in merge
        assert merge.count("UPDATE SET") == 2 and merge.rstrip().endswith("HistoryUser = 'py-o3 migrate';")
        # after the pre-checks, before every FK drop and add and the DDL (a coded column's FK needs the lookup rows)
        at = _first(b, "MERGE [dbo].[StandardValuesLookup]")
        first_change = min(_first(b, "DROP CONSTRAINT IF EXISTS"), _first(b, "ADD CONSTRAINT fk_"),
                           _first(b, "sp_rename"), _first(b, "ALTER TABLE", 2))
        assert _first(b, "DECLARE @n int") < at < first_change
        assert at < _first(b, "ADD CONSTRAINT fk_") < _first(b, "INSERT INTO [dbo].[O3SchemaVersion]")

    def test_source_rows_equal_the_fresh_builds_insert_rows(self, syn):
        validated, script, _ = syn
        model = O3DataModel(str(SYN_DIR / validated.new.schema_file))
        lookup = create_standard_value_lookup_table(model, SupportedSQLServers.MSSQL)
        fresh = [tuple(m) for cmd in lookup.insert_commands()
                 for m in re.findall(r"^\('([^']*)', '([^']*)', (.+), '([^']*)', 'db_creation'\)[,;]$", cmd, re.M)]
        assert fresh and sorted((k, a, v, n) for k, a, v, n in fresh) == sorted(_merge_rows(script))

    def test_large_target_is_chunked_below_the_values_cap(self):
        validated = load_decisions(REAL_FILE, REAL_DIR, **REAL_FLAGS)
        flags = canonical_build_flags(**REAL_FLAGS)
        script = migration_script(validated, flags, schemas_dir=REAL_DIR)
        model = O3DataModel(str(REAL_DIR / validated.new.schema_file))
        count = len(create_standard_value_lookup_table(model, SupportedSQLServers.MSSQL).items)
        inserts = re.findall(r"INSERT INTO @src [^\n]*\n((?:\(.*\)[,;]\n?)+)", script)
        sizes = [len(re.findall(r"^\(", block, re.M)) for block in inserts]
        assert count > 1000 and sum(sizes) == count and max(sizes) <= 100 and len(sizes) == -(-count // 100)
        lookup = create_standard_value_lookup_table(model, SupportedSQLServers.MSSQL)
        fresh = [tuple(m) for cmd in lookup.insert_commands()
                 for m in re.findall(r"^\('([^']*)', '([^']*)', (.+), '([^']*)', 'db_creation'\)[,;]$", cmd, re.M)]
        assert len(fresh) == count and sorted(fresh) == sorted(_merge_rows(script))
        assert script.isascii()

    def test_duplicate_numeric_codes_in_the_target_are_refused(self, tmp_path):
        validated = load_decisions(SYN_FILE, SYN_DIR, **SYN_FLAGS)
        model_path = SYN_DIR / validated.new.schema_file
        text = model_path.read_text(encoding="utf-8")
        assert "O3_9000003_9_3" in text
        broken = tmp_path / validated.new.schema_file
        broken.write_text(text.replace("O3_9000003_9_3", "O3_9000003_9_0"), encoding="utf-8")
        patched = copy.deepcopy(validated.decisions)
        patched["to"]["sha256"] = __import__("hashlib").sha256(broken.read_bytes()).hexdigest()
        replaced = ValidatedDecisions(patched, validated.old, validated.new, validated.diff)
        with pytest.raises(MigrationScriptError, match="O3_9000003_9_0"):  # a code reused for another value (#20)
            migration_script(replaced, canonical_build_flags(**SYN_FLAGS), schemas_dir=tmp_path)

    @staticmethod
    def _fake_model(*names: str) -> MagicMock:
        """A model whose one list holds a synthetic value per name, all with the code FAKE_O3_9999999_00001 (#20)."""
        values = []
        for name in names:
            value = MagicMock()
            value.key_element.string_code = "FAKE_KeyElement"
            value.attribute.string_code = "FAKE_KeyElement_Attribute"
            value.value_name = name
            value.numeric_code = "FAKE_O3_9999999_00001"
            values.append(value)
        model = MagicMock()
        model.standard_value_lists = {("FAKE_KeyElement", "FAKE_List"): values}
        return model

    def test_a_verbatim_repeated_row_is_merged_once(self):
        lines = mssql_script._lookup_merge_lines(self._fake_model("FAKE name", "FAKE name"))
        assert len(_merge_rows("\n".join(lines))) == 1

    def test_a_code_reused_for_another_value_name_is_refused_naming_the_code(self):
        with pytest.raises(MigrationScriptError, match="FAKE_O3_9999999_00001"):
            mssql_script._lookup_merge_lines(self._fake_model("FAKE name", "FAKE other name"))

    def test_the_source_table_label_type_is_the_lookup_column_type(self):
        # @src and the built lookup column must agree: nvarchar(1024), so a NCHAR label is not narrowed to '?' (#255)
        declare = mssql_script._lookup_merge_lines(self._fake_model("FAKE name"))[0]
        lookup = LookupTableCreator(SupportedSQLServers.MSSQL, [])
        assert "StandardValueItemName nvarchar(1024) NOT NULL" in declare
        assert lookup.static_columns["standard_value_item"] in declare

    def test_every_script_merges_the_lookup_whatever_flags_were_given(self, real):
        # REAL_FLAGS names no include_lookup: canonical_build_flags adds it, the MERGE and its guard row follow
        _, script, b = real
        assert "MERGE [dbo].[StandardValuesLookup]" in script
        assert "('StandardValuesLookup', NULL, NULL, NULL, NULL, NULL, NULL)" in b[1]
        assert "'include_lookup,include_patient_hash,phi_allowed'" in script

    def test_a_migration_over_the_merge_limit_is_refused_naming_the_count(self, monkeypatch):
        validated, _ = _generated("syn")  # a synthetic 254 coded columns in the "to" model
        monkeypatch.setattr(mssql_script, "coded_columns",
                            lambda *a, **k: [(f"FAKETable{i}", f"FAKEColumn{i}Id") for i in range(254)])
        with pytest.raises(MigrationScriptError, match=r"254 foreign keys.*253 foreign keys"):
            migration_script(validated, canonical_build_flags(**SYN_FLAGS), schemas_dir=SYN_DIR)

    def test_a_migration_at_exactly_253_is_not_refused(self, monkeypatch):
        validated, _ = _generated("syn")
        monkeypatch.setattr(mssql_script, "coded_columns",
                            lambda *a, **k: [(f"FAKETable{i}", f"FAKEColumn{i}Id") for i in range(253)])
        assert "MERGE [dbo].[StandardValuesLookup]" in migration_script(
            validated, canonical_build_flags(**SYN_FLAGS), schemas_dir=SYN_DIR)


# ---------------------------------------------------------------- literals (quote doubling, ASCII)


class TestLiterals:
    def test_backfill_value_with_a_quote_is_doubled(self):
        decisions = copy.deepcopy(_generated("syn")[0].decisions)
        for entry in decisions["backfills"]:
            if entry["column"] == "PlanSite":
                entry["value"] = "FAKE_O'Brien"
        validated = load_decisions(decisions, SYN_DIR, **SYN_FLAGS)
        script = migration_script(validated, canonical_build_flags(**SYN_FLAGS), schemas_dir=SYN_DIR)
        assert "DEFAULT 'FAKE_O''Brien' WITH VALUES;" in script and "FAKE_O'Brien" not in script

    def test_non_ascii_backfill_is_spliced_with_nchar(self):
        decisions = copy.deepcopy(_generated("syn")[0].decisions)
        for entry in decisions["backfills"]:
            if entry["column"] == "PlanSite":
                entry["value"] = "FAKE_“q”'s"
        validated = load_decisions(decisions, SYN_DIR, **SYN_FLAGS)
        script = migration_script(validated, canonical_build_flags(**SYN_FLAGS), schemas_dir=SYN_DIR)
        assert script.isascii()
        assert "DEFAULT (N'FAKE_' + NCHAR(8220) + N'q' + NCHAR(8221) + N'''s') WITH VALUES;" in script

    def test_flags_and_file_names_are_literals_with_quotes_doubled(self, syn):
        validated, script, b = syn
        assert "'include_lookup,include_patient_hash,phi_allowed'" in script
        patched = copy.deepcopy(validated.decisions)
        patched["to"]["file"] = "FAKE_it's.json"
        replaced = ValidatedDecisions(patched, validated.old, validated.new, validated.diff)
        text = migration_script(replaced, canonical_build_flags(**SYN_FLAGS), schemas_dir=SYN_DIR)
        assert "VALUES ('FAKE_it''s.json'," in text

    def test_messages_never_carry_a_stored_value(self, both):
        _, script, b = both
        for line in script.splitlines():
            if "THROW" in line:
                assert "@msg" in line or "N'guard:" in line or "THROW 50001, N'" in line or line == RENAME_CHECK


# ---------------------------------------------------------------- adopt-build-flags script (AC13)


class TestAdoptBuildFlags:
    def test_guard_then_one_transaction_with_a_temporary_default(self):
        script = adopt_build_flags_script("include_lookup,include_patient_hash,phi_allowed")
        b = _batches(script)
        assert b[0].splitlines()[0] == ":on error exit" and script.isascii()
        guard = b[1]
        assert guard.startswith("SET XACT_ABORT ON;") and guard.rstrip().endswith("BEGIN TRANSACTION;")
        assert "NOEXEC" not in guard
        assert "IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = N'O3SchemaVersion'" in guard
        assert "IF EXISTS (SELECT 1 FROM sys.columns WHERE object_id = OBJECT_ID(N'dbo.O3SchemaVersion') " \
               "AND name = N'BuildFlags')" in guard
        assert guard.count("THROW 50001") == 2 and guard.rindex("THROW") < guard.index("BEGIN TRANSACTION")
        assert all(x.startswith(PREFIX + "\n") for x in b[2:])
        assert _body(b[2]) == ("ALTER TABLE [dbo].[O3SchemaVersion] ADD [BuildFlags] varchar(256) NOT NULL "
                               "CONSTRAINT DF_O3SchemaVersion_BuildFlags_tmp DEFAULT 'include_lookup,include_patient_hash,phi_allowed' "
                               "WITH VALUES;")
        assert _body(b[3]) == ("ALTER TABLE [dbo].[O3SchemaVersion] DROP CONSTRAINT DF_O3SchemaVersion_BuildFlags_tmp;\n"
                               "COMMIT TRANSACTION;")
        assert len(b) == 4
        assert "UPDATE" not in script and "DELETE" not in script

    def test_the_lookup_only_flags_are_the_default(self):
        assert "DEFAULT 'include_lookup' WITH VALUES;" in adopt_build_flags_script("include_lookup")

    def test_non_canonical_flags_are_refused(self):
        for bad in ("phi_allowed,clean", "bogus", "phi_allowed,phi_allowed"):
            with pytest.raises(ValueError, match="not canonical"):
                adopt_build_flags_script(bad)


class TestRefreshLookup:
    """``lookup_refresh_script``: the step MERGE on a same-version database, guarded on its schema SHA (#56)."""
    FLAGS = dict(phi_allowed=True, include_patient_hash=True)
    PATH = REAL_DIR / "O3_20261106_Fixed.json"

    def test_guards_on_the_schema_sha_and_merges_every_row(self):
        script = lookup_refresh_script(self.PATH, canonical_build_flags(**self.FLAGS))
        assert f"IF @sha IS NULL OR @sha <> '{sha256_of(self.PATH)}'" in script
        rows = _merge_rows(script)
        assert len(rows) == 1350
        assert ("DVHMetric", "DVHMetric_ComparisonType", "'='", "O3_0430040_00011") in rows  # raw label, not '' (#19)
        assert all(label != "''" for _, _, label, _ in rows)
        assert "MERGE [dbo].[StandardValuesLookup]" in script
        assert "[O3SchemaVersion] (SchemaFile" not in script  # the schema version is unchanged: no version row
        assert script.isascii() and script.count("COMMIT TRANSACTION;") == 1

    def test_shape_guard_then_one_merge_batch(self):
        flags = canonical_build_flags(**self.FLAGS)
        script = lookup_refresh_script(self.PATH, flags)
        b = _batches(script)
        assert len(b) == 3 and b[0].splitlines()[0] == ":on error exit"
        guard = b[1]
        assert guard.startswith("SET XACT_ABORT ON;") and guard.rstrip().endswith("BEGIN TRANSACTION;")
        assert "guard: the newest O3SchemaVersion row is not the schema this script refreshes (SHA-256 differs)" in guard
        assert f"IF @flags <> '{flags}'" in guard
        assert "('StandardValuesLookup', NULL, NULL, NULL, NULL, NULL, NULL)" in guard  # table + its History
        assert b[2].startswith(PREFIX + "\n") and _body(b[2]).endswith("COMMIT TRANSACTION;")

    def test_merge_is_the_migration_steps_merge_unchanged(self):
        flags = canonical_build_flags(**self.FLAGS)
        validated = load_decisions(REAL_FILE, REAL_DIR, **self.FLAGS)
        step = _batches(migration_script(validated, flags, schemas_dir=REAL_DIR))
        merge = step[_first(step, "MERGE [dbo].[StandardValuesLookup]")]
        refresh = _body(_batches(lookup_refresh_script(self.PATH, flags))[2])
        assert refresh == _body(merge) + "\nCOMMIT TRANSACTION;"

    def test_a_refresh_over_the_merge_limit_is_refused(self, monkeypatch):
        monkeypatch.setattr(mssql_script, "coded_columns",
                            lambda *a, **k: [(f"FAKETable{i}", f"FAKEColumn{i}Id") for i in range(254)])
        with pytest.raises(MigrationScriptError, match="254"):
            lookup_refresh_script(self.PATH, canonical_build_flags(**self.FLAGS))
        monkeypatch.setattr(mssql_script, "coded_columns",
                            lambda *a, **k: [(f"FAKETable{i}", f"FAKEColumn{i}Id") for i in range(253)])
        assert "MERGE [dbo].[StandardValuesLookup]" in lookup_refresh_script(self.PATH,
                                                                             canonical_build_flags(**self.FLAGS))

    def test_non_canonical_flags_are_refused(self):
        with pytest.raises(ValueError, match="not canonical"):
            lookup_refresh_script(self.PATH, "phi_allowed,include_lookup")


class TestCheckFlags:
    """
    ``_check_flags`` needs ``include_lookup`` (every build has the lookup, #253) and a canonical string.

    Two messages: a string whose stripped comma-separated tokens lack ``include_lookup`` is told it is required; one
    that names it but is unsorted, repeated, unknown or has empty or padded segments is told only that it is not
    canonical.
    """

    @staticmethod
    def _message(flags: str) -> str:
        return (f"build flags {flags!r} are not canonical: include_lookup is required "
                f"(use api.workflow.canonical_build_flags)")

    @staticmethod
    def _malformed(flags: str) -> str:
        return f"build flags {flags!r} are not canonical (use api.workflow.canonical_build_flags)"

    def test_flags_without_include_lookup_are_refused_with_the_required_message(self):
        for bad in ("", "phi_allowed", "include_patient_hash,phi_allowed", "clean", "phi_allowed,bogus", "phi_allowed,"):
            with pytest.raises(ValueError) as info:
                mssql_script._check_flags(bad)
            assert str(info.value) == self._message(bad)

    def test_malformed_flags_that_name_include_lookup_get_the_other_message(self):
        for bad in ("include_lookup,bogus", "phi_allowed,include_lookup", "include_lookup,include_lookup",
                    "include_lookup,", ",include_lookup", "include_lookup,,phi_allowed", "clean, include_lookup",
                    " include_lookup"):
            with pytest.raises(ValueError) as info:
                mssql_script._check_flags(bad)
            assert str(info.value) == self._malformed(bad)
            assert "include_lookup is required" not in str(info.value)

    def test_adopt_refuses_a_trailing_comma_with_the_malformed_message(self):
        with pytest.raises(ValueError) as info:
            adopt_build_flags_script("include_lookup,")
        assert str(info.value) == self._malformed("include_lookup,")

    def test_every_canonical_flag_string_passes(self):
        for clean in (False, True):
            for include_patient_hash in (False, True):
                for phi_allowed in (False, True):
                    mssql_script._check_flags(canonical_build_flags(clean=clean,
                                                                    include_patient_hash=include_patient_hash,
                                                                    phi_allowed=phi_allowed))

    def test_the_readme_quotes_both_messages(self):
        text = " ".join((ROOT / "src" / "Resources" / "migrations" / "README.md").read_text(encoding="utf-8").split())
        for sample in ("phi_allowed", "include_lookup,bogus"):
            with pytest.raises(ValueError) as info:
                mssql_script._check_flags(sample)
            assert str(info.value).replace(repr(sample), "'<flags>'") in text

    def test_the_canonical_flags_pass(self):
        mssql_script._check_flags(canonical_build_flags())
        mssql_script._check_flags(canonical_build_flags(clean=True, include_patient_hash=True, phi_allowed=True))
        mssql_script._check_flags("include_lookup")

    def test_every_public_function_refuses_flags_without_include_lookup(self):
        validated, _ = _generated("syn")
        with pytest.raises(ValueError, match="include_lookup is required"):
            migration_script(validated, "include_patient_hash,phi_allowed", schemas_dir=SYN_DIR)
        with pytest.raises(ValueError, match="include_lookup is required"):
            lookup_refresh_script(TestRefreshLookup.PATH, "include_patient_hash,phi_allowed")
        with pytest.raises(ValueError, match="include_lookup is required"):
            adopt_build_flags_script("include_patient_hash,phi_allowed")
        with pytest.raises(ValueError, match="include_lookup is required"):
            adopt_build_flags_script("")


GUARD_LINES = ("IF (SELECT COUNT(*) FROM sys.foreign_keys WHERE referenced_object_id = "
               "OBJECT_ID(N'dbo.StandardValuesLookup')) > {limit}\n"
               "    THROW 50001, N'guard: more than {limit} foreign keys reference StandardValuesLookup; "
               "SQL Server cannot MERGE into it', 1;")
RECHECK_LINES = ("IF (SELECT COUNT(*) FROM sys.foreign_keys WHERE referenced_object_id = "
                 "OBJECT_ID(N'dbo.StandardValuesLookup')) > {limit}\n"
                 "    THROW 50002, N'guard: after this step more than {limit} foreign keys reference "
                 "StandardValuesLookup; the step is rolled back', 1;")


class TestLookupForeignKeyGuards:
    """The run-time 253 guard (before BEGIN TRANSACTION) and the count after the FK adds (last batch)."""

    def test_every_migration_script_holds_the_guard_in_its_guard_batch_before_begin_transaction(self, both):
        _, _, b = both
        guard = b[1]
        text = GUARD_LINES.format(limit=253)
        assert guard.count(text) == 1
        assert guard.index(text) < guard.index("BEGIN TRANSACTION;") and guard.rstrip().endswith("BEGIN TRANSACTION;")
        assert guard.index(text) > guard.index("guard: column missing")  # after the version and catalog guards
        assert "DECLARE @n" not in guard

    def test_the_refresh_script_holds_the_guard_in_its_guard_batch(self):
        script = lookup_refresh_script(TestRefreshLookup.PATH, canonical_build_flags(**TestRefreshLookup.FLAGS))
        guard = _batches(script)[1]
        assert guard.count(GUARD_LINES.format(limit=253)) == 1
        assert guard.index(GUARD_LINES.format(limit=253)) < guard.index("BEGIN TRANSACTION;")
        assert "DECLARE @n" not in guard

    def test_the_guard_leaves_the_precheck_batch_match_unchanged(self, both):
        _, _, b = both
        assert [i for i, batch in enumerate(b) if "DECLARE @n int" in batch] == [_first(b, "DECLARE @n int", 2)]

    def test_the_limit_is_read_from_the_foreign_keys_module_when_the_script_is_generated(self, monkeypatch):
        validated, _ = _generated("syn")
        flags = canonical_build_flags(**SYN_FLAGS)
        monkeypatch.setattr(fk_module, "MSSQL_MAX_LOOKUP_FOREIGN_KEYS", 250)
        script = migration_script(validated, flags, schemas_dir=SYN_DIR)
        b = _batches(script)
        assert GUARD_LINES.format(limit=250) in b[1] and RECHECK_LINES.format(limit=250) in b[-1]
        assert "253" not in b[1] and "253" not in b[-1]
        refresh = lookup_refresh_script(TestRefreshLookup.PATH, canonical_build_flags(**TestRefreshLookup.FLAGS))
        assert GUARD_LINES.format(limit=250) in refresh and "253" not in _batches(refresh)[1]

    def test_the_guard_message_differs_from_the_recheck_message_and_carries_no_value(self):
        assert GUARD_LINES.format(limit=253).split("N'")[1] != RECHECK_LINES.format(limit=253).split("N'")[1]
        assert "THROW 50001" in GUARD_LINES and "THROW 50002" in RECHECK_LINES

    def test_the_last_batch_counts_after_the_fk_adds_and_before_the_version_insert_and_commit(self, both):
        _, _, b = both
        text = RECHECK_LINES.format(limit=253)
        last = b[-1]
        assert last.startswith(PREFIX + "\n") and last.count(text) == 1
        assert last.index(text) < last.index("INSERT INTO [dbo].[O3SchemaVersion]") < last.index("COMMIT TRANSACTION;")
        assert "DECLARE @n" not in last and "FOREIGN KEY" not in last
        assert sum("THROW 50002, N'guard:" in batch for batch in b) == 1  # the pre-checks' 50002 THROWs use @msg
        assert _first(b, "ADD CONSTRAINT fk_") < len(b) - 1  # the FK adds are an earlier batch

    def test_the_refresh_script_has_no_recheck_because_it_adds_no_foreign_key(self):
        script = lookup_refresh_script(TestRefreshLookup.PATH, canonical_build_flags(**TestRefreshLookup.FLAGS))
        assert "THROW 50002" not in script


def _index_lines(batches: list[str]) -> list[str]:
    return [line for line in _lines(batches) if " INDEX " in line]


class TestForeignKeyIndexes:
    """An index is dropped and created with its relationship foreign key when the schema diff changes that key."""

    def test_a_renamed_parent_moves_its_own_and_its_childrens_indexes(self, syn):
        assert _index_lines(syn[2]) == [
            "DROP INDEX IF EXISTS [IX_SYNTHETIC_Course_PatientId] ON [dbo].[SYNTHETIC_Course];",
            "DROP INDEX IF EXISTS [IX_SYNTHETIC_Legacy_PatientId] ON [dbo].[SYNTHETIC_Legacy];",
            "DROP INDEX IF EXISTS [IX_SYNTHETIC_Plan_SYNTHETIC_CourseId] ON [dbo].[SYNTHETIC_Plan];",
            "CREATE NONCLUSTERED INDEX IX_SYNTHETIC_Plan_SYNTHETIC_RTCourseId ON SYNTHETIC_Plan (SYNTHETIC_RTCourseId);",
            "CREATE NONCLUSTERED INDEX IX_SYNTHETIC_RTCourse_PatientId ON SYNTHETIC_RTCourse (PatientId);",
        ]
        b = syn[2]
        assert _first(b, "DROP CONSTRAINT IF EXISTS") == _first(b, "DROP INDEX") < _first(b, "sp_rename")
        assert _first(b, "ADD CONSTRAINT fk_") == _first(b, "CREATE NONCLUSTERED INDEX")

    def test_a_changed_parent_leaves_the_indexes_of_its_children_alone(self):
        kid = _ke("SYNTHETICKid", "O3_3", [_attr("SYNTHETICKid_W", "O3_3_1")], parents=(T,))
        old, new = (_snap(_ke(T, "O3_1", attrs), kid) for attrs in ([_a("X", 1)], [_a("X", 1), _a("Y", 2, allow="Yes")]))
        b = _small(old, new)
        assert f"ADD CONSTRAINT fk_SYNTHETICKid_{T}" in "\n".join(b)  # the foreign key is re-added
        assert _index_lines(b) == []

    def test_a_kept_table_keeps_its_indexes(self):
        old = _snap(_ke(T, "O3_1", [_a("X", 1)]),
                    _ke("SYNTHETICKid", "O3_3", [_attr("SYNTHETICKid_W", "O3_3_1")], parents=(T,)))
        new = _snap(_ke(T, "O3_1", [_a("X", 1)]))
        assert _index_lines(_small(old, new, removals=[_rem(None, "keep", table="SYNTHETICKid")])) == []

    def test_a_new_child_table_gets_its_index(self):
        old = _snap(_ke(T, "O3_1", [_a("X", 1)]))
        new = _snap(_ke(T, "O3_1", [_a("X", 1)]), _ke("SYNTHETICKid", "O3_3", [_attr("SYNTHETICKid_W", "O3_3_1")],
                                                      parents=(T,)))
        with patch.object(mssql_script._Builder, "new_tables", return_value=["-- CREATE TABLE (stub)"]):
            b = _small(old, new)
        assert _index_lines(b) == [f"CREATE NONCLUSTERED INDEX IX_SYNTHETICKid_{T}Id ON SYNTHETICKid ({T}Id);"]
        assert _first(b, "CREATE TABLE") < _first(b, "CREATE NONCLUSTERED INDEX")


class TestAddIndexesScript:
    PATH = REAL_DIR / "O3_20261106_Fixed.json"

    def test_guard_then_one_batch_that_creates_each_missing_index(self):
        b = _batches(add_indexes_script(self.PATH, "include_lookup,phi_allowed"))
        assert len(b) == 3 and b[0].splitlines()[0] == ":on error exit"
        guard = b[1]
        assert f"IF @sha IS NULL OR @sha <> '{sha256_of(self.PATH)}'" in guard
        assert "IF @flags <> 'include_lookup,phi_allowed'" in guard and "IF SCHEMA_NAME() <> N'dbo'" in guard
        assert guard.rstrip().endswith("BEGIN TRANSACTION;")
        lines = _body(b[2]).splitlines()
        assert lines.pop() == "COMMIT TRANSACTION;"
        columns = [*foreign_key_columns(O3DataModel(str(self.PATH))), ("DVHIngestSource", "DVHCurveId")]
        assert len(columns) == 73
        assert lines == [line for t, c in columns for line in (
            f"IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE object_id = OBJECT_ID('[dbo].[{t}]') "
            f"AND name = 'IX_{t}_{c}')", "    " + foreign_key_index_text(t, c, SupportedSQLServers.MSSQL).rstrip())]

    def test_it_writes_no_version_row_and_refuses_non_canonical_flags(self):
        assert "INSERT INTO" not in add_indexes_script(self.PATH, "include_lookup")
        with pytest.raises(ValueError, match="not canonical"):
            add_indexes_script(self.PATH, "phi_allowed")


class TestKeptTableForeignKeys:
    """The count after the step: the ``to`` coded columns plus the coded FKs of the tables the step keeps."""

    @staticmethod
    def _kept_pair():
        old = _snap(_ke(T, "O3_1", [_a("X", 1, values=("Low",))]),
                    _ke("SYNTHETICKid", "O3_3", [_attr("SYNTHETICKid_W", "O3_3_1", values=("A", "B")),
                                                 _attr("SYNTHETICKid_V", "O3_3_2", values=("C",)),
                                                 _attr("SYNTHETICKid_N", "O3_3_3")], parents=(T,)))
        return old

    def test_kept_lookup_fks_counts_every_fk_to_the_lookup_on_the_kept_tables_only(self):
        old = self._kept_pair()
        assert mssql_script._kept_lookup_fks(old, {"SYNTHETICKid"}) == 2  # the parent FK and the plain column are not
        assert mssql_script._kept_lookup_fks(old, {T}) == 1
        assert mssql_script._kept_lookup_fks(old, {T, "SYNTHETICKid"}) == 3
        assert mssql_script._kept_lookup_fks(old, set()) == 0
        assert mssql_script._kept_lookup_fks(old, frozenset()) == 0

    @staticmethod
    def _with_kept_fks(count: int) -> ValidatedDecisions:
        """The synthetic pair with its removed table kept (not dropped) and carrying ``count`` coded FKs."""
        validated, _ = _generated("syn")
        [name] = validated.diff.removed_tables
        assert name not in validated.new.tables  # the table the step removes from the schema
        table = validated.old.tables[name]
        fake = tuple(ForeignKey(f"fk_FAKE{i}", name, "StandardValuesLookup", "") for i in range(count))
        old = dataclasses.replace(validated.old, tables={**validated.old.tables, name: dataclasses.replace(
            table, foreign_keys=table.foreign_keys + fake)})
        decisions = copy.deepcopy(validated.decisions)
        [entry] = [e for e in decisions["removals"] if (e["table"], e["column"]) == (name, None)]
        assert entry["decision"] == "drop"
        entry["decision"] = "keep"
        return ValidatedDecisions(decisions, old, validated.new, validated.diff)

    def test_a_kept_table_with_coded_fks_pushes_the_count_over_the_limit(self, monkeypatch):
        flags = canonical_build_flags(**SYN_FLAGS)
        kept = self._with_kept_fks(3)
        assert kept.decisions["removals"][0]["decision"] == "keep"
        assert mssql_script._Builder(kept, flags, SYN_DIR).kept_tables == set(kept.diff.removed_tables)
        # 250 coded columns in the "to" model, three kept FKs: exactly 253 after the step
        monkeypatch.setattr(mssql_script, "coded_columns",
                            lambda *a, **k: [(f"FAKETable{i}", f"FAKEColumn{i}Id") for i in range(250)])
        assert "MERGE [dbo].[StandardValuesLookup]" in migration_script(self._with_kept_fks(3), flags,
                                                                         schemas_dir=SYN_DIR)
        with pytest.raises(MigrationScriptError, match=r"254 foreign keys.*253 foreign keys"):
            migration_script(self._with_kept_fks(4), flags, schemas_dir=SYN_DIR)

    def test_the_same_pair_without_a_kept_table_is_not_pushed_over(self, monkeypatch):
        validated, _ = _generated("syn")
        monkeypatch.setattr(mssql_script, "coded_columns",
                            lambda *a, **k: [(f"FAKETable{i}", f"FAKEColumn{i}Id") for i in range(253)])
        assert "MERGE" in migration_script(validated, canonical_build_flags(**SYN_FLAGS), schemas_dir=SYN_DIR)

    def test_the_referencing_docstring_describes_both_counts(self):
        doc = " ".join(mssql_script._lookup_merge_lines.__doc__.split())
        assert "at MERGE time" in doc and "after the step" in doc and "keeps" in doc


class TestRenamedCodedColumnDrift:
    def test_a_coded_rename_that_drops_a_code_warns_under_the_old_name_and_has_no_membership_check(self):
        old, new = _pair([_a("Old", 1, values=("Low", "High"), codes=("c1", "c2"))],
                         [_a("New", 1, values=("Low",), codes=("c1",))])
        b = _small(old, new, columns=[_ren("OldId", "NewId")])
        pre = _precheck(b)
        for scope in ("current", "history"):
            assert f"warning drift: {T}.OldId ({scope}): " in pre
        assert "NOT IN ('c1')" in pre
        assert "pre-check membership" not in pre and "membership" not in pre
        assert "NewId" not in pre
        assert f"EXEC @rc = sp_rename '[dbo].[{T}].[OldId]', 'NewId', N'COLUMN';" in "\n".join(b)

    def test_the_drift_docstring_says_a_coded_rename_gets_drift_warnings_only(self):
        doc = " ".join(mssql_script._Builder._drift.__doc__.split())
        assert "coded -> coded rename gets drift warnings only, like a same-name column" in doc


class TestSnapshotErrors:
    @staticmethod
    def _broken() -> ColumnDef:
        return _col(coded=True, values=("FAKE_One", "FAKE_Two"), codes=("FAKE_c1",))

    def test_a_backfill_over_a_broken_definition_is_a_script_error_naming_no_code(self):
        with pytest.raises(MigrationScriptError) as info:
            mssql_script._backfill_literal(self._broken(), "FAKE_One")
        assert isinstance(info.value.__cause__, SnapshotError)
        assert "C has 2 value(s) but 1 code(s)" in str(info.value) and "FAKE_" not in str(info.value)

    def test_the_relabel_header_over_a_broken_snapshot_is_a_script_error_naming_no_code(self):
        validated, _ = _generated("syn")
        table = next(t for t in validated.old.tables.values() if any(c.coded for c in t.columns))
        columns = tuple(dataclasses.replace(c, codes=c.codes[:-1]) if c.coded else c for c in table.columns)
        old = dataclasses.replace(validated.old, tables={**validated.old.tables, table.name: dataclasses.replace(
            table, columns=columns)})  # the "from" side: nothing before the header reads its codes
        broken = ValidatedDecisions(validated.decisions, old, validated.new, validated.diff)
        with pytest.raises(MigrationScriptError) as info:
            mssql_script._relabel_lines(broken)
        assert isinstance(info.value.__cause__, SnapshotError)
        assert "value(s) but" in str(info.value) and "O3_" not in str(info.value)
        with pytest.raises(MigrationScriptError) as info:
            migration_script(broken, canonical_build_flags(**SYN_FLAGS), schemas_dir=SYN_DIR)
        assert isinstance(info.value.__cause__, SnapshotError)


class TestTextConversionPredicates:
    """dev-review-4-1/4-2/4-4: text conversions SQL Server accepts while changing the value must be caught."""

    @staticmethod
    def _col(sql_type: str, family: str, precision=None, scale=None) -> ColumnDef:
        return ColumnDef(name="C", text=f"C {sql_type} NULL", sql_type=sql_type, family=family, length=None,
                         precision=precision, scale=scale, nullable=True, default=None, numeric_code=None,
                         coded=False, values=(), source="attribute")

    def test_text_to_number_parses_exactly_and_compares_the_result(self):
        text = self._col("varchar(max)", "text")
        for target in (self._col("int", "number", 10, 0), self._col("decimal(19,9)", "number", 19, 9)):
            name, predicate = mssql_script._convert_check(text, target)
            assert name == "convert-text-to-number"
            assert "TRY_CONVERT(decimal(38,18), TRIM(" in predicate  # '-' and '+' do not parse: abort
            assert f"<> CONVERT(decimal(38,18), TRY_CONVERT({target.sql_type}, [C]))" in predicate  # rounding aborts

    def test_text_to_bit_accepts_only_exact_spellings(self):
        name, predicate = mssql_script._convert_check(self._col("varchar(max)", "text"), self._col("bit", "bit"))
        assert name == "convert-text-to-bit"
        assert "NOT IN ('0', '1', 'TRUE', 'FALSE')" in predicate and "OR TRY_CONVERT(bit, [C]) IS NULL" in predicate


class TestPreCheckLocks:
    """Codex P1 on PR #25: a concurrent writer must not slip a value in between a pre-check and its ALTER."""

    def test_every_pre_checked_current_table_is_locked_before_its_checks(self, both):
        _, _, b = both
        pre = _precheck(b)
        aborts = r"SELECT @n = COUNT\(\*\) FROM \[dbo\]\.\[(\w+)\] WHERE [^\n]*\nIF @n > 0 BEGIN SET @msg = CONCAT\('pre-check"
        checked = set(re.findall(aborts, pre))
        current = {t for t in checked if not t.endswith("History")}
        assert current
        for table in current:
            lock = f"SELECT @n = COUNT(*) FROM [dbo].[{table}] WITH (TABLOCKX, HOLDLOCK);"
            assert lock in pre, table
            assert pre.index(lock) < pre.index(f"FROM [dbo].[{table}] WHERE"), table


# ---------------------------------------------------------------- coded columns store codes (#253)


class TestCodedColumns:
    def test_a_name_backfill_is_written_as_its_code(self):
        old, new = _pair([_a("Note", 1)], [_a("Note", 1), _a("Level", 2, values=("Low", "Known"), codes=("c1", "c2"))])
        text = "\n".join(_small(old, new, backfills=[_bf("LevelId", "Known")]))
        assert "ADD [LevelId] varchar(32) NOT NULL CONSTRAINT DF_mig_1 DEFAULT 'c2' WITH VALUES;" in text
        assert "Known" not in text
        assert "DROP CONSTRAINT DF_mig_1;" in text  # the fresh build has no default on this column

    def test_a_backfill_equal_to_the_fresh_default_code_adds_it_unnamed(self):
        old, new = _pair([_a("Note", 1)], [_a("Note", 1), _a("Level", 2, values=("=", "Known"), codes=("c1", "c2"))])
        new = _retype(new, T, "LevelId", "varchar(32)", default="'c1'")  # the fresh build's DEFAULT is the code of '='
        text = "\n".join(_small(old, new, backfills=[_bf("LevelId", "=")]))
        assert "ADD [LevelId] varchar(32) NOT NULL DEFAULT 'c1' WITH VALUES;" in text and "'='" not in text
        assert "DF_mig_" not in text

    def test_the_real_comparison_type_backfill_stores_the_equal_to_code_not_the_name(self, real):
        script = real[1]
        assert ("ALTER TABLE [dbo].[DVHMetric] ADD [ComparisonTypeId] varchar(32) NOT NULL CONSTRAINT DF_mig_1 "
                "DEFAULT 'O3_0430040_00011' WITH VALUES;") in script
        assert "DEFAULT '='" not in script

    def test_a_backfill_name_the_list_cannot_resolve_is_refused_not_guessed(self):
        listed = _col(coded=True, values=("A", "A"), codes=("c1", "c2"))
        with pytest.raises(MigrationScriptError, match="ambiguous"):
            mssql_script._backfill_literal(listed, "A")
        with pytest.raises(MigrationScriptError, match="not in the list"):
            mssql_script._backfill_literal(listed, "B")
        assert mssql_script._backfill_literal(_col(), "plain") == "'plain'"

    def test_a_new_coded_column_gets_its_lookup_fk_after_the_merge_and_after_the_column(self):
        old, new = _pair([_a("Note", 1)], [_a("Note", 1), _a("Level", 2, values=("Low", "High"), allow="Yes")])
        b = _small(old, new)
        merge, add_col, add_fk = (_first(b, n) for n in (
            "-- StandardValuesLookup MERGE (stub)", f"ALTER TABLE [dbo].[{T}] ADD LevelId varchar(32) NULL;",
            f"ADD CONSTRAINT fk_{T}_LevelId FOREIGN KEY (LevelId) REFERENCES StandardValuesLookup (NumericCode)"))
        assert merge < add_col < add_fk
        assert not any("DROP CONSTRAINT IF EXISTS" in x for x in b)  # nothing to drop for a new column

    def test_a_touched_coded_column_drops_and_re_adds_its_fk_around_the_alter(self):
        old, new = _pair([_a("Level", 1, values=("Low", "High"), allow="Yes")],
                         [_a("Level", 1, values=("Low", "High"), allow="No")])
        b = _small(old, new)
        drop = _first(b, f"ALTER TABLE [dbo].[{T}] DROP CONSTRAINT IF EXISTS [fk_{T}_LevelId];")
        alter = _first(b, f"ALTER TABLE [dbo].[{T}] ALTER COLUMN [LevelId] varchar(32) NOT NULL;")
        add = _first(b, f"ADD CONSTRAINT fk_{T}_LevelId FOREIGN KEY (LevelId) REFERENCES StandardValuesLookup")
        assert drop < alter < add

    def test_a_dropped_coded_column_drops_its_fk_first_and_does_not_re_add_it(self):
        old, new = _pair([_a("Note", 1), _a("Level", 2, values=("Low", "High"), allow="Yes")], [_a("Note", 1)])
        text_batches = _small(old, new, removals=[_rem("LevelId")])
        drop_fk = _first(text_batches, f"DROP CONSTRAINT IF EXISTS [fk_{T}_LevelId];")
        drop_col = _first(text_batches, f"ALTER TABLE [dbo].[{T}] DROP COLUMN [LevelId];")
        assert drop_fk < drop_col
        assert f"ADD CONSTRAINT fk_{T}_LevelId" not in "\n".join(text_batches)

    def test_a_renamed_coded_column_drops_the_old_fk_and_adds_the_new_one(self):
        old, new = _pair([_a("Old", 1, values=("Low",))], [_a("New", 1, values=("Low",))])
        text = "\n".join(_small(old, new, columns=[_ren("OldId", "NewId")]))
        assert f"DROP CONSTRAINT IF EXISTS [fk_{T}_OldId];" in text
        assert f"ADD CONSTRAINT fk_{T}_NewId FOREIGN KEY (NewId) REFERENCES StandardValuesLookup" in text
        assert f"ADD CONSTRAINT fk_{T}_OldId" not in text

    def test_every_coded_fk_of_the_real_target_is_re_added_when_its_table_is_touched(self, real):
        validated, script, _ = real
        patient = [fk for fk in validated.new.tables["Patient"].foreign_keys if fk.referenced_table == "StandardValuesLookup"]
        assert patient
        old_fk_names = {fk.name for t in validated.old.tables.values() for fk in t.foreign_keys}
        on_parent = [fk for fk in patient if fk.table == "Patient"]
        assert on_parent and len(on_parent) < len(patient)
        for fk in on_parent:
            assert fk.text.rstrip("\n") in script
            assert f"ALTER TABLE [dbo].[Patient] DROP CONSTRAINT IF EXISTS [{fk.name}];" in script
        # the Patient_Race foreign key (#270) is on the value table, which the step keeps: it is neither dropped nor
        # added again, because the table and its FK are unchanged
        for fk in (f for f in patient if f.table != "Patient"):
            assert fk.name in old_fk_names and fk.text.rstrip("\n") not in script
            assert f"[{fk.name}]" not in script

    def test_the_script_builds_its_dialect_through_get_dialect(self):
        source = (ROOT / "src" / "migrations" / "mssql_script.py").read_text(encoding="utf-8")
        assert "get_dialect(" in source and "MSSQLDialect(" not in source


class TestRelabelHeader:
    def _relabel_pair(self):
        return _pair([_a("Level", 1, values=("Low", "High"), codes=("c1", "c2"))],
                     [_a("Level", 1, values=("O'Low", "H\u201cigh $(x)"), codes=("c1", "c2"))])

    def test_the_header_lists_each_relabel_as_an_ascii_comment_with_literals(self):
        old, new = self._relabel_pair()
        header = _small(old, new)[0]
        lines = [ln for ln in header.splitlines() if ln.startswith("--   c")]
        assert len(lines) == 2
        assert lines[0] == f"--   c1 [{T}.LevelId]: 'Low' -> 'O''Low'"
        assert "NCHAR(8220)" in lines[1] and "$(" not in header and header.isascii()
        assert "2 StandardValuesLookup row(s) are relabeled" in header
        assert "no decision needed" in header

    def test_the_lookup_merge_is_the_only_statement_a_relabel_causes(self):
        old, new = self._relabel_pair()
        text = "\n".join(_small(old, new))
        assert "-- StandardValuesLookup MERGE (stub)" in text
        for statement in ("ALTER TABLE", "sp_rename", "DROP CONSTRAINT", "ADD CONSTRAINT", "pre-check"):
            assert statement not in text, statement  # no DDL, no FK change, no data check: the MERGE rewrites the label

    def test_a_pair_without_relabels_has_no_relabel_lines(self):
        old, new = _pair([_a("Level", 1, values=("Low",))], [_a("Level", 1, values=("Low",))])
        assert "relabel" not in _small(old, new)[0]

    def test_real_pair_header_lists_every_relabel_and_synthetic_header_lists_its_own(self, real, syn):
        lines = [ln for ln in real[2][0].splitlines() if re.match(r"--   O3_\d{7}_\d{5} \[", ln)]
        assert len(lines) == 19 and "19 StandardValuesLookup row(s) are relabeled" in real[2][0]
        assert any("AlchoholDrinksPerWeekId -> PatientInformation.HistoryOfTobaccoUseId" in ln for ln in lines)
        assert "relabeled" in syn[2][0]

    def test_the_header_adds_no_statement_the_batch_tests_would_see(self, both):
        assert all(line.startswith(("--", ":on error exit")) for line in both[2][0].splitlines())


class TestCodedPlainCopy:
    """A coded <-> plain copy never moves a stored value: the pre-check aborts on any non-NULL, current or history.

    A coded column stores a code and a plain one a value name, and the script never UPDATEs an O3 row (the spec's
    no-UPDATE, no-history-row premise), so only an all-NULL column may copy (sp_rename + ALTER).
    """

    CHECK = "pre-check coded-plain-copy failed: "

    @staticmethod
    def _copies(validated):
        decided = {(e["table"], e["from"], e["to"]) for e in validated.decisions["toggles"] if e["decision"] == "copy"}
        return [t for t in validated.diff.toggles if (t.table, t.old, t.new) in decided]

    def test_every_real_and_synthetic_copy_toggle_aborts_on_any_value_in_both_tables(self, both):
        validated, _, b = both
        pre = _precheck(b)
        copies = self._copies(validated)
        for t in copies:
            old_name = f"[{t.old}]"
            for name, scope in ((t.table, "current"), (f"{t.table}History", "history")):
                assert f"SELECT @n = COUNT(*) FROM [dbo].[{name}] WHERE {old_name} IS NOT NULL;\n" \
                       f"IF @n > 0 BEGIN SET @msg = CONCAT('{self.CHECK}{t.table}.{t.old} ({scope}): '" in pre, (t, scope)
        assert pre.count(self.CHECK) == 2 * len(copies)  # and no other copy has the check (the synthetic pair has none)

    def test_the_real_pair_has_ten_copies_and_the_synthetic_pair_none(self):
        assert len(self._copies(_generated("real")[0])) == 10
        assert self._copies(_generated("syn")[0]) == []

    def test_the_abort_precedes_every_change_and_names_no_value(self, both):
        _, script, b = both
        pre = _precheck(b)
        for line in pre.splitlines():
            if self.CHECK in line:
                assert line.startswith("IF @n > 0 BEGIN SET @msg = CONCAT('pre-check coded-plain-copy failed: ")
                assert line.endswith("N' row(s)'); THROW 50002, @msg, 1; END;")
        if self.CHECK in script:
            first_change = min(i for i, x in enumerate(b) if i > 1 and re.search(r"sp_rename|ALTER TABLE", x))
            assert _first(b, self.CHECK) < first_change

    def test_no_update_statement_targets_an_o3_table_and_no_translation_is_emitted(self, both):
        _, script, b = both
        for batch in b:
            if "MERGE [dbo].[StandardValuesLookup]" in batch or _is_source_key_batch(batch):
                continue
            text = batch.replace("ON DELETE NO ACTION", "").replace("ON UPDATE NO ACTION", "")
            assert not re.search(r"\b(UPDATE|DELETE)\b", text, re.IGNORECASE)
        assert "CASE WHEN" not in script and "not translated" not in script

    def test_a_nullable_coded_to_plain_copy_aborts_on_any_value_in_both_tables(self):
        """#258: no real nullable copy toggle remains, so a hand-built pair pins the fail-closed pre-check."""
        old, new = _pair([_a("Level", 1, values=("Low", "High"), allow="Yes")], [_a("Level", 1, allow="Yes")])
        assert old.tables[T].columns[0].nullable and old.tables[T].columns[0].coded
        pre = _precheck(_small(old, new, toggles=[_tog("LevelId", "Level")]))
        for name, scope in ((T, "current"), (f"{T}History", "history")):
            assert f"SELECT @n = COUNT(*) FROM [dbo].[{name}] WHERE [LevelId] IS NOT NULL;\n" \
                   f"IF @n > 0 BEGIN SET @msg = CONCAT('{self.CHECK}{T}.LevelId ({scope}): '" in pre, scope
        assert pre.count(self.CHECK) == 2

    def test_a_copy_that_is_a_plain_rename_has_no_such_check(self):
        old, new = _pair([_a("Old", 1)], [_a("New", 1)])
        text = "\n".join(_small(old, new, columns=[_ren("Old", "New")]))
        assert "coded-plain-copy" not in text
        old, new = _pair([_a("Old", 1, values=("Low",))], [_a("New", 1, values=("Low",))])
        assert "coded-plain-copy" not in "\n".join(_small(old, new, columns=[_ren("OldId", "NewId")]))

    def test_plain_to_coded_replaces_the_name_membership_check(self):
        old, new = _pair([_a("Level", 1, "Integer")], [_a("Level", 1, values=("Low", "High"))])
        b = _small(old, new, toggles=[_tog("Level", "LevelId")])
        pre = _precheck(b)
        for name in (T, T + "History"):
            assert f"SELECT @n = COUNT(*) FROM [dbo].[{name}] WHERE [Level] IS NOT NULL;" in pre
        assert pre.count(self.CHECK) == 2
        assert "pre-check membership" not in pre and "convert-length" not in pre
        # all-NULL data stays a plain rename + ALTER
        assert f"EXEC @rc = sp_rename '[dbo].[{T}].[Level]', 'LevelId', N'COLUMN';" in "\n".join(b)
        assert "ALTER COLUMN [LevelId] varchar(32) NOT NULL;" in "\n".join(b)

    def test_coded_to_plain_numeric_target_has_only_the_abort_for_the_copy(self):
        old, new = _pair([_a("Level", 1, values=("Low", "High"))], [_a("Level", 1, "Integer")])
        pre = _precheck(_small(old, new, toggles=[_tog("LevelId", "Level")]))
        assert pre.count(self.CHECK) == 2
        assert "convert-text-to-number" not in pre

    def test_a_not_null_target_still_gets_its_own_null_check(self):
        old, new = _pair([_a("Level", 1, "Integer", allow="Yes")], [_a("Level", 1, values=("Low",), allow="No")])
        pre = _precheck(_small(old, new, toggles=[_tog("Level", "LevelId")]))
        assert pre.count("pre-check not-null failed") == 2 and pre.count(self.CHECK) == 2

    def test_a_from_side_over_the_foreign_key_limit_is_refused_by_the_migration_only(self):
        validated, _ = _generated("syn")
        table = next(iter(validated.old.tables.values()))
        fake = tuple(ForeignKey(f"fk_FAKE{i}", table.name, "StandardValuesLookup", "") for i in range(254))
        old = dataclasses.replace(validated.old, tables={**validated.old.tables, table.name: dataclasses.replace(
            table, foreign_keys=table.foreign_keys + fake)})
        wide = ValidatedDecisions(validated.decisions, old, validated.new, validated.diff)
        with pytest.raises(MigrationScriptError, match=r"25\d foreign keys.*253 foreign keys"):
            migration_script(wide, canonical_build_flags(**SYN_FLAGS), schemas_dir=SYN_DIR)
        assert "MERGE [dbo].[StandardValuesLookup]" in lookup_refresh_script(  # the refresh counts the schema it reads
            SYN_DIR / "SYNTHETIC_O3_B.json", canonical_build_flags(**SYN_FLAGS))
