"""Database-free parts of the container migration tests (tests/test_migration_mssql.py), run in every CI test job.

The container module only runs against SQL Server. Its pure helpers are tested here, so the coverage map, the FAKE_
foreign key arithmetic and the FAKE_LookupRefs DDL text are proven before a PR opens, not only by the integration run.
Skipped where pyodbc cannot be imported (the container module imports it), like the container modules themselves.
"""
import re
from pathlib import Path

import pytest

pytest.importorskip("pyodbc", exc_type=ImportError)

from migrations import mssql_script  # noqa: E402
from sql.data_model_to_sql.foreign_keys import MSSQL_MAX_LOOKUP_FOREIGN_KEYS  # noqa: E402
from tests import test_migration_mssql as mm  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent


def _unseeded():
    """(seeds, checks, backfills, keys) of the real pair, the way test_ac7 derives them."""
    seeds, checks, backfills = mm._real_seeds()
    decisions = mm._real_step().decisions
    copies = {(t["table"], t["to"]) for t in decisions["toggles"] if t["decision"] == "copy"}
    empty_tables = {table for table, _ in copies} - {seed.table for seed in seeds}
    return seeds, checks, backfills, mm._unseeded_hco_keys(decisions, empty_tables)


def _problems(covered, keys=None, *, checks=None, backfills=None, seeds=None):
    real_seeds, real_checks, real_backfills, real_keys = _unseeded()
    return mm._covered_elsewhere_problems(
        covered, real_keys if keys is None else keys, mm._real_step(), mm._syn_step(),
        real_checks if checks is None else checks, real_backfills if backfills is None else backfills,
        real_seeds if seeds is None else seeds, mm._syn_checks())


# --- COVERED_ELSEWHERE ----------------------------------------------------------------------------------------------

class TestCoveredElsewhere:
    def test_the_unseeded_keys_are_the_two_converts_and_the_hco_backfill(self):
        *_, keys = _unseeded()
        assert keys == {("HCO_SiteImgTrtUnitInfo", "SiteImgTrtUnitInfoYearOfInstallation"),
                        ("HCO_SiteStaff", "SiteStaffCountID"),
                        ("HCO_SiteImgTrtUnitInfo", "SiteImgTrtUnitInfoMLCModel")}

    def test_the_map_holds_over_the_real_seeds_the_synthetic_checks_and_the_decisions(self):
        assert _problems(mm.COVERED_ELSEWHERE) == []
        assert set(mm.COVERED_ELSEWHERE) == _unseeded()[-1]

    def test_the_type_pairs_come_from_the_decisions_and_the_snapshots(self):
        real, syn = mm._real_step(), mm._syn_step()
        assert mm._convert_pair(real, "HCO_SiteStaff", "SiteStaffCountID") == ("int", "varchar(max)")
        assert mm._convert_pair(real, "PerformanceScore", "Value") == ("int", "varchar(max)")
        assert mm._convert_pair(real, "HCO_SiteImgTrtUnitInfo", "SiteImgTrtUnitInfoYearOfInstallation") == (
            "varchar(max)", "int")
        assert mm._convert_pair(syn, "SYNTHETIC_Plan", "PlanFractions") == ("varchar(max)", "int")
        assert mm._convert_pair(syn, "SYNTHETIC_Plan", "PlanFlagged") is None  # new_empty, not a convert
        assert mm._convert_pair(real, "DiagStaging", "HistologyICDOSystem") is None

    def test_the_backfill_kinds_come_from_the_decisions_and_the_snapshots(self):
        real = mm._real_step()
        assert mm._backfill_kind(real, "HCO_SiteImgTrtUnitInfo", "SiteImgTrtUnitInfoMLCModel") == ("plain", "NOT NULL")
        assert mm._backfill_kind(real, "DiagStaging", "HistologyICDOSystem") == ("plain", "NOT NULL")
        assert mm._backfill_kind(real, "DiagStaging", "IsBaselineId") == ("coded", "NOT NULL")
        assert mm._backfill_kind(real, "DiagStaging", "MarginStatusId") == ("coded", "nullable")
        assert mm._backfill_kind(real, "DVHMetric", "Name") is None

    def test_a_covering_convert_of_another_type_pair_is_refused(self):
        covered = dict(mm.COVERED_ELSEWHERE)
        # DiagStagingHN.HPVStatus is checked, but decimal -> varchar(max), not varchar(max) -> int
        covered[("HCO_SiteImgTrtUnitInfo", "SiteImgTrtUnitInfoYearOfInstallation")] = ("DiagStagingHN", "HPVStatus")
        assert len(_problems(covered)) == 1

    def test_a_covering_column_that_is_not_value_checked_is_refused(self):
        covered = dict(mm.COVERED_ELSEWHERE)
        covered[("HCO_SiteStaff", "SiteStaffCountID")] = ("HCO_SiteStaff", "SiteStaffCountID")  # itself: no check
        assert len(_problems(covered)) == 1
        _, checks, *_ = _unseeded()
        without = [c for c in checks if (c.table or c.seed.table, c.new) != ("PerformanceScore", "Value")]
        assert len(_problems(mm.COVERED_ELSEWHERE, checks=without)) == 1

    def test_a_covering_backfill_of_another_kind_or_without_a_seeded_table_is_refused(self):
        covered = dict(mm.COVERED_ELSEWHERE)
        mlc = ("HCO_SiteImgTrtUnitInfo", "SiteImgTrtUnitInfoMLCModel")
        covered[mlc] = ("DiagStaging", "IsBaselineId")  # coded, the key is plain
        assert len(_problems(covered)) == 1
        covered[mlc] = ("DiagStaging", "MarginStatusId")  # coded and nullable
        assert len(_problems(covered)) == 1
        covered[mlc] = ("DiagStaging", "HistologyICDOSystem")
        assert _problems(covered) == []
        seeds, *_ = _unseeded()
        assert len(_problems(covered, seeds=[s for s in seeds if s.table != "DiagStaging"])) == 1  # nothing seeded
        _, _, backfills, _ = _unseeded()
        valueless = [(t, c, None if c == "HistologyICDOSystem" else v) for t, c, v in backfills]
        assert len(_problems(covered, backfills=valueless)) == 1

    def test_keys_that_differ_from_the_unseeded_set_are_reported(self):
        short = {k: v for k, v in mm.COVERED_ELSEWHERE.items() if k[0] != "HCO_SiteStaff"}
        assert any("keys differ" in p for p in _problems(short))
        extra = {**mm.COVERED_ELSEWHERE, ("HCO_SiteCount", "SiteCountTimePointValue"): ("PerformanceScore", "Value")}
        assert any("keys differ" in p for p in _problems(extra))

    def test_a_key_that_is_neither_a_convert_nor_a_backfill_is_reported(self):
        key = ("HCO_SiteCount", "SiteCountTimePointValue")
        problems = _problems({key: ("PerformanceScore", "Value")}, keys={key})
        assert problems == ["HCO_SiteCount.SiteCountTimePointValue is neither a convert nor a backfill of the decisions"]

    def test_problem_lines_name_columns_and_types_only(self):
        covered = {**mm.COVERED_ELSEWHERE, ("HCO_SiteStaff", "SiteStaffCountID"): ("DiagStagingHN", "HPVStatus")}
        (line,) = _problems(covered)
        assert line == ("HCO_SiteStaff.SiteStaffCountID (int -> varchar(max)): DiagStagingHN.HPVStatus is not a "
                        "value-checked convert of the same type pair")


# --- the FAKE_ foreign key arithmetic ------------------------------------------------------------------------------

class TestFakeForeignKeyCounts:
    BEFORE_2025 = 161  # the coded columns of the 2025 build: one FK to the lookup each
    AFTER_2026 = 218

    def test_the_coded_column_counts_of_the_two_builds(self):
        assert len(mm._coded_attributes(f"src/Resources/{mm.REAL_FROM}")) == self.BEFORE_2025
        assert len(mm._coded_attributes(f"src/Resources/{mm.REAL_TO}")) == self.AFTER_2026

    def test_the_limit_is_the_generators(self):
        assert mm.MSSQL_MAX_LOOKUP_FOREIGN_KEYS is MSSQL_MAX_LOOKUP_FOREIGN_KEYS == 253

    def test_exactly_253_from_the_2026_build_is_35_fake_fks_and_one_more_is_254(self):
        added = mm._fake_fks_to_reach(self.AFTER_2026)
        assert added == 35
        assert self.AFTER_2026 + added == 253
        assert self.AFTER_2026 + added + 1 > MSSQL_MAX_LOOKUP_FOREIGN_KEYS

    def test_reaching_253_needs_nothing_at_253_and_refuses_a_database_above_it(self):
        assert mm._fake_fks_to_reach(253) == 0
        with pytest.raises(AssertionError):
            mm._fake_fks_to_reach(254)

    def test_the_overflow_count_passes_the_guard_and_ends_above_253(self):
        added = mm._fake_fks_before_overflowing_step(self.BEFORE_2025, self.AFTER_2026)
        assert added == 92
        assert 161 + added <= 253 < 218 + added
        assert self.BEFORE_2025 + added <= MSSQL_MAX_LOOKUP_FOREIGN_KEYS < self.AFTER_2026 + added

    def test_the_overflow_count_refuses_a_step_that_adds_no_foreign_key(self):
        with pytest.raises(AssertionError):
            mm._fake_fks_before_overflowing_step(200, 200)
        with pytest.raises(AssertionError):
            mm._fake_fks_before_overflowing_step(254, 300)  # the guard would stop it first


# --- the FAKE_LookupRefs DDL text -----------------------------------------------------------------------------------

class TestFakeLookupRefsDdl:
    def test_a_create_statement_then_one_foreign_key_per_column(self):
        assert mm._fake_lookup_refs_ddl("varchar", 32, 1, 2) == [
            "CREATE TABLE [dbo].[FAKE_LookupRefs] ([FAKE_c1] varchar(32) NULL, [FAKE_c2] varchar(32) NULL)",
            "ALTER TABLE [dbo].[FAKE_LookupRefs] ADD CONSTRAINT [FAKE_fk_1] FOREIGN KEY ([FAKE_c1]) "
            "REFERENCES [dbo].[StandardValuesLookup] ([NumericCode])",
            "ALTER TABLE [dbo].[FAKE_LookupRefs] ADD CONSTRAINT [FAKE_fk_2] FOREIGN KEY ([FAKE_c2]) "
            "REFERENCES [dbo].[StandardValuesLookup] ([NumericCode])",
        ]

    def test_a_later_start_alters_the_table(self):
        statements = mm._fake_lookup_refs_ddl("varchar", 32, 36, 36)
        assert statements[0] == "ALTER TABLE [dbo].[FAKE_LookupRefs] ADD [FAKE_c36] varchar(32) NULL"
        assert statements[1].startswith("ALTER TABLE [dbo].[FAKE_LookupRefs] ADD CONSTRAINT [FAKE_fk_36] FOREIGN KEY")
        assert len(statements) == 2

    def test_a_range_gets_one_statement_for_the_columns_and_one_per_foreign_key(self):
        statements = mm._fake_lookup_refs_ddl("varchar", 32, 1, 92)
        assert len(statements) == 1 + 92
        assert statements[0].count("[FAKE_c") == 92
        names = [re.search(r"CONSTRAINT \[(FAKE_fk_\d+)\]", s).group(1) for s in statements[1:]]
        assert names == [f"FAKE_fk_{i}" for i in range(1, 93)]

    def test_the_type_follows_sys_columns(self):
        def column(type_name, max_length):
            return mm._fake_lookup_refs_ddl(type_name, max_length, 1, 1)[0]
        assert "[FAKE_c1] varchar(32) NULL" in column("varchar", 32)
        assert "[FAKE_c1] char(8) NULL" in column("char", 8)
        assert "[FAKE_c1] nvarchar(32) NULL" in column("nvarchar", 64)  # max_length counts bytes
        assert "[FAKE_c1] varchar(max) NULL" in column("varchar", -1)

    @pytest.mark.parametrize(("type_name", "max_length"),
                             [("int", 4), ("varchar; DROP TABLE x", 32), ("varchar", 0), ("varchar", "32"),
                              ("varchar", None)])
    def test_a_type_that_is_not_a_known_character_column_is_refused(self, type_name, max_length):
        with pytest.raises(AssertionError):
            mm._fake_lookup_refs_ddl(type_name, max_length, 1, 1)

    @pytest.mark.parametrize(("first", "last"), [(0, 1), (3, 2), (-1, 1)])
    def test_a_bad_range_is_refused(self, first, last):
        with pytest.raises(AssertionError):
            mm._fake_lookup_refs_ddl("varchar", 32, first, last)

    def test_the_table_is_plain_not_temporal_and_carries_no_collation(self):
        text = " ".join(mm._fake_lookup_refs_ddl("varchar", 32, 1, 3))
        assert "SYSTEM_VERSIONING" not in text and "PERIOD" not in text and "COLLATE" not in text
        assert mm.FAKE_REFS_TABLE == "FAKE_LookupRefs"


# --- the two guard texts, the join total, and the module's hygiene --------------------------------------------------

class TestMessagesAndHelpers:
    def test_the_expected_guard_texts_are_the_generators(self):
        guard = " ".join(mssql_script._lookup_fk_guard())
        recheck = " ".join(mssql_script._lookup_fk_recheck())
        assert f"THROW 50001, N'{mm.GUARD_LOOKUP_FKS}'" in guard
        assert f"THROW 50002, N'{mm.CHECK_LOOKUP_FKS}'" in recheck
        assert mm.GUARD_LOOKUP_FKS != mm.CHECK_LOOKUP_FKS
        assert mm.GUARD_LOOKUP_FKS not in recheck and mm.CHECK_LOOKUP_FKS not in guard

    def test_the_join_total_line_has_the_total_and_one_entry_per_table_in_name_order(self):
        assert mm._join_total_detail(7, {"B": 3, "A": 1, "BHistory": 3}) == "7 (A=1, B=3, BHistory=3)"
        assert mm._join_total_detail(0, {}) == "0 ()"

    def test_the_container_module_names_neither_spelling_of_the_deprecated_flag(self):
        text = Path(mm.__file__).read_text(encoding="utf-8")
        assert not re.search("--include" + "-lookup|include_" + "lookup=True", text)  # split: this file must not match

    def test_the_container_module_has_no_uncollated_server_side_concatenation(self):
        text = Path(mm.__file__).read_text(encoding="utf-8")
        assert not re.search(r"STRING_AGG|CONCAT\s*\(", text)
