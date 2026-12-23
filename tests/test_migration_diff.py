"""Tests for the O3 schema snapshot and diff classifier (src/migrations/diff.py)."""
from __future__ import annotations

import dataclasses
import inspect
import warnings
from pathlib import Path

import pytest

import migrations.diff as diff_module
from api.data_model import O3DataModel
from api.workflow import (
    coded_foreign_key_constraints,
    foreign_key_constraints,
    value_table_creators,
    value_table_parent_foreign_keys,
)
from base.o3_standard_value import has_standard_values, is_coded
from helpers.enums import SupportedSQLServers
from migrations.diff import (
    ColumnDef,
    ColumnRef,
    SnapshotError,
    classify_diff,
    compare_columns,
    find_relabels,
    parse_sql_type,
    snapshot_model,
    snapshot_schema,
    value_codes,
)
from sql.data_model_to_sql.attribute_to_column import AttributeToSQLColumn
from sql.data_model_to_sql.foreign_keys import value_table_name
from sql.data_model_to_sql.relationship_to_column import ChildRelationshipToColumn
from sql.data_model_to_sql.table_generator import KeyElementTableCreator

RESOURCES = Path(__file__).resolve().parent.parent / "src" / "Resources"
OLD_REAL = RESOURCES / "O3_20250128_Fixed.json"
NEW_REAL = RESOURCES / "O3_20261106_Fixed.json"


# ---------------------------------------------------------------- synthetic schema builders


def _attr(code: str, numeric: str, dtype: str = "String", values: tuple[str, ...] = (), allow: str = "No",
          codes: tuple[str, ...] | None = None) -> dict:
    """An attribute dict; value ``i`` gets the code ``<numeric>_<i>`` unless ``codes`` names one per value."""
    codes = codes if codes is not None else tuple(f"{numeric}_{i}" for i in range(len(values)))
    return {
        "ValueName": code.split("_", 1)[1], "ValueType": "Attribute", "StringCode": code, "NumericCode": numeric,
        "Definition": "", "ValuePriority": "Required", "MoreThanOneValueAllowed": "No", "ValueDataType": dtype,
        "StandardValuesUse": "None Specified",
        "StandardValuesList": [f"{v} {{{c}}}" for v, c in zip(values, codes, strict=True)],
        "ReferenceSystemForValues": None, "AllowNullValues": allow, "ValueExample": "",
        "SCTID": None, "NCITC": None, "NCIMT": None,
    }


def _ke(code: str, numeric: str, attrs: list[dict], parents: tuple[str, ...] = ()) -> dict:
    header = {"SubjectElement": "Subject Element", "RelationshipCategory": "Relationship",
              "PredicateElement": "Predicate Element", "Cardinality": "Cardinality"}
    rels = [header] + [{"SubjectElement": code, "RelationshipCategory": "ChildElement-Of",
                        "PredicateElement": p, "Cardinality": "ManyToOne"} for p in parents]
    return {
        "KeyElementName": code,
        "keyelementdetail": {"ValueName": code, "ValueType": "Key Element", "StringCode": code,
                             "NumericCode": numeric, "Definition": "", "ValuePriority": "Required",
                             "MoreThanOneValueAllowed": "Yes", "IsLongitudinalKeyElement": False,
                             "SCTID": "_", "NCITC": "_", "NCIMT": "_"},
        "list_attributes": attrs, "list_longitudinalattributes": [], "list_relationships": rels,
    }


def _snap(*key_elements: dict, phi_allowed: bool = False):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return snapshot_model(O3DataModel.from_dict(list(key_elements)), phi_allowed=phi_allowed)


def _diff(old_elements: list[dict], new_elements: list[dict]):
    return classify_diff(_snap(*old_elements), _snap(*new_elements))


def _col(sql_type: str, **overrides) -> ColumnDef:
    family, length, precision, scale = parse_sql_type(sql_type)
    base = ColumnDef(name="C", text="", sql_type=sql_type, family=family, length=length, precision=precision,
                     scale=scale, nullable=False, default=None, numeric_code="SYNTHETIC_1", coded=False,
                     values=(), source="attribute")
    return dataclasses.replace(base, **overrides)


# ---------------------------------------------------------------- snapshot


class TestSnapshot:
    @pytest.mark.parametrize("phi_allowed, clean", [(True, False), (False, False), (True, True)])
    def test_columns_and_fks_equal_fresh_build_2026(self, phi_allowed, clean):
        """The snapshot's column text is exactly what a fresh build emits between the identity and history columns."""
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            model = O3DataModel(str(NEW_REAL), clean=clean)
            snap = snapshot_model(model, phi_allowed=phi_allowed, clean=clean)
            fresh = {}
            for ke in model.key_elements.values():
                creator = KeyElementTableCreator(SupportedSQLServers.MSSQL, ke, phi_allowed=phi_allowed)
                fresh[creator.table_name] = creator.sql_table()
        assert set(snap.tables) == set(fresh)
        multi_names = {(t.name, c.name) for t in snap.tables.values() for c in t.columns if c.multi}
        value_tables = value_table_creators(model, SupportedSQLServers.MSSQL, phi_allowed)
        # a multi entry is a snapshot column of its parent (#270) but not a column of the fresh parent table: the
        # fresh build has its value table, named by the same column name
        assert multi_names == {(vt.parent_table_name, vt.column_name) for vt in value_tables}
        for name, ddl in fresh.items():
            lines = ddl.split("(\n", 1)[1].split(",\n")
            texts = [c.text for c in snap.tables[name].columns if not c.multi]
            assert lines[0].startswith(f"{name}Id INT IDENTITY")
            assert lines[1:1 + len(texts)] == texts, name
            assert lines[1 + len(texts)].startswith("HistoryUser")
        fresh_fks = sorted([*foreign_key_constraints(model, SupportedSQLServers.MSSQL),
                            *value_table_parent_foreign_keys(value_tables, SupportedSQLServers.MSSQL),
                            *coded_foreign_key_constraints(model, SupportedSQLServers.MSSQL, phi_allowed)])
        assert sorted(fk.text for t in snap.tables.values() for fk in t.foreign_keys) == fresh_fks

    def test_snapshot_fields(self):
        snap = _snap(
            _ke("SYNTHETICParent", "O3_1", [_attr("SYNTHETICParent_Name", "O3_1_1")]),
            _ke("SYNTHETICChild", "O3_2", [
                _attr("SYNTHETICChild_Kind", "O3_2_1", values=("Alpha", "Beta")),
                _attr("SYNTHETICChild_Eq", "O3_2_2", allow="No, Default to EqualTo"),
                _attr("SYNTHETICChild_Key", "O3_2_3", dtype="Integer", allow="Yes"),
            ], parents=("SYNTHETICParent",)),
        )
        child = snap.tables["SYNTHETICChild"]
        assert child.numeric_code == "O3_2"
        cols = {c.name: c for c in child.columns}
        assert list(cols) == ["SYNTHETICParentId", "KindId", "Eq", "Key"]  # FK columns first, as the generator does
        fk = cols["SYNTHETICParentId"]
        assert (fk.source, fk.numeric_code, fk.coded, fk.nullable, fk.sql_type) == ("relationship", None, False, False, "INT")
        kind = cols["KindId"]
        assert (kind.numeric_code, kind.coded, kind.values, kind.sql_type) == ("O3_2_1", True, ("Alpha", "Beta"), "varchar(32)")
        assert kind.codes == ("O3_2_1_0", "O3_2_1_1")  # index-parallel with the names, as the lookup stores them
        assert (kind.family, kind.length, kind.nullable) == ("text", 32, False)  # a coded column stores a code (#253)
        assert (cols["Eq"].nullable, cols["Eq"].default) == (False, "'='")
        key = cols["Key"]  # reserved word: the text is bracketed, the name is not
        assert key.text.startswith("[Key] ") and key.nullable and key.sql_type == "int"
        assert [(f.name, f.table, f.referenced_table) for f in child.foreign_keys] == [
            ("fk_SYNTHETICChild_SYNTHETICParent", "SYNTHETICChild", "SYNTHETICParent"),
            ("fk_SYNTHETICChild_KindId", "SYNTHETICChild", "StandardValuesLookup")]  # the coded column's FK, last

    def test_phi_flag_changes_nullability(self):
        ke = _ke("SYNTHETICT", "O3_1", [_attr("SYNTHETICT_A", "O3_1_1",
                                               allow="No for systems allowing PHI. Yes for systems not allowing PHI")])
        assert not _snap(ke, phi_allowed=True).tables["SYNTHETICT"].columns[0].nullable
        assert _snap(ke, phi_allowed=False).tables["SYNTHETICT"].columns[0].nullable

    def test_duplicate_column_name_fails_loudly(self):
        ke = _ke("SYNTHETICT", "O3_1", [_attr("SYNTHETICT_A", "O3_1_1"), _attr("SYNTHETICT_A", "O3_1_2")])
        with pytest.raises(ValueError, match="duplicate column"):
            _snap(ke)

    def test_snapshot_schema_records_flags(self):
        snap = snapshot_schema(NEW_REAL, phi_allowed=True, include_patient_hash=True, clean=False)
        assert snap.build_flags == ("include_lookup", "include_patient_hash", "phi_allowed")
        assert snap.schema_file == NEW_REAL.name

    def test_snapshot_always_records_include_lookup(self):
        assert snapshot_schema(NEW_REAL).build_flags == ("include_lookup",)
        assert snapshot_schema(NEW_REAL, include_lookup=False).build_flags == ("include_lookup",)  # ignored


_SNAPSHOT_FIELDS = ("name", "sql_type", "family", "length", "precision", "scale", "nullable", "default")


def _shape(snap) -> dict:
    return {(t, i): tuple(getattr(c, f) for f in _SNAPSHOT_FIELDS)
            for t, ts in snap.tables.items() for i, c in enumerate(ts.columns)}


class TestSnapshotIndependentOfTextFormat:
    """The snapshot reads column_spec, not the DDL text, so reformatting the text changes no field (#47)."""

    @pytest.mark.parametrize("reformat", [
        pytest.param(lambda s: s.replace("[", '"').replace("]", '"'), id="double-quoted-identifiers"),
        pytest.param(lambda s: s + " CHECK (1 = 1)" if "DEFAULT" in s else s, id="check-after-default"),
        pytest.param(lambda s: s.replace("NOT NULL", "not null").replace(" NULL", " null"), id="lowercase-null"),
    ])
    def test_reformatted_column_text_gives_the_same_snapshot(self, monkeypatch, reformat):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            before = snapshot_schema(NEW_REAL)
            for cls in (AttributeToSQLColumn, ChildRelationshipToColumn):
                original = cls.column_creation_text.fget
                monkeypatch.setattr(cls, "column_creation_text",
                                    property(lambda self, o=original: reformat(o(self))))
            reformatted = snapshot_schema(NEW_REAL)
        texts = [[c.text for t in snap.tables.values() for c in t.columns] for snap in (before, reformatted)]
        assert texts[0] != texts[1]  # the rewrite really changed the column text
        assert _shape(reformatted) == _shape(before)


class TestParseSqlType:
    @pytest.mark.parametrize("sql_type, expected", [
        ("varchar(max)", ("text", -1, None, None)),
        ("varchar(50)", ("text", 50, None, None)),
        ("INT", ("number", None, 10, 0)),
        ("bigint", ("number", None, 19, 0)),
        ("decimal(19,9)", ("number", None, 19, 9)),
        ("datetime2", ("date", None, None, None)),
        ("bit", ("bit", None, None, None)),
        ("uniqueidentifier", ("guid", None, None, None)),
        ("varbinary", ("binary", 1, None, None)),  # SQL Server default length 1
    ])
    def test_parse(self, sql_type, expected):
        assert parse_sql_type(sql_type) == expected


# ---------------------------------------------------------------- classification, one test per kind


def _t(*attrs: dict, code: str = "SYNTHETICT", numeric: str = "O3_1", parents=()):
    return _ke(code, numeric, list(attrs), parents)


class TestTables:
    def test_added_and_removed_tables(self):
        d = _diff([_t(), _t(code="SYNTHETICGone", numeric="O3_9")],
                  [_t(), _t(code="SYNTHETICNew", numeric="O3_8")])
        assert d.added_tables == ("SYNTHETICNew",)
        assert d.removed_tables == ("SYNTHETICGone",)

    def test_table_rename_candidates_by_numeric_code_only_candidates(self):
        d = _diff([_t(code="SYNTHETICOld", numeric="O3_7")], [_t(code="SYNTHETICNew", numeric="O3_7")])
        assert [(c.numeric_code, c.old, c.new) for c in d.table_rename_candidates] == [("O3_7", "SYNTHETICOld", "SYNTHETICNew")]
        # candidates overlay the raw lists; the diff does not decide
        assert d.added_tables == ("SYNTHETICNew",) and d.removed_tables == ("SYNTHETICOld",)

    def test_table_numeric_code_multi_match_lists_every_pair(self):
        d = _diff([_t(code="SYNTHETICOld", numeric="O3_7")],
                  [_t(code="SYNTHETICNewA", numeric="O3_7"), _t(code="SYNTHETICNewB", numeric="O3_7")])
        assert sorted((c.old, c.new) for c in d.table_rename_candidates) == [
            ("SYNTHETICOld", "SYNTHETICNewA"), ("SYNTHETICOld", "SYNTHETICNewB")]

    def test_unrelated_codes_are_not_candidates(self):
        d = _diff([_t(code="SYNTHETICOld", numeric="O3_7")], [_t(code="SYNTHETICNew", numeric="O3_8")])
        assert d.table_rename_candidates == ()


class TestColumns:
    def test_added_and_removed_columns(self):
        d = _diff([_t(_attr("SYNTHETICT_A", "O3_1_1"), _attr("SYNTHETICT_Gone", "O3_1_2"))],
                  [_t(_attr("SYNTHETICT_A", "O3_1_1"), _attr("SYNTHETICT_New", "O3_1_3"))])
        assert d.added_columns == (ColumnRef("SYNTHETICT", "New"),)
        assert d.removed_columns == (ColumnRef("SYNTHETICT", "Gone"),)
        assert d.rename_candidates == () and d.toggles == ()

    def test_column_rename_candidate_is_also_in_raw_lists(self):
        d = _diff([_t(_attr("SYNTHETICT_Cummulative", "O3_1_1"))], [_t(_attr("SYNTHETICT_Cumulative", "O3_1_1"))])
        [c] = d.rename_candidates
        assert (c.table, c.numeric_code, c.old, c.new) == ("SYNTHETICT", "O3_1_1", "Cummulative", "Cumulative")
        assert not c.comparison.changed  # identical definitions
        assert d.added_columns == (ColumnRef("SYNTHETICT", "Cumulative"),)
        assert d.removed_columns == (ColumnRef("SYNTHETICT", "Cummulative"),)

    def test_case_only_rename_is_detected(self):
        d = _diff([_t(_attr("SYNTHETICT_InvolvesReirradiation", "O3_1_1"))],
                  [_t(_attr("SYNTHETICT_InvolvesReIrradiation", "O3_1_1"))])
        assert [(c.old, c.new) for c in d.rename_candidates] == [("InvolvesReirradiation", "InvolvesReIrradiation")]

    def test_toggle_plain_to_coded_is_never_a_rename_candidate(self):
        d = _diff([_t(_attr("SYNTHETICT_Level", "O3_1_1"))],
                  [_t(_attr("SYNTHETICT_Level", "O3_1_1", values=("Low", "High")))])
        [t] = d.toggles
        assert (t.table, t.old, t.new, t.direction) == ("SYNTHETICT", "Level", "LevelId", "plain_to_coded")
        assert d.rename_candidates == ()

    def test_toggle_coded_to_plain_with_type_change_on_the_pair(self):
        d = _diff([_t(_attr("SYNTHETICT_Level", "O3_1_1", values=("Low", "High")))],
                  [_t(_attr("SYNTHETICT_Level", "O3_1_1", dtype="Integer"))])
        [t] = d.toggles
        assert t.direction == "coded_to_plain"
        assert t.comparison.type_category == "cross_family"  # compared as a surviving column
        assert (t.comparison.old_type, t.comparison.new_type) == ("varchar(32)", "int")  # coded: varchar(32) (#253)
        assert d.rename_candidates == () and d.type_changes == ()  # not also a surviving-column type change

    def test_rename_pair_comparison_reports_nullability_and_type(self):
        d = _diff([_t(_attr("SYNTHETICT_Old", "O3_1_1", dtype="Integer", allow="Yes"))],
                  [_t(_attr("SYNTHETICT_New", "O3_1_1", dtype="Decimal", allow="No"))])
        [c] = d.rename_candidates
        assert c.comparison.type_category == "widening"
        assert (c.comparison.old_nullable, c.comparison.new_nullable) == (True, False)

    def test_multi_match_lists_every_pair_each_classified_by_coded_flag(self):
        d = _diff([_t(_attr("SYNTHETICT_Old", "O3_1_1"))],
                  [_t(_attr("SYNTHETICT_NewA", "O3_1_1"), _attr("SYNTHETICT_NewB", "O3_1_1", values=("X",)))])
        assert [(c.old, c.new) for c in d.rename_candidates] == [("Old", "NewA")]
        assert [(t.old, t.new) for t in d.toggles] == [("Old", "NewBId")]

    def test_empty_numeric_code_never_matches(self):
        d = _diff([_t(_attr("SYNTHETICT_Old", ""))], [_t(_attr("SYNTHETICT_New", ""))])
        assert d.rename_candidates == () and d.toggles == ()


class TestSurvivingColumns:
    def test_cross_family_type_change(self):
        d = _diff([_t(_attr("SYNTHETICT_A", "O3_1_1", dtype="Decimal"))], [_t(_attr("SYNTHETICT_A", "O3_1_1"))])
        [c] = d.type_changes
        assert (c.table, c.column, c.old_type, c.new_type, c.category) == (
            "SYNTHETICT", "A", "decimal(19,9)", "varchar(max)", "cross_family")

    def test_in_family_widening_and_narrowing(self):
        widen = _diff([_t(_attr("SYNTHETICT_A", "O3_1_1", dtype="Integer"))],
                      [_t(_attr("SYNTHETICT_A", "O3_1_1", dtype="Decimal"))])
        narrow = _diff([_t(_attr("SYNTHETICT_A", "O3_1_1", dtype="Decimal"))],
                       [_t(_attr("SYNTHETICT_A", "O3_1_1", dtype="Integer"))])
        assert [c.category for c in widen.type_changes] == ["widening"]
        assert [c.category for c in narrow.type_changes] == ["narrowing"]

    def test_nullability_changes_both_directions(self):
        d = _diff([_t(_attr("SYNTHETICT_A", "O3_1_1", allow="Yes"), _attr("SYNTHETICT_B", "O3_1_2", allow="No"))],
                  [_t(_attr("SYNTHETICT_A", "O3_1_1", allow="No"), _attr("SYNTHETICT_B", "O3_1_2", allow="Yes"))])
        assert [(c.column, c.old_nullable, c.new_nullable) for c in d.nullability_changes] == [
            ("A", True, False), ("B", False, True)]

    def test_fk_added_and_removed(self):
        parents = [_t(code="SYNTHETICP1", numeric="O3_2"), _t(code="SYNTHETICP2", numeric="O3_3")]
        d = _diff([*parents, _t(parents=("SYNTHETICP1",))], [*parents, _t(parents=("SYNTHETICP2",))])
        assert [fk.name for fk in d.fk_added] == ["fk_SYNTHETICT_SYNTHETICP2"]
        assert [fk.name for fk in d.fk_removed] == ["fk_SYNTHETICT_SYNTHETICP1"]

    def test_value_list_changes_per_coded_column(self):
        d = _diff([_t(_attr("SYNTHETICT_A", "O3_1_1", values=("One", "Two", "Three"), codes=("c1", "c2", "c3")))],
                  [_t(_attr("SYNTHETICT_A", "O3_1_1", values=("One", "Three", "Four"), codes=("c1", "c3", "c4")))])
        [c] = d.value_list_changes
        assert (c.table, c.column, c.added, c.removed) == ("SYNTHETICT", "AId", ("c4",), ("c2",))  # codes, not names

    def test_a_value_whose_name_changes_but_whose_code_stays_is_not_a_value_list_change(self):
        d = _diff([_t(_attr("SYNTHETICT_A", "O3_1_1", values=("One", "Two"), codes=("c1", "c2")))],
                  [_t(_attr("SYNTHETICT_A", "O3_1_1", values=("Uno", "Two"), codes=("c1", "c2")))])
        assert d.value_list_changes == () and not d.has_changes

    def test_unchanged_schema_has_empty_diff(self):
        els = [_t(_attr("SYNTHETICT_A", "O3_1_1", values=("One",)))]
        d = _diff(els, els)
        assert not d.has_changes

    def test_build_flag_mismatch_raises(self):
        ke = _t(_attr("SYNTHETICT_A", "O3_1_1"))
        with pytest.raises(ValueError, match="build flags"):
            classify_diff(_snap(ke, phi_allowed=True), _snap(ke, phi_allowed=False))


class TestCompareColumns:
    """Length and precision cases the generator's one-type-per-family map cannot produce from JSON."""

    @pytest.mark.parametrize("old, new, category", [
        ("varchar(50)", "varchar(max)", "widening"),
        ("varchar(50)", "varchar(100)", "widening"),
        ("varchar(100)", "varchar(50)", "narrowing"),
        ("varchar(max)", "varchar(50)", "narrowing"),
        ("int", "bigint", "widening"),
        ("bigint", "int", "narrowing"),
        ("decimal(19,9)", "decimal(20,9)", "widening"),
        ("decimal(19,9)", "decimal(19,4)", "narrowing"),
        ("decimal(19,9)", "decimal(18,9)", "narrowing"),
        ("decimal(10,2)", "decimal(12,4)", "widening"),
        ("decimal(10,4)", "decimal(12,2)", "narrowing"),  # more integer digits but fewer decimals: can lose data
        ("varchar(max)", "int", "cross_family"),
        ("decimal(19,9)", "varchar(max)", "cross_family"),
        ("varchar(max)", "uniqueidentifier", "cross_family"),
        ("varchar(max)", "varchar(max)", None),
        ("datetime2", "datetime2", None),
    ])
    def test_type_category(self, old, new, category):
        assert compare_columns(_col(old), _col(new)).type_category == category

    def test_default_and_values_do_not_make_a_type_change(self):
        c = compare_columns(_col("varchar(max)", default="'='"), _col("varchar(max)", default=None))
        assert c.type_category is None and not c.changed

    def test_values_compared_only_when_both_coded(self):
        a = _col("varchar(max)", coded=True, values=("A", "B"), codes=("a", "b"))
        b = _col("varchar(max)", coded=True, values=("B", "C"), codes=("b", "c"))
        c = compare_columns(a, b)
        assert (c.values_added, c.values_removed) == (("c",), ("a",))
        renamed = compare_columns(a, _col("varchar(max)", coded=True, values=("X", "Y"), codes=("a", "b")))
        assert (renamed.values_added, renamed.values_removed) == ((), ()) and not renamed.changed
        plain = compare_columns(a, _col("varchar(max)"))
        assert plain.values_added == () and plain.values_removed == ()


class TestCodes:
    """ColumnDef.codes: index-parallel with values, the lookup's own code spelling, deduplicated by (name, code)."""

    def test_codes_are_sanitized_like_the_lookup_rows(self):
        snap = _snap(_t(_attr("SYNTHETICT_A", "O3_1_1", values=("One", "Two"), codes=("O3-1.1 a", "O3_1_1_2"))))
        col = snap.tables["SYNTHETICT"].columns[0]
        assert col.codes == ("O311a", "O3_1_1_2")

    def test_one_name_under_two_codes_keeps_both_index_parallel(self):
        snap = _snap(_t(_attr("SYNTHETICT_A", "O3_1_1", values=("Same", "Same", "Other"), codes=("c1", "c2", "c3"))))
        col = snap.tables["SYNTHETICT"].columns[0]
        assert col.values == ("Same", "Same", "Other") and col.codes == ("c1", "c2", "c3")

    def test_a_pair_listed_twice_collapses_to_one_entry(self):
        snap = _snap(_t(_attr("SYNTHETICT_A", "O3_1_1", values=("Same", "Same", "Other"), codes=("c1", "c1", "c3"))))
        col = snap.tables["SYNTHETICT"].columns[0]
        assert col.values == ("Same", "Other") and col.codes == ("c1", "c3")

    def test_every_coded_column_of_the_real_schemas_is_index_parallel(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            snaps = [snapshot_schema(OLD_REAL), snapshot_schema(NEW_REAL)]
        for snap in snaps:
            for table in snap.tables.values():
                for col in table.columns:
                    assert len(col.values) == len(col.codes), (table.name, col.name)

    def test_coded_is_the_shared_predicate_and_a_placeholder_only_column_keeps_its_codes(self):
        """#258: ``coded`` is ``is_coded(attribute)``, not "has codes"; the 2025 _Fixed raw build has one
        placeholder-only list, whose column is not coded but still lists its placeholder and its code."""
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            model = O3DataModel(str(OLD_REAL), clean=False)
            snap = snapshot_model(model)
        placeholder_only = 0
        for ke in model.key_elements.values():
            table = KeyElementTableCreator(SupportedSQLServers.MSSQL, ke).table_name
            columns = {c.name: c for c in snap.tables[table].columns}
            for attribute in ke.list_attributes:
                column = AttributeToSQLColumn(attribute, False, SupportedSQLServers.MSSQL)
                col = columns[column.column_name]
                assert col.coded == is_coded(attribute), (table, col.name)
                if has_standard_values(attribute) and not is_coded(attribute):
                    placeholder_only += 1
                    assert (table, col.name) == ("DiagStaging", "PrimaryICDCodesWhenTreatingSecondaryId")
                    assert col.coded is False and len(col.codes) == len(col.values) >= 1
                    assert col.sql_type == "varchar(max)"
        assert placeholder_only == 1


class TestCodedForeignKeys:
    def test_one_fk_per_coded_column_named_by_the_generators_function(self):
        from sql.data_model_to_sql.foreign_keys import coded_foreign_key_name
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            snap = snapshot_schema(NEW_REAL, phi_allowed=True)
        for table in snap.tables.values():
            names = {c.name for c in table.columns if c.coded}
            multi = {c.name for c in table.columns if c.multi}
            coded_fks = {fk.name: fk for fk in table.foreign_keys if fk.referenced_table == "StandardValuesLookup"}
            # a multi column's FK is on its value table (#270), named for that table and the same column
            expected = {}
            for n in names:
                owner = value_table_name(table.name, n) if n in multi else table.name
                expected[coded_foreign_key_name(owner, n, SupportedSQLServers.MSSQL)] = owner
            assert {name: fk.table for name, fk in coded_fks.items()} == expected
        assert sum(1 for t in snap.tables.values() for fk in t.foreign_keys
                   if fk.referenced_table == "StandardValuesLookup") == 218

    def test_a_renamed_coded_column_replaces_its_fk(self):
        d = _diff([_t(_attr("SYNTHETICT_Old", "O3_1_1", values=("A",)))],
                  [_t(_attr("SYNTHETICT_New", "O3_1_1", values=("A",)))])
        assert [fk.name for fk in d.fk_removed] == ["fk_SYNTHETICT_OldId"]
        assert [fk.name for fk in d.fk_added] == ["fk_SYNTHETICT_NewId"]

    def test_a_toggle_to_plain_removes_the_fk_and_a_toggle_to_coded_adds_it(self):
        coded = [_t(_attr("SYNTHETICT_Level", "O3_1_1", values=("A",)))]
        plain = [_t(_attr("SYNTHETICT_Level", "O3_1_1"))]
        assert [fk.name for fk in _diff(coded, plain).fk_removed] == ["fk_SYNTHETICT_LevelId"]
        assert [fk.name for fk in _diff(plain, coded).fk_added] == ["fk_SYNTHETICT_LevelId"]

    def test_the_fk_text_is_the_generators_statement(self):
        snap = _snap(_t(_attr("SYNTHETICT_Level", "O3_1_1", values=("A",))))
        [fk] = snap.tables["SYNTHETICT"].foreign_keys
        assert fk.text == ("ALTER TABLE SYNTHETICT ADD CONSTRAINT fk_SYNTHETICT_LevelId FOREIGN KEY (LevelId) "
                           "REFERENCES StandardValuesLookup (NumericCode) ON DELETE NO ACTION ON UPDATE NO ACTION;\n")


def _broken_column(snap, table: str = "SYNTHETICT"):
    """``snap`` with the first coded column of ``table`` one code short of its values (a damaged definition)."""
    tbl = snap.tables[table]
    done = []
    columns = []
    for col in tbl.columns:
        if col.coded and not done:
            done.append(col.name)
            col = dataclasses.replace(col, codes=col.codes[:-1])
        columns.append(col)
    assert done
    return dataclasses.replace(snap, tables={**snap.tables, table: dataclasses.replace(tbl, columns=tuple(columns))}), done[0]


class TestSnapshotError:
    def test_it_is_a_value_error_in_all_and_has_a_numpy_docstring(self):
        assert issubclass(SnapshotError, ValueError)
        assert "SnapshotError" in diff_module.__all__
        doc = inspect.getdoc(SnapshotError)
        assert doc and "values" in doc and "codes" in doc

    def test_value_codes_raises_it_on_a_length_mismatch_naming_the_column_only(self):
        col = _col("varchar(32)", name="LevelId", coded=True, values=("FAKE_One", "FAKE_Two"), codes=("FAKE_c1",))
        with pytest.raises(SnapshotError) as info:
            value_codes(col, "FAKE_One")
        assert str(info.value) == "column LevelId has 2 value(s) but 1 code(s)"
        with pytest.raises(ValueError):  # callers that catch ValueError are unaffected
            value_codes(col, "FAKE_One")

    def test_value_codes_still_resolves_an_index_parallel_column(self):
        col = _col("varchar(32)", coded=True, values=("One", "Two", "One"), codes=("c1", "c2", "c3"))
        assert value_codes(col, "One") == ("c1", "c3") and value_codes(col, "Nope") == ()

    def test_the_code_index_and_find_relabels_raise_it_on_a_length_mismatch_even_when_zip_would_stop_short(self):
        whole = _snap(_t(_attr("SYNTHETICT_A", "O3_1_1", values=("One", "Two"), codes=("c1", "c2"))))
        broken, name = _broken_column(whole)
        with pytest.raises(SnapshotError) as info:
            diff_module._code_index(broken)
        assert name in str(info.value) and "c1" not in str(info.value) and "One" not in str(info.value)
        with pytest.raises(SnapshotError):
            find_relabels(whole, broken)
        with pytest.raises(SnapshotError):
            find_relabels(broken, whole)

    def test_a_column_that_is_not_coded_is_not_checked(self):
        whole = _snap(_t(_attr("SYNTHETICT_A", "O3_1_1", values=("One", "Two"), codes=("c1", "c2"))))
        tbl = whole.tables["SYNTHETICT"]
        plain = dataclasses.replace(tbl.columns[0], coded=False, codes=("c1",))
        snap = dataclasses.replace(whole, tables={"SYNTHETICT": dataclasses.replace(tbl, columns=(plain,))})
        assert diff_module._code_index(snap) == {}


class TestRelabels:
    def test_a_changed_label_under_the_same_code_is_a_relabel(self):
        old = _snap(_t(_attr("SYNTHETICT_A", "O3_1_1", values=("One", "Two"), codes=("c1", "c2"))))
        new = _snap(_t(_attr("SYNTHETICT_A", "O3_1_1", values=("Uno", "Two"), codes=("c1", "c2"))))
        [r] = find_relabels(old, new)
        assert (r.code, r.old_label, r.new_label) == ("c1", "One", "Uno")
        assert (r.old_table, r.old_column) == (r.new_table, r.new_column) == ("SYNTHETICT", "AId")

    def test_a_code_moved_to_another_attribute_is_a_relabel_even_with_the_same_label(self):
        old = _snap(_t(_attr("SYNTHETICT_A", "O3_1_1", values=("One",), codes=("c1",))))
        new = _snap(_t(_attr("SYNTHETICT_B", "O3_1_1", values=("One",), codes=("c1",))))
        [r] = find_relabels(old, new)
        assert (r.old_column, r.new_column, r.old_label, r.new_label) == ("AId", "BId", "One", "One")

    def test_added_removed_and_unchanged_codes_are_not_relabels(self):
        old = _snap(_t(_attr("SYNTHETICT_A", "O3_1_1", values=("One", "Two"), codes=("c1", "c2"))))
        new = _snap(_t(_attr("SYNTHETICT_A", "O3_1_1", values=("One", "Three"), codes=("c1", "c3"))))
        assert find_relabels(old, new) == ()

    def test_a_relabelled_placeholder_in_a_placeholder_only_column_is_no_relabel(self):
        """#258: the column is not coded, so its placeholder code is stored nowhere and cannot be relabelled."""
        old = _snap(_t(_attr("SYNTHETICT_A", "O3_1_1", values=("Reference System(s) for Values: SYNTHETIC_ICD",),
                             codes=("c1",))))
        new = _snap(_t(_attr("SYNTHETICT_A", "O3_1_1", values=("Reference System(s) for Values: SYNTHETIC_OTHER",),
                             codes=("c1",))))
        column = old.tables["SYNTHETICT"].columns[0]
        assert column.coded is False and column.codes == ("c1",)  # the codes are kept, the column is not coded
        assert find_relabels(old, new) == ()
        assert find_relabels(new, old) == ()

    def test_a_placeholder_code_moved_to_a_coded_column_is_no_relabel(self):
        old = _snap(_t(_attr("SYNTHETICT_A", "O3_1_1", values=("Current ICD standard value set",), codes=("c1",))))
        new = _snap(_t(_attr("SYNTHETICT_B", "O3_1_2", values=("One",), codes=("c1",))))
        assert find_relabels(old, new) == ()

    def test_the_same_change_in_a_mixed_list_is_a_relabel(self):
        old = _snap(_t(_attr("SYNTHETICT_A", "O3_1_1", values=("Reference System(s) for Values: SYNTHETIC_ICD", "One"),
                             codes=("c1", "c2"))))
        new = _snap(_t(_attr("SYNTHETICT_A", "O3_1_1", values=("Reference System(s) for Values: SYNTHETIC_OTHER", "One"),
                             codes=("c1", "c2"))))
        assert old.tables["SYNTHETICT"].columns[0].coded is True
        [r] = find_relabels(old, new)
        assert r.code == "c1"

    def test_a_column_without_codes_fails_loudly(self):
        snap = _snap(_t(_attr("SYNTHETICT_A", "O3_1_1", values=("One",))))
        table = snap.tables["SYNTHETICT"]
        broken = dataclasses.replace(table, columns=(dataclasses.replace(table.columns[0], codes=()),))
        with pytest.raises(ValueError):
            find_relabels(dataclasses.replace(snap, tables={"SYNTHETICT": broken}), snap)

    def test_real_pair_relabels(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            relabels = find_relabels(snapshot_schema(OLD_REAL, phi_allowed=True),
                                     snapshot_schema(NEW_REAL, phi_allowed=True))
        assert len(relabels) == 19  # 12 changed labels, plus the 7 codes of the accepted AlchoholDrinksPerWeek rename
        assert sum(r.old_label != r.new_label for r in relabels) == 12
        assert len({r.code for r in relabels}) == len(relabels)


# ---------------------------------------------------------------- the real 2025 -> 2026 pair


@pytest.fixture(scope="module")
def real_diff():
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        old = snapshot_schema(OLD_REAL, phi_allowed=True)
        new = snapshot_schema(NEW_REAL, phi_allowed=True)
    return classify_diff(old, new)


class TestRealPair:
    def test_tables(self, real_diff):
        assert len(real_diff.added_tables) == 19
        assert real_diff.removed_tables == ()

    def test_no_narrowings_flat_or_nested(self, real_diff):
        assert [c for c in real_diff.type_changes if c.category == "narrowing"] == []
        nested = [c.comparison for c in (*real_diff.rename_candidates, *real_diff.toggles)]
        assert [c for c in nested if c.type_category == "narrowing"] == []

    def test_named_rename_candidates(self, real_diff):
        found = {(c.table, c.old, c.new) for c in real_diff.rename_candidates}
        assert ("DVHCurve", "CummulativeDVH", "CumulativeDVH") in found
        assert ("PatientInformation", "AlchoholDrinksPerWeekId", "HistoryOfTobaccoUseId") in found
        assert ("RTCourse", "InvolvesReirradiation", "InvolvesReIrradiation") in found  # case-only
        # findings.md says 7; since #258 the PrimaryICD pair (a placeholder-only list becomes plain text) is a plain
        # rename too, so the independent global NumericCode match finds 7 (plus the 11 toggles)
        assert ("DiagStaging", "PrimaryICDCodesWhenTreatingSecondaryId", "PrimaryICDCodesWhenTreatingSecondary") in found
        assert len(found) == 7
        changed = {c.old for c in real_diff.rename_candidates if c.comparison.changed}
        assert changed == {"AlchoholDrinksPerWeekId", "InvolvesReirradiation"}  # the relabel (value list), and rule 6 (nullability)

    def test_named_toggle(self, real_diff):
        found = {(t.table, t.old, t.new): t for t in real_diff.toggles}
        assert ("HCO_SiteCount", "SiteCountValueId", "SiteCountValue") in found
        assert len(found) == 11
        assert ("DiagStaging", "PrimaryICDCodesWhenTreatingSecondaryId", "PrimaryICDCodesWhenTreatingSecondary") not in found
        kinds = sorted((t.comparison.old_type, t.comparison.new_type) for t in found.values())
        # a coded column is varchar(32) (#253); the one plain text column it becomes is varchar(max), a widening
        assert kinds.count(("varchar(32)", "int")) == 9
        assert kinds.count(("decimal(19,9)", "varchar(32)")) == 1
        assert kinds.count(("varchar(32)", "varchar(max)")) == 1
        assert not [k for k in kinds if k[0] == "varchar(max)"]

    def test_hpv_status_cross_family(self, real_diff):
        hpv = [c for c in real_diff.type_changes if (c.table, c.column) == ("DiagStagingHN", "HPVStatus")]
        assert [(c.old_type, c.new_type, c.category) for c in hpv] == [("decimal(19,9)", "varchar(max)", "cross_family")]

    def test_no_numeric_code_matches_more_than_one_column(self, real_diff):
        codes = [(c.table, c.numeric_code) for c in (*real_diff.rename_candidates, *real_diff.toggles)]
        assert len(codes) == len(set(codes))
