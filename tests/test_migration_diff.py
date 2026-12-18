"""Tests for the O3 schema snapshot and diff classifier (src/migrations/diff.py)."""
from __future__ import annotations

import dataclasses
import warnings
from pathlib import Path

import pytest

from api.data_model import O3DataModel
from api.workflow import foreign_key_constraints
from helpers.enums import SupportedSQLServers
from migrations.diff import (
    ColumnDef,
    ColumnRef,
    classify_diff,
    compare_columns,
    parse_sql_type,
    snapshot_model,
    snapshot_schema,
)
from sql.data_model_to_sql.attribute_to_column import AttributeToSQLColumn
from sql.data_model_to_sql.relationship_to_column import ChildRelationshipToColumn
from sql.data_model_to_sql.table_generator import KeyElementTableCreator

RESOURCES = Path(__file__).resolve().parent.parent / "src" / "Resources"
OLD_REAL = RESOURCES / "O3_20250128_Fixed.json"
NEW_REAL = RESOURCES / "O3_20261106_Fixed.json"


# ---------------------------------------------------------------- synthetic schema builders


def _attr(code: str, numeric: str, dtype: str = "String", values: tuple[str, ...] = (), allow: str = "No") -> dict:
    return {
        "ValueName": code.split("_", 1)[1], "ValueType": "Attribute", "StringCode": code, "NumericCode": numeric,
        "Definition": "", "ValuePriority": "Required", "MoreThanOneValueAllowed": "No", "ValueDataType": dtype,
        "StandardValuesUse": "None Specified",
        "StandardValuesList": [f"{v} {{{numeric}_{i}}}" for i, v in enumerate(values)],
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
        for name, ddl in fresh.items():
            lines = ddl.split("(\n", 1)[1].split(",\n")
            texts = [c.text for c in snap.tables[name].columns]
            assert lines[0].startswith(f"{name}Id INT IDENTITY")
            assert lines[1:1 + len(texts)] == texts, name
            assert lines[1 + len(texts)].startswith("HistoryUser")
        fresh_fks = sorted(foreign_key_constraints(model, SupportedSQLServers.MSSQL))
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
        assert (kind.family, kind.length, kind.nullable) == ("text", 32, False)  # a coded column stores a code (#253)
        assert (cols["Eq"].nullable, cols["Eq"].default) == (False, "'='")
        key = cols["Key"]  # reserved word: the text is bracketed, the name is not
        assert key.text.startswith("[Key] ") and key.nullable and key.sql_type == "int"
        assert [(f.name, f.table, f.referenced_table) for f in child.foreign_keys] == [
            ("fk_SYNTHETICChild_SYNTHETICParent", "SYNTHETICChild", "SYNTHETICParent")]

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
        d = _diff([_t(_attr("SYNTHETICT_A", "O3_1_1", values=("One", "Two", "Three")))],
                  [_t(_attr("SYNTHETICT_A", "O3_1_1", values=("One", "Three", "Four")))])
        [c] = d.value_list_changes
        assert (c.table, c.column, c.added, c.removed) == ("SYNTHETICT", "AId", ("Four",), ("Two",))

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
        a = _col("varchar(max)", coded=True, values=("A", "B"))
        b = _col("varchar(max)", coded=True, values=("B", "C"))
        c = compare_columns(a, b)
        assert (c.values_added, c.values_removed) == (("C",), ("A",))
        plain = compare_columns(a, _col("varchar(max)"))
        assert plain.values_added == () and plain.values_removed == ()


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
        # findings.md says 7, but names 6 and an independent global NumericCode match finds 6 (plus the 12 toggles)
        assert len(found) == 6
        changed = {c.old for c in real_diff.rename_candidates if c.comparison.changed}
        assert changed == {"AlchoholDrinksPerWeekId", "InvolvesReirradiation"}  # the relabel (value list), and rule 6 (nullability)

    def test_named_toggle(self, real_diff):
        found = {(t.table, t.old, t.new): t for t in real_diff.toggles}
        assert ("HCO_SiteCount", "SiteCountValueId", "SiteCountValue") in found
        assert len(found) == 12
        kinds = sorted((t.comparison.old_type, t.comparison.new_type) for t in found.values())
        # a coded column is varchar(32) (#253); the two plain text columns it becomes are varchar(max), a widening
        assert kinds.count(("varchar(32)", "int")) == 9
        assert kinds.count(("decimal(19,9)", "varchar(32)")) == 1
        assert kinds.count(("varchar(32)", "varchar(max)")) == 2
        assert not [k for k in kinds if k[0] == "varchar(max)"]

    def test_hpv_status_cross_family(self, real_diff):
        hpv = [c for c in real_diff.type_changes if (c.table, c.column) == ("DiagStagingHN", "HPVStatus")]
        assert [(c.old_type, c.new_type, c.category) for c in hpv] == [("decimal(19,9)", "varchar(max)", "cross_family")]

    def test_no_numeric_code_matches_more_than_one_column(self, real_diff):
        codes = [(c.table, c.numeric_code) for c in (*real_diff.rename_candidates, *real_diff.toggles)]
        assert len(codes) == len(set(codes))
