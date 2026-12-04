# tests/etl/test_extractor.py
from unittest.mock import MagicMock

import pytest

from etl.manifest import Column, DWHTable, SemanticManifest
from etl.mapping.mapping_store import CrosswalkEntry
from etl.pipeline.extractor import Extractor, ExtractQuery
from etl.registry import (
    DateBasis,
    DateRangePolicy,
    EntryPoint,
    FieldPolicy,
    GlobalPolicy,
    JoinPolicy,
    JoinSpec,
    ModelConfig,
    ModelRegistry,
    QuerySafety,
    TimePolicy,
)


def _make_entry(**overrides) -> CrosswalkEntry:
    base = {
        "dwh_table": "DWH.FactActivityBilling",
        "dwh_column": "DimPatientID",
        "model_name": "dwActivityBillingModel",
        "model_alias": "PatientId",
        "model_expr": "PatientId",
        "o3_key_element": "Patient",
        "o3_attribute": "PatientIdentifier",
        "confidence": 0.92,
        "status": "confirmed",
    }
    base.update(overrides)
    return CrosswalkEntry(**base)


def _make_registry() -> ModelRegistry:
    return ModelRegistry(
        entry_points={
            "billing": EntryPoint(
                base_table="DWH.FactActivityBilling",
                preferred_conceptual_model="dwActivityBillingModel",
                time_policy=TimePolicy(
                    default_date_key="DimDateID_FromDateOfService",
                    date_basis=DateBasis(
                        valid_bases=("service",),
                        map={"service": "DimDateID_FromDateOfService"},
                        default="service",
                    ),
                    default_lookback_days=90,
                ),
            )
        },
        models={
            "dwActivityBillingModel": ModelConfig(
                base_table="DWH.FactActivityBilling",
                join_policy=JoinPolicy(
                    mode="facts-first",
                    allowed_dimension_joins=[
                        JoinSpec("DWH.DimPatient", "DimPatientID", "DimPatientID"),
                    ],
                ),
                time_policy=TimePolicy(
                    default_date_key="DimDateID_FromDateOfService",
                    date_key_candidates=["DimDateID_FromDateOfService"],
                    date_basis=DateBasis(
                        valid_bases=("service",),
                        map={"service": "DimDateID_FromDateOfService"},
                        default="service",
                    ),
                ),
                field_policy=FieldPolicy(deny_list=["PatientSSN"]),
            )
        },
        global_policy=GlobalPolicy(
            timezone="America/New_York",
            date_range=DateRangePolicy("inclusive", ["inclusive"]),
            query_safety=QuerySafety(
                select_only=True,
                default_row_limit=1000,
                max_row_limit=100000,
                require_date_filter_for_tables=("DWH.FactActivityBilling",),
                cross_fact_joins="disallow_unless_bridge",
            ),
        ),
        field_policy_defaults=FieldPolicy(deny_list=["PatientSSN"]),
    )


def _make_manifest() -> MagicMock:
    manifest = MagicMock(spec=SemanticManifest)
    col = MagicMock(spec=Column)
    col.name = "DimPatientID"
    col.data_type = "int"
    table = MagicMock(spec=DWHTable)
    table.full_name = "DWH.FactActivityBilling"
    table.columns = [col]
    table.columns_by_name = {"DimPatientID": col}
    manifest.tables = {"DWH.FactActivityBilling": table}
    manifest.models = []
    manifest.models_by_name = {}
    return manifest


class TestGenerateQuery:
    def test_returns_extract_query(self):
        extractor = Extractor([_make_entry()], _make_manifest(), _make_registry())
        query = extractor.generate_query("billing")
        assert isinstance(query, ExtractQuery)
        assert query.entry_point == "billing"
        assert query.base_table == "DWH.FactActivityBilling"
        assert "SELECT" in query.sql
        assert "FROM" in query.sql

    def test_includes_date_filter(self):
        extractor = Extractor([_make_entry()], _make_manifest(), _make_registry())
        query = extractor.generate_query("billing")
        assert "DimDateID_FromDateOfService" in query.sql
        assert "WHERE" in query.sql

    def test_includes_row_limit(self):
        extractor = Extractor([_make_entry()], _make_manifest(), _make_registry())
        query = extractor.generate_query("billing")
        assert "TOP" in query.sql or "LIMIT" in query.sql

    def test_custom_lookback_days(self):
        extractor = Extractor([_make_entry()], _make_manifest(), _make_registry())
        query = extractor.generate_query("billing", lookback_days=30)
        assert "30" in query.sql

    def test_lookback_days_zero_is_respected(self):
        extractor = Extractor([_make_entry()], _make_manifest(), _make_registry())
        query = extractor.generate_query("billing", lookback_days=0)
        assert "-0" in query.sql

    def test_denied_columns_excluded(self):
        entries = [
            _make_entry(dwh_column="PatientSSN", model_alias="PatientSSN"),
            _make_entry(),  # valid entry so query still generates
        ]
        extractor = Extractor(entries, _make_manifest(), _make_registry())
        query = extractor.generate_query("billing")
        assert "PatientSSN" not in query.sql

    def test_no_matching_entries_raises(self):
        entries = [_make_entry(dwh_column="PatientSSN", model_alias="PatientSSN")]
        extractor = Extractor(entries, _make_manifest(), _make_registry())
        with pytest.raises(ValueError, match="No crosswalk entries"):
            extractor.generate_query("billing")

    def test_invalid_entry_point_raises(self):
        extractor = Extractor([_make_entry()], _make_manifest(), _make_registry())
        with pytest.raises(ValueError, match="entry point"):
            extractor.generate_query("nonexistent")

    def test_includes_join_for_dimension(self):
        extractor = Extractor([_make_entry()], _make_manifest(), _make_registry())
        query = extractor.generate_query("billing")
        assert "JOIN" in query.sql or "DimPatient" in query.sql


class TestGenerateAllQueries:
    def test_returns_queries_for_all_entry_points(self):
        extractor = Extractor([_make_entry()], _make_manifest(), _make_registry())
        queries = extractor.generate_all_queries()
        assert len(queries) == 1
        assert queries[0].entry_point == "billing"

    def test_error_includes_entry_point_context(self):
        entries = [_make_entry(dwh_column="PatientSSN", model_alias="PatientSSN")]
        extractor = Extractor(entries, _make_manifest(), _make_registry())
        with pytest.raises(RuntimeError, match="entry point.*failed"):
            extractor.generate_all_queries()


class TestDenyListMatching:
    def test_alias_whose_expression_reads_a_denied_column_is_excluded(self):
        entries = [
            _make_entry(),
            _make_entry(dwh_column="Ident", model_alias="Ident",
                        model_expr="UPPER(dp.PatientSSN)"),
        ]
        query = Extractor(entries, _make_manifest(), _make_registry()).generate_query("billing")
        assert "PatientSSN" not in query.sql
        assert "[Ident]" not in query.sql

    def test_deny_match_is_case_insensitive(self):
        entries = [
            _make_entry(),
            _make_entry(dwh_column="patientssn", model_alias="patientssn", model_expr="patientssn"),
        ]
        query = Extractor(entries, _make_manifest(), _make_registry()).generate_query("billing")
        assert "patientssn" not in query.sql.lower()

    def test_other_models_deny_list_applies_to_shared_base_table(self):
        """#73: an entry from another model on the same base table obeys that model's deny list."""
        registry = _make_registry()
        registry.models["dwOtherBillingModel"] = ModelConfig(
            base_table="DWH.FactActivityBilling",
            join_policy=JoinPolicy(mode="facts-first", allowed_dimension_joins=[]),
            time_policy=registry.models["dwActivityBillingModel"].time_policy,
            field_policy=FieldPolicy(deny_list=["SYNTHETIC_SecretCol"]),
        )
        entries = [
            _make_entry(dwh_column="DimPatientID", model_alias=None, model_expr=None),
            _make_entry(model_name="dwOtherBillingModel", dwh_column="SYNTHETIC_SecretCol",
                        model_alias="SYNTHETIC_SecretCol", model_expr="SYNTHETIC_SecretCol",
                        o3_attribute="Other"),
        ]
        query = Extractor(entries, _make_manifest(), registry).generate_query("billing")
        assert "SYNTHETIC_SecretCol" not in query.sql
        assert all(e.dwh_column != "SYNTHETIC_SecretCol" for e in query.columns_mapped)


class TestIdentifierQuoting:
    """#18: names from the crosswalk and registry are bracket-quoted, never interpolated raw."""

    def test_closing_bracket_in_alias_is_doubled(self):
        entry = _make_entry(model_alias="Pat]Id", model_expr="base.[Other]")
        query = Extractor([entry], _make_manifest(), _make_registry()).generate_query("billing")
        assert "AS [Pat]]Id]" in query.sql

    def test_closing_bracket_in_column_is_doubled(self):
        entry = _make_entry(dwh_column="Dim]PatientID", model_expr="Dim]PatientID")
        query = Extractor([entry], _make_manifest(), _make_registry()).generate_query("billing")
        assert "base.[Dim]]PatientID]" in query.sql

    @pytest.mark.parametrize("name", ["Pat\nId", "Pat\rId", "Pat\x00Id"])
    def test_control_character_in_name_raises(self, name):
        entry = _make_entry(model_alias=name, model_expr="base.[Other]")
        with pytest.raises(ValueError, match="control character"):
            Extractor([entry], _make_manifest(), _make_registry()).generate_query("billing")


class TestQuotedTables:
    def test_base_and_join_tables_are_bracket_quoted(self):
        # #94: quoted only when emitted; the date-filter policy still compares the raw registry name
        q = Extractor([_make_entry()], _make_manifest(), _make_registry()).generate_query("billing")
        assert "FROM [DWH].[FactActivityBilling] AS base" in q.sql
        assert "LEFT JOIN [DWH].[DimPatient] AS [DimPatient]" in q.sql
        assert "WHERE base.[DimDateID_FromDateOfService]" in q.sql
        assert q.base_table == "DWH.FactActivityBilling"

    def test_control_character_in_base_table_is_refused(self):
        registry = _make_registry()
        registry.entry_points["billing"].base_table = "DWH.Fact\nActivityBilling"
        with pytest.raises(ValueError, match="control character"):
            Extractor([_make_entry(dwh_table="DWH.Fact\nActivityBilling")], _make_manifest(), registry
                      ).generate_query("billing")


class TestEntryPointNames:
    def test_lists_the_registry_entry_points_in_order(self):
        assert Extractor([], _make_manifest(), _make_registry()).entry_point_names == ("billing",)

    def test_reads_is_the_extractor_filter(self):
        ep = _make_registry().entry_points["billing"]
        assert Extractor.reads(ep, "dwActivityBillingModel", "DWH.Other")
        assert Extractor.reads(ep, None, "DWH.FactActivityBilling")
        assert not Extractor.reads(ep, "otherModel", "DWH.Other")
        assert not Extractor.reads(ep, None, "")
