# tests/etl/test_runner.py
import os
import re
import tempfile
from unittest.mock import MagicMock

import pytest

from etl.pipeline.extractor import Extractor, ExtractQuery
from etl.pipeline.loader import Loader, TargetMapping
from etl.pipeline.runner import ETLRunner


def _make_extract_query() -> ExtractQuery:
    return ExtractQuery(
        entry_point="billing",
        model_name="dwActivityBillingModel",
        base_table="DWH.FactActivityBilling",
        sql="SELECT TOP 1000 base.[DimPatientID] FROM DWH.FactActivityBilling AS base",
        date_key="DimDateID_FromDateOfService",
        joins=[],
        columns_mapped=[],
    )


def _mock_extractor() -> MagicMock:
    ext = MagicMock(spec=Extractor)
    ext.generate_query.return_value = _make_extract_query()
    ext.generate_all_queries.return_value = [_make_extract_query()]
    return ext


def _mock_loader() -> MagicMock:
    ldr = MagicMock(spec=Loader)
    ldr.target_map.return_value = [
        TargetMapping("Patient", "KEL_Patient", {"MRN": "DimPatientID"}),
        TargetMapping("Patient Encounter", "PatientEncounter", {"Facility": "Department"}),
    ]
    return ldr


class TestExportSql:
    def test_writes_sql_files(self):
        runner = ETLRunner(_mock_extractor(), _mock_loader())
        with tempfile.TemporaryDirectory() as tmpdir:
            runner.export_sql(tmpdir)
            files = os.listdir(tmpdir)
            assert len(files) > 0
            assert any(f.endswith(".sql") for f in files)

    def test_export_has_extract_and_mapping_but_no_dml(self, tmp_path):
        ETLRunner(_mock_extractor(), _mock_loader()).export_sql(str(tmp_path))
        text = (tmp_path / "billing_etl.sql").read_text(encoding="utf-8")
        code = "\n".join(ln for ln in text.splitlines() if not ln.lstrip().startswith("--"))
        assert code.strip() == _make_extract_query().sql
        assert not re.search(r"\b(INSERT|MERGE|UPDATE|DELETE)\b", code, re.IGNORECASE)
        assert "-- ===== TARGET MAPPING (not executable) =====" in text
        assert "-- KEL_Patient.[MRN] <- [DimPatientID]" in text
        assert "-- PatientEncounter.[Facility] <- [Department]" in text

    def test_filter_by_entry_points(self):
        runner = ETLRunner(_mock_extractor(), _mock_loader())
        with tempfile.TemporaryDirectory() as tmpdir:
            runner.export_sql(tmpdir, entry_points=["billing"])
            files = os.listdir(tmpdir)
            assert len(files) == 1

    def test_export_sql_forwards_date_params(self):
        ext = _mock_extractor()
        runner = ETLRunner(ext, _mock_loader())
        with tempfile.TemporaryDirectory() as tmpdir:
            runner.export_sql(
                tmpdir,
                entry_points=["billing"],
                date_basis="service",
                lookback_days=30,
            )
        ext.generate_query.assert_called_once_with("billing", "service", 30)

    def test_export_sql_forwards_date_params_all_entries(self):
        ext = _mock_extractor()
        runner = ETLRunner(ext, _mock_loader())
        with tempfile.TemporaryDirectory() as tmpdir:
            runner.export_sql(tmpdir, date_basis="service", lookback_days=60)
        ext.generate_all_queries.assert_called_once_with("service", 60)

    def test_export_sql_error_isolation(self):
        ldr = MagicMock(spec=Loader)
        ldr.target_map.side_effect = ValueError("bad column map")
        runner = ETLRunner(_mock_extractor(), ldr)
        with tempfile.TemporaryDirectory() as tmpdir, pytest.raises(RuntimeError, match="failed during export"):
            runner.export_sql(tmpdir)

    def test_one_failing_entry_point_does_not_block_the_others(self, tmp_path):
        good = _make_extract_query()
        bad = ExtractQuery(**{**good.__dict__, "entry_point": "scheduling"})
        ext = _mock_extractor()
        ext.generate_all_queries.return_value = [bad, good]
        ldr = _mock_loader()
        mappings = ldr.target_map.return_value

        def target_map(query):
            if query is bad:
                raise ValueError("duplicate target column")
            return mappings

        ldr.target_map.side_effect = target_map
        with pytest.raises(RuntimeError, match=r"(?s)1 entry point.*'scheduling'.*duplicate target column"):
            ETLRunner(ext, ldr).export_sql(str(tmp_path))
        assert [p.name for p in tmp_path.iterdir()] == ["billing_etl.sql"]

    def test_mapping_alias_is_bracket_quoted(self, tmp_path):
        ldr = _mock_loader()
        ldr.target_map.return_value = [TargetMapping("Patient", "KEL_Patient", {"MRN": "Pat]Id"})]
        ETLRunner(_mock_extractor(), ldr).export_sql(str(tmp_path))
        assert "-- KEL_Patient.[MRN] <- [Pat]]Id]\n" in (tmp_path / "billing_etl.sql").read_text(encoding="utf-8")

    def test_newline_in_alias_cannot_escape_the_comment(self, tmp_path):
        ldr = _mock_loader()
        ldr.target_map.return_value = [TargetMapping("Patient", "KEL_Patient", {"MRN": "x]\nDROP TABLE Patient --"})]
        with pytest.raises(RuntimeError, match="control character"):
            ETLRunner(_mock_extractor(), ldr).export_sql(str(tmp_path))
        assert not (tmp_path / "billing_etl.sql").exists()
