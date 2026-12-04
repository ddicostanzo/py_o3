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
    ext.entry_point_names = ("billing",)
    ext.generate_query.return_value = _make_extract_query()
    return ext


def _query_for(ep, *_) -> ExtractQuery:
    """generate_query side effect: the standard query, named for the requested entry point."""
    return ExtractQuery(**{**_make_extract_query().__dict__, "entry_point": ep})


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
        ext.generate_query.assert_called_once_with("billing", "service", 60)
        ext.generate_all_queries.assert_not_called()  # one failing entry point must not stop the rest (#94)

    def test_export_sql_error_isolation(self):
        ldr = MagicMock(spec=Loader)
        ldr.target_map.side_effect = ValueError("bad column map")
        runner = ETLRunner(_mock_extractor(), ldr)
        with tempfile.TemporaryDirectory() as tmpdir, pytest.raises(RuntimeError, match="failed during export"):
            runner.export_sql(tmpdir)

    def test_one_failing_entry_point_does_not_block_the_others(self, tmp_path):
        ext = _mock_extractor()
        ext.entry_point_names = ("scheduling", "billing")
        ext.generate_query.side_effect = _query_for
        ldr = _mock_loader()
        mappings = ldr.target_map.return_value

        def target_map(query):
            if query.entry_point == "scheduling":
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

    @pytest.mark.parametrize("name", ["../escaped", "a/b", "a\\b", "x y", "", "C:evil", "a\nb"])
    def test_entry_point_name_cannot_leave_output_dir(self, tmp_path, name):
        # #94: a strict name rule plus a resolved-path check; the bad name is never written anywhere
        ext = _mock_extractor()
        ext.entry_point_names = (name, "billing")
        ext.generate_query.side_effect = _query_for
        out = tmp_path / "out"
        with pytest.raises(RuntimeError, match="1 entry point"):
            ETLRunner(ext, _mock_loader()).export_sql(str(out))
        assert not (tmp_path / "escaped_etl.sql").exists()
        assert [p.name for p in tmp_path.iterdir()] == ["out"]
        assert [p.name for p in out.iterdir()] == ["billing_etl.sql"]

    def test_requested_entry_point_name_is_checked_before_generation(self, tmp_path):
        ext = _mock_extractor()
        with pytest.raises(RuntimeError, match="1 entry point"):
            ETLRunner(ext, _mock_loader()).export_sql(str(tmp_path), entry_points=["../escaped"])
        ext.generate_query.assert_not_called()
        assert list(tmp_path.iterdir()) == []

    def test_output_path_must_resolve_inside_output_dir(self, tmp_path, monkeypatch):
        # defence in depth behind the name rule: a path that resolves elsewhere (e.g. through a link) is refused
        import etl.pipeline.runner as runner_module
        real = runner_module.os.path.realpath
        monkeypatch.setattr(runner_module.os.path, "realpath",
                            lambda p: real(str(tmp_path / "elsewhere.sql")) if p.endswith("_etl.sql") else real(p))
        out = tmp_path / "out"
        with pytest.raises(RuntimeError, match="outside the output directory"):
            ETLRunner(_mock_extractor(), _mock_loader()).export_sql(str(out))
        assert list(out.iterdir()) == []

    @pytest.mark.parametrize("field", ["model_name", "base_table", "date_key", "entry_point"])
    def test_newline_in_header_value_cannot_escape_the_comment(self, tmp_path, field):
        q = ExtractQuery(**{**_make_extract_query().__dict__, field: "x\nDROP TABLE Patient --"})
        ext = _mock_extractor()
        ext.generate_query.return_value = q
        with pytest.raises(RuntimeError, match="control character|entry point name"):
            ETLRunner(ext, _mock_loader()).export_sql(str(tmp_path))
        assert list(tmp_path.iterdir()) == []

    @pytest.mark.parametrize("attr", ["key_element", "table"])
    def test_newline_in_mapping_header_cannot_escape_the_comment(self, tmp_path, attr):
        mapping = {"key_element": "Patient", "table": "KEL_Patient", attr: "x\nDROP TABLE Patient --"}
        ldr = _mock_loader()
        ldr.target_map.return_value = [TargetMapping(mapping["key_element"], mapping["table"], {"MRN": "DimPatientID"})]
        with pytest.raises(RuntimeError, match="control character"):
            ETLRunner(_mock_extractor(), ldr).export_sql(str(tmp_path))
        assert list(tmp_path.iterdir()) == []

    def test_errors_do_not_echo_the_offending_value(self, tmp_path):
        q = ExtractQuery(**{**_make_extract_query().__dict__, "model_name": "SYNTHETIC_SECRET\nx"})
        ext = _mock_extractor()
        ext.generate_query.return_value = q
        with pytest.raises(RuntimeError) as err:
            ETLRunner(ext, _mock_loader()).export_sql(str(tmp_path))
        assert "SYNTHETIC_SECRET" not in str(err.value)

    def test_query_generation_failure_is_isolated(self, tmp_path):
        ext = _mock_extractor()

        def gen(ep, *_):
            if ep == "scheduling":
                raise ValueError("bad registry entry")
            return _make_extract_query()

        ext.generate_query.side_effect = gen
        with pytest.raises(RuntimeError, match=r"(?s)1 entry point.*'scheduling'.*bad registry entry"):
            ETLRunner(ext, _mock_loader()).export_sql(str(tmp_path), entry_points=["scheduling", "billing"])
        assert [p.name for p in tmp_path.iterdir()] == ["billing_etl.sql"]

    def test_query_generation_failure_is_isolated_for_all_entry_points(self, tmp_path):
        ext = _mock_extractor()
        ext.entry_point_names = ("scheduling", "billing")

        def gen(ep, *_):
            if ep == "scheduling":
                raise ValueError("bad registry entry")
            return _make_extract_query()

        ext.generate_query.side_effect = gen
        with pytest.raises(RuntimeError, match=r"(?s)1 entry point.*'scheduling'.*bad registry entry"):
            ETLRunner(ext, _mock_loader()).export_sql(str(tmp_path))
        assert [p.name for p in tmp_path.iterdir()] == ["billing_etl.sql"]

    def test_a_refused_entry_point_name_is_not_echoed(self, tmp_path):
        with pytest.raises(RuntimeError, match="entry point #1") as err:
            ETLRunner(_mock_extractor(), _mock_loader()).export_sql(str(tmp_path), entry_points=["../SYNTHETIC_ESC"])
        assert "SYNTHETIC_ESC" not in str(err.value)
