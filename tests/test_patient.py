"""Tests for Patient class with mocked pyodbc."""

import sys
from unittest.mock import MagicMock

import pytest

# Mock pyodbc before importing Patient.
# Only create the mock if pyodbc is not already in sys.modules.
if 'pyodbc' not in sys.modules:
    _mock_pyodbc = MagicMock()
    _mock_pyodbc.Error = type('Error', (Exception,), {})
    sys.modules['pyodbc'] = _mock_pyodbc

import sql.aria_integration.queried_datatable as datatable_module
from sql.aria_integration.patient import Patient


class TestPatientInit:
    """Tests for Patient initialization."""

    def test_query_file_constant(self):
        assert Patient._QUERY_FILE == 'Aura/patient.sql'

    def test_resolves_query_path(self, tmp_path, monkeypatch):
        queries_dir = tmp_path / "queries"
        (queries_dir / "Aura").mkdir(parents=True)
        query_file = queries_dir / "Aura" / "patient.sql"
        query_file.write_text("SELECT 1")

        monkeypatch.setattr(datatable_module, "_QUERIES_DIR", queries_dir)
        mock_conn = MagicMock()
        patient = Patient(mock_conn)

        assert patient.query_location == str(query_file)
        assert patient.query == "SELECT 1"


class TestPatientGetData:
    """Tests for Patient.get_data method."""

    def test_get_data_defaults_to_generator(self, tmp_path, monkeypatch):
        queries_dir = tmp_path / "queries"
        (queries_dir / "Aura").mkdir(parents=True)
        (queries_dir / "Aura" / "patient.sql").write_text("SELECT 1")
        monkeypatch.setattr(datatable_module, "_QUERIES_DIR", queries_dir)

        mock_conn = MagicMock()
        patient = Patient(mock_conn)

        import types
        result = patient.get_data("FAKE_MRN_001")
        assert isinstance(result, types.GeneratorType)

    def test_get_data_forwards_num_results(self, tmp_path, monkeypatch):
        queries_dir = tmp_path / "queries"
        (queries_dir / "Aura").mkdir(parents=True)
        (queries_dir / "Aura" / "patient.sql").write_text("SELECT 1")
        monkeypatch.setattr(datatable_module, "_QUERIES_DIR", queries_dir)

        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_cursor.execute.return_value.fetchmany.return_value = [("SYNTHETIC_ROW",)]
        mock_conn.cursor.return_value = mock_cursor

        patient = Patient(mock_conn)
        result = patient.get_data("FAKE_MRN_001", num_results=5)

        assert isinstance(result, list)
        mock_cursor.execute.return_value.fetchmany.assert_called_once_with(5)

    def test_get_data_binds_mrn_parameter(self, tmp_path, monkeypatch):
        queries_dir = tmp_path / "queries"
        (queries_dir / "Aura").mkdir(parents=True)
        (queries_dir / "Aura" / "patient.sql").write_text("SELECT 1 WHERE x = ?")
        monkeypatch.setattr(datatable_module, "_QUERIES_DIR", queries_dir)

        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_cursor.execute.return_value = iter([("SYNTHETIC_ROW",)])
        mock_conn.cursor.return_value = mock_cursor

        patient = Patient(mock_conn)
        list(patient.get_data("FAKE_MRN_001"))

        mock_cursor.execute.assert_called_once_with(patient.query, ("FAKE_MRN_001",))

    @pytest.mark.parametrize("mrn", ["", None])
    def test_get_data_rejects_empty_mrn(self, tmp_path, monkeypatch, mrn):
        queries_dir = tmp_path / "queries"
        (queries_dir / "Aura").mkdir(parents=True)
        (queries_dir / "Aura" / "patient.sql").write_text("SELECT 1 WHERE x = ?")
        monkeypatch.setattr(datatable_module, "_QUERIES_DIR", queries_dir)
        with pytest.raises(ValueError):
            Patient(MagicMock()).get_data(mrn)


class TestShippedAuraQueries:
    """The shipped Aura queries are scoped by a bound MRN and flagged as PHI."""

    @pytest.mark.parametrize("name", ["patient.sql", "patient_information.sql"])
    def test_query_is_parameterized_and_carries_phi_notice(self, name):
        path = datatable_module._QUERIES_DIR / "Aura" / name
        sql = path.read_text()
        assert "?" in sql
        assert "PHI" in sql.splitlines()[0]

    def test_patient_query_filters_by_mrn_without_top(self):
        sql = (datatable_module._QUERIES_DIR / "Aura" / "patient.sql").read_text()
        assert "WHERE dp.PatientId = ?" in sql
        assert "TOP" not in sql.upper()


class TestRejectsBlankOrNonStrMrn:
    """#75: whitespace-only and non-str MRNs are refused before any cursor is opened."""

    @pytest.mark.parametrize("mrn", ["   ", "\t\n", 12345, b"FAKE_MRN_001"])
    def test_rejects_blank_or_non_str_mrn(self, tmp_path, monkeypatch, mrn):
        d = tmp_path / "queries" / "Aura"
        d.mkdir(parents=True)
        (d / "patient.sql").write_text("SELECT 1 WHERE x = ?")
        monkeypatch.setattr(datatable_module, "_QUERIES_DIR", tmp_path / "queries")
        conn = MagicMock()
        with pytest.raises(ValueError) as ei:
            Patient(conn).get_data(mrn)
        assert "FAKE_MRN_001" not in str(ei.value)
        conn.cursor.assert_not_called()
