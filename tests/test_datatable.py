"""Tests for Datatable class and query path resolution with mocked pyodbc."""

import logging
import os
import sys
from unittest.mock import MagicMock

import pytest

# Mock pyodbc before importing Datatable, with a real Error class.
# Only create the mock if pyodbc is not already in sys.modules — this avoids
# re-creating the Error class when multiple test files run in the same process.
if 'pyodbc' not in sys.modules:
    _mock_pyodbc = MagicMock()
    _mock_pyodbc.Error = type('Error', (Exception,), {})
    sys.modules['pyodbc'] = _mock_pyodbc

import sql.aria_integration.queried_datatable as datatable_module
from sql.aria_integration.queried_datatable import Datatable


class TestDatatableInit:
    """Tests for Datatable initialization."""

    def test_query_location_stored(self, tmp_path):
        query_file = tmp_path / "test.sql"
        query_file.write_text("SELECT 1")
        mock_conn = MagicMock()
        dt = Datatable(mock_conn, str(query_file))
        assert dt.query_location == str(query_file)

    def test_query_read_from_file(self, tmp_path):
        query_file = tmp_path / "test.sql"
        query_file.write_text("SELECT 1")
        mock_conn = MagicMock()
        dt = Datatable(mock_conn, str(query_file))
        assert dt.query == "SELECT 1"

    def test_connection_stored(self, tmp_path):
        query_file = tmp_path / "test.sql"
        query_file.write_text("SELECT 1")
        mock_conn = MagicMock()
        dt = Datatable(mock_conn, str(query_file))
        assert dt.connection is mock_conn

    def test_multiline_query(self, tmp_path):
        query_file = tmp_path / "multi.sql"
        query_file.write_text("SELECT col1,\n       col2\nFROM table1\nWHERE id = 1;")
        mock_conn = MagicMock()
        dt = Datatable(mock_conn, str(query_file))
        assert "SELECT col1" in dt.query
        assert "WHERE id = 1" in dt.query

    def test_missing_file_raises_file_not_found(self, tmp_path):
        mock_conn = MagicMock()
        with pytest.raises(FileNotFoundError, match="Query file not found"):
            Datatable(mock_conn, str(tmp_path / "nonexistent.sql"))


class TestGetDataReturnsGenerator:
    """Test that _get_data with num_results=None returns a generator."""

    def test_returns_generator_when_num_results_none(self, tmp_path):
        query_file = tmp_path / "test.sql"
        query_file.write_text("SELECT 1")
        mock_conn = MagicMock()
        dt = Datatable(mock_conn, str(query_file))

        result = dt._get_data(num_results=None)
        import types
        assert isinstance(result, types.GeneratorType)


class TestGetDataReturnsList:
    """Test that _get_data with num_results returns a list."""

    def test_returns_list_when_num_results_specified(self, tmp_path):
        query_file = tmp_path / "test.sql"
        query_file.write_text("SELECT 1")
        mock_conn = MagicMock()

        mock_cursor = MagicMock()
        mock_cursor.execute.return_value.fetchmany.return_value = [("row1",), ("row2",)]
        mock_conn.cursor.return_value = mock_cursor

        dt = Datatable(mock_conn, str(query_file))
        result = dt._get_data(num_results=5)
        assert isinstance(result, list)


class TestErrorWrapping:
    """Test that query errors are wrapped with file path context."""

    def test_generator_wraps_error_with_query_path(self, tmp_path):
        pyodbc = sys.modules['pyodbc']
        query_file = tmp_path / "bad.sql"
        query_file.write_text("SELECT bad_query")
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_cursor.execute.side_effect = pyodbc.Error("Test DB error")
        mock_conn.cursor.return_value = mock_cursor

        dt = Datatable(mock_conn, str(query_file))
        gen = dt._get_data(num_results=None)
        with pytest.raises(RuntimeError, match="bad.sql"):
            next(gen)

    def test_batch_wraps_error_with_query_path(self, tmp_path):
        pyodbc = sys.modules['pyodbc']
        query_file = tmp_path / "bad.sql"
        query_file.write_text("SELECT bad_query")
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_cursor.execute.side_effect = pyodbc.Error("Test DB error")
        mock_conn.cursor.return_value = mock_cursor

        dt = Datatable(mock_conn, str(query_file))
        with pytest.raises(RuntimeError, match="bad.sql"):
            dt._get_data(num_results=10)


class TestGetDataLogging:
    """Test that _get_data logs the query location."""

    def test_logs_query_location(self, tmp_path, caplog):
        query_file = tmp_path / "test.sql"
        query_file.write_text("SELECT 1")
        mock_conn = MagicMock()
        dt = Datatable(mock_conn, str(query_file))

        with caplog.at_level(logging.INFO):
            dt._get_data(num_results=None)

        assert any(str(query_file) in record.message for record in caplog.records)

    def test_log_message_contains_executing_query(self, tmp_path, caplog):
        query_file = tmp_path / "test.sql"
        query_file.write_text("SELECT 1")
        mock_conn = MagicMock()
        dt = Datatable(mock_conn, str(query_file))

        with caplog.at_level(logging.INFO):
            dt._get_data(num_results=None)

        assert any("Executing query" in record.message for record in caplog.records)


class TestParameterizedExecution:
    """Test that params are forwarded to cursor.execute."""

    def test_generator_forwards_params_to_execute(self, tmp_path):
        query_file = tmp_path / "test.sql"
        query_file.write_text("SELECT * FROM t WHERE id = ?")
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_cursor.execute.return_value = iter([("row1",)])
        mock_conn.cursor.return_value = mock_cursor

        dt = Datatable(mock_conn, str(query_file))
        gen = dt._get_data(params=("abc",))
        list(gen)

        mock_cursor.execute.assert_called_once_with(dt.query, ("abc",))

    def test_generator_without_params_calls_execute_without_params(self, tmp_path):
        query_file = tmp_path / "test.sql"
        query_file.write_text("SELECT 1")
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_cursor.execute.return_value = iter([])
        mock_conn.cursor.return_value = mock_cursor

        dt = Datatable(mock_conn, str(query_file))
        gen = dt._get_data(params=None)
        list(gen)

        mock_cursor.execute.assert_called_once_with(dt.query)

    def test_batch_forwards_params_to_execute(self, tmp_path):
        query_file = tmp_path / "test.sql"
        query_file.write_text("SELECT * FROM t WHERE id = ?")
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_cursor.execute.return_value.fetchmany.return_value = [("row1",)]
        mock_conn.cursor.return_value = mock_cursor

        dt = Datatable(mock_conn, str(query_file))
        dt._get_data(num_results=10, params=("xyz",))

        mock_cursor.execute.assert_called_once_with(dt.query, ("xyz",))

    def test_get_data_passes_params_through(self, tmp_path):
        query_file = tmp_path / "test.sql"
        query_file.write_text("SELECT * FROM t WHERE id = ?")
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_cursor.execute.return_value.fetchmany.return_value = [("row1",)]
        mock_conn.cursor.return_value = mock_cursor

        dt = Datatable(mock_conn, str(query_file))
        dt._get_data(num_results=5, params=("val",))

        mock_cursor.execute.assert_called_once_with(dt.query, ("val",))


class TestPathResolution:
    """Test that Datatable resolves relative paths against _QUERIES_DIR."""

    def test_resolves_relative_path(self, tmp_path, monkeypatch):
        queries_dir = tmp_path / "queries"
        queries_dir.mkdir()
        (queries_dir / "Aura").mkdir()
        query_file = queries_dir / "Aura" / "test.sql"
        query_file.write_text("SELECT 1")

        monkeypatch.setattr(datatable_module, "_QUERIES_DIR", queries_dir)
        mock_conn = MagicMock()
        dt = Datatable(mock_conn, "Aura/test.sql")
        assert dt.query_location == str(query_file)

    def test_resolved_path_is_absolute(self, tmp_path, monkeypatch):
        queries_dir = tmp_path / "queries"
        queries_dir.mkdir()
        query_file = queries_dir / "test.sql"
        query_file.write_text("SELECT 1")

        monkeypatch.setattr(datatable_module, "_QUERIES_DIR", queries_dir)
        mock_conn = MagicMock()
        dt = Datatable(mock_conn, "test.sql")
        assert os.path.isabs(dt.query_location)

    def test_raises_file_not_found_for_missing_relative_path(self, tmp_path, monkeypatch):
        queries_dir = tmp_path / "queries"
        queries_dir.mkdir()

        monkeypatch.setattr(datatable_module, "_QUERIES_DIR", queries_dir)
        mock_conn = MagicMock()
        with pytest.raises(FileNotFoundError, match="Query file not found"):
            Datatable(mock_conn, "nonexistent.sql")

    def test_absolute_path_bypasses_queries_dir(self, tmp_path):
        query_file = tmp_path / "standalone.sql"
        query_file.write_text("SELECT 1")
        mock_conn = MagicMock()
        dt = Datatable(mock_conn, str(query_file))
        assert dt.query_location == str(query_file)


class TestCursorLifecycle:
    """Datatable closes its cursor on success, on error and when a generator is abandoned."""

    def _datatable(self, tmp_path):
        query_file = tmp_path / "q.sql"
        query_file.write_text("SELECT 1")
        conn = MagicMock()
        cursor = conn.cursor.return_value
        cursor.execute.return_value = MagicMock(
            __iter__=lambda self: iter([("SYNTHETIC_ROW",)]),
            fetchmany=lambda n: [("SYNTHETIC_ROW",)],
        )
        return Datatable(conn, str(query_file)), cursor

    def test_batch_closes_cursor(self, tmp_path):
        dt, cursor = self._datatable(tmp_path)
        dt._get_data(num_results=1)
        cursor.close.assert_called_once()

    def test_generator_closes_cursor_when_exhausted(self, tmp_path):
        dt, cursor = self._datatable(tmp_path)
        list(dt._get_data(num_results=None))
        cursor.close.assert_called_once()

    def test_generator_closes_cursor_when_abandoned(self, tmp_path):
        dt, cursor = self._datatable(tmp_path)
        gen = dt._get_data(num_results=None)
        next(gen)
        gen.close()
        cursor.close.assert_called_once()

    def test_batch_closes_cursor_on_error(self, tmp_path):
        dt, cursor = self._datatable(tmp_path)
        cursor.execute.side_effect = sys.modules["pyodbc"].Error("boom")
        with pytest.raises(RuntimeError):
            dt._get_data(num_results=1)
        cursor.close.assert_called_once()

    def test_generator_closes_cursor_on_error(self, tmp_path):
        dt, cursor = self._datatable(tmp_path)
        cursor.execute.side_effect = sys.modules["pyodbc"].Error("boom")
        with pytest.raises(RuntimeError):
            list(dt._get_data(num_results=None))
        cursor.close.assert_called_once()


class TestDriverMessageWithheld:
    """#74: the pyodbc driver message can quote bound values, so it never reaches the RuntimeError."""

    @pytest.mark.parametrize("num_results", [None, 10])
    def test_driver_message_not_in_runtime_error(self, tmp_path, num_results):
        pyodbc = sys.modules['pyodbc']
        q = tmp_path / "q.sql"
        q.write_text("SELECT 1 WHERE x = ?")
        conn = MagicMock()
        conn.cursor.return_value.execute.side_effect = pyodbc.Error(
            "22018", "[22018] Conversion failed when converting the nvarchar value "
                     "'FAKE_MRN_001' to data type int. (245)")
        dt = Datatable(conn, str(q))
        with pytest.raises(RuntimeError) as ei:
            r = dt._get_data(num_results=num_results, params=("FAKE_MRN_001",))
            if num_results is None:
                next(r)
        exc = ei.value
        assert "q.sql" in str(exc) and "22018" in str(exc)
        assert exc.__cause__ is None and exc.__context__ is None
        for e in (exc, exc.__cause__, exc.__context__):
            assert e is None or "FAKE_MRN_001" not in str(e)

    @pytest.mark.parametrize("args", [(), ("FAKE_MRN_001",), ("not a state", "x"), (12345,)])
    def test_unrecognised_sqlstate_reported_as_unknown(self, tmp_path, args):
        pyodbc = sys.modules['pyodbc']
        q = tmp_path / "q.sql"
        q.write_text("SELECT 1")
        conn = MagicMock()
        conn.cursor.return_value.execute.side_effect = pyodbc.Error(*args)
        dt = Datatable(conn, str(q))
        with pytest.raises(RuntimeError) as ei:
            dt._get_data(num_results=1)
        assert "SQLSTATE unknown" in str(ei.value)
        assert "FAKE_MRN_001" not in str(ei.value)
