"""Base class for executing parameterized SQL queries via pyodbc."""
from __future__ import annotations

import logging
import re
from collections.abc import Generator, Iterable
from pathlib import Path

import pyodbc
from pyodbc import Connection

_QUERIES_DIR = Path(__file__).resolve().parent.parent / "queries"

_SQLSTATE = re.compile(r"[0-9A-Z]{5}")


def _sqlstate(error: Exception) -> str:
    """Return the SQLSTATE from a pyodbc error, or ``"unknown"``.

    Args:
        error: The ``pyodbc.Error`` raised by the driver.

    Returns:
        ``error.args[0]`` when it is a five-character SQLSTATE, otherwise ``"unknown"``.
    """
    state = error.args[0] if error.args else None
    if isinstance(state, str) and _SQLSTATE.fullmatch(state):
        return state
    return "unknown"


def _query_error(query_location: str, state: str) -> RuntimeError:
    """Build the error raised for a failed query, without the driver message (#74).

    The driver message can quote a bound parameter (SQL Server Msg 245 quotes the value it
    failed to convert), so only the query path and the SQLSTATE are reported. Callers raise
    it outside the ``except`` block so that the original error is not chained either.

    Args:
        query_location: Path of the query file.
        state: SQLSTATE from :func:`_sqlstate`.

    Returns:
        The RuntimeError to raise.
    """
    return RuntimeError(
        f"Error executing query from '{query_location}' (SQLSTATE {state}); "
        "driver message withheld"
    )


class Datatable:
    """
    Base class for parameterized SQL query execution via pyodbc.

    Reads a SQL query from a file and provides generator-based and
    batch retrieval methods for query results.

    Subclasses should set a ``_QUERY_FILE`` class variable with the path
    relative to ``sql/queries/`` (e.g., ``'Aura/patient.sql'``) and pass
    it to ``super().__init__()`` as ``query_location``. The base class
    resolves it to an absolute path automatically.

    The caller is responsible for managing the connection lifecycle.
    This class does not close or otherwise manage the provided connection,
    but it closes every cursor it opens, including when a result generator
    is abandoned before it is exhausted.

    Parameters
    ----------
    connection : pyodbc.Connection
        An active pyodbc connection to the target database.
    query_location : str
        Path to the SQL query file. Relative paths are resolved against
        the ``sql/queries/`` directory; absolute paths are used as-is.

    Raises
    ------
    FileNotFoundError
        If the resolved query file does not exist.
    """

    def __init__(self, connection: Connection, query_location: str):
        self.connection = connection
        self.query_location = self.__resolve_path(query_location)
        with open(self.query_location) as query:
            self.query = query.read()

    @staticmethod
    def __resolve_path(query_location: str) -> str:
        path = Path(query_location)
        if path.is_absolute():
            resolved = path
        else:
            resolved = _QUERIES_DIR / query_location
        if not resolved.is_file():
            raise FileNotFoundError(f"Query file not found: {resolved}")
        return str(resolved)

    def _get_data(
        self,
        num_results: int | None = None,
        params: tuple[str, ...] | None = None,
    ) -> Iterable[pyodbc.Row] | Generator[pyodbc.Row, None, None]:
        logging.info(f"Executing query from {self.query_location}")
        if num_results is None:
            return self.__data_generator(params)
        else:
            return self.__data_rows(num_results, params)

    def __data_generator(
        self, params: tuple[str, ...] | None = None
    ) -> Generator[pyodbc.Row, None, None]:
        execute_args = (self.query, params) if params is not None else (self.query,)
        try:
            cursor = self.connection.cursor()
            # The finally also runs when a caller abandons the generator
            # (gen.close() raises GeneratorExit at the yield).
            try:
                yield from cursor.execute(*execute_args)
            finally:
                cursor.close()
        except pyodbc.Error as e:
            state = _sqlstate(e)
        else:
            return
        # Raised outside the except block so neither __cause__ nor __context__ holds the
        # driver error, whose message can quote a bound value (#74).
        raise _query_error(self.query_location, state)

    def __data_rows(
        self, num_results: int, params: tuple[str, ...] | None = None
    ) -> list[pyodbc.Row]:
        execute_args = (self.query, params) if params is not None else (self.query,)
        try:
            cursor = self.connection.cursor()
            try:
                rows = cursor.execute(*execute_args).fetchmany(num_results)
            finally:
                cursor.close()
        except pyodbc.Error as e:
            state = _sqlstate(e)
        else:
            return rows
        # Raised outside the except block; see __data_generator (#74).
        raise _query_error(self.query_location, state)


if __name__ == "__main__":
    pass
