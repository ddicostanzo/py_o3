"""Run a SQL script on an open connection, for the container tests' fixtures (spec 2026-12-08-aria-load-hardening.md,
#169 item 7).

This module does not import pyodbc: ``run_script`` takes an open connection (a pyodbc connection, or a fake in the
unit test), so the default test job can check it. The caller opens and closes the connection.
"""
from __future__ import annotations

import contextlib
from typing import Any

PREAMBLE = "SET NOCOUNT ON; SET XACT_ABORT ON;\n"


def run_script(connection: Any, sql: str) -> None:
    """Run ``sql`` as one batch, drain every result set, then commit; roll back and re-raise on any error.

    ``SET NOCOUNT ON`` keeps row-count messages from appearing as result sets, ``SET XACT_ABORT ON`` aborts the batch
    on the first error. pyodbc raises a statement error only once the cursor reaches its result set, so every set is
    drained (``while cursor.nextset()``) before the commit.

    Parameters
    ----------
    connection : Any
        An open DB-API connection (``cursor``, ``commit``, ``rollback``). It is not closed here.
    sql : str
        The script text (no ``GO`` separators).
    """
    cursor = connection.cursor()
    try:
        cursor.execute(PREAMBLE + sql)
        while cursor.nextset():
            pass
        connection.commit()
    except BaseException:
        with contextlib.suppress(Exception):  # a failed rollback must not replace the script's own error
            connection.rollback()
        raise
    finally:
        with contextlib.suppress(Exception):
            cursor.close()


if __name__ == "__main__":
    pass
