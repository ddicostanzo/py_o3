"""Shared helper of the SQL Server container test modules that create throwaway SQL logins
(``tests/test_o3_writer_mssql.py`` and ``tests/test_aria_load_mssql.py``; they run only in
``scripts/mssql_integration.sh``).

``pyodbc`` is imported inside the function, not at module level: importing this module on a host without libodbc must
not raise (the container modules skip themselves in that case, and ``tests/test_container_test_names.py`` resolves the
names this module defines).
"""
import contextlib
import time


def _drop_login(master, login, attempts=20):
    """Drop a test login once its sessions are gone (#84).

    A closed connection's session can still be listed for a moment (or be held by a connection pool), and DROP LOGIN
    then fails with Msg 15434. End any listed session, tolerating one that ends between the SELECT and the KILL
    (Msg 6106), and retry the drop briefly.

    Parameters
    ----------
    master
        An autocommit pyodbc connection to ``master``.
    login : str
        The SQL login to drop (a FAKE_ or generated name).
    attempts : int, default 20
        How many times to try the drop, 0.25 s apart; the last failure is raised.
    """
    import pyodbc

    cursor = master.cursor()
    for attempt in range(attempts):
        sessions = cursor.execute(
            "SELECT session_id FROM sys.dm_exec_sessions WHERE login_name = ?", login).fetchall()
        for (sid,) in sessions:
            with contextlib.suppress(pyodbc.Error):  # already ended (Msg 6106)
                cursor.execute(f"KILL {int(sid)}")
        try:
            cursor.execute(f"DROP LOGIN [{login}]")
            return
        except pyodbc.Error:
            if attempt == attempts - 1:
                raise
            time.sleep(0.25)


if __name__ == "__main__":
    pass
