import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))

_SETTINGS_PREFIXES = ('O3_', 'AURA_')


@pytest.fixture(autouse=True)
def _no_connection_settings_in_environment(monkeypatch):
    """Remove every ``O3_*``, ``AURA_*`` and ``PY_O3_SETTINGS`` variable for each test.

    ``MSSQLConnection.create_connection`` takes a prefix's settings from the process environment when any variable
    carries it, so a developer's or CI runner's real settings must never leak into a test. Only the exact prefixes
    are removed: ``PY_O3_IT_MSSQL_HOST`` and similar variables belong to other tests.
    """
    for name in list(os.environ):
        if name.startswith(_SETTINGS_PREFIXES) or name == 'PY_O3_SETTINGS':
            monkeypatch.delenv(name, raising=False)
