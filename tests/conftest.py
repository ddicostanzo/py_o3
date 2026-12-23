import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'src'))


@pytest.fixture
def multi_value_storage(monkeypatch):
    """Turn the temporary multi-value switch on for one test (#270, removed by task-09).

    In-process only: a subprocess such as ``py-o3`` never sees the monkeypatch. Build the model, ``RowSchema`` and
    snapshot inside the test, never from a module-scoped fixture.
    """
    from base import o3_standard_value

    monkeypatch.setattr(o3_standard_value, "_MULTI_VALUE_STORAGE", True)
