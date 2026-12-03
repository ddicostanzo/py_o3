"""#35: `migration-draft` runs on every consecutive pair of raw O3 releases the generator can build.

Releases before 2025-01-19 (O3_20220908, OORO_20220908, O3_20240221, O3_20240918) are kept as raw downloads but do not
build (empty column name, a 'Decimial' type, a duplicate column), so they have no pair here.
"""
import warnings
from pathlib import Path

import pytest

from migrations.decisions import draft_decisions

RESOURCES = Path(__file__).resolve().parent.parent / "src" / "Resources"
_RELEASES = ["O3_20250119", "O3_20250128", "O3_20250709", "O3_20261106"]
_PAIRS = list(zip(_RELEASES, _RELEASES[1:], strict=False)) + [("O3_20250709", "O3_20261106_Fixed")]


@pytest.mark.parametrize("old, new", _PAIRS, ids=[f"{a}-{b}" for a, b in _PAIRS])
def test_draft_runs_on_consecutive_releases(old, new):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        draft = draft_decisions(RESOURCES / f"{old}.json", RESOURCES / f"{new}.json", phi_allowed=True)
    assert (draft["from"]["file"], draft["to"]["file"]) == (f"{old}.json", f"{new}.json")
    sections = [draft["renames"]["tables"], draft["renames"]["columns"], draft["toggles"], draft["type_changes"],
                draft["removals"], draft["backfills"]]
    assert all(isinstance(s, list) for s in sections)
