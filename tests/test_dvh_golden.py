"""Byte-identity guard for the DVH core extraction (#55): the corpus must reproduce the committed golden JSON.

Floats are compared as ``float.hex()`` strings, so there is no tolerance. The default run never writes;
``DVH_GOLDEN_REGEN=1`` rewrites the files (only ever on purpose, and reviewed as a numeric change).
"""
import os

import pytest

from tests.dvh_golden import BUILDERS, REGEN_ENV, golden_path, load_golden, write_golden


@pytest.mark.parametrize("name", sorted(BUILDERS))
def test_golden_corpus_is_reproduced_exactly(name, tmp_path):
    got = BUILDERS[name](tmp_path)
    if os.environ.get(REGEN_ENV) == "1":
        write_golden(name, got)
        pytest.skip(f"{REGEN_ENV}=1: rewrote {golden_path(name).name}")
    want = load_golden(name)
    assert sorted(got) == sorted(want), "golden case list changed"
    for case in want:
        assert got[case] == want[case], f"{name}: case {case!r} differs from the golden output"


def test_default_run_never_writes(monkeypatch, tmp_path):
    monkeypatch.delenv(REGEN_ENV, raising=False)
    before = {n: golden_path(n).stat().st_mtime_ns for n in BUILDERS}
    test_golden_corpus_is_reproduced_exactly("accumulator", tmp_path)
    assert {n: golden_path(n).stat().st_mtime_ns for n in BUILDERS} == before
