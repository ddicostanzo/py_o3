"""Byte-identity guard for the DVH core extraction (#55): the corpus must reproduce the committed golden JSON.

Floats are stored as ``float.hex()`` strings. Floats may differ by at most ``GOLDEN_ULPS`` units in the last place
(numpy release and CPU-dependent SIMD paths) and everything else must match exactly, key order and true/false vs 1/0
included (``golden_equal``, #104). ``DVH_GOLDEN_EXACT=1`` compares the whole document as text instead, with no
tolerance. The default run never writes; ``DVH_GOLDEN_REGEN=1`` rewrites the files
(only ever on purpose, and reviewed as a numeric change).
"""
import json
import os

import pytest

from tests.dvh_core.golden_core import GOLDEN_EXACT, golden_equal, golden_report
from tests.dvh_golden import BUILDERS, REGEN_ENV, dumps, golden_path, load_golden_text, write_golden


@pytest.mark.parametrize("name", sorted(BUILDERS))
def test_golden_corpus_is_reproduced_exactly(name, tmp_path):
    got = BUILDERS[name](tmp_path)
    if os.environ.get(REGEN_ENV) == "1":
        write_golden(name, got)
        pytest.skip(f"{REGEN_ENV}=1: rewrote {golden_path(name).name}")
    want_text = load_golden_text(name)
    if dumps(got) == want_text:
        return
    want = json.loads(want_text)
    assert list(got) == list(want), "golden case list or order changed"
    for case in want:
        assert golden_equal(got[case], want[case]), (
            f"{name}: case {case!r} differs from the golden output; {golden_report(got[case], want[case])}")
    if GOLDEN_EXACT:
        pytest.fail(f"{name}: golden text differs")


def test_default_run_never_writes(monkeypatch, tmp_path):
    monkeypatch.delenv(REGEN_ENV, raising=False)
    before = {n: golden_path(n).stat().st_mtime_ns for n in BUILDERS}
    test_golden_corpus_is_reproduced_exactly("accumulator", tmp_path)
    assert {n: golden_path(n).stat().st_mtime_ns for n in BUILDERS} == before
