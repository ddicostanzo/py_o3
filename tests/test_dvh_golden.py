"""Byte-identity guard for the DVH core extraction (#55): the corpus must reproduce the committed golden JSON.

Floats are stored as ``float.hex()`` strings. Floats may differ by at most ``GOLDEN_ULPS`` units in the last place
(numpy release and CPU-dependent SIMD paths) and everything else must match exactly, key order and true/false vs 1/0
included (``golden_equal``, #104). ``DVH_GOLDEN_EXACT=1`` compares the whole document as text instead, with no
tolerance. The default run never writes; ``DVH_GOLDEN_REGEN=1`` rewrites the files
(only ever on purpose, and reviewed as a numeric change).
"""
import importlib
import json
import os

import numpy as np
import pytest

from tests.dvh_golden import BUILDERS, REGEN_ENV, dumps, golden_path, load_golden_text, write_golden
from tests.dvh_golden_inputs import (
    EXACT_ENV,
    GOLDEN_EXACT,
    GOLDEN_ULPS,
    golden_equal,
    golden_report,
    load_golden,
    max_ulps,
)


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


# #104 tolerance helpers (moved from the deleted tests/dvh_core/test_golden_core.py; py_o3 still compares its
# adapter-level corpus with them).
def _nudge(value: float, ulps: int) -> float:
    for _ in range(ulps):
        value = float(np.nextafter(value, np.inf))
    return value


def _doc(x: float) -> dict:
    """A golden-shaped document: a plain float, a tagged numpy float, an int and a verbatim string."""
    return {"plain": [x.hex()], "tagged": f"np.float64:{x.hex()}", "n": 3, "skip": "structure has no samples"}


@pytest.mark.parametrize("x", [1234.5678, 0.1, 7.5e-3])
def test_golden_equal_exact_mode_rejects_one_ulp(x):
    assert golden_equal(_doc(x), _doc(x), exact=True)
    assert not golden_equal(_doc(_nudge(x, 1)), _doc(x), exact=True)


@pytest.mark.parametrize("x", [1234.5678, 0.1, 7.5e-3])
def test_golden_equal_tolerant_mode_allows_64_ulps_and_no_more(x):
    assert golden_equal(_doc(_nudge(x, GOLDEN_ULPS)), _doc(x), exact=False)
    assert not golden_equal(_doc(_nudge(x, GOLDEN_ULPS + 1)), _doc(x), exact=False)
    assert not golden_equal(_doc(x * (1 + 1e-9)), _doc(x), exact=False)


def test_golden_equal_tolerant_mode_keeps_everything_else_exact():
    want = _doc(1.5)
    for key, bad in [("n", 4), ("n", 3.0), ("n", True), ("skip", "structure has no sample"), ("extra", 1),
                     ("tagged", f"np.float64:{(-1.5).hex()}")]:
        got = {**want, key: bad}
        assert not golden_equal(got, want, exact=False), (key, bad)
    assert not golden_equal({**want, "tagged": f"np.float32:{1.5.hex()}"}, want, exact=False)
    assert not golden_equal(dict(reversed(list(want.items()))), want, exact=False)
    assert not golden_equal({**want, "plain": [1.5.hex(), 1.5.hex()]}, want, exact=False)
    # float.fromhex also reads these, but they are not float.hex() output, so they stay verbatim strings
    for a, b in [("ROI: Face", "ROI: face"), ("x: a", "x: 0xA"), ("1", "0x1.0000000000000p+0")]:
        assert not golden_equal({"s": a}, {"s": b}, exact=False), (a, b)
    assert not golden_equal([0.0.hex()], [(-0.0).hex()], exact=False)
    assert not golden_equal(["nan"], [1.5.hex()], exact=False)
    assert max_ulps(["nan"], [1.5.hex()]) == float("inf")


def test_golden_corpus_rejects_a_perturbed_value_in_both_modes():
    """A value from the committed golden, nudged beyond 64 ULP, fails whichever numpy runs the suite."""
    want = load_golden("eclipse_parser")["parsed"]
    text = dumps(want)
    first = next(tok for tok in text.split('"') if tok.startswith("0x1."))
    got = json.loads(text.replace(f'"{first}"', f'"{_nudge(float.fromhex(first), GOLDEN_ULPS + 1).hex()}"', 1))
    assert got != want
    assert not golden_equal(got, want, exact=True)
    assert not golden_equal(got, want, exact=False)
    assert not golden_equal(got, want)
    assert max_ulps(got, want) == GOLDEN_ULPS + 1


@pytest.mark.parametrize(("value", "exact"), [(None, False), ("0", False), ("1", True)])
def test_dvh_golden_exact_env_selects_the_mode(monkeypatch, value, exact):
    """Without DVH_GOLDEN_EXACT=1 (CI) the comparison is the ULP one; =1 makes it byte-exact."""
    import tests.dvh_golden_inputs as golden_core

    if value is None:
        monkeypatch.delenv(EXACT_ENV, raising=False)
    else:
        monkeypatch.setenv(EXACT_ENV, value)
    try:
        assert importlib.reload(golden_core).GOLDEN_EXACT is exact
    finally:
        monkeypatch.undo()
        importlib.reload(golden_core)
