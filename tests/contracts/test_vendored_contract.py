"""Conformance tests for the vendored rt-warehouse run-record contract (tests only).

Steps follow "How a tool vendors the contract" in the rt-warehouse contracts README: every sample goes through
``load_run_record`` (not ``json.load`` plus ``validate_run_record``, which lets duplicate keys and NaN through),
the invalid map matches the invalid/ file set, and the Unicode drift check holds. A further test recomputes the
sha256 list in this directory's README, so a hand edit of a vendored file is caught.
"""

import hashlib
import json
import re
import tomllib
from pathlib import Path

import pytest

from . import run_record

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
SAMPLES = HERE / "samples"
VALID = sorted(p.name for p in (SAMPLES / "valid").glob("*") if p.is_file())
INVALID = sorted(p.name for p in (SAMPLES / "invalid").glob("*") if p.is_file())
EXPECTED = json.loads((SAMPLES / "invalid_expected.json").read_text(encoding="utf-8"))

COMMIT = "b93842f2047d864a8b43498fa70bc178de1994dd"
_SHA_LINE = re.compile(r"^([0-9a-f]{64})  (\S+)$", re.MULTILINE)


def _vendored_files() -> list[str]:
    """Every vendored file as a path relative to tests/contracts, with forward slashes."""
    paths = [HERE / "run_record.py", *(p for p in SAMPLES.rglob("*") if p.is_file())]
    return sorted(p.relative_to(HERE).as_posix() for p in paths)


def _readme_hashes() -> dict[str, str]:
    text = (HERE / "README.md").read_text(encoding="utf-8")
    return {path: digest for digest, path in _SHA_LINE.findall(text)}


def test_samples_are_present() -> None:
    assert VALID, "no valid samples"
    assert INVALID, "no invalid samples"


@pytest.mark.parametrize("name", VALID)
def test_valid_sample_loads(name: str) -> None:
    record = run_record.load_run_record(SAMPLES / "valid" / name)
    assert record.run_record_version == run_record.RUN_RECORD_VERSION


@pytest.mark.parametrize("name", INVALID)
def test_invalid_sample_is_refused_with_expected_error(name: str) -> None:
    with pytest.raises(run_record.RunRecordError) as excinfo:
        run_record.load_run_record(SAMPLES / "invalid" / name)
    expected = EXPECTED[name]
    assert any(expected in message for message in excinfo.value.errors), (
        f"{name}: no error contains the expected text; got {len(excinfo.value.errors)} errors"
    )


def test_invalid_map_lists_every_invalid_file_and_nothing_else() -> None:
    assert sorted(EXPECTED) == INVALID


def test_forbidden_char_count_matches_the_pinned_value() -> None:
    assert run_record.forbidden_char_count() == run_record.FORBIDDEN_CHAR_COUNT


def test_readme_names_the_source_commit() -> None:
    assert COMMIT in (HERE / "README.md").read_text(encoding="utf-8")


def test_readme_sha256_list_covers_exactly_the_vendored_files() -> None:
    assert sorted(_readme_hashes()) == _vendored_files()


def test_vendored_files_match_the_readme_sha256_list() -> None:
    listed = _readme_hashes()
    assert listed, "README lists no sha256 values"
    for rel, digest in listed.items():
        assert hashlib.sha256((HERE / rel).read_bytes()).hexdigest() == digest, f"{rel} differs from the README list"


def test_item_results_are_not_vendored() -> None:
    assert not (HERE / "item_results.py").exists()
    assert not (SAMPLES / "item_results").exists()


def test_nothing_under_src_imports_the_vendored_contract() -> None:
    pattern = re.compile(r"^\s*(from|import)\s+(tests\b|contracts\b|run_record\b|\.run_record\b)", re.MULTILINE)
    offenders = [
        p.relative_to(REPO).as_posix()
        for p in (REPO / "src").rglob("*.py")
        if pattern.search(p.read_text(encoding="utf-8"))
    ]
    assert offenders == []


def test_wheel_does_not_ship_tests() -> None:
    config = tomllib.loads((REPO / "pyproject.toml").read_text(encoding="utf-8"))
    only_include = config["tool"]["hatch"]["build"]["targets"]["wheel"]["only-include"]
    assert all(entry.startswith("src/") for entry in only_include)
