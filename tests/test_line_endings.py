"""Guards for #41: SHA-pinned and byte-compared files must check out as their committed bytes on every OS."""
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
PINNED = [
    "src/Resources/O3_20250128_Fixed.json",       # LF blob, decisions 'from' SHA
    "src/Resources/O3_20261106_Fixed.json",       # CRLF blob, decisions 'to' SHA (must stay CRLF)
    "src/Resources/O3_20261106.json",             # EXPECTED_RAW_SHA256
    "src/Resources/O3_20261106_Fixed.md",         # byte-compared with the fix script output
    "src/Resources/dvh_templates/Default.json",   # SOURCE.md SHA pin
    "tests/fixtures/ddl/o3_20250128_fixed_mssql.sql",
    "tests/fixtures/migrations/synthetic/SYNTHETIC_O3_A.json",
    "docs/plans/dicom-dvh-ingest/reference/RegexRuleTests.cs",
]

pytestmark = pytest.mark.skipif(shutil.which("git") is None or not (ROOT / ".git").exists(),
                                reason="needs a git checkout")


def _git(*args: str) -> str:
    return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True, check=True).stdout


def test_sha_pinned_files_are_marked_binary_for_eol():
    lines = _git("check-attr", "text", "--", *PINNED).splitlines()
    assert lines == [f"{p}: text: unset" for p in PINNED]


def _head_blobs(paths: list[str]) -> dict[str, str]:
    """Blob IDs of ``paths`` in the HEAD commit, not the index: ``git add --renormalize`` rewrites the index (#64)."""
    out = _git("ls-tree", "HEAD", "--", *paths).splitlines()   # "<mode> blob <sha>\t<path>"
    return {line.split("\t")[1]: line.split()[2] for line in out}


def test_pinned_working_tree_bytes_equal_head_blobs():
    committed = _head_blobs(PINNED)
    assert set(committed) == set(PINNED)
    actual = dict(zip(PINNED, _git("hash-object", "--no-filters", "--", *PINNED).split(), strict=True))
    mismatched = [p for p in PINNED if committed[p] != actual[p]]
    assert not mismatched, f"line endings differ from HEAD; re-checkout these files (see README): {mismatched}"
