"""Guards for #41: SHA-pinned and byte-compared files must check out as their committed bytes on every OS."""
import shutil
import subprocess
import sys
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

# Only the repository tests (the ones that call _git) carry this; the eol_violation parser tests need no git (#194).
needs_git = pytest.mark.skipif(shutil.which("git") is None or not (ROOT / ".git").exists(),
                               reason="needs a git checkout")


def _git(*args: str) -> str:
    return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True, check=True).stdout


@needs_git
def test_sha_pinned_files_are_marked_binary_for_eol():
    lines = _git("check-attr", "text", "--", *PINNED).splitlines()
    assert lines == [f"{p}: text: unset" for p in PINNED]


def _head_blobs(paths: list[str]) -> dict[str, str]:
    """Blob IDs of ``paths`` in the HEAD commit, not the index: ``git add --renormalize`` rewrites the index (#64)."""
    out = _git("ls-tree", "HEAD", "--", *paths).splitlines()   # "<mode> blob <sha>\t<path>"
    return {line.split("\t")[1]: line.split()[2] for line in out}


@needs_git
def test_pinned_working_tree_bytes_equal_head_blobs():
    committed = _head_blobs(PINNED)
    assert set(committed) == set(PINNED)
    actual = dict(zip(PINNED, _git("hash-object", "--no-filters", "--", *PINNED).split(), strict=True))
    mismatched = [p for p in PINNED if committed[p] != actual[p]]
    assert not mismatched, f"line endings differ from HEAD; re-checkout these files (see README): {mismatched}"


# AC14 (#190): under docs/, no tracked file may hold a CR in the index unless .gitattributes marks it -text.
# A lone CR makes git report ``i/-text`` and the text=auto rule then leaves the file alone, so it would stay unnoticed.
_EOL_VIOLATIONS = {"crlf", "mixed", "-text"}


def eol_violation(line: str) -> str | None:
    """The path of a ``git ls-files --eol`` line whose index content has a CR and is not exempt, else None.

    The line is ``i/<eol> w/<eol> attr/<attributes>`` and a tab before the path. Only the ``i/`` column counts
    (``w/`` depends on the checkout) and a file is exempt only when its ``attr/`` field has a ``-text`` token.
    """
    meta, _, path = line.rstrip("\r\n").partition("\t")
    fields = meta.split()
    if not fields or not fields[0].startswith("i/"):
        raise ValueError(f"not a git ls-files --eol line: {line!r}")
    if fields[0][2:] not in _EOL_VIOLATIONS:
        return None
    attr_tokens: list[str] = []
    for field in fields[1:]:
        if field.startswith("attr/"):
            attr_tokens.append(field[len("attr/"):])
        elif attr_tokens:
            attr_tokens.append(field)
    return None if "-text" in attr_tokens else path


class TestEolLineParser:
    def test_binary_looking_file_with_text_auto_is_a_violation(self):
        line = "i/-text w/-text attr/text=auto eol=lf \tdocs/a.md"
        assert eol_violation(line) == "docs/a.md"

    def test_crlf_file_with_text_unset_is_exempt(self):
        assert eol_violation("i/crlf  w/crlf  attr/-text            \tdocs/reference/x.cs") is None

    def test_crlf_file_that_is_not_exempt_is_a_violation(self):
        assert eol_violation("i/crlf  w/crlf  attr/text=auto eol=lf \tdocs/b.md") == "docs/b.md"
        assert eol_violation("i/mixed w/mixed attr/text=auto eol=lf \tdocs/c.md") == "docs/c.md"

    def test_lf_and_none_are_ok(self):
        assert eol_violation("i/lf    w/lf    attr/text=auto eol=lf \tdocs/d.md") is None
        assert eol_violation("i/none  w/none  attr/text=auto eol=lf \tdocs/empty.txt") is None

    def test_only_the_index_column_counts(self):
        assert eol_violation("i/lf    w/crlf  attr/text=auto eol=lf \tdocs/e.md") is None

    def test_a_text_attribute_is_not_a_minus_text_token(self):
        assert eol_violation("i/-text w/-text attr/text           \tdocs/f.md") == "docs/f.md"
        assert eol_violation("i/-text w/-text attr/-text eol=lf    \tdocs/g.md") is None

    def test_the_path_is_split_on_the_tab(self):
        line = "i/-text w/-text attr/text=auto eol=lf \tdocs/a b attr/-text.md"
        assert eol_violation(line) == "docs/a b attr/-text.md"

    def test_a_line_without_an_index_column_is_rejected(self):
        with pytest.raises(ValueError):
            eol_violation("w/lf attr/text\tdocs/x.md")

    def test_the_parser_tests_carry_no_skip_without_git_marker(self, request):
        """#194: the parser needs no git, so no skip mark may reach any test of this class.

        Checks this node, the module ``pytestmark``, the class and every ``test*`` method (#199), so a method-level
        ``@needs_git`` on another parser test fails here even when only this test is selected.
        """
        assert not list(request.node.iter_markers("skipif"))
        assert not hasattr(sys.modules[__name__], "pytestmark")
        skip_names = {"skip", "skipif"}
        assert not [m for m in getattr(TestEolLineParser, "pytestmark", []) if m.name in skip_names]
        tests = {name: member for name, member in vars(TestEolLineParser).items() if name.startswith("test")}
        assert len(tests) > 1
        marked = [name for name, member in tests.items()
                  if any(m.name in skip_names for m in getattr(member, "pytestmark", []))]
        assert not marked, f"parser tests with a skip mark: {marked}"


@needs_git
def test_no_tracked_doc_has_a_cr_unless_marked_text_unset():
    out = _git("ls-files", "--eol", "--", "docs")
    assert out.strip(), "git ls-files --eol listed nothing under docs/"
    bad = [path for line in out.splitlines() if (path := eol_violation(line)) is not None]
    assert not bad, f"CR in the index of docs files not marked -text: {bad}"
