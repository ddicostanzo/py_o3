"""The rt_dvh tag named in README.md and CLAUDE.md must equal the tag pinned in pyproject.toml.

pyproject.toml pins `rt_dvh @ git+https://github.com/ddicostanzo/rt_dvh@vX.Y.Z`. The docs name the current tag in four
forms, and every occurrence must match the pin:

- `rt_dvh@vX.Y.Z` (install line, pin snippet)
- the marker `rt_dvh tag: vX.Y.Z`
- a GitHub blob link, `github.com/ddicostanzo/rt_dvh/blob/vX.Y.Z/...`
- a GitHub tree link, `github.com/ddicostanzo/rt_dvh/tree/vX.Y.Z...`

At least one reference must exist in each file, so deleting them all cannot pass silently. Other phrasings of a
tag (for example a historical "v0.1.3") are not matched, so reword or remove them instead of leaving a stale tag.

All four forms share one tag pattern (TAG):

- Owner anchor. Blob and tree links match only under `github.com/ddicostanzo/`. `rt_dvh@vX.Y.Z` matches when `rt_dvh`
  directly follows `github.com/ddicostanzo/` (the `git+https://` pin form) or when it is not preceded by a word
  character, `.`, `/` or `-`. So a fork link (`github.com/someone/rt_dvh/blob/...`, `github.com/someone/rt_dvh@...`)
  is not a reference.
- Leading boundary. `rt_dvh@...` and `rt_dvh tag: ...` do not match inside a longer name, so `my_rt_dvh@v1.2.3` and
  `x.rt_dvh tag: v1.2.3` are not references. Start of text counts as a boundary.
- Suffix capture. The tag is captured whole: `v0.1.5-rc1`, `v0.1.5-rc_1`, `v0.1.5.1` and `v0.1.56` are each reported
  as a mismatch against the pin, not read as the prefix `v0.1.5`. A trailing sentence period is not part of the tag.
- Malformed tails. A tag with a malformed tail (`v0.1.5.x`, `v0.1.5-`) matches no reference at all. Alone in a file it
  fails as "names no rt_dvh tag". Next to a valid reference in the same file it is NOT detected, because the file
  already has a reference and the malformed one is skipped silently.

The pyproject pin regex (PIN_RE) is unchanged and accepts exactly `vX.Y.Z`.
"""

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
DOC_FILES = ("README.md", "CLAUDE.md")

PIN_RE = re.compile(r"""["']rt_dvh\s*@\s*git\+https://github\.com/ddicostanzo/rt_dvh@(v\d+\.\d+\.\d+)["']""")
# One tag pattern for all four forms: vN.N.N (or longer), an optional -/+ suffix, and no tag character right after it.
TAG = r"v\d+(?:\.\d+){2,}(?:[-+][0-9A-Za-z_]+(?:[.-][0-9A-Za-z_]+)*)?(?![\w+-]|\.\w)"
DOC_REF_RES = (
    re.compile(r"(?:(?<=github\.com/ddicostanzo/)|(?<![\w./-]))rt_dvh@(" + TAG + ")"),
    re.compile(r"(?<![\w./-])rt_dvh tag: (" + TAG + ")"),
    re.compile(r"github\.com/ddicostanzo/rt_dvh/blob/(" + TAG + ")"),
    re.compile(r"github\.com/ddicostanzo/rt_dvh/tree/(" + TAG + ")"),
)


def pinned_tag(pyproject_text: str) -> str:
    """The tag in the rt_dvh direct reference; raises ValueError unless there is exactly one."""
    tags = PIN_RE.findall(pyproject_text)
    if len(tags) != 1:
        raise ValueError(f"expected exactly one rt_dvh direct reference with a vX.Y.Z tag in pyproject.toml, found {len(tags)}")
    return tags[0]


def tag_problems(pyproject_text: str, docs: dict[str, str]) -> list[str]:
    """Problems found comparing the doc tag references with the pin; empty when the docs agree."""
    pin = pinned_tag(pyproject_text)
    problems: list[str] = []
    for name, text in docs.items():
        found = 0
        for pattern in DOC_REF_RES:
            for match in pattern.finditer(text):
                found += 1
                if match.group(1) != pin:
                    problems.append(f"{name}: {match.group(0)!r} but pyproject.toml pins {pin}")
        if not found:
            problems.append(
                f"{name}: names no rt_dvh tag; add `rt_dvh@{pin}`, `rt_dvh tag: {pin}`, "
                f"a `github.com/ddicostanzo/rt_dvh/blob/{pin}/...` link or a `github.com/ddicostanzo/rt_dvh/tree/{pin}` link"
            )
    return problems


def read_repo() -> tuple[str, dict[str, str]]:
    pyproject = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    return pyproject, {name: (ROOT / name).read_text(encoding="utf-8") for name in DOC_FILES}


PYPROJECT = 'dependencies = [\n    "rt_dvh @ git+https://github.com/ddicostanzo/rt_dvh@v0.1.4",\n]\n'
NO_TAG_MESSAGE = (
    "{name}: names no rt_dvh tag; add `rt_dvh@v0.1.4`, `rt_dvh tag: v0.1.4`, "
    "a `github.com/ddicostanzo/rt_dvh/blob/v0.1.4/...` link or a `github.com/ddicostanzo/rt_dvh/tree/v0.1.4` link"
)
CLAUDE_OK = "rt_dvh tag: v0.1.4"


def readme_problems(readme: str) -> list[str]:
    """tag_problems for a README holding `readme` next to a CLAUDE.md that names the pin."""
    return tag_problems(PYPROJECT, {"README.md": readme, "CLAUDE.md": CLAUDE_OK})


def test_docs_name_the_pinned_rt_dvh_tag():
    pyproject, docs = read_repo()
    assert tag_problems(pyproject, docs) == []


def test_pin_is_read_from_the_direct_reference():
    assert pinned_tag(PYPROJECT) == "v0.1.4"


def test_missing_or_duplicate_pin_is_an_error():
    for text in ('dependencies = ["rt_dvh>=0.1"]\n', PYPROJECT + PYPROJECT):
        try:
            pinned_tag(text)
        except ValueError:
            continue
        raise AssertionError("pinned_tag accepted a missing or duplicate direct reference")


def test_matching_docs_pass():
    docs = {"README.md": "install rt_dvh@v0.1.4 now", "CLAUDE.md": "rt_dvh tag: v0.1.4"}
    assert tag_problems(PYPROJECT, docs) == []


def test_fails_when_readme_names_a_different_tag():
    docs = {"README.md": "install rt_dvh@v0.1.3 now", "CLAUDE.md": "rt_dvh tag: v0.1.4"}
    problems = tag_problems(PYPROJECT, docs)
    assert len(problems) == 1
    assert problems[0].startswith("README.md:")


def test_fails_when_marker_names_a_different_tag():
    docs = {"README.md": "rt_dvh@v0.1.4", "CLAUDE.md": "rt_dvh tag: v0.2.0"}
    assert [p.split(":")[0] for p in tag_problems(PYPROJECT, docs)] == ["CLAUDE.md"]


def test_fails_when_no_doc_names_a_tag():
    docs = {"README.md": "rt_dvh is upstream", "CLAUDE.md": "see v0.1.4 for details"}
    assert tag_problems(PYPROJECT, docs) == [NO_TAG_MESSAGE.format(name="README.md"), NO_TAG_MESSAGE.format(name="CLAUDE.md")]
    assert NO_TAG_MESSAGE.format(name="README.md") == (
        "README.md: names no rt_dvh tag; add `rt_dvh@v0.1.4`, `rt_dvh tag: v0.1.4`, "
        "a `github.com/ddicostanzo/rt_dvh/blob/v0.1.4/...` link or a `github.com/ddicostanzo/rt_dvh/tree/v0.1.4` link"
    )


def test_fails_when_only_readme_names_no_tag():
    """Review of #176: each doc must name the tag; the CLAUDE.md marker alone does not cover README."""
    docs = {"README.md": "rt_dvh is upstream", "CLAUDE.md": "rt_dvh tag: v0.1.4"}
    assert [p.split(":")[0] for p in tag_problems(PYPROJECT, docs)] == ["README.md"]


BLOB = "https://github.com/ddicostanzo/rt_dvh/blob/{tag}/README.md#limits"
TREE = "https://github.com/ddicostanzo/rt_dvh/tree/{tag}"


def test_fails_on_a_stale_blob_link():
    docs = {"README.md": "see " + BLOB.format(tag="v0.0.1"), "CLAUDE.md": "rt_dvh tag: v0.1.4"}
    problems = tag_problems(PYPROJECT, docs)
    assert len(problems) == 1
    assert problems[0].startswith("README.md:") and "v0.0.1" in problems[0]


def test_fails_on_a_stale_tree_link():
    docs = {"README.md": "see " + TREE.format(tag="v0.0.1"), "CLAUDE.md": "rt_dvh tag: v0.1.4"}
    problems = tag_problems(PYPROJECT, docs)
    assert len(problems) == 1
    assert problems[0].startswith("README.md:") and "v0.0.1" in problems[0]


def test_matching_blob_and_tree_links_pass():
    docs = {
        "README.md": "see " + BLOB.format(tag="v0.1.4") + " and " + TREE.format(tag="v0.1.4"),
        "CLAUDE.md": "rt_dvh tag: v0.1.4",
    }
    assert tag_problems(PYPROJECT, docs) == []


def test_a_matching_blob_link_alone_names_the_tag():
    docs = {"README.md": BLOB.format(tag="v0.1.4"), "CLAUDE.md": "rt_dvh tag: v0.1.4"}
    assert tag_problems(PYPROJECT, docs) == []


@pytest.mark.parametrize(
    "text",
    [
        "https://github.com/someone/rt_dvh/blob/v0.0.1/README.md",
        "https://github.com/someone/rt_dvh/tree/v0.0.1",
        "git+https://github.com/someone/rt_dvh@v0.0.1",
        "my_rt_dvh@v0.0.1",
        "x.rt_dvh tag: v0.0.1",
    ],
)
def test_a_fork_or_embedded_name_is_not_a_reference(text):
    """AC14: only the owner's links, and `rt_dvh` at a word start, count as references."""
    assert readme_problems(text) == [NO_TAG_MESSAGE.format(name="README.md")]


@pytest.mark.parametrize(
    ("text", "tag"),
    [
        ("https://github.com/ddicostanzo/rt_dvh/blob/v0.1.4-rc1/README.md", "v0.1.4-rc1"),
        ("rt_dvh@v0.1.4-rc1", "v0.1.4-rc1"),
        ("rt_dvh@v0.1.4-rc_1", "v0.1.4-rc_1"),
        ("rt_dvh tag: v0.1.4-rc1", "v0.1.4-rc1"),
        ("https://github.com/ddicostanzo/rt_dvh/tree/v0.1.4.1", "v0.1.4.1"),
        ("rt_dvh@v0.1.45", "v0.1.45"),
    ],
)
def test_a_suffixed_or_longer_tag_is_captured_whole_and_reported(text, tag):
    """AC15: a suffixed or longer tag is one mismatch that names the whole tag, not a prefix of it."""
    problems = readme_problems(text)
    assert len(problems) == 1
    assert problems[0].startswith("README.md:") and tag in problems[0]
    assert "names no rt_dvh tag" not in problems[0]


@pytest.mark.parametrize("text", ["rt_dvh@v0.1.4.x", "rt_dvh@v0.1.4-"])
def test_a_malformed_tail_alone_names_no_tag(text):
    """AC16: a malformed tail matches no reference at all."""
    assert readme_problems(text) == [NO_TAG_MESSAGE.format(name="README.md")]


@pytest.mark.parametrize(
    "text",
    [
        "install rt_dvh@v0.1.4.",
        "install `rt_dvh@v0.1.4`.",
        "git+https://github.com/ddicostanzo/rt_dvh@v0.1.4",
        "(rt_dvh@v0.1.4)",
    ],
)
def test_sentence_end_parenthesised_and_git_owner_forms_pass(text):
    """AC17: a trailing sentence period or parenthesis is not part of the tag, and the owner-anchored `@` form passes."""
    assert readme_problems(text) == []
