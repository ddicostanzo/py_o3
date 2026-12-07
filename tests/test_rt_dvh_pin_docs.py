"""The rt_dvh tag named in README.md and CLAUDE.md must equal the tag pinned in pyproject.toml.

pyproject.toml pins `rt_dvh @ git+https://github.com/ddicostanzo/rt_dvh@vX.Y.Z`. The docs name the current tag in four
forms, and every occurrence must match the pin:

- `rt_dvh@vX.Y.Z` (install line, pin snippet)
- the marker `rt_dvh tag: vX.Y.Z`
- a GitHub blob link, `.../rt_dvh/blob/vX.Y.Z/...`
- a GitHub tree link, `.../rt_dvh/tree/vX.Y.Z...`

At least one reference must exist across the two files, so deleting them all cannot pass silently. Other phrasings of a
tag (for example a historical "v0.1.3") are not matched, so reword or remove them instead of leaving a stale tag.
"""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOC_FILES = ("README.md", "CLAUDE.md")

PIN_RE = re.compile(r"""["']rt_dvh\s*@\s*git\+https://github\.com/ddicostanzo/rt_dvh@(v\d+\.\d+\.\d+)["']""")
DOC_REF_RES = (
    re.compile(r"rt_dvh@(v\d+\.\d+\.\d+)"),
    re.compile(r"rt_dvh tag: (v\d+\.\d+\.\d+)"),
    re.compile(r"rt_dvh/blob/(v\d+\.\d+\.\d+)"),
    re.compile(r"rt_dvh/tree/(v\d+\.\d+\.\d+)"),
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
            problems.append(f"{name}: names no rt_dvh tag; add `rt_dvh@{pin}` or `rt_dvh tag: {pin}`")
    return problems


def read_repo() -> tuple[str, dict[str, str]]:
    pyproject = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    return pyproject, {name: (ROOT / name).read_text(encoding="utf-8") for name in DOC_FILES}


PYPROJECT = 'dependencies = [\n    "rt_dvh @ git+https://github.com/ddicostanzo/rt_dvh@v0.1.4",\n]\n'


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
    assert tag_problems(PYPROJECT, docs) == [
        "README.md: names no rt_dvh tag; add `rt_dvh@v0.1.4` or `rt_dvh tag: v0.1.4`",
        "CLAUDE.md: names no rt_dvh tag; add `rt_dvh@v0.1.4` or `rt_dvh tag: v0.1.4`",
    ]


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
