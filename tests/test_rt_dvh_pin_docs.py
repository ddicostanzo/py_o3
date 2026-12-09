"""The rt_dvh tag named in README.md and AGENTS.md must equal the tag pinned in pyproject.toml.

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
  is not a reference. The owner and repo in a URL are case-insensitive, as on GitHub, so
  `github.com/DDiCostanzo/RT_DVH/tree/...` is a reference. `/blob/`, `/tree/`, the `@` and the non-URL `rt_dvh` stay
  case-sensitive.
- github.com boundary. `github.com` must not follow a letter, digit or `-`: `notgithub.com/...` is not a reference,
  while `https://github.com/...`, `www.github.com/...` (any host ending in `.github.com`) and `_github.com/...`
  (markdown italics around a link without a scheme) are.
- Leading boundary. `rt_dvh@...` and `rt_dvh tag: ...` do not match inside a longer name, so `my_rt_dvh@v1.2.3` and
  `x.rt_dvh tag: v1.2.3` are not references. Start of text counts as a boundary.
- Suffix capture. The tag is captured whole: `v0.1.5-rc1`, `v0.1.5-rc_1`, `v0.1.5.1` and `v0.1.56` are each reported
  as a mismatch against the pin, not read as the prefix `v0.1.5`. A trailing sentence period is not part of the tag.
- Malformed candidates. Each form has a loose twin: the same prefix, then `v` and a digit, then any run of
  `[0-9A-Za-z_.+-]`. The non-URL prefixes may start with a run of `_` that is itself at a boundary. A candidate is
  malformed when no strict match of the same form has its tag at the same place. Every malformed candidate is one
  problem, "is a malformed rt_dvh tag reference; write <form><pin> with no _ or other tag character touching it",
  quoting the full candidate and the form the reader used. A malformed candidate counts as found, so a file whose
  only candidates are malformed gets those problems and not "names no rt_dvh tag". That message is kept for a file
  with no strict and no loose candidate.
- Markdown italics. A `_` directly before `rt_dvh` or directly after the tag (markdown `_italics_`) makes the reference
  malformed; write it with `*...*` or backticks. A `_` around a whole link touches neither end when a path follows
  the tag (`_github.com/ddicostanzo/rt_dvh/blob/vX.Y.Z/README.md_` is checked as a reference); a link that ends at
  the tag (tree, `@`) followed by `_` is malformed.
- Glued text. After a strict match the loose search resumes at the strict match's end, so a candidate glued to a
  valid tag with no space (`..`, `.-`) is still seen.
- Prose ranges. A range such as `rt_dvh@v0.1.x` is malformed by the same rule, so name a real tag or reword it. A
  placeholder with no digit after the `v` (`rt_dvh@vX.Y.Z`) is not a candidate.
- Order. Problems for one file are listed by form (`@`, marker, blob, tree). Within a form, all mismatches in text
  order come first, then all malformed candidates in text order.

The pyproject pin regex (PIN_RE) is unchanged and accepts exactly `vX.Y.Z`.
"""

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
DOC_FILES = ("README.md", "AGENTS.md")

PIN_RE = re.compile(r"""["']rt_dvh\s*@\s*git\+https://github\.com/ddicostanzo/rt_dvh@(v\d+\.\d+\.\d+)["']""")
# One tag pattern for all four forms: vN.N.N (or longer), an optional -/+ suffix, and no tag character right after it.
TAG = r"v\d+(?:\.\d+){2,}(?:[-+][0-9A-Za-z_]+(?:[.-][0-9A-Za-z_]+)*)?(?![\w+-]|\.\w)"
# The loose tail of a candidate: `v`, a digit, then any run of tag characters. Captured as group 1 like TAG.
LOOSE_TAG = r"(v\d[0-9A-Za-z_.+-]*)"
# Owner and repo match case-insensitively; github.com must not follow a letter, digit or `-`, but may follow `_`
# (markdown italics). All lookbehinds are fixed width. The `@`, `/blob/` and `/tree/` stay case-sensitive.
URL = r"(?<![^\W_]|-)(?i:github\.com/ddicostanzo/rt_dvh)"
BARE = r"(?<![\w./-])rt_dvh"
# A loose non-URL prefix may start with a `_` run (markdown italics) that is itself at a boundary.
LOOSE_BARE = r"(?<![\w./-])_*rt_dvh"
# Strict references, one per form: `@`, marker, blob, tree.
DOC_REF_RES = (
    re.compile(r"(?:" + URL + "|" + BARE + ")@(" + TAG + ")"),
    re.compile(BARE + " tag: (" + TAG + ")"),
    re.compile(URL + "/blob/(" + TAG + ")"),
    re.compile(URL + "/tree/(" + TAG + ")"),
)
# Loose twins, in the same order: the same prefix, then LOOSE_TAG.
LOOSE_DOC_REF_RES = (
    re.compile(r"(?:" + URL + "|" + LOOSE_BARE + ")@" + LOOSE_TAG),
    re.compile(LOOSE_BARE + " tag: " + LOOSE_TAG),
    re.compile(URL + "/blob/" + LOOSE_TAG),
    re.compile(URL + "/tree/" + LOOSE_TAG),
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
        for strict_re, loose_re in zip(DOC_REF_RES, LOOSE_DOC_REF_RES, strict=True):
            strict = list(strict_re.finditer(text))
            found += len(strict)
            problems.extend(
                f"{name}: {m.group(0)!r} but pyproject.toml pins {pin}" for m in strict if m.group(1) != pin
            )
            strict_end = {m.start(1): m.end() for m in strict}
            pos = 0
            while (m := loose_re.search(text, pos)) is not None:
                pos = m.end()
                if m.start(1) in strict_end:
                    # resume after the strict match, so a loose tail cannot swallow a glued next reference
                    pos = strict_end[m.start(1)]
                    continue
                found += 1
                # The prefix is cut at the tag offset: `rt_dvh` itself contains a `v`.
                prefix = text[m.start() : m.start(1)].lstrip("_")
                problems.append(
                    f"{name}: {m.group(0)!r} is a malformed rt_dvh tag reference; "
                    f"write {prefix}{pin} with no _ or other tag character touching it"
                )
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
AGENTS_OK = "rt_dvh tag: v0.1.4"


def readme_problems(readme: str) -> list[str]:
    """tag_problems for a README holding `readme` next to an AGENTS.md that names the pin."""
    return tag_problems(PYPROJECT, {"README.md": readme, "AGENTS.md": AGENTS_OK})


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
    docs = {"README.md": "install rt_dvh@v0.1.4 now", "AGENTS.md": "rt_dvh tag: v0.1.4"}
    assert tag_problems(PYPROJECT, docs) == []


def test_fails_when_readme_names_a_different_tag():
    docs = {"README.md": "install rt_dvh@v0.1.3 now", "AGENTS.md": "rt_dvh tag: v0.1.4"}
    problems = tag_problems(PYPROJECT, docs)
    assert len(problems) == 1
    assert problems[0].startswith("README.md:")


def test_fails_when_marker_names_a_different_tag():
    docs = {"README.md": "rt_dvh@v0.1.4", "AGENTS.md": "rt_dvh tag: v0.2.0"}
    assert [p.split(":")[0] for p in tag_problems(PYPROJECT, docs)] == ["AGENTS.md"]


def test_fails_when_no_doc_names_a_tag():
    docs = {"README.md": "rt_dvh is upstream", "AGENTS.md": "see v0.1.4 for details"}
    assert tag_problems(PYPROJECT, docs) == [NO_TAG_MESSAGE.format(name="README.md"), NO_TAG_MESSAGE.format(name="AGENTS.md")]
    assert NO_TAG_MESSAGE.format(name="README.md") == (
        "README.md: names no rt_dvh tag; add `rt_dvh@v0.1.4`, `rt_dvh tag: v0.1.4`, "
        "a `github.com/ddicostanzo/rt_dvh/blob/v0.1.4/...` link or a `github.com/ddicostanzo/rt_dvh/tree/v0.1.4` link"
    )


def test_fails_when_only_readme_names_no_tag():
    """Review of #176: each doc must name the tag; the AGENTS.md marker alone does not cover README."""
    docs = {"README.md": "rt_dvh is upstream", "AGENTS.md": "rt_dvh tag: v0.1.4"}
    assert [p.split(":")[0] for p in tag_problems(PYPROJECT, docs)] == ["README.md"]


BLOB = "https://github.com/ddicostanzo/rt_dvh/blob/{tag}/README.md#limits"
TREE = "https://github.com/ddicostanzo/rt_dvh/tree/{tag}"


def test_fails_on_a_stale_blob_link():
    docs = {"README.md": "see " + BLOB.format(tag="v0.0.1"), "AGENTS.md": "rt_dvh tag: v0.1.4"}
    problems = tag_problems(PYPROJECT, docs)
    assert len(problems) == 1
    assert problems[0].startswith("README.md:") and "v0.0.1" in problems[0]


def test_fails_on_a_stale_tree_link():
    docs = {"README.md": "see " + TREE.format(tag="v0.0.1"), "AGENTS.md": "rt_dvh tag: v0.1.4"}
    problems = tag_problems(PYPROJECT, docs)
    assert len(problems) == 1
    assert problems[0].startswith("README.md:") and "v0.0.1" in problems[0]


def test_matching_blob_and_tree_links_pass():
    docs = {
        "README.md": "see " + BLOB.format(tag="v0.1.4") + " and " + TREE.format(tag="v0.1.4"),
        "AGENTS.md": "rt_dvh tag: v0.1.4",
    }
    assert tag_problems(PYPROJECT, docs) == []


def test_a_matching_blob_link_alone_names_the_tag():
    docs = {"README.md": BLOB.format(tag="v0.1.4"), "AGENTS.md": "rt_dvh tag: v0.1.4"}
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


MALFORMED_MESSAGE = (
    "README.md: {candidate!r} is a malformed rt_dvh tag reference; "
    "write {prefix}v0.1.4 with no _ or other tag character touching it"
)
# (text, full loose candidate, prefix the message tells the reader to write)
MALFORMED_CASES = [
    ("_rt_dvh@v0.1.3_", "_rt_dvh@v0.1.3_", "rt_dvh@"),
    ("_rt_dvh tag: v0.1.3_", "_rt_dvh tag: v0.1.3_", "rt_dvh tag: "),
    (
        "https://github.com/ddicostanzo/rt_dvh/blob/v0.1.3_old/x",
        "github.com/ddicostanzo/rt_dvh/blob/v0.1.3_old",
        "github.com/ddicostanzo/rt_dvh/blob/",
    ),
    ("rt_dvh@v0.1.4.x", "rt_dvh@v0.1.4.x", "rt_dvh@"),
    ("rt_dvh@v0.1.4-", "rt_dvh@v0.1.4-", "rt_dvh@"),
    ("rt_dvh@v1", "rt_dvh@v1", "rt_dvh@"),
]


@pytest.mark.parametrize(("text", "candidate", "prefix"), MALFORMED_CASES)
def test_a_malformed_candidate_next_to_a_valid_reference_is_one_problem(text, candidate, prefix):
    """AC1: a malformed candidate is reported even when the file already holds a valid reference."""
    assert readme_problems("rt_dvh@v0.1.4 " + text) == [MALFORMED_MESSAGE.format(candidate=candidate, prefix=prefix)]


@pytest.mark.parametrize(("text", "candidate", "prefix"), MALFORMED_CASES)
def test_a_malformed_candidate_alone_is_malformed_not_missing(text, candidate, prefix):
    """AC2 (replaces AC16 of #192): a malformed candidate counts as found, so there is no 'names no rt_dvh tag'."""
    problems = readme_problems(text)
    assert problems == [MALFORMED_MESSAGE.format(candidate=candidate, prefix=prefix)]
    assert "names no rt_dvh tag" not in problems[0]


def test_malformed_messages_are_exact():
    """AC1: the three literal messages, with the prefix cut at the tag offset (rt_dvh contains a v)."""
    assert readme_problems("rt_dvh@v0.1.4 _rt_dvh@v0.1.3_") == [
        "README.md: '_rt_dvh@v0.1.3_' is a malformed rt_dvh tag reference; "
        "write rt_dvh@v0.1.4 with no _ or other tag character touching it"
    ]
    assert readme_problems("rt_dvh@v0.1.4 https://github.com/ddicostanzo/rt_dvh/blob/v0.1.3_old/x") == [
        "README.md: 'github.com/ddicostanzo/rt_dvh/blob/v0.1.3_old' is a malformed rt_dvh tag reference; "
        "write github.com/ddicostanzo/rt_dvh/blob/v0.1.4 with no _ or other tag character touching it"
    ]
    assert readme_problems("rt_dvh@v0.1.4 _rt_dvh tag: v0.1.3_") == [
        "README.md: '_rt_dvh tag: v0.1.3_' is a malformed rt_dvh tag reference; "
        "write rt_dvh tag: v0.1.4 with no _ or other tag character touching it"
    ]


def test_a_malformed_url_candidate_keeps_the_readers_casing():
    """AC2 extra: the prefix is the reader's own text, so the owner and repo casing is kept."""
    assert readme_problems("github.com/DDiCostanzo/rt_dvh@v0.1.3_") == [
        "README.md: 'github.com/DDiCostanzo/rt_dvh@v0.1.3_' is a malformed rt_dvh tag reference; "
        "write github.com/DDiCostanzo/rt_dvh@v0.1.4 with no _ or other tag character touching it"
    ]


@pytest.mark.parametrize(
    ("text", "stale"),
    [
        ("github.com/DDiCostanzo/rt_dvh/blob/v0.1.3/x", "v0.1.3"),
        ("https://github.com/ddicostanzo/RT_DVH/tree/v0.1.3", "v0.1.3"),
        ("www.github.com/ddicostanzo/rt_dvh/blob/v0.1.3/x", "v0.1.3"),
    ],
)
def test_owner_and_repo_are_case_insensitive_and_www_counts(text, stale):
    """AC3, AC4: GitHub ignores case in the owner and repo; `www.github.com` is still github.com."""
    problems = readme_problems(text)
    assert len(problems) == 1
    assert problems[0].startswith("README.md:") and stale in problems[0]
    assert "names no rt_dvh tag" not in problems[0] and "malformed" not in problems[0]


def test_a_case_insensitive_owner_link_with_the_pinned_tag_passes():
    """AC3."""
    assert readme_problems("github.com/DDiCostanzo/rt_dvh/blob/v0.1.4/x") == []


def test_a_longer_host_ending_in_github_com_is_not_a_reference():
    """AC4: `notgithub.com` has a word character before `github.com`."""
    assert readme_problems("notgithub.com/ddicostanzo/rt_dvh/blob/v0.1.3/x") == [NO_TAG_MESSAGE.format(name="README.md")]


def test_only_the_owner_and_repo_segments_ignore_case():
    """P1: `/blob/`, `/tree/` and the `@` form stay case-sensitive, and so does the non-URL `rt_dvh`."""
    for text in (
        "github.com/ddicostanzo/rt_dvh/BLOB/v0.1.3/x",
        "github.com/ddicostanzo/rt_dvh/Tree/v0.1.3",
        "RT_DVH@v0.1.3",
        "Rt_Dvh tag: v0.1.3",
    ):
        assert readme_problems(text) == [NO_TAG_MESSAGE.format(name="README.md")], text


def test_a_placeholder_tag_is_not_a_candidate():
    """AC7: `rt_dvh@vX.Y.Z` has no digit after the v, so it is neither a reference nor malformed."""
    assert readme_problems("rt_dvh@vX.Y.Z") == [NO_TAG_MESSAGE.format(name="README.md")]
    assert readme_problems("rt_dvh@v0.1.4 and rt_dvh tag: vX.Y.Z") == []


def test_problems_are_ordered_by_form_then_mismatches_then_malformed():
    """AC8: P5 order differs from text order in both cases."""
    assert readme_problems("_rt_dvh@v0.1.3_ rt_dvh@v0.1.2") == [
        "README.md: 'rt_dvh@v0.1.2' but pyproject.toml pins v0.1.4",
        MALFORMED_MESSAGE.format(candidate="_rt_dvh@v0.1.3_", prefix="rt_dvh@"),
    ]
    assert readme_problems("rt_dvh tag: v0.1.2 rt_dvh@v1") == [
        MALFORMED_MESSAGE.format(candidate="rt_dvh@v1", prefix="rt_dvh@"),
        "README.md: 'rt_dvh tag: v0.1.2' but pyproject.toml pins v0.1.4",
    ]


def test_mismatches_come_before_malformed_candidates_within_a_form_in_text_order():
    """P5: within one form, every mismatch in text order, then every malformed candidate in text order."""
    assert readme_problems("rt_dvh@v1 rt_dvh@v0.1.2 rt_dvh@v2 rt_dvh@v0.1.3") == [
        "README.md: 'rt_dvh@v0.1.2' but pyproject.toml pins v0.1.4",
        "README.md: 'rt_dvh@v0.1.3' but pyproject.toml pins v0.1.4",
        MALFORMED_MESSAGE.format(candidate="rt_dvh@v1", prefix="rt_dvh@"),
        MALFORMED_MESSAGE.format(candidate="rt_dvh@v2", prefix="rt_dvh@"),
    ]


@pytest.mark.parametrize(
    "text",
    [
        "install rt_dvh@v0.1.4.",
        "install `rt_dvh@v0.1.4`.",
        "git+https://github.com/ddicostanzo/rt_dvh@v0.1.4",
        "(rt_dvh@v0.1.4)",
        "rt_dvh@v0.1.4.",
        "_*rt_dvh@v0.1.4*_",
    ],
)
def test_sentence_end_parenthesised_and_git_owner_forms_pass(text):
    """AC6, AC17: a trailing sentence period or parenthesis is not part of the tag, even bare at the start of the text."""
    assert readme_problems(text) == []


def test_module_docstring_documents_the_malformed_rule():
    """AC9: phrases that only the new docstring text contains."""
    doc = __doc__ or ""
    for phrase in ("malformed rt_dvh tag reference", "case-insensitive", "_italics_", "rt_dvh@v0.1.x"):
        assert phrase in doc, phrase


def test_an_underscore_before_a_schemeless_link_does_not_hide_it():
    """Wave review: `_` may precede `github.com` (markdown italics), so a stale tag in such a link is still reported."""
    problems = readme_problems("rt_dvh@v0.1.4 _github.com/ddicostanzo/rt_dvh/blob/v0.1.3/x_")
    assert problems == ["README.md: 'github.com/ddicostanzo/rt_dvh/blob/v0.1.3' but pyproject.toml pins v0.1.4"]
    assert readme_problems("_github.com/ddicostanzo/rt_dvh/blob/v0.1.4/x_") == []
    assert readme_problems("2github.com/ddicostanzo/rt_dvh/blob/v0.1.3/x") == [NO_TAG_MESSAGE.format(name="README.md")]


def test_a_candidate_glued_to_a_valid_tag_is_still_seen():
    """Wave review: the loose search resumes after each strict match, so a glued malformed candidate is reported."""
    assert readme_problems("rt_dvh@v0.1.4..github.com/ddicostanzo/rt_dvh@v0.1.3_") == [
        MALFORMED_MESSAGE.format(candidate="github.com/ddicostanzo/rt_dvh@v0.1.3_",
                                 prefix="github.com/ddicostanzo/rt_dvh@"),
    ]
