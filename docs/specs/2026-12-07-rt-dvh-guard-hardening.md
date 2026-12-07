# rt_dvh guard hardening: pin-docs malformed tags, boundary starred args, CLAUDE.md wording

- Date: 2026-12-07
- Branch: `feat/rt-dvh-hardening` (from `origin/master` 4753c4b)
- Issues: #196, #195, #197
- Builds on: `docs/specs/2026-12-07-rt-dvh-boundary-pin.md` (#192). Decision 2 of that spec is revised here (B1).
- Status: REVIEWED (model review: round 1 NOT PASS, round 2 PASS; per-form message fix applied)

## Background

The review of #192 deferred three hardening issues:

- #196, `tests/test_rt_dvh_pin_docs.py`. One item is a regression against the pre-#192 regex: a stale tag next to `_` or
  a letter is skipped silently.
- #195, `tests/test_rt_dvh_boundary.py`: edge cases in dynamic-import handling.
- #197, CLAUDE.md wording.

They ship in one PR, #196 first because it is a regression (user's choice). No call site in the repo uses any of the
shapes involved today. Vault [[regex-source-scanner-guard-review-cascade]] applies: close the named gaps on purpose,
document the shapes that have no instance, and don't grow the scanner beyond that.

## Problem

Both tests keep py_o3 on rt_dvh's pinned public API and keep its docs naming the pinned tag. #196 lets an out-of-date
tag in README.md or CLAUDE.md pass whenever the file holds another valid reference. #195 lets an explicit non-public
fromlist or package through when the call also has `*args`/`**kwargs`. The users are py_o3 developers and Claude
sessions that change code or bump the pin.

## Constraints

- Safety class: no clinical output. Only tests and docs change: `tests/test_rt_dvh_pin_docs.py`,
  `tests/test_rt_dvh_boundary.py` and CLAUDE.md. No src/, pyproject.toml, uv.lock, README.md or rt_dvh change, and no
  pin bump.
- PHI: none. Test inputs are synthetic source strings and doc snippets.
- FHIR: not applicable.
- Python 3.10 to 3.13 (`re` only; scoped inline flags `(?i:...)` are available since 3.6). `re` lookbehind must be
  fixed width (vault [[dotnet-regex-in-python-needs-regex-package-and-z-rewrite]]).
- Windows: a per-run venv on local disk, `UV_PROJECT_ENVIRONMENT=$LOCALAPPDATA/py_o3_rt_dvh_hardening_venv` and
  `UV_LINK_MODE=copy` before every uv command. No venv or user-profile path in committed files. Check
  `git diff --stat uv.lock` before each commit (vault [[scope-guard-staged-diff-inflated-by-autostaged-lockfile]]).
- LF-only files.
- Delivery: one PR on master. /dev auto-merges after a clean review round (user's choice).

## Premises (confirmed)

- Both guards stay where they are: a regex over two doc files, and an AST scan of src/, scripts/ and tests/. No new
  tooling.
- No repo file uses any shape fixed here, so the repo scans stay green without any doc or source edits beyond CLAUDE.md.

## Decisions

### #196 pin-docs test (`tests/test_rt_dvh_pin_docs.py`)

P1. **URL prefix (user: owner and repo case-insensitive, no-word boundary).** The three URL forms (`@`, blob, tree)
    start with `URL = (?<![\w-])(?i:github\.com/ddicostanzo/rt_dvh)`. GitHub ignores case in the owner and repo
    segments, so `github.com/DDiCostanzo/RT_DVH/...` is a reference. `github.com` must not follow a word character
    or `-`, so `notgithub.com/...` is not a reference, while `https://github.com` and `www.github.com` are.
    *Amended after the group 1 wave review (user):* the lookbehind is `(?<![^\W_]|-)`, so a `_` may precede
    `github.com` and `_github.com/...` (italics around a link without a scheme) is checked instead of hidden. `/blob/`,
    `/tree/` and the `@` stay case-sensitive. The non-URL forms `rt_dvh@` and `rt_dvh tag:` stay case-sensitive.

P2. **Strict references.** The four strict patterns:
    - `@`: `(?:URL|(?<![\w./-])rt_dvh)@(TAG)`. Inside a URL the whole URL is part of the match, so the reported text
      for a git+https reference is `github.com/ddicostanzo/rt_dvh@vX.Y.Z`;
    - marker: `(?<![\w./-])rt_dvh tag: (TAG)`;
    - blob: `URL/blob/(TAG)`;
    - tree: `URL/tree/(TAG)`.
    TAG is unchanged from #192 decision 10, and so is the mismatch message. A fork link (`github.com/someone/rt_dvh`)
    and an embedded name (`my_rt_dvh@`, `x.rt_dvh tag:`) are still not references (AC14 of #192).

P3. **Malformed candidates (user: report as malformed).** Each strict form has a loose twin, the same prefix followed
    by `v\d` and then any run of `[0-9A-Za-z_.+-]`. The non-URL loose prefixes may start with a run of `_` that is
    itself at a boundary: `(?<![\w./-])_*rt_dvh@` and `(?<![\w./-])_*rt_dvh tag: ` (user: leading `_` run). So
    ` _rt_dvh@v0.1.3_` (markdown italics) and `_rt_dvh@...` at the start of the text are candidates, and
    `my_rt_dvh@v0.0.1` is not. A loose candidate is **malformed** when no strict match of the same form puts its tag
    (group 1) at the same offset as the candidate's `v`. Each malformed candidate gives one problem (user: name the
    form and the cause):
    `"{name}: {candidate!r} is a malformed rt_dvh tag reference; write {prefix}{pin} with no _ or other tag character touching it"`,
    where `candidate` is the full loose match, for example `'_rt_dvh@v0.1.3_'` or
    `'github.com/ddicostanzo/rt_dvh/blob/v0.1.3_old'`, and `prefix` is the candidate's text before the `v` with any
    leading `_` run removed (`rt_dvh@`, `rt_dvh tag: `, `github.com/ddicostanzo/rt_dvh/blob/`, ...). So the message
    names the form the reader used. A loose candidate always has a strict twin at the same offset
    when it is well formed: the loose prefix is the strict one plus `_*`, the loose tail is a superset of TAG's
    characters, and it cannot cross `/`, `@` or a space (verified in the stress test). A prose range such as
    `rt_dvh@v0.1.x` is malformed by this rule, and the docstring says so.

P4. **A malformed candidate counts as found (user: malformed only).** A file whose only candidates are malformed gets
    the malformed problems and not "names no rt_dvh tag". That message stays for a file with no strict and no loose
    candidate.

P5. **Ordering.** Problems for one file are listed by form in DOC_REF_RES order (`@`, marker, blob, tree). Within a
    form: all mismatches in text order, then all malformed candidates in text order.

P6. **Docstring.** The "Malformed tails ... skipped silently" paragraph is replaced by the P3/P4 rule. The owner
    anchor paragraph names the case-insensitive owner and repo and the `github.com` boundary (any host ending in
    `github.com`, such as `www.`, counts). It also says that a `_` directly before `rt_dvh` or directly after the tag
    (markdown `_italics_`) makes a reference malformed; use `*...*` or backticks. A `_` around a whole URL does not
    touch either end and stays valid. *Amended:* a link that ends at the tag (tree, `@`) followed by `_` is
    malformed. After a strict match the loose search resumes at its end, so a glued candidate is still seen (user). It names the prose-range case (`rt_dvh@v0.1.x`).

### #195 boundary test (`tests/test_rt_dvh_boundary.py`)

B1. **Explicit arguments next to `*args`/`**kwargs` are checked (user: check; revises #192 decision 2).**
    `_call_arg(call, index, name)` returns:
    - an explicit `name=` keyword, if present (Python rejects a second value for it, so an explicit keyword is
      authoritative even when `*args` or `**kwargs` is present);
    - otherwise the positional argument at `index` when `index` comes before the first `Starred` argument;
    - otherwise None (absent, or something `*args`/`**kwargs` could supply).
    So `__import__('rt_dvh', fromlist=['compute'], **kw)`, `__import__('rt_dvh', *a, fromlist=['compute'])` and
    `importlib.import_module('.compute', 'rt_dvh', *a)` are rejected. `__import__('rt_dvh', *args)` and
    `__import__('rt_dvh', **kw)` still pass. A positional argument at or after the first `*args` stays a Limit.
    The target uses the same rule (user: same rule for the target): `_literal_target(call)` is
    `_str_literal(_call_arg(call, 0, "name"))`, so `__import__(*a, name='rt_dvh.compute')` is rejected as
    `line 1: import of rt_dvh.compute`, and a starred first argument is never read as the target.

B2. **A bool level counts as an int.** The level check uses `isinstance(level.value, int)`, so `level=True` counts as a
    relative import (`True == 1`) and `level=False` does not.

B3. **Mixed fromlist (user: check string entries).** For a list or tuple literal, every string-constant entry is
    checked as in #192 decision 2. Other entries (names, bytes, calls, `*x`) are ignored; a bytes entry raises
    TypeError at runtime anyway. A fromlist is *complete* when every entry is a string constant. The `rt_dvh.testing`
    target is allowed only by a complete, non-empty fromlist whose entries are all `phantoms` (#192 decision 6
    unchanged). The relative `''`-target check (#192 decision 3) looks for `rt_dvh` among the string entries.

B4. **Per-file `phantoms` binding is a Limit (user: document).** The docstring Limits gains: bindings are per file, so
    after `from rt_dvh.testing import phantoms`, an unrelated `phantoms` (a parameter, an assignment) in the same file
    is checked as the phantoms module (a false positive). It recommends `import rt_dvh.testing.phantoms as ph`.

B5. **Ordered exact messages.** `test_boundary_check_exact_messages` compares the lists in order, without `sorted`.

B6. **Docstring.** The "With `*args` or `**kwargs` ..." rule and its Limit are rewritten to B1. The fromlist rule names
    B3. The Limits list gains B4 and a mixed fromlist's non-string entries.

### #197 CLAUDE.md

C1. **Duplicate Limits list (user: shorten).** The "rt_dvh documents its input limits (minimum `sample_mm`, ...)"
    bullet becomes "py_o3's README links rt_dvh's README Limits section at the pinned tag."

C2. **Dunder wording.** "Attribute access allows only the dunders in `ALLOWED_DUNDERS`" becomes "Of the dunders,
    attribute access allows only those in `ALLOWED_DUNDERS`".

C3. **Test descriptions.** The `test_rt_dvh_pin_docs.py` tree comment and the pin-docs bullet in the "rt_dvh (DVH
    library)" section say that a malformed reference (a `_` touching it, or a malformed tail) is reported and that the
    owner and repo match case-insensitively. The `test_rt_dvh_boundary.py` tree comment and the boundary bullet say
    that explicit arguments are checked next to `*args`/`**kwargs`. CLAUDE.md is itself scanned by the pin guard, so
    this wording never contains `rt_dvh@v<digit>`, `rt_dvh tag: v<digit>` or an owner URL followed by `v<digit>`
    except the real pinned tag: describe the rule in words, or use the `vX.Y.Z` placeholder.

## Approaches considered

- Chosen: extend the existing regexes and AST helpers in place, one candidate pass per form. This is the smallest diff,
  and the tests stay the single enforcement point.
- Rejected: loosen the strict TAG so `_` after the tag ends it. That would read `blob/v0.1.3_old` as `v0.1.3` and pass
  it when the pin is v0.1.3.
- Rejected: scope-aware binding analysis for B4. It is much more code for a shape with no instance (vault cascade note).

## Acceptance criteria

Pin-docs (`tag_problems` with pin v0.1.4 unless stated):

- AC1 `_rt_dvh@v0.1.3_`, `_rt_dvh tag: v0.1.3_`, `https://github.com/ddicostanzo/rt_dvh/blob/v0.1.3_old/x`,
  `rt_dvh@v0.1.4.x`, `rt_dvh@v0.1.4-` and `rt_dvh@v1`, each placed after a valid reference and a space
  (`"rt_dvh@v0.1.4 " + candidate`), give exactly one problem. It is the P3 malformed message, quoting the full
  candidate (exact string assert for at least `_rt_dvh@v0.1.3_`).
- AC2 Each AC1 candidate alone in README gives exactly the malformed message and no "names no rt_dvh tag" (P4). This
  replaces #192's AC16 test.
- AC3 `github.com/DDiCostanzo/rt_dvh/blob/v0.1.3/x` and `https://github.com/ddicostanzo/RT_DVH/tree/v0.1.3` are each
  one mismatch naming `v0.1.3`. `github.com/DDiCostanzo/rt_dvh/blob/v0.1.4/x` alone passes.
- AC4 `notgithub.com/ddicostanzo/rt_dvh/blob/v0.1.3/x` alone gives only "names no rt_dvh tag".
  `www.github.com/ddicostanzo/rt_dvh/blob/v0.1.3/x` is a mismatch.
- AC5 `my_rt_dvh@v0.0.1`, `x.rt_dvh tag: v0.0.1` and the three fork forms still give only "names no rt_dvh tag"
  (#192 AC14 unchanged).
- AC6 `rt_dvh@v0.1.4.` (bare, at the start of the text) passes (#196 item 4, AC17 strengthened). The existing AC15
  suffix and AC17 cases still pass.
- AC7 `rt_dvh@vX.Y.Z` placeholders are not candidates, and the real README.md and CLAUDE.md give no problems
  (`test_docs_name_the_pinned_rt_dvh_tag`).
- AC8 P5 order, with exact list asserts on cases where text order and P5 order differ:
  `"_rt_dvh@v0.1.3_ rt_dvh@v0.1.2"` → [mismatch `'rt_dvh@v0.1.2'`, malformed `'_rt_dvh@v0.1.3_'`];
  `"rt_dvh tag: v0.1.2 rt_dvh@v1"` → [malformed `'rt_dvh@v1'`, mismatch `'rt_dvh tag: v0.1.2'`].
- AC9 The module docstring states the malformed rule, the case-insensitive owner and repo, the italics note and the
  prose-range note. A test asserts phrases that only the new text contains: "malformed rt_dvh tag reference",
  "case-insensitive", "_italics_" and "rt_dvh@v0.1.x".

Boundary (`boundary_violations`):

- AC10 These are rejected with the exact message shown:
  `__import__('rt_dvh', fromlist=['compute'], **kw)` → `line 1: import of rt_dvh, fromlist compute`;
  `__import__('rt_dvh', *a, fromlist=['compute'])` → same;
  `import importlib\nimportlib.import_module('.compute', 'rt_dvh', *a)` → `line 2: import of rt_dvh.compute`;
  `__import__('rt_dvh', *a, level=1)` → `line 1: relative import of rt_dvh`;
  `__import__(*a, name='rt_dvh.compute')` → `line 1: import of rt_dvh.compute`.
- AC11 `__import__('rt_dvh', *args)`, `__import__('rt_dvh', **kw)` and `__import__('rt_dvh', *a, None, None, ['compute'])`
  pass (Limits).
- AC12 `__import__('rt_dvh', level=True)` → `line 1: relative import of rt_dvh`; `__import__('rt_dvh', level=False)`
  passes.
- AC13 `__import__('rt_dvh', fromlist=['compute', x])` → `line 1: import of rt_dvh, fromlist compute`.
  `__import__('rt_dvh', fromlist=[b'compute'])` passes. `__import__('rt_dvh.testing', fromlist=['phantoms', x])` →
  `line 1: import of rt_dvh.testing`. `__import__('', globals(), None, ['rt_dvh', x], 1)` →
  `line 1: relative import of rt_dvh`.
- AC14 `test_boundary_check_exact_messages` asserts `boundary_violations(snippet) == expected` without sorting, and
  includes the AC10, AC12 and AC13 cases.
- AC15 The module docstring names the per-file `phantoms` binding Limit with the `as ph` recommendation, the mixed
  fromlist rule, and the explicit-argument rule. `test_module_docstring_documents_the_rules_and_limits` asserts
  phrases that only the new text contains: "false positive", "non-string entries" and "explicit keyword".
- AC16 Every existing accept/reject case and every repo file scan stays green.

CLAUDE.md:

- AC17 CLAUDE.md no longer lists `sample_mm`, "histogram bin cap", "plane span" or "contour extent" (grep). It
  contains "Of the dunders, attribute access allows only those in `ALLOWED_DUNDERS`".
- AC18 CLAUDE.md contains "malformed", "case-insensitive" and "explicit" in the rt_dvh section and tree comments (C3),
  checked by grep in review. `test_docs_name_the_pinned_rt_dvh_tag` still passes on CLAUDE.md, which is the test that
  catches a C3 example that is itself a candidate.

Whole suite: `uv run --extra dev pytest -q` and `uv run ruff check .` pass.

## Failure handling

All inputs are source or doc text. A malformed or mismatched reference is reported as a test failure with a fixed
message; nothing is swallowed. An unresolvable relative `import_module` is still ignored (#192 decision 4).

## Delivery

One PR on master, "Closes #196", "Closes #195", "Closes #197" on separate lines. Auto-merge after one clean
`/code-review` round.
