# py_o3 depends on rt_dvh (#55 task-11)

- Date: 2026-12-05
- Branches: py_o3 `feat/rt-dvh-dependency` (worktree `../py_o3-rt-dvh-dependency`, from master 664f3b5);
  rt_dvh `feat/rt-dvh-upstream` (worktree `../rt_dvh-rt-dvh-upstream`, from main 1988fe9)
- Status: REVIEWED

## Background

`src/dvh_core` was extracted from py_o3 into the standalone library rt_dvh (#55). Until now py_o3 vendored the code
and was the source of truth: every change landed in py_o3 first, was mirrored by hand into rt_dvh with `dvh_core` ->
`rt_dvh` renames, and released with a new tag. Task-11 (py_o3 depends on rt_dvh) was blocked because rt_dvh was
private and py_o3 public. rt_dvh went public on 2026-12-05, which unblocks it.

At 664f3b5, py_o3 `src/dvh_core` and rt_dvh v0.1.3 (`src/rt_dvh`) differ only by the rename and by docstrings
(checked by a rename-normalised diff of every module and of the phantom builders).

The #55 plan (`docs/plans/dvh-library/plan.md`, "Consumption by py_o3") prescribed a version range plus
`[tool.uv.sources]`. This spec replaces that choice (see Approaches).

## Problem

The two copies can drift, and every core change has to be mirrored by hand. That costs two PRs, two tags and a
"current rt_dvh tag" docs line that has already fallen behind once (fixed in #171). After this change rt_dvh is the
one source of truth for DVH computation, and py_o3 consumes it as a pinned dependency.

Users: the developer (sole maintainer) changing DVH code, and py_o3's `dicom_ingest` pipeline, which turns
RTSTRUCT and RTDOSE into O3 DVH rows.

## Constraints

- **Numbers:** no dose, volume, metric, skip, warning or log text may change for the same input in either repo.
  The golden corpus enforces this. DVH output is research data, not used clinically. A silent numeric change would
  still corrupt O3 rows, so neutrality has to be checked byte-exact (`DVH_GOLDEN_EXACT=1`), not only within 64 ULP.
- **PHI:** none enters or leaves. All test data stays synthetic (`SYNTHETIC_`). rt_dvh is public, so nothing
  institutional (paths, real exports, DICOM files) may go into either repo. No FHIR surface. No audit trail needed.
- **Dependency rules:** rt_dvh's runtime dependencies stay numpy>=2.0 and pydicom>=3.0 only. py_o3 gains one direct
  dependency (rt_dvh), which needs git and network access to GitHub at install time. GitHub-hosted CI runners have both.
- **Golden JSON is never edited by hand.** Golden files change only through a regeneration path, and only in a
  release whose CHANGELOG lists the change.
- Files are LF-only. On Windows, the venv must be on local disk (`UV_PROJECT_ENVIRONMENT`), because a venv on the
  U: share can't load numpy DLLs (vault: windows-venv-on-unc-share-fails-dll-load).

## Premises (confirmed with the user)

- rt_dvh becomes upstream. Behaviour changes land in rt_dvh first and get a tag; py_o3 then bumps its pin and re-locks.
- py_o3 pins an exact rt_dvh tag. The tag is v0.1.4 (below), because the adapter needs a constant rt_dvh exports from v0.1.4.
- py_o3's own copies of the core tests are deleted. rt_dvh's tests cover the core.
- Both PRs may auto-merge after a clean `/dev` review round. After the rt_dvh merge, the run pushes the annotated
  `v0.1.4` tag on the merge commit (decision 7).

## Approaches

- **Chosen: PEP 508 direct reference.** `rt_dvh @ git+https://github.com/ddicostanzo/rt_dvh@v0.1.4` in
  `[project].dependencies`, plus `[tool.hatch.metadata] allow-direct-references = true`, then a fresh `uv lock`.
  The built wheel carries the git URL, so `uv pip install`/`pip install` of py_o3's wheel finds the right package.
  `tests/test_installed_entry_point.py` does exactly that.
- Rejected: **version range + `[tool.uv.sources]`** (the #55 plan's choice). The wheel only says `rt_dvh>=0.1,<0.2`,
  so non-uv installs resolve it from PyPI. That either fails or installs a squatted package (dependency confusion).
- Rejected: **path dependency**, which breaks every other clone and CI. **PyPI release**, which publishes an API that
  hasn't been validated yet.

## Decisions

### rt_dvh PR (v0.1.4), lands first

1. **Core-only golden corpus with a regen path.** py_o3's golden files mix core output with py_o3 adapter output
   (log lines, curve strings, skip text). rt_dvh gets its own core-only files under `tests/fixtures/dvh_golden/`,
   written by a `DVH_GOLDEN_REGEN=1` path from the same inputs as `tests/golden_core.py`. They contain only what
   rt_dvh's API produces (user's choice: "Split corpus"). Schema (user's choice: "Enum names"):
   - `dose_grid`: unchanged (it is all core today), so the file regenerates byte-identical.
   - `accumulator`: today's entries without `curve`.
   - `eclipse_parser`: only `parsed`; `script` is dropped.
   - `compute_slot`, by case type. The keys are those in the v0.1.3 file:
     - Slot result (25 cases: `ref`, `objectives`, `result{curve, in_grid_fraction, max_dose, mean_dose,
       median_dose, metrics, min_dose, stdev_dose, total_volume_cc, volume_cc}`, `log`): keep `objectives` and
       every `result` key except `curve`. Drop `ref`. `log` becomes `warnings`.
     - Slot skip (5 cases: `ref`, `objectives`, `result{skip_reason}`, `log`): keep `objectives`.
       `result` becomes `{"skip": "<SkipReason.name>"}`, mapped from the adapter text through today's
       `GOLDEN_SKIP` table. Drop `ref`. `log` becomes `warnings`.
     - Parse error (2 cases: `error`, `message`): unchanged. Both are core (the exception class name and its text).
     - ROI read (4 cases: `ref`, `roi_number`, `contours`, `log`, `compute{ref, objectives, result, log}`): keep
       `roi_number` and `contours`. Drop `ref`. The outer `log` (read_contours warnings) becomes `warnings`.
       `compute` is mapped by the slot rules above.
     - `warnings` is a list of `{code: WarningCode.name, message}`. The old log line maps to `message` by stripping
       the prefix `WARNING <label>: `. `<label>` is `ref` when that's non-empty, otherwise `structure` for slot
       cases and `ROI <roi_number>` for ROI cases, the same rule as today's `tests/test_golden_core.py:46-50,63,104`.
   - Template objectives become a constant in `tests/golden_core.py`, so the regen no longer reads its input from
     the file it writes (today `template_objectives_x_gradient.objectives` is read from the golden JSON).
   - The writer uses `newline="\n"` (the files are `-text`). Regeneration runs on Python 3.13 with the locked
     numpy 2.5.x (`GOLDEN_NUMPY`), the same environment py_o3 generated the current files with.
   - The default run never writes. As in py_o3's `test_default_run_never_writes`, a test asserts the writer isn't
     called for any core file when `DVH_GOLDEN_REGEN` is unset.
2. **Split check (committed test, user's choice).** A test reads each v0.1.3 file with `git show v0.1.3:<path>`,
   maps it to the new schema, and asserts the new file equals the result byte-exact. The mapping: drop
   `curve`/`script`/`ref`; adapter skip text -> `SkipReason.name` via today's `GOLDEN_SKIP` table; strip the log
   prefix. `dose_grid.json` must be identical bytes. Fields new to the schema (the `WarningCode` names) have no
   baseline. The test removes `code` from the new data, then compares `dumps()` text byte-exact. Codes are checked
   only by the regen round-trip. Locally, the test skips when git or the tag isn't available. When the `CI`
   environment variable is set, a missing tag fails instead (user's choice). `.github/workflows/ci.yml` sets
   `fetch-depth: 0` (tags included) on `actions/checkout` in both the `test` and `lowest` jobs. The test exists
   only to prove this restructure is value-neutral. Its docstring, CLAUDE.md and the CHANGELOG say to delete it in
   the next release whose CHANGELOG lists a golden change (user's choice). The CHANGELOG lists the corpus change
   under Numeric changes as "golden corpus restructured to core-only fields; values unchanged".
3. `DEFAULT_SAMPLE_MM` is added to `rt_dvh.__all__` and to `PUBLIC_API` in `tests/test_isolation.py`. The py_o3
   adapter uses it as its default (user's choice: "Export it in rt_dvh v0.1.4").
4. `BANNED_STDLIB` in `tests/test_isolation.py` gains `importlib` and `warnings`, so it is as strict as py_o3's
   `test_dvh_core_isolation.py`, which this change deletes. The library imports neither today.
5. The README fix from rt_dvh PR #3 (the private-repo install note) is folded in. #3 is closed with a comment.
6. README provenance and CLAUDE.md "Source of truth" are rewritten: rt_dvh is upstream; py_o3 consumes it via a
   pinned git tag. CLAUDE.md's golden section describes the local regen path, and `REGEN_ENV` is no longer unused.
   The release checklist and tag message format are updated: the subject no longer cites a py_o3 PR. Tags are never
   moved or re-pointed: py_o3's wheel resolves `@vX.Y.Z` at install time (user's choice: "Tag, guard it").
7. Release checklist: `__version__` 0.1.4, CHANGELOG entry with Numeric changes, README install line `@v0.1.4`,
   annotated tag `v0.1.4`. A squash merge's SHA only exists after the merge, so the tag is pushed after it, on the
   merge commit. Then `git ls-remote --tags origin v0.1.4` confirms it. py_o3's re-lock can't start before this.

### py_o3 PR, pins v0.1.4

8. pyproject: add the direct reference and `allow-direct-references`. Remove `src/dvh_core` from the wheel
   `only-include` list, and `dvh_core` from ruff `known-first-party`. Re-lock. `uv.lock` stays at its current
   `revision` and its diff only adds rt_dvh (vault: uv-old-binary-downgrades-lockfile-revision).
9. Delete `src/dvh_core/`, `tests/dvh_core/`, `tests/dvh_core_fixtures.py` and `tests/test_dvh_core_isolation.py`.
   Before deleting them, move what other py_o3 tests still need out of `tests/dvh_core/`:
   - the golden input/encoder module (`tests/dvh_core/golden_core.py`), which `tests/dvh_golden.py` builds on;
   - `OAR`/`PTV` from `tests/dvh_core/test_eclipse_parser.py`, which `tests/test_compare_eclipse_dvh.py:18` imports.
10. Every `dvh_core` import in `src/`, `scripts/` and `tests/` becomes a public `rt_dvh` import.
    `tests/dicom_ingest_fixtures.py` re-exports the phantom builders from `rt_dvh.testing.phantoms`. That includes
    `src/dicom_ingest/{cli,dvh,o3_curve}.py`, `scripts/compare_eclipse_dvh.py` (which puts `src` on `sys.path`) and
    the moved golden module. Every name these files use is in `__all__` (`DEFAULT_SAMPLE_MM` from v0.1.4).
    Removing `dvh_core` from ruff `known-first-party` makes `rt_dvh` third-party, so import blocks get one
    `ruff --fix` pass.
10a. **Own-bug check (#98) is preserved.** `src/dicom_ingest/cli.py` `_OWN_PACKAGES` uses `rt_dvh` in place of
    `dvh_core`, so a programming error raised inside rt_dvh still refuses the plan instead of becoming a slot skip.
    `tests/test_dicom_ingest_cli.py` stops reaching `ingest_cli.dvh_core.compute`; it gets the frame file from a
    public object (e.g. `rt_dvh.compute_dvh.__code__.co_filename`).
11. py_o3 keeps all 5 golden files (`accumulator`, `compute_slot`, `dose_grid`, `eclipse_parser`, `cli_dry_run`)
    and its `DVH_GOLDEN_REGEN` path as the adapter-level corpus, now running through rt_dvh. No golden file changes.
12. **Boundary test (new):** an AST scan of `src/`, `scripts/` and `tests/`. Every import of rt_dvh must be
    `from rt_dvh import <name in rt_dvh.__all__>`, or must come from `rt_dvh.testing.phantoms`. `import rt_dvh`
    on its own is also allowed. Submodule imports (`rt_dvh.compute`, `rt_dvh.constants`, ...) and private names are rejected.
    It also asserts that `src/rt_dvh` does not exist, so the script's `sys.path` insert can't shadow the installed
    package. Attribute access such as `rt_dvh.compute.x` is out of the AST import scan's reach. Decision 10a removes
    the one existing case.
13. **Pin guard test (new):** reads the tag from the `rt_dvh @ git+...@vX.Y.Z` dependency in `pyproject.toml`.
    Two patterns count as a tag reference in `README.md` and `CLAUDE.md`: `rt_dvh@vX.Y.Z`, and the marker
    `rt_dvh tag: vX.Y.Z`, which the docs use for the current tag. Each reference must equal the pinned tag, and at
    least one must be present. Historical mentions in other forms (e.g. "v0.1.3 mirrors edd5fe3") are reworded or
    removed.
14. Docs: CLAUDE.md, README.md (the DVH section) and `docs/plans/dvh-library/findings.md` describe rt_dvh as
    upstream, with the pin-bump workflow. `test_installed_entry_point.py`'s expected top-level module set drops
    `dvh_core`, and the test also runs `python -c "import rt_dvh; print(rt_dvh.__version__)"` in the installed
    venv, asserting it prints `0.1.4`.

## Acceptance criteria

rt_dvh (v0.1.4):
- A1. On Python 3.13 with the locked numpy, `DVH_GOLDEN_REGEN=1 uv run pytest tests/test_golden_core.py` rewrites
  the 4 core golden files in the schema of decision 1, with LF line endings. A second run without the variable
  passes, with and without `DVH_GOLDEN_EXACT=1`. A test asserts the writer isn't called when the variable is unset.
  No golden file contains `curve`, `script`, `ref` or the adapter skip text.
- A2. The committed split-check test passes in CI and locally (with the v0.1.3 tag available):
  `dose_grid.json` is byte-identical. For every other file, the mapped v0.1.3 content equals the new file with
  `code` fields removed, compared as `dumps()` text. A test shows it skips without the tag locally and fails
  without it when `CI` is set. ci.yml has `fetch-depth: 0` in both jobs.
- A3. `rt_dvh.DEFAULT_SAMPLE_MM == 0.5`, and `__all__ == PUBLIC_API` (test_isolation).
- A4. `BANNED_STDLIB` includes `importlib` and `warnings`, and the isolation tests pass.
- A5. README has no "private" install note and its install line says `@v0.1.4`. CLAUDE.md names rt_dvh as the
  source of truth. `__version__ == "0.1.4"`. The CHANGELOG 0.1.4 entry has a Numeric changes section.
- A6. `uv run ruff check src tests` and `uv run pytest -q` pass, and CI passes on ubuntu/windows × 3.10/3.13 plus
  the lowest-deps job. After the merge, annotated tag `v0.1.4` is pushed on the merge commit, and
  `git ls-remote --tags origin v0.1.4` shows it. PR #3 is closed.

py_o3:
- B1. `src/dvh_core`, `tests/dvh_core`, `tests/dvh_core_fixtures.py` and `tests/test_dvh_core_isolation.py` no
  longer exist. `git grep -nE "import dvh_core|from dvh_core|tests\.dvh_core|\"dvh_core\"|\.dvh_core" -- src scripts tests pyproject.toml`
  returns nothing. Prose mentions in docstrings may stay.
- B1a. `_OWN_PACKAGES` contains rt_dvh's package directory. A test shows that a `TypeError` whose innermost frame
  is in rt_dvh counts as an own bug, and that the existing #98 lookup-error tests still pass against rt_dvh's
  compute module file.
- B2. pyproject has the direct reference `@v0.1.4` and `allow-direct-references = true`. `uv sync --locked`
  succeeds. `uv.lock` keeps its `revision`, and its diff touches only rt_dvh entries.
- B3. All 5 golden tests pass, including under `DVH_GOLDEN_EXACT=1`. No file under `tests/fixtures/dvh_golden/` changes.
- B4. The boundary test passes, and it fails on a synthetic snippet importing `rt_dvh.constants` or a private name.
- B5. The pin guard passes, and it fails when README names a different rt_dvh tag than pyproject.
- B6. `PY_O3_PACKAGING_TEST=1` `test_installed_entry_point` passes: the wheel installs into a clean venv and
  pulls rt_dvh from git, and `import rt_dvh` in that venv reports `0.1.4`.
- B7. `uv run --extra dev pytest -q` and ruff pass, and py_o3 CI passes.
- B8. No file under `../py_o3-aria-load-165` is touched.

## Failure handling

- rt_dvh tag missing or unreachable: `uv sync --locked` fails loudly (install error). There's no fallback to a vendored copy.
- Byte mismatch in the A2 split check: stop. It means a hidden numeric difference. Don't regenerate past it or
  loosen the comparison.
- Someone moves an rt_dvh tag: uv.lock installs still get the locked SHA, but wheel installs would get the moved
  code. The policy in decision 6 forbids moving tags; there is no technical guard.
- Lock revision churn or an unexpected lock diff: re-run with a uv that matches the lock's revision.

## Delivery

Order: rt_dvh PR -> merge -> push tag v0.1.4 on the merge commit and confirm it with ls-remote -> py_o3 re-locks and
pins v0.1.4 -> py_o3 PR -> merge. The py_o3 changes that don't need the lock (deletions, renames, tests) can be
written before the tag exists, but the py_o3 suite can't run green until the tag exists. Each PR gets one `/code-review` round
and auto-merges if clean. The aria-load session (`feat/aria-load-165`) will need to rebase onto the new py_o3 master.

## Out of scope

py_o3 #129 item 1 (jittered slice), #148 (Eclipse export check against real data), the end-cap convention and the
dicompyler-core cross-check (pre-1.0), and a PyPI release.
