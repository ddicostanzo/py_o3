# ingest-dicom `--target`: name target ROIs when the Rx names none

- Date: 2026-12-08
- Branch: `feat/ingest-target-override`
- Status: REVIEWED
- Issue: #55 step 5 (Eclipse validation workflow)

## Background

The Eclipse 18 validation (#55 step 5) compares `ingest-dicom --dry-run --json-out` against Eclipse DVH exports. On the
first head-and-neck plan, both RTPLAN dose references have no `ReferencedROINumber`. `assign_slots`
(`src/dicom_ingest/slots.py`) logs `Rx dose reference has no ROI (no target metrics)` twice, so the JSON has no PTV,
CTV or GTV slot and no target can be compared. Eclipse leaves the field empty when a prescription isn't linked to a
target structure, so later H&N plans will probably do the same.

Ruled out by the user: automatic fallback to every contoured ROI typed PTV. It would pull in evaluation and crop
structures (`PTV_Eval_*`, `*-PTV`) and silently change behaviour for every run.

## Problem and user

A physicist running the validation workflow needs target DVHs for plans whose Rx names no structure. Today they get
none, and the validation can't cover targets.

## Constraints

- Safety: research/validation tooling. Two guards keep CLI targets out of the O3 database:
  - the CLI refuses `--target` without `--dry-run`;
  - `O3Writer.write_plan` refuses, before connecting, any plan with a `target_source == "cli"` slot.

  A wrong target therefore shows up only in the local JSON, and the JSON marks it as CLI-derived.
- PHI: ROI names come from the command line and are matched against the RTSTRUCT. They are never logged, printed or
  echoed in an error. Log lines carry the plan ordinal, the `--target` position, ROI numbers and counts only (the
  rule in `slots.py`'s module docstring). The JSON already carries ROI names (it is a PHI file written by
  `open_private`); that is unchanged.
- FHIR: not applicable.
- Compatibility: without `--target`, behaviour and logs are unchanged. The JSON gains an additive `target_source` key
  on every slot, appended after `skip_reason` (the last dataclass field). `schema_version` stays 1 because the change
  is additive and `compare_eclipse_dvh.py` reads keys with `.get`.
- rt_dvh is unchanged. py_o3's pin stays at `rt_dvh@v0.1.6`; rt_dvh is at v0.1.9, and that lag is unrelated to this
  change.

## Decisions

- Repeatable `--target NAME` on `ingest-dicom` (user, round 1).
- Allowed only with `--dry-run` (user, round 1). It can be widened later.
- Trigger: per plan, the names apply only when the dose references produced **zero target slots** for any reason
  (user, round 2). That includes:
  - no dose references at all;
  - no ROI number;
  - an ROI not in the set;
  - an ROI not typed PTV/CTV/GTV;
  - an ROI with no contours;
  - a name collision.

  When `--target` is given and a plan has at least one Rx target slot, `--target` is ignored for that plan and an INFO
  line says so. Without `--target`, no new line is logged.
- Applies to every plan in the run; each plan resolves the names against its own structure set (user, round 2).
- Target type is the ROI's `RTROIInterpretedType` (stripped, upper-cased), the same rule as Rx targets. A ROI not
  typed PTV, CTV or GTV gets a warning and no slot (user, round 1).
- Matching ignores case and surrounding whitespace on both sides (user, round 1).
- Warnings give K, the 1-based position of the `--target` as typed on the command line, never the name (user,
  review round). A later value equal to an earlier one (ignoring case and whitespace) is dropped silently, and
  positions are not renumbered. The fixed texts:

  | Case | Level | Text |
  |---|---|---|
  | No ROI matched | WARNING | `plan #N: --target #K matched no ROI (no target metrics)` |
  | More than one ROI matched | WARNING | `plan #N: --target #K matched M ROIs (no target metrics)` |
  | ROI not typed | WARNING | `plan #N: --target #K ROI R is not typed PTV, CTV or GTV (no target metrics)` |
  | ROI has no contours | WARNING | `plan #N: --target #K ROI R has no contours (no target metrics)` |
  | Slot name taken | WARNING | `plan #N: --target #K ROI R skipped: slot name already in use` |
  | Rx already gave targets | INFO | `plan #N: Rx gave target slots; --target ignored` |
  | Targets used | INFO | `plan #N: K target slot(s) from --target` |
- Slot name is the ROI name. On a collision (ignoring case) it becomes `<ROI name> (target)`; if that is taken too,
  warn and skip (user, round 3). `(target)` instead of `(Rx)` so the name never claims an Rx link.
- Two `--target` values that resolve to the same ROI produce one slot.
- `assign_slots` gains a keyword-only parameter `cli_targets: Sequence[str] = ()`, so the existing call and tests are
  unchanged.
- Argument errors exit 2 with fixed text that never echoes the value (user, round 3):
  - an empty or whitespace-only `--target` → `Error: --target needs a non-empty ROI name`
  - `--target` without `--dry-run` → `Error: --target requires --dry-run`

  These checks run first in `_run_with_outputs`, before the template check, `open_private` and discovery.
- `SlotResult` gains `target_source: str | None = None`:
  - `"rx"` for Rx targets;
  - `"cli"` for `--target` targets;
  - `None` for template group slots.

  It appears in `--json-out` through `dataclasses.asdict` (user, round 2).
- DB guard: `O3Writer.write_plan` refuses a plan with any `target_source == "cli"` slot before it connects, with a
  fixed reason (user, review round). The guard is not in `pre_db_refusal`, because the dry run calls that function too
  and would then refuse every `--target` run.
- Golden file: regenerate `tests/fixtures/dvh_golden/cli_dry_run.json` once through `DVH_GOLDEN_REGEN=1`. The diff
  must only add `"target_source"` to slots: no other key, value or float may change. Amend py_o3 `CLAUDE.md`'s golden
  rule to allow this: a py_o3-owned additive JSON key may regenerate, with the diff limited to that key (user, review
  round).
- Docstrings: update the `slots.py` module and `assign_slots` docstrings, and the `SlotResult` docstring (the
  `slot_name`/`group_name` entries that say "Rx target", plus the new field).
- README:
  - document `--target` in the ingest flag list, with the trigger, the dry-run-only rule and position-only warnings;
  - add `"target_source": "rx" | "cli" | null` to the `--json-out` schema block;
  - add a Validation workflow step for plans whose Rx names no structure.

## Approaches

- Chosen: a minimal CLI flag. `assign_slots` takes the names; `cli.py` parses, validates and passes them through.
- Rejected: target names in the DVH template. The templates are vendored byte-for-byte copies and must not be edited.
- Rejected: mapping targets in `compare_eclipse_dvh.py`. The JSON has no DVH for an ROI ingest never computed.
- Rejected: automatic PTV-type fallback (see Background).

## Acceptance criteria

1. **No `--target`:** `assign_slots` returns the same slots as before for every existing test. Every Rx target slot has
   `target_source == "rx"`, and every group slot has `target_source is None`.
2. **Basic fill:** a plan whose dose references are all `None`, run with `cli_targets` naming an ROI typed PTV that has
   contours, gets one target slot, placed after the group slots, with:
   - slot name = ROI name;
   - `group_name == "PTV"`;
   - objectives = `template.target_objectives("PTV")`;
   - `target_source == "cli"`.
3. **Rx already has a target:** a plan whose Rx yields at least one target slot gets no CLI target slots, and one INFO
   line says `--target` was ignored.
4. **Every no-target reason triggers:** `cli_targets` still fills targets when the plan has:
   - no dose references at all;
   - a dose reference naming an untyped ROI;
   - a dose reference naming a missing ROI;
   - a dose reference naming an ROI without contours.
5. **Matching:** names match ignoring case and surrounding whitespace.
6. **Failures create no slot and leak no name:**
   - Each failure case (no match, more than one match, not typed, no contours, slot name taken twice) logs its fixed
     warning with the plan ordinal and the raw command-line position K, and creates no slot.
   - With a distinctive `SYNTHETIC_` name, no log record, stdout or stderr contains the ROI name or the `--target`
     value.
7. **Collision:** a name colliding with a group slot gets `<ROI name> (target)`.
8. **Duplicates:**
   - Two `--target` values that resolve to the same ROI produce one slot.
   - In `--target A --target a --target B`, a warning about B says `#3`.
9. **Argument errors:**
   - `--target` without `--dry-run` exits 2 with `Error: --target requires --dry-run`.
   - An empty or blank `--target` exits 2 with `Error: --target needs a non-empty ROI name`.
   - Both happen before discovery (no DICOM read), and neither message contains the value.
10. **End to end:** on a synthetic fixture with `DoseRef(roi_number=None)` and an ROI typed PTV,
    `--dry-run --json-out --target <PTV name>` writes a JSON whose target slot has `target_source: "cli"` and computed
    metrics.
11. **Golden diff:** after regeneration, the only change to `cli_dry_run.json` is the added `target_source` key on each
    slot, last in key order. Checked by reviewing the golden diff, and by the golden test passing with
    `DVH_GOLDEN_EXACT=1`.
12. **DB guard:** `O3Writer.write_plan` refuses, before calling the connection factory, a plan with a
    `target_source == "cli"` slot, with a fixed reason. `pre_db_refusal` is unchanged, so a dry run with CLI targets is
    not refused.
13. **Docs:**
    - README documents the flag, the trigger, the dry-run-only rule, the position-only warnings and the schema key.
    - py_o3 `CLAUDE.md`'s golden rule is amended as decided.

## Failure handling

- Bad arguments: exit 2 before reading DICOM (surfaced).
- Names that don't resolve in a plan: per-plan warning, plan continues without that target (surfaced in the log).
- The Rx already has targets: INFO line, `--target` ignored for that plan (surfaced).
- A CLI target slot reaching the writer: plan refused before connecting (surfaced, fixed reason).

## Delivery

py_o3 only; the rt_dvh pin is unchanged. Squash-merge into `master` after one clean review round (the user authorized
auto-merge for this run). Then the user re-runs the H&N plan with `--target` for PTV_High/PTV_Low (and CTV/GTV as
wanted).
