# #279: PR #274 deferred findings

- Date: 2026-12-28
- Branch: `feat/279-deferred-findings` (from `master` 303f0c5)
- Issue: #279 (hardening); details in `docs/plans/272-deferred-findings/findings.md` (`review-*` sections)
- Status: REVIEWED

## Background

PR #274 (#272) closed the PR #271 deferred findings. Its review round left nine non-blocking findings, filed as #279.
Each one either fails closed or is test or doc polish. The user asked for #279 and #278 as two `/dev` runs, #279 first
(both touch `src/migrations/mssql_script.py`). #278 (SP-2 backfill) is out of scope here.

## Problem

- One gap in a generation-time check (M2 vs added objects): a migration rename target is not compared with the objects
  the same step adds. The collision then fails at run time, and `XACT_ABORT` rolls the whole step back.
- Eight test, spec and README items that leave a mutant alive, a test weaker than its name, a container test that can
  leak state into later sections, a hand-built name, an unpinned exclusion, a stale cross-reference, an undocumented
  build refusal and duplicated builders.

The user is the maintainer who runs `py-o3 migrate` and reviews the suite. No clinical workflow step changes.

## Constraints

- Safety class: no clinical output changes. Generated DDL and migration SQL are unchanged (AC1). The only behaviour
  change is one more generation-time refusal, which fails closed and writes nothing.
- PHI: none. Tests use `SYNTHETIC_`/`FAKE_` values only; messages name schema objects, never stored values.
- FHIR: not applicable.
- Container tests (`tests/test_aria_load_mssql.py`, `tests/test_o3_writer_mssql.py`) run only in CI `integration.yml`.
- Lines at most 120 characters, LF. Verbatim README message bullets stay on one line. 2025 DDL goldens are never
  edited; decisions fixtures change only through `migration-draft`.

## Premises (defaults taken, see Reviewer Concerns)

- P1. Generated SQL is unchanged: MSSQL DDL of `O3_20261106_Fixed.json` with and without `--clean`, and the real
  `0001` migration script, are byte-identical to `master` 303f0c5.
- P2 (corrected by the spec review). Set-aside (`_pre_`) and kept value tables are already compared with the added
  objects (`kept_names` vs `added_names`, `mssql_script.py` ~756-774). The other rename targets are not. Most of what
  a step adds carries to-schema names, so a collision with those means the to-schema's own fresh build would refuse
  it. But the step also re-adds objects a fresh build of the to-schema does not have:
  - `foreign_keys()` drops and re-adds the FKs of a touched **kept** table under their old names (~1014-1026). A kept
    table is not in the to-schema.
  - Those re-adds are not in `diff.fk_added`, because `ForeignKey` equality includes the text. They are not in M2's
    "present" set either, since the drops batch removes them.
  - So a rename target equal to one of those names passes every check today and fails at `ADD CONSTRAINT`.
  - The `DF_mig_<n>` defaults the step adds have generator-made names. A collision there is unlikely, but they are
    known (numbered) before the check runs and cost nothing to include.

## Approaches (M2)

- Chosen: extend `_check_rename_targets` so that every rename target is also compared, ignoring case, with each object
  the step adds:
  - each added table (`diff.added_tables`) and its history table;
  - each created value table's table, history table and PK;
  - every FK the script adds, i.e. every name in `self.foreign_keys()[1]` (`fk_added`, `extra_fk_adds` and the re-adds
    of touched and kept tables), not only `diff.fk_added`;
  - every `DF_mig_<n>` default the step adds (`DF_mig_1` .. `DF_mig_<self._defaults>`).

  It is small and local. Details:
  - Precedence when a target matches several things: the present set first (existing message), then another target
    (existing message), then an added object (new message).
  - The kept/set-aside-vs-added check in `_plan_value_tables` still runs first, with its messages unchanged, so every
    existing test in `TestRenameTargetCollisions` stays as it is.
  - A target's own old name is still excluded only against the present set, never against added objects.
  - Descriptions of added objects:
    - `added table <T>`
    - `history table of added table <T>`
    - `added value table <VT>`
    - `history table of added value table <VT>`
    - `primary key of added value table <VT>`
    - `added foreign key <FK>`
    - `added default constraint <DF>`
  - New message: `<target description> and <added description> would have the same object name '<lower>': SQL Server
    object names are schema-wide and compare ignoring case, and the step adds that object after the renames`.
- Rejected: run the build's name check (`workflow._check_value_table_names`) on the to model in `migrate`. It catches
  every to-schema collision, but needs the to-schema model on every run (`schemas_dir`), which is a wider change.
- Rejected: won't fix, document only. That leaves a run-time-only failure.

## Decisions per finding

- M2 (code): as chosen above.
  - In the `_check_rename_targets` docstring, the sentence "Targets are not compared with what the step adds" is
    replaced, and the `_plan_value_tables` docstring's description of the rename-target check (~714-716) names the
    added objects.
  - In `src/Resources/migrations/README.md` (~202-204), the clause "A target is not compared with what the step itself
    adds" goes, and the bullet names the added objects. The clause about leftovers of earlier steps (`_pre_`) stays.
- W1-N3 (test): add a load-aria test in `tests/aria_load/test_value_sets.py`: a stored set of two codes that the load
  removes, plus one code that it inserts. It asserts that both removals (each stamp then DELETE) come before the INSERT.
  It must fail on the interleaving mutant of `_replace_set` (remove one, insert, remove the other), checked by hand
  against that test specifically (vault: [[mutation-harness-must-check-which-test-failed-not-exit-code]]).
- W1-N5 (docs): spec #270 D6, and the #270 findings entry ending "Widening it is deferred", each get a pointer to
  #272 / PR #274, which widened the check. Text is added; nothing is rewritten.
- W2-N3 (test): `test_the_message_names_no_other_text` asserts the whole `value_table_name` message for its input.
- W2-N4 (container test): `test_a_collation_equal_stored_race_code_is_replaced` restores patient A's `Patient_Race`
  set in a `finally` that covers everything from the seeding DELETE on.
  - It restores only when the set differs from exactly the canonical White code. That comparison is in Python, byte for
    byte (`_codes(...) != [white]`). A SQL `=` would treat the collation-equal seeded spelling as equal, so the restore
    would never run.
  - The restore is a DELETE plus an INSERT of the canonical code under `SEED_USER`.
  - A passing run writes nothing extra. Later sections compare before and after their own steps (`_o3_state`), so they
    are not affected.
  - The docstring's "No cleanup" sentence is updated.
- W2-N5 (container test): `XRT_ID` in `tests/test_o3_writer_mssql.py` is `value_table_parent_column(XRT)`.
- W3-N4 (test): a unit test in `tests/test_migration_value_tables_script.py` pins the `_drift` flip exclusion.
  - It is parametrized over both directions (single -> multi, multi -> single), using the existing `_flip_step` fixture
    (~730). No new decisions fixture file.
  - The flipped `PlanId` gets no drift warning under either spelling, `SYNTHETICP.PlanId` or `SYNTHETICP_Plan.PlanId`
    (`_stored` reads the old location, which depends on the direction).
  - The non-flipped coded `KindId` in the same step still gets its warning.
- S-N4 (README): the paragraph on PostgreSQL naming (README ~1127-1132), or the one next to it, says that the build
  fails on any table, history-table or constraint name collision in its namespace, ignoring case, and that on MSSQL
  two tables whose names differ only in case collide too.
- I-N1 (tests): `tests/test_ddl_name_collisions.py` and `tests/test_value_table_names.py` build their schemas with
  `tests/schema_builders.py` `_attr`/`_ke`. Where they need a variant (multi flag, a default value list,
  `AllowNullValues`), a small local wrapper calls the shared builder and sets the field, as `tests/test_value_tables.py`
  does. `test_the_module_reads_no_other_test_module` forbids only `tests.test_*` imports.

## Acceptance criteria

1. Byte-identity: the MSSQL DDL of `O3_20261106_Fixed.json` (with and without `--clean`) and the real `0001` migration
   script have the same sha256 as on 303f0c5.
2. M2: a rename target equal, ignoring case, to an object the step adds raises `MigrationScriptError` at generation,
   with the new message naming both objects (descriptions and tail as in Approaches). Tests cover at least:
   - a renamed table vs an added table (case variant);
   - a renamed table's history table vs an added table;
   - a renamed value table vs a created value table's history table (for example parent `P` renamed to `R`, `P` with
     multi `XHistoryId`, `R` adding multi `XId`: the target `R_XHistory` equals the history table of the created
     `R_X`);
   - a rename target vs an FK in `diff.fk_added`;
   - a rename target vs the re-added FK of a touched kept table (not in `diff.fk_added`).
   Constructed steps that are not collisions still generate: a case-only rename, including one whose table has coded
   FKs (re-added FK names that differ only in case are not a false refusal), and a rename next to an unrelated added
   table. Existing `TestRenameTargetCollisions` tests pass unchanged.
3. M2: both docstrings (`_check_rename_targets`, `_plan_value_tables`) and the migrations README refusal bullet name the
   added objects. None of them says targets are not compared with them.
4. W1-N3: the new load-aria test passes and asserts the statement kinds `SELECT, UPDATE, DELETE, UPDATE, DELETE,
   INSERT` for the set (the `kinds()` helper). With `_replace_set` changed to interleave (one removal, the INSERT, then
   the other removal), the new test fails, checked by hand against that test id and recorded in
   `docs/plans/279-deferred-findings/findings.md`.
5. W1-N5: spec #270 D6 and the #270 findings entry each name #272 / PR #274.
6. W2-N3: the test asserts equality with the full message string.
7. W2-N4: the container test has a `finally` that restores the canonical set only when it differs. Its docstring no
   longer says "No cleanup". `tests/test_container_test_names.py` passes.
8. W2-N5: no hand-built `f"{XRT}Id"` remains; `value_table_parent_column(XRT)` is used.
   `tests/test_container_test_names.py` passes.
9. W3-N4: the test (both directions) passes as is and fails if the `old_col.multi != col.multi` exclusion is removed
   from `_drift` (checked by hand, recorded in `docs/plans/279-deferred-findings/findings.md`). It asserts no drift
   warning for the flipped column under either spelling and a drift warning for the non-flipped coded column.
10. S-N4: README states the widened build name check, including the MSSQL case-only table collision.
11. I-N1: neither module defines its own `_attr`/`_ke` copy of the shared builders' full dict; both import from
    `tests.schema_builders`. The guard test rejects `tests.test_*` imports and allows `tests.schema_builders`. The
    collected test count of both modules is unchanged.
12. Full suite passes (split runs) in UTF-8 and UTF-8-off modes; `ruff check .` clean; every changed line at most 120
    characters, LF.
13. CI: every required check and `integration.yml` green on the PR head SHA (label `integration`).

## Failure handling

- M2 refusal: a generation-time `MigrationScriptError`, printed by the CLI (exit 1). Nothing is written.
- Everything else is tests and docs; a failure shows as a red test.

## Delivery and validation

- One PR into `master`, labelled `integration`, closes #279. `/dev` auto-merges after a clean review round and a green
  integration run on the head SHA.
- Real databases: no change.

## Deferred

- #278 (SP-2 backfill), the next `/dev` run.
- #34 and the 49 plain multi attributes (spec #270, Deferred).

## Reviewer Concerns

- The interview questions went unanswered (the user was away twice for 60 s). These defaults were taken, each the
  recommended option, for the user to revisit:
  - M2: compare rename targets with the added objects (not the to-schema build check, not won't-fix). The spec
    review widened "added FK" to every FK the script adds (re-adds of kept tables included) and added the `DF_mig_`
    defaults, consistent with the user's conservative M2 stance in #272.
  - P1: byte-identical generated SQL is an acceptance criterion.
  - `integration` label, with a green run required before merge.
  - I-N1: local wrappers over the shared builders (the shared `_attr` is unchanged).
