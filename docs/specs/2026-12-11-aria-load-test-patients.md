# load-aria: exclude Aria test, QA and archived patients (#162)

- Date: 2026-12-11
- Branch: `feat/aria-load-test-patient-exclusion`
- Status: REVIEWED (two fresh-context reviews and an advisor pass; every finding applied or decided by the user)
- Parent spec: `docs/specs/2026-12-04-aria-load.md` (cohort, spec 4; Deferred: #162)

## Background
The `load-aria` cohort (`queries.cohort_query`) excludes `IsMOTestPatient = 1`, the `NA` placeholder row, non-RO
patients and patients without a treated plan. Radiation oncology test, phantom, physics, teaching, vendor and
commissioning records are not flagged in the DWH, so they reach O3 today. The first real (write) load waits on this
issue. The site's patient master data cleanup work has a written classification ("ARIA Patient Record Classification
Rules", version 5), with supporting lists for its person-style name test. It sorts every `DWH.DimPatient` row into Real
Patient, QA / Non-Patient, Real Patient - Archived or Unsure, and it matched the site's manual review decisions. That
run also used creator ids and activity counts from the Aria source database, which `load-aria` does not read. The
rules are documentation only; there is no code implementation.

The repository is public. The full rule document stays local (user); this spec restates the rules (decisions 4-8) and
refers to them by rule id (R0-R15). The committed JSON and code hold only what the classifier needs: term and name
lists, the MRN shape and the interface account names.

## Problem
A QA or phantom record loaded into O3 corrupts every research query over it (fake courses, doses, plans). A real
patient's archived, merged or superseded record loaded beside the surviving record duplicates the person in O3. The
user (the physicist who runs `load-aria`) needs both kept out of O3 before the first write load, by a rule that is
reviewable in the repository, and needs a local override for the records no rule gets right.

## Status quo and cost
Nothing excludes them. The only workaround is a hand-written `--mrn-file` of the patients to load, which is not
practical for a full run of about 35.8k patients and does not stop the next full run.

## Constraints
- Safety: only R4 and R11 load a patient; every other rule excludes. So an ambiguity in the person-style test, the
  term matching (R2c, R3, R5) or R11 silently drops a real patient, while one in R1, R2, R7, R9, R12-R15 only moves a
  count between `qa` and `archived`. A wrong exclusion is silent (no error); review is through the report counts, the
  valid-MRN review aid and the private report (decision 12). Accepted by the user.
- PHI: names and MRNs are read into memory to classify. Names are never written anywhere (not to stdout, stderr,
  `--report`, `--private-report`, exception messages or the parity output) and are dropped after classification.
  MRNs reach only the owner-only `--private-report` and the owner-only local override file (an input). The `--report`
  file, the console and the parity output carry counts and fixed labels only.
- No FHIR surface. Reads the DWH only (no new connection, no Aria source database read). Writes nothing new to O3.
- SQL stays parameterized.

## Premises (confirmed)
1. Only Real Patient is loaded; QA / Non-Patient, Real Patient - Archived and Unsure are left out (user).
2. The rules run over DWH data only; R11 and R12 are approximated (decision 6).
3. A silent omission, surfaced by counts and the private list, is acceptable (user).

## Approaches considered
- **Chosen: the full rules in Python.** A pure classifier implements R0-R15 in order, with term and name lists in a
  committed JSON. It is testable with synthetic names and has one reviewed source. Risk: prose rules need interpretation;
  the parity script checks it against the user's counts.
- Rejected: minimal (an MRN file plus a few strong terms and ZZ/z prefixes). Misses Archived and Unsure and diverges
  from the rule document.
- Rejected: read a classification table written by the cleanup process. The table does not exist, and the rules would
  live outside the repository.
- Rejected: T-SQL `CASE` chain in the cohort query. No regex in T-SQL (R6, R7, R9, R13), hard to test, hard to keep in
  step with the document.

## Decisions
1. **Groups.** `real`, `qa`, `archived`, `unsure`. Only `real` is loaded (user).
2. **Rule order.** R0, R1, R2a, R2b, R2c, R3, R4, ..., R15 in the document's order; the first rule that matches
   decides. The order is part of the contract (R3 before R4, R10 before R11-R15). `unsure` is kept as a group and
   report key, but no record reaches it today: after R4 and R10 every remaining record has a non-MRN ID and a
   person-style name, which R15 takes. A test pins that a record exhausting R0-R14 with a person-style name is R15.
3. **Text, letters and IDs.** "ID" is `PatientId`. Every value is NFC-normalized and trimmed; NULL is the empty
   string. A letter is any Unicode letter (`str.isalpha`), so an accented name is a normal name (user). A combining
   mark (Unicode category `M*`) that NFC cannot compose into a letter counts with the letter it follows: S1 allows it
   there and it stays in that letter's token (follow-up to the #162 review). A digit is an
   ASCII digit `0`-`9` everywhere (tokens, MRN shapes, dates). All comparisons of names, IDs and terms are
   case-insensitive (`casefold`) unless marked case-sensitive.
4. **Term matching is whole-token** (user). A name or ID is split into tokens on every character that is neither a
   letter nor a digit; tokens never split on case changes (`PhantomHead` is one token and matches nothing). A
   multi-word term (`site visit`, `Winston-Lutz`, `Do Not Use`, `Don't Use`, `Do Note Use`) is tokenized the same way
   and matches a run of consecutive tokens (`Don't Use` is `Don`, `t`, `Use`, so `Dont Use` does not match). A token
   matches a single-word term when it equals the term or the term followed by digits (`TEST3`, `WATER2`, `DQA2`);
   distinctive and strong terms also match with one trailing `s` before any digits (`PHANTOMS`), weak terms do not
   (`WATERS` is not `water`) (user). For a multi-word term the digit and `s` forms apply to its last token only.
   Explicit compounds are their own terms (`DailyQA`, `MonthlyQA`, `DQA`). Prefix forms are raw-string checks: a last
   name or ID starting with `ZZ`; an ID starting with `QA_`; a last name, first name or ID starting with lowercase `z`
   followed by an uppercase letter (case-sensitive: `zBrachyTest` matches, `zhang` and `Zhang` do not). A real
   surname that merely contains a term (`TESTA`, `ISHAQ`, `RANDOLPH`) does not match.
5. **Term lists** (user). JSON keys: `distinctive_terms`, `weak_terms`, `strong_terms` (R3), `compound_terms`,
   `multiword_terms`, `do_not_use_terms` (R2c). "A QA term" anywhere in this spec means a match of any of
   distinctive, weak, strong, compound or multi-word terms, or a prefix form (user: every strong term is also a QA
   term, so `DUMMY` and `FAKE` count at R5 and S7). Weak terms (common names or words) start as: Lucy, Syed, Couch,
   Marker, Atlas, Water, Board, Solid, Insert, Laser, Cushion, Sample, Study, Program, Practice, Emergency,
   Volunteer, Template, Workflow, Research, Student, Anon, Scanner, Gating, Cylinder, Applicator, Bolus, Aria, Rando,
   Siemens, Velocity, Halcyon, Ethos. Weak terms are ignored when the ID is a valid MRN; with any other ID they count
   like distinctive terms. Strong terms: TEST, PHANTOM, QA, TEACHING, TRAINING, DEMO, PHYSICS, DUMMY, FAKE, STUDY,
   RESIDENT; they are never ignored (user: kept as written, so `Study` or `Demos` as a valid-MRN name is R3/qa;
   review through the valid-MRN aid). R2c terms: `Do Not Use`, `Don't Use`, `Do Note Use`, `DNU`, `Archived`,
   `Merged`, `Duplicate`, `Dup`. The valid-MRN protections (weak terms, S3, S6, the review aid) apply to valid MRNs
   only, not to legacy 9-digit IDs (user). S4, S5 and R2c apply to valid MRNs as written (user).
6. **R11 and R12 over the DWH** (user: approximate). "Clinical activity" is true for every record (every cohort patient
   has a treated plan; the parity script assumes the same, decision 15). "Interface-touched" is
   `DimPatient.HstryUserName` (the DWH's last modifier) equal to `acIntf` or `txIntf`. The DWH has no creator; that
   difference from the source-database run is documented.
7. **Person-style name test**, in the order of the rule document's supporting list. The first name used by S1-S7 is
   the cleaned first name: digits and periods removed, then trimmed. All S-step comparisons are whole-value and
   case-insensitive.
   - S1 allowed characters: letters, any whitespace (`str.isspace`) and ``' ’ ‘ - . , ( ) " * ` `` (user: typographic
     apostrophes allowed). The last name as is; the cleaned first name.
   - S2 organization first name: equals OSU, UVA, AAMD, RAD, System, CT, MRI or PET, or has a token equal to OSU
     (exact token, no digit or plural form).
   - S3 initials only: both names at most 2 characters with whitespace removed. Runs only when the ID is not a valid
     MRN (user; a valid-MRN `Li, Xi` stays real).
   - S4 placeholder: last name is empty or equals Doe, LastName, FirstName, NEW, Unknown, Abc, Test, Patient, Public,
     ZZPublic, NA, NULL, or is one or more `X` with nothing else (user: a blank surname is a placeholder); or first
     name is empty or equals FirstName, NEW, Unknown, NULL, NA.
   - S5 body-part last name: equals Brain, Breast, Pelvis, Spine, Spiney, Pancreas, Prostate, Lung, Chest, Cardiac,
     Liver, Head, Neck, Eye, GYN, RT, Cervix, Abdomen, Pineal Gland, Eye Plaque (internal whitespace collapsed to one
     space).
   - S6 repeated or extended name: with only letters kept, the two names are equal, or both have at least 4 letters
     and one starts with the first 4 letters of the other. Runs only when the ID is not a valid MRN.
   - S7 no QA term (decisions 4, 5) in the last name or the cleaned first name.
   A name is person-style when it passes S1-S7. R3 uses S1-S6 (user: R3 cannot otherwise fire). "Last name is
   person-style" (R7) means the last name passes S1, the last-name half of S4 and S5, and has no QA term. The
   first-name medical-term exception needs no list: S5 looks at the last name only.
8. **Rule definitions.** "Name" is the last name and the cleaned first name.
   - Valid MRN: exactly 9 digits, the first `9`, the second `0`-`8`.
   - R0: `DimPatientID = 0` or ID equals `NA` -> qa.
   - R1: ID is exactly 20 digits; QA term in the name -> qa, else archived.
   - R2a: `PatientType` equals `DeletedPatient`; person-style name (S1-S7) and no QA term in the ID -> archived, else
     qa.
   - R2b: last name equals `PUBLIC` or `ZZPUBLIC` -> qa.
   - R2c: an R2c term in the ID or the name; a strong term also in the ID or the name -> qa, else archived.
   - R3: valid MRN, S1-S6 pass, a strong term in the name -> qa.
   - R4: valid MRN, person-style name -> real.
   - R5: a QA term in the ID or the name -> qa.
   - R6: valid MRN and S1 fails -> archived.
   - R7: the ID is not a valid MRN, contains a run of exactly 9 digits that is a valid MRN (no digit directly before
     or after it), and the last name is person-style -> archived.
   - R8: ID starts with `12345`, `1234567`, `111222`, `1112` or `987654` -> qa. It can fire on a valid MRN whose name
     failed S2, S4 or S5; such a record is counted in `excluded_valid_mrn` under R8.
   - R9: the ID contains a date with no digit directly before or after it: month-day-year (`M`/`MM`, `D`/`DD`,
     `YY`/`YYYY`) or year-month-day (`YYYY` first only), the groups joined by one separator kind out of `_`, `-`, `/`,
     `.`; month 1-12, day 1-31, a 4-digit year in 1900-2099. A 2-digit year is any `00`-`99` -> qa.
   - R10: the name fails the person-style test -> qa.
   - R11: ID is 9 digits, not a valid MRN, first digit not `0`, not all nine digits the same -> real (activity is
     true, decision 6).
   - R12: ID contains `@` or is all digits of length 1-8, and interface-touched -> archived.
   - R13: ID is `MMDDYYYY`, `YYYYMMDD` or `00YYYYMMDD` (month 1-12, day 1-31, year 1900-2099), optionally followed by
     1-3 letters or digits; or ID starts with `z` or `Z`. An all-zero ID never matches -> qa. IDs starting `ZZ` or
     `z` + uppercase are already QA terms and leave at R5, so R13 sees only the other `z` IDs.
   - R14: ID has a letter and no run of 6 or more digits -> qa.
   - R15: ID is not a valid MRN and the name is person-style -> archived.
   - Otherwise `unsure` (unreachable today, decision 2).
9. **Where.** A pure function in a new module `src/aria_load/patient_class.py`:
   `classify(record, rules) -> Classification(group, rule)`, where the record holds `DimPatientID`, `PatientId`,
   last name, first name, `PatientType`, `HstryUserName`. `rule` is one of `R0`, `R1`, `R2a`, `R2b`, `R2c`, `R3`-`R15`
   or `unsure`. The term and name lists and prefixes are a committed JSON,
   `src/Resources/aria_maps/patient_class_rules.json`, loaded and validated at preflight (a missing key, a non-list or
   a non-string entry fails preflight with a new fixed `MSG_*` message). The JSON records the rule document version
   (`v5`).
10. **Cohort.** `cohort_query` also returns `ctrPatientSer`, `PatientId`, `PatientLastName`, `PatientFirstName`,
    `PatientType` and `HstryUserName`; its WHERE filters and parameters are unchanged; it no longer takes `limit`.
    `select_cohort` classifies each row, applies the override file, and returns the included `DimPatientID`s plus the
    excluded patients (MRN, `ctrPatientSer`, group, rule or override, valid-MRN flag) in a `Cohort` field with
    `repr=False`; the `Cohort` docstring states that this field holds MRNs (PHI) for the private report only. Names
    are not kept. The exclusion applies to every cohort mode: full, `--since`, `--mrn-file` (an MRN-file patient the
    rules exclude stays excluded and counts as found, not unknown; user) and `--limit`. `DWH_COLUMNS` (and so the
    existing preflight `check_dwh_columns`) gains `PatientLastName`, `PatientFirstName`, `PatientType`,
    `HstryUserName`; `tools/gen_dwh_fixture_ddl.py` gains a type for `VDT_USERNAME`.
11. **`--limit N`** means the first N included patients by `DimPatientID` (user). The slice is taken in Python after
    classification, so a `--limit` run fetches and classifies the whole SQL cohort (about 35.8k rows); accepted.
    Exclusion counts and the excluded list cover every row the SQL cohort query returned (after the `--mrn-file` and
    `--since` restriction, before the `--limit` slice); `not_in_cohort` is relative to those rows.
12. **Report** (user: counts + private detail + valid-MRN review aid). `--report` gains an additive `exclusions`
    object: `by_group` (`qa`, `archived`, `unsure`), `by_rule` (keys `R0`, `R1`, `R2a`, `R2b`, `R2c`, `R3`, `R5`-`R10`,
    `R12`-`R15`, `unsure`; the rules that can exclude), `excluded_valid_mrn` (count by rule of excluded patients whose
    ID is a valid MRN), `overrides` (`exclude`, `include`, `include_unneeded`, `not_in_cohort`), `rules_version`,
    `override_file` (true/false, never the path) and `already_in_o3` (decision 14). `REPORT_SCHEMA_VERSION` stays 1
    (additive key). Counting: `by_group`, `by_rule` and `excluded_valid_mrn` count the rules' exclusions of patients the
    file does not include, whether or not the file also excludes them; `overrides.exclude` counts file exclusions of
    patients the rules would load; `overrides.include` counts rule exclusions the file lifted. The console summary
    gains one line of per-group counts and one of override counts; the header's cohort line shows included and
    excluded counts (rule and override-file exclusions apart, noted as counted before `--limit` when it is given).
    `--private-report` gains a `valid_mrn` column (`yes`/`no`, empty on existing row kinds) and one row per excluded
    patient: reason `excluded: <group> (<rule>)`, `excluded: override file`, or `excluded: override file (rules:
    <group> (<rule>))` when a rule excludes the patient as well, table columns empty. A cell that would start a
    spreadsheet formula gets a leading apostrophe.
13. **Local override file** (user: both a committed rule and a local file; exclude + include; option + default).
    `--exclusions PATH`; without it, `aria_exclusions.json` in the working directory is used when it exists (added to
    `.gitignore`). JSON `{"exclude": [MRN, ...], "include": [MRN, ...]}`, both keys optional, no other keys, every
    entry a string. MRNs are normalized as `--mrn-file` MRNs (`normalize_mrns`) and match `PatientId` trimmed and case-insensitively; an MRN applies to every cohort row
    with that `PatientId`. Overrides apply only to patients the SQL cohort selects: an `include` cannot add an MO,
    placeholder or untreated patient; file MRNs that match no cohort row are counted (`not_in_cohort`), never echoed.
    A run is refused (exit 2, nothing written, before the preflight) when the file cannot be read, is not valid JSON of
    that shape, has an MRN in both lists, or is not readable by its owner only. That applies to the default file too
    (user): a non-owner-only default file blocks every run that uses it (an explicit `--exclusions` path wins over the
    default file), until it is fixed. The owner-only check is a new public
    function in `dicom_ingest.private_output` that the existing output check and this input check share (POSIX: no
    group or other mode bits; Windows: the same DACL rule as the outputs). The README gives the `icacls` and `chmod`
    commands that make the file pass. Messages are fixed, distinct per cause (unreadable or missing; malformed; an MRN in both lists; not owner-only, pointing to the README) and never echo the path or an MRN. The file is opened once; the owner check and the read use the same handle; a non-regular file is refused. The file is read after the `--mrn-file` read and before the `--report` folder check and the private-report claim, so a refused run creates no file. The file joins the
    existing different-files check (`--report`, `--private-report`, `--mrn-file`). An explicit `--exclusions` path that
    does not exist is refused; a missing default file is not an error.
14. **Excluded patients already in O3** (user: leave + count; separate from orphans). `count_orphans` gains an
    `excluded_patients: set[str]` parameter (keys `str(ctrPatientSer)`, as `PatientSourceKey`). In its existing loop,
    rows of those patients are not orphans; they are counted as `already_in_o3` (`patients`, and `rows` per table),
    and each such patient gets a private-report row `excluded patient already in O3`. Nothing is deleted. In a dry or
    partial run `already_in_o3` is null ("not counted"), as orphans are. There has been no write load yet, so it is 0
    today.
15. **Parity script** (user). `scripts/patient_class_counts.py` reads every `DWH.DimPatient` row through the `AURA_*`
    connection (one `SELECT`, fetched in batches), runs the same `classify` with the committed JSON, and prints counts
    only: per group and per rule. It treats activity as true for every row, so R11 (and R12) counts are expected to
    differ from the source-database run: many valid MRNs have no Rad Onc activity, and the DWH has no creator.
    `--private-csv PATH` writes an owner-only CSV of `DimPatientID`, group, rule (no MRN, no name). It never writes to
    the DWH.
16. **Errors.** `cli.py` keeps its `DwhReadError` handler and adds one for any other exception from cohort selection
    that prints a fixed message with the exception class name only (exit 2), so a classifier error cannot echo a name.
17. **Test fixtures** (user). Existing fixture IDs (`SYNTHETIC_MRN_*`, no names) classify as excluded (qa: with no names they fail S4 and leave at R10).
    Container and CLI tests that expect loaded patients pass an owner-only `--exclusions` file whose `include` lists
    their SYNTHETIC_ MRNs, which also exercises the override path. Classifier unit tests build valid-MRN-shaped IDs at
    runtime (never a 9-digit literal in a committed file) and use SYNTHETIC-style names. Mocked-reader tests of
    `run_load` are unaffected (they do not go through `select_cohort`).
18. **Docs.** README load-aria: the cohort paragraph, the `--exclusions` option (pinned by `test_docs_commands.py`),
    the override file format, permissions and commands, the new private-report reasons and column, the new preflight
    message. The parent spec's Deferred line for #162 points here. `docs/plans/aria-load/findings.md` gets the
    2026-12-11 full dry-run note (CRLF preserved).

## Acceptance criteria
1. `classify` returns the documented group and rule for a synthetic record per rule (R0, R1 both outcomes, R2a both,
   R2b, R2c both, R3-R15); for each rule a paired test shows the record classifies differently with that rule's
   condition removed (no vacuous green); a record exhausting R0-R14 with a person-style name is R15 (decision 2).
2. Rule order: a valid-MRN record with first name `Study` and a person-style surname is R3/qa, not R4; a valid-MRN
   record with a non-person-style name and a QA term is R5, not R10; a non-MRN record failing person-style is R10,
   not R11-R15.
3. Matching: `TESTA`, `ISHAQ`, `RANDOLPH` surnames stay real with a valid MRN; `PHANTOM2`, `PHANTOMS`, `TEST3`,
   `DQA2`, `WATER2` (non-MRN ID) match; `WATERS` does not; `PhantomHead` does not; `TEST1-TESTn` matches through
   `TEST1`; a multi-word term matches only as consecutive tokens (`Don't Use` matches, `Dont Use` does not; a
   hyphenated `Winston-Lutz` matches `Winston Lutz`); `ZZ`, `QA_` and `z`+uppercase prefixes match as specified;
   `zhang` and `Zhang` do not match; surname `Fake` with a legacy 9-digit ID is excluded at R5 (strong terms are QA
   terms).
4. Weak terms: valid MRN + person-style name + a weak term (first name `Lucy`, surname `Couch`, first name `Aria`) is
   R4/real; the same name with a non-MRN ID is excluded.
5. Person-style: each of S1-S7 rejects a synthetic name on its own; S3 and S6 are skipped for a valid MRN (`Li, Xi`
   with a valid MRN is R4/real); an accented synthetic name, a name with a typographic apostrophe and one with a
   non-breaking space are R4/real with a valid MRN; a blank surname with a valid MRN is excluded (S4); first name
   `J.` cleans to `J`, and a first name of only digits cleans to empty (S4).
6. R11: a 9-digit non-valid-MRN ID is real; with a leading `0` or all digits the same it is not. R12 uses
   `HstryUserName` in {`acIntf`, `txIntf`} case-insensitively and the 1-8 digit or `@` ID condition.
7. R9 and R13 require a valid month, day and year range: an 8-digit ID that is not a valid date is not R13.
8. The rules JSON is validated at preflight: a missing key, a non-list or a non-string entry fails preflight with the
   new fixed `MSG_*` message, which the README preflight table lists.
9. `cohort_query` returns the seven columns; its WHERE filters and parameters are unchanged; it has no `TOP`.
10. `select_cohort` excludes non-real patients in full, `--since`, `--mrn-file` and `--limit` modes; `--limit N`
    returns N included patients when at least N exist; an MRN-file patient the rules exclude is not counted unknown;
    `repr(cohort)` contains no MRN; `Cohort` and the report objects have no name fields.
11. Override file: `exclude` excludes a real patient; `include` loads an excluded one; `include_unneeded` and
    `not_in_cohort` are counted; an MRN in both lists, invalid JSON, an unknown key, a non-string entry, a
    non-owner-only file (explicit or default), an explicit missing path each exit 2 with a fixed message containing no
    path or MRN, before the preflight runs; a missing default file is ignored; the file is in the different-files check.
    On Windows (CI `windows-latest`), a file created normally fails the owner-only check and passes it after the
    README's documented `icacls` command; on POSIX the same holds for `chmod 600`.
12. `--report` has the `exclusions` object with the documented keys and counting rules; the console summary and header
    show the counts; no name or MRN appears in stdout, stderr or `--report` (asserted with SYNTHETIC_ values).
13. `--private-report` has the `valid_mrn` column, lists each excluded patient with its reason, and lists each
    excluded patient already in O3.
14. Full write run: `AriaSourceKey` rows of excluded patients are not counted as orphans and are counted under
    `already_in_o3`; dry and partial runs report it as null.
15. A non-`DwhReadError` exception in cohort selection exits 2 with the class name only (a test raises one whose
    message holds a SYNTHETIC_ name and asserts the name is not printed).
16. The parity script prints only counts by group and rule; its `--private-csv` is owner-only and has no MRN or name
    column; it issues only `SELECT` (tested with a mocked cursor).
17. `DWH_COLUMNS`, the generated fixture DDL (with the `VDT_USERNAME` type) and the preflight DWH column check include
    the four new `DimPatient` columns; the container seed gains a synthetic QA patient with a treated plan, and the
    container load test shows it is not loaded.
18. README documents `--exclusions` (the docs test passes), the file format and permission commands, and the new
    reasons; `.gitignore` lists `aria_exclusions.json`; the findings note is added with CRLF line endings intact.

## Failure handling
- Malformed rules JSON: preflight fails (exit 2), nothing read or written.
- Bad override file: exit 2 before the preflight, fixed message.
- NULL name, ID or type: the empty string; an empty first name fails S4 (placeholder).
- A classification error is a programming error: cohort selection fails and the run exits 2 (nothing written), class
  name only (decision 16).
- The DWH read fails: as today (`DwhReadError`, exit 2 at cohort selection).

## Delivery and validation
1. Merge after the user's confirmation only.
2. The user runs `scripts/patient_class_counts.py` and compares with the cleanup run's counts (kept locally); R11 and
   R12 differences are expected (decisions 6, 15), and whether `HstryUserName` ever holds the interface accounts is
   checked there. Rule or list changes go through the JSON.
3. The user runs `load-aria --dry-run --report ... --private-report ...`, reviews the excluded list (valid-MRN rows
   first), and puts misses into the local override file.
4. Then `validation_queries_r7.sql` and the first write load.

## Open questions
- The weak-term list (decision 5) is a first cut; the private-report review may move terms between lists.
