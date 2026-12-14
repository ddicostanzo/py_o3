"""Run orchestration of ``py-o3 load-aria``: read the cohort's bundles, build rows, write, count (spec
2026-12-04-aria-load.md 4, 7.3, 7.5, 7.6, 8).

``run_load`` takes a reader (``DwhReader``) and a writer (``O3Writer`` or ``DryRunWriter``), runs every patient
through ``build_bundle`` and ``write_patient``, and returns a ``RunResult``: the ``LoadReport`` plus the refused
patients (MRN and reason) for the private report. A patient whose prescription source rows are not unique is refused
as ``ambiguous source row`` (``rules.AmbiguousSourceRow``, caught before the generic handler). A refusal is counted,
not a failure; refusals with an ``internal error: ...`` reason are also counted in ``report.internal_errors``, those
with a ``database error: ...`` reason in ``report.database_errors``. A lost O3 connection, a failed DWH read, an
unexpected error outside the read (fact aggregation, the progress ``emit``) or an interrupt stops the run
(``report.aborted``) after the counts so far. The CLI also exits 1 when at least one patient was read, none was
committed and every refusal was an internal or a database error.

PHI: nothing here logs or prints a value. Only the exception *class name* of an unexpected error is kept (a
``ValueError`` message can carry a value, a pyodbc message carries data). Facts and unmapped labels of a patient
enter the report only when the writer committed it; that includes the bundle-level prescription facts (status
counts, several-courses count) and the spec 6 prescriptions that left Approved. The orphan count (7.6) reads the
``AriaSourceKey`` table and never writes or deletes.
"""
from __future__ import annotations

import contextlib
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from aria_load.dwh_reader import Cohort, DwhReadError, ExcludedPatient, ExclusionSummary
from aria_load.maps import AriaMaps
from aria_load.models import PatientBundle
from aria_load.o3_writer import (
    PRESCRIPTION_SOURCE_TABLE,
    REFUSAL_DATABASE,
    SIDECAR_TABLE,
    O3ConnectionLost,
    PatientResult,
    TableCounts,
)
from aria_load.report import LoadReport, RefusedPatient, SkippedEntity
from aria_load.rows import (
    PLAN,
    PRESCRIPTION,
    WRITTEN_TABLES,
    BuiltBundle,
    O3Row,
    RowRef,
    RowSchema,
    build_bundle,
    missing_required_values,
)
from aria_load.rules import AmbiguousSourceRow

PROGRESS_EVERY = 500
REFUSAL_INTERNAL = "internal error: {error_class}"
REFUSAL_AMBIGUOUS_SOURCE = "ambiguous source row"  # a prescription or anatomy source row is not unique (spec 3.1)
NO_LONGER_APPROVED_REASON = "prescription no longer approved"  # spec 6: private report only, not an entity skip
_INTERNAL_PREFIX = REFUSAL_INTERNAL.split("{", 1)[0]
_DATABASE_PREFIX = REFUSAL_DATABASE.split("{", 1)[0]
ABORT_INTERRUPTED = "interrupted"
ABORT_READ = "DWH read failed ({error_class})"
ABORT_INTERNAL = "run failed ({error_class})"
ABORT_ORPHANS = "orphan count failed ({error_class})"
ABORT_O3 = "O3 connection lost ({error_class})"
_FETCH = 10_000


class DryRunWriter:
    """A writer that never touches a database: every row of a sound patient counts as would-insert.

    It applies the required-value check of spec 7.2 like the real writer: a patient with a NOT NULL column that
    would be NULL is refused (``required value missing: <Table>.<Column>``) and adds one ``refused`` to that table.
    A skip row (``O3Row.skip_reason``) and every row below a skipped row count as ``skipped`` (never inserted) and are
    reported in ``skips`` and ``skipped_keys`` like the real writer's; a skip row needs no required values.

    Parameters
    ----------
    schema : RowSchema
        The column names and nullability of the written tables.

    Attributes
    ----------
    counts : dict[str, TableCounts]
        Per written table, ``inserted`` holds the would-insert count.
    """

    def __init__(self, schema: RowSchema) -> None:
        self._schema = schema
        self.counts: dict[str, TableCounts] = {table: TableCounts() for table in WRITTEN_TABLES}

    def write_patient(self, rows: Iterable[O3Row], unapproved: Iterable[tuple[str, int]] = ()) -> PatientResult:
        """Check one patient's rows and count them as would-insert.

        Parameters
        ----------
        rows : Iterable[O3Row]
            The patient's rows from ``build_bundle``.
        unapproved : Iterable[tuple[str, int]], optional
            Accepted for the writer interface and ignored: a dry run reads no O3, so it cannot know which
            unapproved prescriptions were loaded earlier (spec 6).

        Returns
        -------
        PatientResult
            Committed (everything not skipped would be inserted) or refused for a missing required value.

        Raises
        ------
        ValueError
            A row's parent is not an earlier row of the bundle (a programming error, as ``O3Writer``); nothing of the
            patient is counted.
        """
        rows = tuple(rows)
        for row in rows:
            missing = missing_required_values(row, self._schema)
            if missing:
                self.counts[row.table].refused += 1
                return PatientResult(False, f"required value missing: {row.table}.{missing[0]}", row.table, ())
        skipped: dict[RowRef, str] = {}
        known: set[RowRef] = set()
        outcomes: list[tuple[O3Row, str | None]] = []
        for row in rows:  # every row is checked before anything is counted
            reason = row.skip_reason or next((skipped[p] for _, p in row.parents if p in skipped), None)
            if reason is None:
                if any(parent not in known for _, parent in row.parents):  # as O3Writer: a programming error
                    raise ValueError("a row's parent is not an earlier row of the bundle")
                known.add(row.ref)
            else:
                skipped[row.ref] = reason
            outcomes.append((row, reason))
        skips: list[tuple[str, str]] = []
        skipped_keys: list[tuple[str, str, str]] = []
        for row, reason in outcomes:
            if reason is None:
                self.counts[row.table].inserted += 1
                continue
            skips.append((row.table, reason))
            skipped_keys.append((row.table, row.source_table, row.source_key))
            self.counts[row.table].skipped += 1
        return PatientResult(True, None, None, tuple(skips), tuple(skipped_keys))


@dataclass
class RunResult:
    """The outcome of ``run_load``.

    Attributes
    ----------
    report : LoadReport
        Counts and labels only.
    refused : list[RefusedPatient]
        Refused patients with MRN (PHI), for the owner-only private report only.
    skipped : list[SkippedEntity]
        Entity skips of committed patients with MRN (PHI) and Aria source key, for the private report only.
    no_longer_approved : list[SkippedEntity]
        Loaded prescriptions that are no longer Approved (spec 6) of committed patients, with MRN (PHI) and Aria
        source key, for the private report only. Not entity skips: they are not in ``skipped`` or ``report.skips``.
    excluded : list[ExcludedPatient]
        The patients the rules or the override file left out (``cohort.excluded``), with MRN (PHI), for the private
        report only.
    excluded_in_o3 : list[ExcludedPatient]
        The members of ``excluded`` that already have ``AriaSourceKey`` rows (decision 14), in ``excluded`` order;
        empty unless the orphan count ran (full write run that completed). For the private report only.
    """

    report: LoadReport
    refused: list[RefusedPatient] = field(default_factory=list)
    skipped: list[SkippedEntity] = field(default_factory=list)
    no_longer_approved: list[SkippedEntity] = field(default_factory=list)
    excluded: list[ExcludedPatient] = field(default_factory=list)
    excluded_in_o3: list[ExcludedPatient] = field(default_factory=list)


@dataclass(frozen=True)
class AlreadyInO3:
    """Excluded patients that already have ``AriaSourceKey`` rows (spec decision 14).

    Attributes
    ----------
    patients : int
        Distinct excluded patients with at least one such row.
    rows : dict[str, int]
        Those rows per O3 table; every written table is present (0 when none).
    patient_keys : frozenset[str]
        Their ``PatientSourceKey`` values (``str(ctrPatientSer)``). Not in ``repr``.
    """

    patients: int
    rows: dict[str, int]
    patient_keys: frozenset[str] = field(repr=False)

    def as_report(self) -> dict[str, Any]:
        """The ``already_in_o3`` object of the report: counts only."""
        return {"patients": self.patients, "rows": dict(self.rows)}


def count_orphans(connection: Any, run_start: datetime, refused_patients: set[str],
                  skipped_entities: set[tuple[str, str, str]],
                  excluded_patients: set[str]) -> tuple[dict[str, int], AlreadyInO3]:
    """Count the sidecar rows not seen in this run, per O3 table (spec 7.6). Reads only; never deletes.

    A sidecar row is an orphan when its ``LastSeenAt`` is before ``run_start``, its ``PatientSourceKey`` was not
    refused in this run, and its ``(O3Table, SourceTable, SourceKey)`` is not a row the run skipped (a skipped details
    row keeps its old ``LastSeenAt``). Only the skipped row is excluded: other stale rows of the same table and patient
    still count. A row of an excluded patient (``PatientSourceKey`` in ``excluded_patients``) is never an orphan: the
    loader leaves it as it is and counts it as already in O3 (patients and rows per table).

    Parameters
    ----------
    connection : Any
        The O3 DB-API connection.
    run_start : datetime
        The naive UTC run start read at preflight.
    refused_patients : set[str]
        ``PatientSourceKey`` of every patient refused in this run.
    skipped_entities : set[tuple[str, str, str]]
        ``(O3Table, SourceTable, SourceKey)`` of every row skipped in this run.
    excluded_patients : set[str]
        ``str(ctrPatientSer)`` of every patient the rules or the override file excluded (the ``PatientSourceKey``
        form).

    Returns
    -------
    tuple[dict[str, int], AlreadyInO3]
        Orphans per table (every written table is present, 0 when none), and the excluded patients already in O3.
    """
    counts = dict.fromkeys(WRITTEN_TABLES, 0)
    in_o3_rows = dict.fromkeys(WRITTEN_TABLES, 0)
    in_o3_keys: set[str] = set()
    cursor = connection.cursor()
    try:
        cursor.execute(f"SELECT O3Table, PatientSourceKey, SourceTable, SourceKey FROM {SIDECAR_TABLE} "
                       "WHERE LastSeenAt < ?", run_start)
        while True:
            batch = cursor.fetchmany(_FETCH)
            if not batch:
                break
            for table, patient_key, source_table, source_key in batch:
                if patient_key in excluded_patients:  # left as it is: not an orphan, counted as already in O3
                    in_o3_keys.add(patient_key)
                    in_o3_rows[table] = in_o3_rows.get(table, 0) + 1
                    continue
                if patient_key in refused_patients or (table, source_table, source_key) in skipped_entities:
                    continue
                counts[table] = counts.get(table, 0) + 1
    finally:
        with contextlib.suppress(Exception):
            cursor.close()
        with contextlib.suppress(Exception):
            connection.rollback()  # ends the read transaction
    return counts, AlreadyInO3(len(in_o3_keys), in_o3_rows, frozenset(in_o3_keys))


def _bump(counter: dict[str, int], key: str | None) -> None:
    if key is not None:
        counter[key] = counter.get(key, 0) + 1


def _add_bundle_facts(report: LoadReport, built: BuiltBundle) -> None:
    """Add the bundle-level prescription facts of a committed (or dry-run) patient (spec 8)."""
    for label, n in built.status_counts:
        report.prescriptions_not_loaded[label] = report.prescriptions_not_loaded.get(label, 0) + n
    report.prescriptions_several_courses += built.several_courses


def _add_facts(report: LoadReport, rows: Iterable[O3Row]) -> None:
    """Add the report facts and unmapped counts of a committed patient's rows."""
    for row in rows:
        if row.skip_reason is not None:  # a skip row carries no facts or unmapped counts
            continue
        for name, label, n in row.unmapped:
            report.unmapped[(name, label)] = report.unmapped.get((name, label), 0) + n
        facts = row.facts
        if facts.objective_source is not None:
            _bump(report.objectives, facts.objective_source)
        _bump(report.facility_sources, facts.facility_source)
        if row.table == PLAN:  # the details and target dose rows repeat the plan's class
            _bump(report.plan_classes, facts.plan_class)
            _bump(report.dose_category_paths, facts.dose_category_path)
        if facts.site_unknown:
            report.stereotactic_unknown_site += 1


def run_load(
    reader: Any,
    writer: Any,
    maps: AriaMaps,
    schema: RowSchema,
    cohort: Cohort,
    *,
    dry_run: bool,
    full_run: bool,
    run_start: datetime,
    patids: str = "Aria",
    orphan_connection: Any | None = None,
    emit: Callable[[str], None] | None = None,
    progress_every: int = PROGRESS_EVERY,
    build_rows: Callable[..., BuiltBundle | tuple[O3Row, ...]] = build_bundle,
) -> RunResult:
    """Run every cohort patient through the row builders and the writer, and count.

    Parameters
    ----------
    reader : DwhReader
        Provides ``read_bundles(ids)``.
    writer : O3Writer or DryRunWriter
        Provides ``write_patient(rows, unapproved)`` and ``counts``.
    maps : AriaMaps
        The coded maps.
    schema : RowSchema
        The column resolver for the row builders.
    cohort : Cohort
        The selected patients, the unknown-MRN count and the exclusions. ``cohort.exclusion_summary`` is copied into
        ``report.exclusions``; ``cohort.excluded`` goes to ``RunResult.excluded``. Excluded patients are never read or
        written; in a completed full write run their ``AriaSourceKey`` rows are counted as already in O3, not as
        orphans.
    dry_run : bool
        Report mode only; the writer decides what is written.
    full_run : bool
        True without ``--mrn-file``, ``--limit`` and ``--since``: orphans are counted after a completed run.
    run_start : datetime
        The naive UTC run start read at preflight.
    patids : str, default "Aria"
        The ``Patient.PatIDS`` value.
    orphan_connection : Any, optional
        The O3 connection used for the orphan count; None skips it (always None in a dry run).
    emit : Callable[[str], None], optional
        Receives the progress lines (counts only).
    progress_every : int, default 500
        Patients between progress lines.
    build_rows : Callable, optional
        The builder; ``build_bundle`` unless a test replaces it. It may return a ``BuiltBundle`` or just the rows.

    Returns
    -------
    RunResult
        The report and the refused patients. ``report.aborted`` is set when the run stopped early (the caller
        exits 1); the counts so far are still complete. The caller also exits 1 when at least one patient was read,
        none was committed and ``report.internal_errors + report.database_errors`` equals ``report.patients_read``.
    """
    summary = cohort.exclusion_summary  # read field by field: never dataclasses.asdict(cohort) (it would carry MRNs)
    report = LoadReport(mode="dry-run" if dry_run else "write", full_run=full_run,
                        cohort_size=len(cohort.dim_patient_ids), unknown_mrns=cohort.unknown_mrn_count,
                        exclusions=ExclusionSummary(
                            by_group=dict(summary.by_group), by_rule=dict(summary.by_rule),
                            excluded_valid_mrn=dict(summary.excluded_valid_mrn), overrides=dict(summary.overrides),
                            rules_version=summary.rules_version, override_file=summary.override_file,
                            loaded_by_rule=dict(summary.loaded_by_rule)))
    excluded = list(cohort.excluded)
    excluded_in_o3: list[ExcludedPatient] = []
    refused: list[RefusedPatient] = []
    skipped: list[SkippedEntity] = []
    no_longer_approved: list[SkippedEntity] = []
    refused_patients: set[str] = set()
    read_patients: set[str] = set()  # PatientSourceKey of every patient read: never counted as excluded
    skipped_entities: set[tuple[str, str, str]] = set()

    def refuse(bundle: PatientBundle, reason: str) -> None:
        report.patients_refused += 1
        report.refusals[reason] = report.refusals.get(reason, 0) + 1
        refused.append(RefusedPatient(bundle.patient.patient_id, reason))
        refused_patients.add(str(bundle.patient.ctr_patient_ser))
        if reason.startswith(_INTERNAL_PREFIX):
            report.internal_errors += 1
        elif reason.startswith(_DATABASE_PREFIX):
            report.database_errors += 1

    in_reader = True  # False while this loop's own code runs: an error there is not a DWH read failure
    try:
        for bundle in reader.read_bundles(cohort.dim_patient_ids):
            in_reader = False
            report.patients_read += 1
            read_patients.add(str(bundle.patient.ctr_patient_ser))
            try:
                built = build_rows(bundle, maps, schema, patids=patids)
                if not isinstance(built, BuiltBundle):
                    built = BuiltBundle(tuple(built))
                result = writer.write_patient(built.rows, unapproved=built.unapproved)
            except (O3ConnectionLost, KeyboardInterrupt):
                raise
            except AmbiguousSourceRow:  # before the generic handler: a ValueError subclass with a fixed message
                refuse(bundle, REFUSAL_AMBIGUOUS_SOURCE)
            except Exception as exc:  # noqa: BLE001 - class name only: the message can carry a value
                refuse(bundle, REFUSAL_INTERNAL.format(error_class=type(exc).__name__))
            else:
                if result.committed:
                    report.patients_committed += 1
                    _add_facts(report, built.rows)
                    _add_bundle_facts(report, built)
                    for label, source_key in result.no_longer_approved:
                        report.prescriptions_no_longer_approved[label] = (
                            report.prescriptions_no_longer_approved.get(label, 0) + 1)
                        no_longer_approved.append(SkippedEntity(
                            bundle.patient.patient_id, NO_LONGER_APPROVED_REASON, PRESCRIPTION,
                            PRESCRIPTION_SOURCE_TABLE, source_key))
                    skipped_entities.update(result.skipped_keys)
                    skipped_entities.update(built.covered_keys)   # #232: not orphans, and not skips either
                    for (_, reason), (table, source_table, source_key) in zip(result.skips, result.skipped_keys, strict=True):
                        report.skips[reason] = report.skips.get(reason, 0) + 1
                        skipped.append(SkippedEntity(bundle.patient.patient_id, reason, table, source_table,
                                                     source_key))
                else:
                    refuse(bundle, result.reason or "refused")
            if emit is not None and progress_every > 0 and report.patients_read % progress_every == 0:
                emit(f"progress: {report.patients_read}/{report.cohort_size} patients, "
                     f"{report.patients_committed} committed, {report.patients_refused} refused")
            in_reader = True
    except O3ConnectionLost as exc:
        report.aborted = ABORT_O3.format(error_class=exc.error_class)
    except KeyboardInterrupt:
        report.aborted = ABORT_INTERRUPTED
    except DwhReadError as exc:
        report.aborted = str(exc)  # the fixed query name and the exception class name only
    except Exception as exc:  # noqa: BLE001 - class name only
        label = ABORT_READ if in_reader else ABORT_INTERNAL  # reader and bundle assembly vs facts and emit
        report.aborted = label.format(error_class=type(exc).__name__)

    report.tables = {table: writer.counts[table] for table in WRITTEN_TABLES}
    if report.aborted is None and full_run and orphan_connection is not None:
        try:
            # A loaded patient that shares a ctrPatientSer with an excluded one keeps its orphan count
            report.orphans, in_o3 = count_orphans(orphan_connection, run_start, refused_patients, skipped_entities,
                                                  {p.ctr_patient_ser for p in excluded} - read_patients)
            report.already_in_o3 = in_o3.as_report()
            excluded_in_o3 = [p for p in excluded if p.ctr_patient_ser in in_o3.patient_keys]
        except KeyboardInterrupt:
            report.aborted = ABORT_INTERRUPTED  # the reports are still written
        except Exception as exc:  # noqa: BLE001 - class name only
            report.aborted = ABORT_ORPHANS.format(error_class=type(exc).__name__)
    return RunResult(report, refused, skipped, no_longer_approved, excluded, excluded_in_o3)


if __name__ == "__main__":
    pass
