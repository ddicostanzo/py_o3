"""The run report of ``py-o3 load-aria`` (spec 2026-12-04-aria-load.md 4, 7.3, 7.6, 8).

``LoadReport`` holds counts and fixed labels only: per-table outcome counts, refusals by their fixed reason,
unmapped ``(map, label)`` counts (labels are on a map's allowed input list, else ``<other>``), the course-objective
counts, the unknown-site stereotactic count, the orphan counts and the exclusion counts (``exclusions``: patients the patient class
rules or the override file kept out, and how many of them are already in O3). Nothing in it is a DWH value: no MRN,
name, UID, Aria serial, course or plan id, target name or free text. MRNs appear only in the owner-only private report
(``write_private_report``), which also lists every entity skip with its Aria source key so it can be fixed by hand,
each excluded patient with its reason and each excluded patient already in O3.
"""
from __future__ import annotations

import csv
import dataclasses
import json
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, NamedTuple, TextIO

from aria_load.dwh_reader import OVERRIDE_RULE, ExcludedPatient, ExclusionSummary
from aria_load.o3_writer import TableCounts
from aria_load.rows import WRITTEN_TABLES

REPORT_SCHEMA_VERSION = 1
OBJECTIVE_SOURCES = ("intent", "schedule", "none")
PRIVATE_REPORT_HEADER = ("mrn", "reason", "table", "source_table", "source_key", "valid_mrn")
EXCLUDED_REASON = "excluded: {group} ({rule})"  # a rule excluded the patient
EXCLUDED_OVERRIDE_REASON = "excluded: override file"  # the override file excludes a patient the rules load
# the override file excludes a patient a rule excludes too: the rule is kept for the review
EXCLUDED_OVERRIDE_AND_RULE_REASON = "excluded: override file (rules: {group} ({rule}))"
# A cell starting with one of these is a formula in a spreadsheet; it gets a leading apostrophe (OWASP CSV injection)
_FORMULA_LEADS = ("=", "+", "-", "@", "\t", "\r")
EXCLUDED_IN_O3_REASON = "excluded patient already in O3"  # an excluded patient has AriaSourceKey rows (decision 14)


class RefusedPatient(NamedTuple):
    """A refused patient for the private report: the MRN (PHI) and the fixed refusal reason."""

    mrn: str
    reason: str


class SkippedEntity(NamedTuple):
    """An entity skip of a committed patient for the private report (#205).

    The MRN (PHI), the fixed skip reason, the O3 table and the Aria source table and key of the skipped row. The
    loader never deletes, so a skip repeats on every run until the row is fixed by hand.
    """

    mrn: str
    reason: str
    table: str
    source_table: str
    source_key: str


def _empty_tables() -> dict[str, TableCounts]:
    return {table: TableCounts() for table in WRITTEN_TABLES}


def _by_label(counts: dict[str, int]) -> str:
    return ", ".join(f"{label} {n}" for label, n in sorted(counts.items()))


@dataclass
class LoadReport:
    """Counts of one ``load-aria`` run.

    Attributes
    ----------
    mode : str
        ``write`` or ``dry-run``. In a dry run every written row counts under ``inserted`` (would-insert).
    full_run : bool
        True without ``--mrn-file``, ``--limit`` and ``--since``; orphans are counted only then.
    cohort_size : int
        Patients selected.
    unknown_mrns : int
        ``--mrn-file`` MRNs that match no cohort patient (counted, never echoed).
    patients_read, patients_committed, patients_refused : int
        Bundles read, patients committed (possibly with entity skips) and patients rolled back.
    internal_errors : int
        Patients refused with an ``internal error: <ClassName>`` reason (a subset of ``patients_refused``).
    database_errors : int
        Patients refused with a ``database error: <ClassName>`` reason (a subset of ``patients_refused``). The CLI
        exits 1 when at least one patient was read, none was committed and every refusal was an internal or a
        database error.
    tables : dict[str, TableCounts]
        Per written table: inserted, adopted, updated, unchanged, skipped, refused.
    refusals : dict[str, int]
        Refused patients by fixed reason.
    skips : dict[str, int]
        Entity skips of committed patients by fixed reason (``details type conflict``); each is listed in the
        private report.
    unmapped : dict[tuple[str, str], int]
        NULL outcomes of coded lookups by ``(map name, label)``; only committed patients.
    objectives : dict[str, int]
        Course objectives set by ``intent``, by ``schedule`` and left NULL (``none``); only committed patients.
    stereotactic_unknown_site : int
        Stereotactic plans whose site could not be resolved (category NULL); only committed patients.
    plan_classes, dose_category_paths, facility_sources : dict[str, int]
        Counts of the fixed ``RowFacts`` labels of committed rows.
    prescriptions_not_loaded : dict[str, int]
        Reached prescriptions that are not Approved, by status label (``Retired``, ``Draft``, ``ErrorOut``,
        ``Reviewed``, ``<null>``, ``<other>``); a policy filter, not a skip. Committed patients only; a dry run counts.
    prescriptions_several_courses : int
        Approved prescriptions tied to more than one loaded course (written once, in the earliest course); committed
        patients only; a dry run counts.
    prescriptions_no_longer_approved : dict[str, int]
        Prescriptions the loader loaded earlier that are no longer Approved, by status label (spec 6); write runs
        only, committed patients only. Each is listed in the private report; none is a skip.
    orphans : dict[str, int] | None
        Sidecar rows not seen in a full run, per table; None when not counted.
    exclusions : ExclusionSummary
        Counts of the patients the patient class rules and the override file kept out of the load (no MRN, no name);
        copied from the cohort. ``to_dict`` writes it as the ``exclusions`` object.
    already_in_o3 : dict[str, Any] | None
        ``{"patients": n, "rows": {table: n}}``: excluded patients that already have ``AriaSourceKey`` rows, counted
        with the orphans in a completed full write run (their rows are not orphans); None when not counted. Part of
        the ``exclusions`` object in ``to_dict``.
    aborted : str | None
        The fixed reason the run stopped early (exit 1), else None.
    """

    mode: str
    full_run: bool
    cohort_size: int
    unknown_mrns: int = 0
    patients_read: int = 0
    patients_committed: int = 0
    patients_refused: int = 0
    internal_errors: int = 0
    database_errors: int = 0
    tables: dict[str, TableCounts] = field(default_factory=_empty_tables)
    refusals: dict[str, int] = field(default_factory=dict)
    skips: dict[str, int] = field(default_factory=dict)
    unmapped: dict[tuple[str, str], int] = field(default_factory=dict)
    objectives: dict[str, int] = field(default_factory=lambda: dict.fromkeys(OBJECTIVE_SOURCES, 0))
    stereotactic_unknown_site: int = 0
    plan_classes: dict[str, int] = field(default_factory=dict)
    dose_category_paths: dict[str, int] = field(default_factory=dict)
    facility_sources: dict[str, int] = field(default_factory=dict)
    prescriptions_not_loaded: dict[str, int] = field(default_factory=dict)
    prescriptions_several_courses: int = 0
    prescriptions_no_longer_approved: dict[str, int] = field(default_factory=dict)
    orphans: dict[str, int] | None = None
    exclusions: ExclusionSummary = field(default_factory=ExclusionSummary.empty)
    already_in_o3: dict[str, Any] | None = None
    aborted: str | None = None

    def _exclusions_dict(self) -> dict[str, Any]:
        """The ``exclusions`` object: counts, the rules version and two flags; read field by field."""
        summary = self.exclusions
        already = None
        if self.already_in_o3 is not None:
            already = {"patients": self.already_in_o3["patients"],
                       "rows": dict(sorted(self.already_in_o3["rows"].items()))}
        return {
            "by_group": dict(summary.by_group),
            "by_rule": dict(summary.by_rule),
            "excluded_valid_mrn": dict(summary.excluded_valid_mrn),
            "overrides": dict(summary.overrides),
            "loaded_by_rule": dict(summary.loaded_by_rule),
            "rules_version": summary.rules_version,
            "override_file": bool(summary.override_file),
            "already_in_o3": already,
        }

    def to_dict(self) -> dict[str, Any]:
        """The report as a JSON-serializable dict (``--report``)."""
        return {
            "schema_version": REPORT_SCHEMA_VERSION,
            "mode": self.mode,
            "full_run": self.full_run,
            "cohort_size": self.cohort_size,
            "unknown_mrns": self.unknown_mrns,
            "internal_errors": self.internal_errors,
            "database_errors": self.database_errors,
            "patients": {"read": self.patients_read, "committed": self.patients_committed,
                         "refused": self.patients_refused},
            "tables": {table: dataclasses.asdict(counts) for table, counts in self.tables.items()},
            "refusals": dict(sorted(self.refusals.items())),
            "skips": dict(sorted(self.skips.items())),
            "unmapped": [{"map": name, "label": label, "count": n}
                         for (name, label), n in sorted(self.unmapped.items())],
            "objectives": dict(self.objectives),
            "stereotactic_unknown_site": self.stereotactic_unknown_site,
            "plan_classes": dict(sorted(self.plan_classes.items())),
            "dose_category_paths": dict(sorted(self.dose_category_paths.items())),
            "facility_sources": dict(sorted(self.facility_sources.items())),
            "orphans": None if self.orphans is None else dict(sorted(self.orphans.items())),
            "aborted": self.aborted,
            "prescriptions_not_loaded_by_status": dict(sorted(self.prescriptions_not_loaded.items())),
            "prescriptions_linked_from_several_courses": self.prescriptions_several_courses,
            "loaded_prescriptions_no_longer_approved": dict(sorted(self.prescriptions_no_longer_approved.items())),
            "exclusions": self._exclusions_dict(),
        }

    def summary_lines(self) -> list[str]:
        """The console summary: counts, fixed reasons, table and column names and allowed-input labels only."""
        would = " (would-insert)" if self.mode == "dry-run" else ""
        errors = "".join(f", {n} {kind} error{'' if n == 1 else 's'}"
                         for kind, n in (("internal", self.internal_errors), ("database", self.database_errors)) if n)
        lines = [f"Run {'aborted: ' + self.aborted if self.aborted else 'completed'} ({self.mode})",
                 f"patients: {self.patients_read} read of {self.cohort_size} selected, "
                 f"{self.patients_committed} committed, {self.patients_refused} refused{errors}"]
        if self.unknown_mrns:
            lines.append(f"MRNs from --mrn-file not in the cohort: {self.unknown_mrns}")
        lines.append(f"per table{would}: inserted / adopted / updated / unchanged / skipped / refused")
        for table in WRITTEN_TABLES:
            c = self.tables[table]
            lines.append(f"  {table}: {c.inserted} / {c.adopted} / {c.updated} / {c.unchanged} / "
                         f"{c.skipped} / {c.refused}")
        if self.refusals:
            lines.append("refusals by reason:")
            lines.extend(f"  {reason}: {n}" for reason, n in sorted(self.refusals.items()))
        if self.skips:
            lines.append("entity skips (left for a manual fix; listed in --private-report): "
                         + ", ".join(f"{reason}: {n}" for reason, n in sorted(self.skips.items())))
        if self.unmapped:
            lines.append("unmapped values (map, label):")
            lines.extend(f"  {name} {label}: {n}" for (name, label), n in sorted(self.unmapped.items()))
        if self.prescriptions_not_loaded:
            lines.append("prescriptions not loaded by status: " + _by_label(self.prescriptions_not_loaded))
        if self.prescriptions_several_courses:
            lines.append(f"prescriptions linked from several courses: {self.prescriptions_several_courses}")
        if self.prescriptions_no_longer_approved:
            lines.append("loaded prescriptions no longer approved (listed in --private-report): "
                         + _by_label(self.prescriptions_no_longer_approved))
        lines.append("excluded patients by group: " + _by_label(self.exclusions.by_group))
        lines.append("exclusion overrides: " + _by_label(self.exclusions.overrides))
        lines.append("loaded patients by rule: "
                     + ", ".join(f"{k} {v}" for k, v in self.exclusions.loaded_by_rule.items()))
        lines.append("course objectives: " + ", ".join(f"{k} {self.objectives.get(k, 0)}" for k in OBJECTIVE_SOURCES))
        lines.append(f"stereotactic plans with an unknown site: {self.stereotactic_unknown_site}")
        if self.orphans is not None:
            lines.append("orphans (sidecar rows not seen in this full run; never deleted):")
            lines.extend(f"  {table}: {n}" for table, n in sorted(self.orphans.items()))
        elif not self.full_run:
            lines.append("orphans: not counted (partial run)")
        elif self.mode == "dry-run":
            lines.append("orphans: not counted (dry run)")
        else:
            lines.append("orphans: not counted (run did not complete)")
        return lines


def write_report(path: str | Path, report: LoadReport) -> None:
    """Write the JSON report (counts and labels only) with LF line endings.

    Parameters
    ----------
    path : str or Path
        The ``--report`` file; its folder must exist.
    report : LoadReport
        The run report.
    """
    with open(path, "w", encoding="utf-8", newline="\n") as handle:
        json.dump(report.to_dict(), handle, indent=2, sort_keys=True)
        handle.write("\n")


def _cell(value: Any) -> str:
    """A private-report cell as text (``None`` is empty, as ``csv`` writes it), with a leading apostrophe when it
    would start a spreadsheet formula."""
    text = "" if value is None else str(value)
    return "'" + text if text.startswith(_FORMULA_LEADS) else text


def _excluded_row(patient: ExcludedPatient, reason: str) -> list[str]:
    return [patient.mrn, reason, "", "", "", "yes" if patient.valid_mrn else "no"]


def _excluded_reason(patient: ExcludedPatient) -> str:
    if patient.rule != OVERRIDE_RULE:
        return EXCLUDED_REASON.format(group=patient.group, rule=patient.rule)
    if patient.rules_rule is None:
        return EXCLUDED_OVERRIDE_REASON
    return EXCLUDED_OVERRIDE_AND_RULE_REASON.format(group=patient.group, rule=patient.rules_rule)


def write_private_report(handle: TextIO, refused: Iterable[RefusedPatient],
                         skipped: Iterable[SkippedEntity] = (),
                         no_longer_approved: Iterable[SkippedEntity] = (),
                         excluded: Iterable[ExcludedPatient] = (),
                         already_in_o3: Iterable[ExcludedPatient] = ()) -> None:
    """Write the refused patients, skipped entities, prescriptions no longer approved and excluded patients as CSV.

    A refused patient's row carries the MRN and the fixed reason, with ``table``, ``source_table``,
    ``source_key`` and ``valid_mrn`` empty. A skipped entity's row carries the first five columns, and so does a
    prescription that left Approved after a load (Prescription and Phase spec 6; the reason is ``prescription no
    longer approved``); ``valid_mrn`` is empty. An excluded patient's row carries the MRN, the reason
    (``excluded: <group> (<rule>)``; ``excluded: override file`` when the override file excludes a patient the rules
    load; ``excluded: override file (rules: <group> (<rule>))`` when a rule excludes it too), empty table columns and
    ``valid_mrn`` ``yes`` or ``no`` (a review aid: a valid-shaped MRN a rule excluded is worth a look). An excluded
    patient that already has rows in O3 gets a second row, ``excluded patient already in O3``. A cell that starts with
    ``=``, ``+``, ``-``, ``@``, a tab or a carriage return gets a leading apostrophe, so a spreadsheet does not run it
    as a formula.

    Parameters
    ----------
    handle : TextIO
        A handle from ``dicom_ingest.private_output.open_private``, opened with ``truncate=False``.
    refused : Iterable[RefusedPatient]
        The refused patients in processing order.
    skipped : Iterable[SkippedEntity], optional
        The entity skips of committed patients in processing order.
    no_longer_approved : Iterable[SkippedEntity], optional
        The loaded prescriptions that are no longer Approved, of committed patients, in processing order.
    excluded : Iterable[ExcludedPatient], optional
        The patients the rules or the override file left out (``Cohort.excluded``).
    already_in_o3 : Iterable[ExcludedPatient], optional
        The excluded patients that already have ``AriaSourceKey`` rows (``RunResult.excluded_in_o3``).
    """
    handle.truncate(0)
    csv_writer = csv.writer(handle, lineterminator="\n")

    def write(row: Iterable[Any]) -> None:
        csv_writer.writerow([_cell(value) for value in row])

    write(PRIVATE_REPORT_HEADER)
    for patient in refused:
        write([patient.mrn, patient.reason, "", "", "", ""])
    for entity in (*skipped, *no_longer_approved):
        write([*entity, ""])
    for excluded_patient in excluded:
        write(_excluded_row(excluded_patient, _excluded_reason(excluded_patient)))
    for excluded_patient in already_in_o3:
        write(_excluded_row(excluded_patient, EXCLUDED_IN_O3_REASON))


if __name__ == "__main__":
    pass
