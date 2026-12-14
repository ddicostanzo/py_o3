"""Reads the Aria DWH into per-patient bundles (spec 2026-12-04-aria-load.md, 3, 4, 7.3, 8).

``DwhReader`` takes a pyodbc-style connection (anything with ``cursor()`` returning a DB-API cursor). It selects the
cohort first (ordered ``DimPatientID`` values), then reads everything else set-based in chunks of patients that keep
every statement under 2,100 parameters, groups the rows by patient in memory and yields ``models.PatientBundle``
objects. All SQL text is in ``queries``; every value goes in as a ``?`` parameter.

Cohort selection also classifies each patient (``patient_class.classify``) and applies the local override file, so
only ``real`` patients (or those the file includes) are returned (spec 2026-12-11-aria-load-test-patients.md).

PHI: this module never logs. Names are read for the classifier and dropped; they are never stored or returned. MRNs
are sent as parameters, and the only place this module keeps them is ``Cohort.excluded``, the excluded patients for
the private report (``repr=False``, so no repr or traceback shows them); the unknown MRNs of an ``--mrn-file`` are
counted, never kept. A driver error is replaced by ``DwhReadError`` carrying the fixed query name and the exception
class name only, because a driver message can quote a bound value.
"""
from __future__ import annotations

from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from aria_load import patient_class, queries
from aria_load.models import (
    BillingDay,
    BrachyRecord,
    CourseRecord,
    PatientBundle,
    PatientRecord,
    PlanRecord,
    PrescriptionAnatomyRecord,
    PrescriptionRecord,
    TreatmentRecord,
)

if TYPE_CHECKING:  # exclusions imports normalize_mrns from this module; a runtime import would be a cycle
    from aria_load.exclusions import Exclusions

MAX_PARAMETERS = queries.MAX_PARAMETERS
DEFAULT_CHUNK_SIZE = 1000
MAX_CHUNK_SIZE = 2000  # leaves room under 2,100 for the few extra parameters of a statement
SINCE_OVERLAP = timedelta(days=7)


class DwhReadError(RuntimeError):
    """A DWH query failed. The message holds the fixed query name and the exception class name, never a value."""


OVERRIDE_RULE = "override"  # ``ExcludedPatient.rule`` of a patient the override file excludes
OVERRIDE_KEYS = ("exclude", "include", "include_unneeded", "not_in_cohort")
# ``ExclusionSummary.loaded_by_rule`` keys: the two rules that load a patient, then the file's lifted exclusions
LOADED_KEYS = (patient_class.RULE_R4, patient_class.RULE_R11, "include")
_SUMMARY_GROUPS = (patient_class.GROUP_QA, patient_class.GROUP_ARCHIVED, patient_class.GROUP_UNSURE)


@dataclass(frozen=True)
class ExcludedPatient:
    """A cohort patient left out of the load: by the rules, or by the override file.

    PHI: ``mrn`` is a patient identifier. It is left out of ``repr``; the entry exists for the private report only.
    Names are never kept.

    Attributes
    ----------
    mrn : str
        ``PatientId``, stripped.
    ctr_patient_ser : str
        ``ctrPatientSer`` as text (the ``PatientSourceKey`` of the patient in O3).
    group : str
        The group the rules gave (``qa``, ``archived``, ``unsure``, or ``real`` for a real patient the file excludes).
    rule : str
        The rule that excluded the patient (``R0`` ... ``R15``, ``unsure``), or ``"override"`` when the override
        file excludes the patient (also when the rules exclude it too; ``group`` then still holds the rules' group).
    valid_mrn : bool
        Whether ``PatientId`` has the valid-MRN shape (the review aid for the private report).
    rules_rule : str | None
        With ``rule == "override"``: the rule that excludes the patient as well, or ``None`` when the rules load it.
        ``None`` for a rule exclusion.
    """

    mrn: str = field(repr=False)
    ctr_patient_ser: str
    group: str
    rule: str
    valid_mrn: bool
    rules_rule: str | None = None


@dataclass(frozen=True)
class ExclusionSummary:
    """Counts of what the classifier and the override file kept out. No MRN and no name.

    Every count covers all rows the SQL cohort query returned (after the ``--mrn-file`` and ``--since`` restriction,
    before the ``--limit`` slice). ``by_group``, ``by_rule`` and ``excluded_valid_mrn`` count the rules' exclusions of
    patients the file does not include (also when the file excludes them too).

    Attributes
    ----------
    by_group : dict[str, int]
        ``qa``, ``archived``, ``unsure`` (always all three keys).
    by_rule : dict[str, int]
        One key per ``patient_class.EXCLUDING_RULE_LABELS`` entry.
    excluded_valid_mrn : dict[str, int]
        The same keys: the excluded patients whose ID is a valid MRN, by rule.
    overrides : dict[str, int]
        ``exclude`` (file exclusions of patients the rules load), ``include`` (rule exclusions the file lifted),
        ``include_unneeded`` (file includes of patients the rules load) and ``not_in_cohort`` (file MRNs that match
        no row).
    rules_version : str
        The version of the rules file (``PatientClassRules.rules_version``).
    override_file : bool
        Whether an override file was read (never its path).
    loaded_by_rule : dict[str, int]
        The patients kept for loading, by how: ``R4``, ``R11`` (the rule that made them real, also when the file
        includes them too) and ``include`` (rule exclusions the file lifted). File exclusions are not counted. A
        review aid for R11, whose "clinical activity" test is approximated (every cohort patient has a treated plan).
    """

    by_group: dict[str, int]
    by_rule: dict[str, int]
    excluded_valid_mrn: dict[str, int]
    overrides: dict[str, int]
    rules_version: str
    override_file: bool
    loaded_by_rule: dict[str, int] = field(default_factory=lambda: dict.fromkeys(LOADED_KEYS, 0))

    @classmethod
    def empty(cls, rules_version: str = "", override_file: bool = False) -> ExclusionSummary:
        """A summary with every count zero."""
        return cls(
            by_group=dict.fromkeys(_SUMMARY_GROUPS, 0),
            by_rule=dict.fromkeys(patient_class.EXCLUDING_RULE_LABELS, 0),
            excluded_valid_mrn=dict.fromkeys(patient_class.EXCLUDING_RULE_LABELS, 0),
            overrides=dict.fromkeys(OVERRIDE_KEYS, 0),
            rules_version=rules_version,
            override_file=override_file,
        )


@dataclass(frozen=True)
class Cohort:
    """The selected patients.

    Attributes
    ----------
    dim_patient_ids : tuple[int, ...]
        ``DimPatientID`` of each selected (loaded) patient, ascending.
    unknown_mrn_count : int
        With ``--mrn-file``: the number of distinct requested MRNs that match no cohort patient (requested MRNs minus
        the distinct ``PatientId`` values the query returned, so one MRN on two cohort rows counts once). The match
        itself is the SQL ``IN`` under the DWH collation. The MRNs themselves are never kept. Zero without an MRN
        list. A requested patient the rules exclude is found, not unknown.
    excluded : tuple[ExcludedPatient, ...]
        The patients left out, ascending by ``DimPatientID``. It holds MRNs, which are PHI, for the private report
        only; it is ``repr=False`` so no repr, log line or traceback shows them. Names are not kept.
    exclusion_summary : ExclusionSummary
        The counts of the exclusions and overrides (no MRN, no name).
    """

    dim_patient_ids: tuple[int, ...]
    unknown_mrn_count: int = 0
    excluded: tuple[ExcludedPatient, ...] = field(default=(), repr=False)
    exclusion_summary: ExclusionSummary = field(default_factory=ExclusionSummary.empty)


@dataclass(frozen=True)
class _Machine:
    machine_id: str | None
    hospital_name: str | None


def override_key(value: str | None) -> str:
    """The key that matches an override-file MRN with a cohort ``PatientId``: NFC-normalized, trimmed, case-folded.

    Both sides go through this one function, so an MRN typed in a decomposed form still matches.

    Parameters
    ----------
    value : str | None
        An override-file MRN or a cohort ``PatientId``; ``None`` is the empty string.

    Returns
    -------
    str
        The match key.
    """
    return patient_class.normalize_text(value).casefold()


def normalize_mrns(mrns: Iterable[str]) -> list[str]:
    """The distinct, non-blank MRNs of a list, stripped, in first-seen order (case-insensitive distinct).

    Parameters
    ----------
    mrns : Iterable[str]
        MRNs as read from the ``--mrn-file``.

    Returns
    -------
    list[str]
        Stripped values without blanks or case-insensitive duplicates.
    """
    seen: set[str] = set()
    out: list[str] = []
    for raw in mrns:
        value = raw.strip()
        key = value.casefold()
        if value and key not in seen:
            seen.add(key)
            out.append(value)
    return out


def since_cutoff(since: date | datetime) -> datetime:
    """The lower bound of a ``--since`` window: midnight of ``since`` minus the 7-day overlap.

    Parameters
    ----------
    since : date or datetime
        The ``--since`` date.

    Returns
    -------
    datetime
        ``since`` at 00:00 minus 7 days.
    """
    day = since.date() if isinstance(since, datetime) else since
    return datetime.combine(day, time.min) - SINCE_OVERLAP


def _chunks(items: Sequence[Any], size: int) -> Iterator[Sequence[Any]]:
    for start in range(0, len(items), size):
        yield items[start:start + size]


def _text(value: Any) -> str | None:
    """A text column: None for NULL and for blank-only text; other text unchanged."""
    if value is None:
        return None
    text = str(value)
    return text if text.strip() else None


def _name(value: Any) -> str | None:
    """A classifier input column as text; None stays None."""
    return None if value is None else str(value)


def _int(value: Any) -> int | None:
    return None if value is None else int(value)


def _role(value: Any) -> int | None:
    """An enum column as an int whether the driver returns a number or text; None when NULL or not a whole number.

    Non-finite text (``Infinity``, ``NaN``, ``sNaN``) and a number of more than 18 integer digits (a huge exponent
    would exhaust memory in ``int()``) are None too: they affect that row, never the run.
    """
    if value is None:
        return None
    try:
        number = Decimal(str(value).strip())
        if not number.is_finite() or number.adjusted() >= 18:
            return None
        return int(number) if number == number.to_integral_value() else None
    except ArithmeticError:  # decimal.InvalidOperation is one
        return None


def _decimal(value: Any) -> Decimal | None:
    if value is None:
        return None
    if isinstance(value, Decimal):
        return value
    return Decimal(repr(value)) if isinstance(value, float) else Decimal(value)


class DwhReader:
    """Reads the cohort and the per-patient bundles from the Aria DWH.

    The connection is not closed or managed here; a cursor is opened and closed per statement.

    Parameters
    ----------
    connection : pyodbc.Connection
        An open connection to the Aria DWH (anything with ``cursor()``).
    chunk_size : int, default 1000
        Patients per chunk (and MRNs per lookup statement). Between 1 and 2,000 so every statement stays under
        2,100 parameters.

    Raises
    ------
    ValueError
        If ``chunk_size`` is out of range.
    """

    def __init__(self, connection: Any, chunk_size: int = DEFAULT_CHUNK_SIZE):
        if not 1 <= chunk_size <= MAX_CHUNK_SIZE:
            raise ValueError(f"chunk_size must be between 1 and {MAX_CHUNK_SIZE}")
        self._connection = connection
        self._chunk_size = chunk_size
        self._machines: dict[int, _Machine] = {}

    # ------------------------------------------------------------------------------------------ plumbing
    def _fetch(self, name: str, sql: str, params: Sequence[Any]) -> list[Any]:
        """Run one statement and return all rows. ``name`` is a fixed label used in the error."""
        if len(params) >= MAX_PARAMETERS:
            raise ValueError("too many parameters for one statement")
        try:
            cursor = self._connection.cursor()
            try:
                cursor.execute(sql, tuple(params))
                return list(cursor.fetchall())
            finally:
                cursor.close()
        except Exception as exc:
            label = type(exc).__name__
        # raised outside the except block: neither __cause__ nor __context__ holds the driver error
        raise DwhReadError(f"DWH query failed: {name} ({label})")

    # ----------------------------------------------------------------------------------------- cohort (4)
    def select_cohort(
        self,
        *,
        rules: patient_class.PatientClassRules,
        limit: int | None = None,
        since: date | datetime | None = None,
        mrns: Iterable[str] | None = None,
        overrides: Exclusions | None = None,
    ) -> Cohort:
        """Select the cohort: RO patients with at least one treated plan, real patients only, by ``DimPatientID``.

        The options combine as an intersection. ``mrns`` of ``None`` means no restriction (an empty list selects
        nobody). With ``mrns`` the unknown ones are counted, never returned. Every row the SQL query returns is
        classified (``patient_class.classify``) and only ``real`` patients are kept; the override file then excludes
        a real patient or includes an excluded one (``include`` of a real patient is counted as unneeded). The
        counts and the excluded list cover every returned row; ``limit`` is taken afterwards, from the included
        patients, so ``--limit N`` gives N loaded patients when that many exist.

        Parameters
        ----------
        rules : PatientClassRules
            The loaded patient class rules. Required: there is no unclassified path.
        limit : int, optional
            Keep only the first N included patients by ``DimPatientID``.
        since : date or datetime, optional
            Keep the patients with a delivered record on or after ``since`` minus 7 days, or a ``HstryDateTime`` on
            or after it on their ``DimPatient`` or a treated ``DimPlan`` row, or on a ``DimPrescription`` reached from
            one of their loaded courses (best effort, spec 4). The four are one uncorrelated ``UNION`` of patient ids
            in ``queries.cohort_query``, built once rather than per patient (#238).
        mrns : Iterable[str], optional
            Keep only these MRNs.
        overrides : Exclusions, optional
            The override file (casefolded MRNs). ``None`` means no file was read.

        Returns
        -------
        Cohort
            The included ``DimPatientID`` values, the unknown-MRN count, the excluded patients (PHI) and the
            exclusion summary.

        Raises
        ------
        ValueError
            If ``limit`` is not a positive integer.
        DwhReadError
            If a query fails.
        """
        if limit is not None and (isinstance(limit, bool) or not isinstance(limit, int) or limit < 1):
            raise ValueError("limit must be a positive integer")
        cutoff = since_cutoff(since) if since is not None else None
        unknown = 0
        if mrns is None:
            sql, params = queries.cohort_query(since_cutoff=cutoff)
            rows = self._fetch("cohort", sql, params)
        else:
            requested = normalize_mrns(mrns)
            found: set[int] = set()
            found_mrns: set[str] = set()  # one MRN on two cohort rows is one found MRN, not two
            rows = []
            for chunk in _chunks(requested, self._chunk_size):
                sql, params = queries.cohort_query(mrns=chunk)
                chunk_rows = self._fetch("cohort_mrn", sql, params)
                found.update(int(row[0]) for row in chunk_rows)
                found_mrns.update(override_key(None if row[2] is None else str(row[2])) for row in chunk_rows)
                rows.extend(chunk_rows)
            unknown = max(len(requested) - len(found_mrns), 0)
            if cutoff is not None:
                rows = []
                for chunk in _chunks(sorted(found), self._chunk_size):
                    sql, params = queries.cohort_query(ids=chunk, since_cutoff=cutoff)
                    rows.extend(self._fetch("cohort_since", sql, params))
        included, excluded, summary = self._classify_rows(rows, rules, overrides)
        if limit is not None:
            included = included[:limit]
        return Cohort(tuple(included), unknown, tuple(excluded), summary)

    @staticmethod
    def _classify_rows(
        rows: Iterable[Sequence[Any]],
        rules: patient_class.PatientClassRules,
        overrides: Exclusions | None,
    ) -> tuple[list[int], list[ExcludedPatient], ExclusionSummary]:
        """Classify the cohort rows, apply the override file and count (spec decisions 10-13).

        Rows are taken once per ``DimPatientID`` (the first), in ascending order. Names are read into the
        classifier's record and dropped with it.
        """
        by_id: dict[int, Sequence[Any]] = {}
        for row in rows:
            by_id.setdefault(int(row[0]), row)
        exclude_keys = overrides.exclude if overrides is not None else frozenset()
        include_keys = overrides.include if overrides is not None else frozenset()
        summary = ExclusionSummary.empty(rules.rules_version, override_file=overrides is not None)
        counts = summary.overrides
        matched: set[str] = set()
        included: list[int] = []
        excluded: list[ExcludedPatient] = []
        for dim_id in sorted(by_id):
            row = by_id[dim_id]
            patient_id = None if row[2] is None else str(row[2])
            result = patient_class.classify(patient_class.PatientRecord(
                dim_id, patient_id, _name(row[3]), _name(row[4]), _name(row[5]), _name(row[6])), rules)
            key = override_key(patient_id)
            if key in exclude_keys or key in include_keys:
                matched.add(key)
            real = result.group == patient_class.GROUP_REAL
            file_excludes = key in exclude_keys
            file_includes = key in include_keys and not file_excludes  # the file cannot list one MRN in both
            valid = patient_class.is_valid_mrn(patient_id)
            if not real and not file_includes:  # a rule exclusion the file does not lift
                summary.by_group[result.group] += 1
                summary.by_rule[result.rule] += 1
                if valid:
                    summary.excluded_valid_mrn[result.rule] += 1
            if not real and file_includes:
                counts["include"] += 1
            elif real and file_includes:
                counts["include_unneeded"] += 1
            if real and file_excludes:
                counts["exclude"] += 1
            if file_excludes or (not real and not file_includes):
                excluded.append(ExcludedPatient(
                    (patient_id or "").strip(), str(int(row[1])), result.group,
                    OVERRIDE_RULE if file_excludes else result.rule, valid,
                    result.rule if file_excludes and not real else None))
            else:
                included.append(dim_id)
                summary.loaded_by_rule["include" if not real else result.rule] += 1
        counts["not_in_cohort"] = len((exclude_keys | include_keys) - matched)
        return included, excluded, summary

    # ---------------------------------------------------------------------------------------- bundles (7.3)
    def read_bundles(self, dim_patient_ids: Sequence[int]) -> Iterator[PatientBundle]:
        """Read the patients' data set-based, chunk by chunk, and yield one bundle per patient.

        Bundles come in the order of ``dim_patient_ids``; a patient without an RO ``DimPatient`` row is skipped.

        Parameters
        ----------
        dim_patient_ids : Sequence[int]
            ``DimPatientID`` values, normally ``Cohort.dim_patient_ids``.

        Yields
        ------
        PatientBundle
            The patient with its courses, treated plans, delivered treatment records, brachy rows, billing days and
            the reached prescriptions and their anatomy rows.

        Raises
        ------
        DwhReadError
            If a query fails.
        """
        ids = list(dim_patient_ids)
        for chunk in _chunks(ids, self._chunk_size):
            yield from self._read_chunk([int(i) for i in chunk])

    def _read_chunk(self, chunk: Sequence[int]) -> Iterator[PatientBundle]:
        n = len(chunk)
        patient_rows = self._fetch("patients", queries.patients_query(n), chunk)
        course_rows = self._fetch("courses", queries.courses_query(n), chunk)
        plan_rows = self._fetch("plans", queries.plans_query(n), chunk)
        record_rows = self._fetch("treatment_records", queries.treatment_records_query(n), chunk)
        brachy_rows = self._fetch("brachy_records", queries.brachy_records_query(n), chunk)
        billing_rows = self._fetch("billing", queries.billing_query(n), chunk)
        prescription_rows = self._fetch("prescriptions", queries.prescriptions_query(n), chunk)
        anatomy_rows = self._fetch("anatomy", queries.prescription_anatomy_query(n), chunk)

        self._load_machines(
            {int(r[16]) for r in plan_rows if r[16] is not None}
            | {int(r[8]) for r in record_rows if r[8] is not None}
        )

        patients: dict[int, PatientRecord] = {}
        for row in patient_rows:
            patients.setdefault(int(row[0]), self._patient(row))
        courses: dict[int, list[CourseRecord]] = {}
        for row in course_rows:
            courses.setdefault(int(row[0]), []).append(self._course(row))
        plans: dict[int, list[PlanRecord]] = {}
        for row in plan_rows:
            plans.setdefault(int(row[0]), []).append(self._plan(row))
        records: dict[int, list[TreatmentRecord]] = {}
        for row in record_rows:
            records.setdefault(int(row[0]), []).append(self._record(row))
        brachy: dict[int, list[BrachyRecord]] = {}
        for row in brachy_rows:
            brachy.setdefault(int(row[0]), []).append(
                BrachyRecord(int(row[1]), _text(row[2]), _int(row[3])))
        billing = self._billing_days(billing_rows)
        prescriptions = self._prescriptions(prescription_rows)
        anatomies: dict[int, dict[PrescriptionAnatomyRecord, None]] = {}
        for row in anatomy_rows:
            anatomies.setdefault(int(row[0]), {})[self._anatomy(row)] = None  # frozen: repeated rows collapse

        for patient_id in chunk:
            patient = patients.get(patient_id)
            if patient is None:
                continue
            yield PatientBundle(
                patient=patient,
                courses=tuple(courses.get(patient_id, ())),
                plans=tuple(plans.get(patient_id, ())),
                treatment_records=tuple(records.get(patient_id, ())),
                brachy_records=tuple(brachy.get(patient_id, ())),
                billing_days=tuple(billing.get(patient_id, ())),
                prescriptions=tuple(prescriptions.get(patient_id, ())),
                anatomies=tuple(anatomies.get(patient_id, ())),
            )

    def _load_machines(self, keys: set[int]) -> None:
        """Fill the machine cache for the keys not seen yet (machines are few and shared by all chunks)."""
        missing = sorted(keys - self._machines.keys())
        for chunk in _chunks(missing, self._chunk_size):
            for row in self._fetch("machines", queries.machines_query(len(chunk)), chunk):
                self._machines[int(row[0])] = _Machine(_text(row[1]), _text(row[2]))
            for key in chunk:
                self._machines.setdefault(int(key), _Machine(None, None))

    def _machine(self, key: Any) -> _Machine:
        if key is None:
            return _Machine(None, None)
        return self._machines.get(int(key), _Machine(None, None))

    # ----------------------------------------------------------------------------------------- row mappers
    @staticmethod
    def _patient(row: Sequence[Any]) -> PatientRecord:
        return PatientRecord(
            dim_patient_id=int(row[0]),
            ctr_patient_ser=int(row[1]),
            patient_id=str(row[2]),
            date_of_birth=row[3],
            death_date=row[4],
            death_status=_text(row[5]),
            death_cause=_text(row[6]),
            language=_text(row[7]),
            clinical_trial=_text(row[8]),
            hstry_datetime=row[9],
            gender=_text(row[10]),
            race=_text(row[11]),
            postal_code=_text(row[12]),
        )

    @staticmethod
    def _course(row: Sequence[Any]) -> CourseRecord:
        return CourseRecord(
            ctr_course_ser=int(row[1]),
            course_id=str(row[2]),
            intent_label=_text(row[3]),
            dx_site_label=_text(row[4]),
            primary_icd_code=_text(row[5]),
            primary_icd_scheme=_int(row[6]),
        )

    def _plan(self, row: Sequence[Any]) -> PlanRecord:
        planned = self._machine(row[16])
        return PlanRecord(
            ctr_plan_setup_ser=int(row[1]),
            ctr_course_ser=int(row[2]),
            plan_setup_id=str(row[3]),
            plan_uid=_text(row[4]),
            plan_intent=_text(row[5]),
            treatment_type=_text(row[6]),
            treatment_technique=_text(row[7]),
            rt_treatment_technique=_text(row[8]),
            energy_mode=_text(row[9]),
            volume_id=_text(row[10]),
            primary_ref_point_planned=_decimal(row[11]),
            no_fractions=_int(row[12]),
            no_fractions_treated=_int(row[13]),
            treatment_orientation=_text(row[14]),
            planned_machine_id=planned.machine_id,
            planned_machine_hospital_name=planned.hospital_name,
            hstry_datetime=row[15],
            ctr_prescription_ser=_int(row[17]),
        )

    def _record(self, row: Sequence[Any]) -> TreatmentRecord:
        machine = self._machine(row[8])
        fluence = _int(row[9])  # 2 FFF, 1 another PrimaryFluenceMode add-on, 0 or NULL none
        return TreatmentRecord(
            ctr_plan_setup_ser=int(row[1]),
            record_time=row[2],
            record_status=_text(row[3]),
            treatment_delivery_type=_text(row[4]),
            radiation_type=_text(row[5]),
            nominal_energy=_decimal(row[6]),
            fraction_number=_int(row[7]),
            dim_actual_machine_id=_int(row[8]),
            actual_machine_id=machine.machine_id,
            machine_hospital_name=machine.hospital_name,
            is_fff=fluence == 2,
            has_fluence_mode=fluence in (1, 2),
            ctr_prescription_ser=_int(row[10]),
        )

    @staticmethod
    def _prescriptions(rows: Iterable[Sequence[Any]]) -> dict[int, list[PrescriptionRecord]]:
        """One record per patient and ``DimPrescriptionID``; its rows differ only in the linked course."""
        by_row: dict[tuple[int, int], tuple[Sequence[Any], set[int]]] = {}
        for row in rows:
            entry = by_row.setdefault((int(row[0]), int(row[2])), (row, set()))
            entry[1].add(int(row[1]))
        out: dict[int, list[PrescriptionRecord]] = {}
        for (patient_id, rx_id), (row, course_sers) in by_row.items():
            out.setdefault(patient_id, []).append(PrescriptionRecord(
                dim_prescription_id=rx_id,
                ctr_prescription_ser=int(row[3]),
                ctr_course_sers=tuple(sorted(course_sers)),
                prescription_name=_text(row[4]),
                status=_text(row[5]),
                number_of_fractions=_int(row[6]),
                technique=_text(row[7]),
                approved_on=row[8],
            ))
        return out

    @staticmethod
    def _anatomy(row: Sequence[Any]) -> PrescriptionAnatomyRecord:
        return PrescriptionAnatomyRecord(
            ctr_prescription_ser=int(row[1]),
            ctr_prescription_anatomy_ser=int(row[2]),
            ctr_prescription_anatomy_item_ser=_int(row[3]),
            anatomy_role=_role(row[4]),
            anatomy_name=_text(row[5]),
            item_type=_text(row[6]),
            item_value=_text(row[7]),
            item_value_unit=_text(row[8]),
        )

    @staticmethod
    def _billing_days(rows: Iterable[Sequence[Any]]) -> dict[int, list[BillingDay]]:
        """Group (patient, day, stereotactic code or NULL) rows into one ``BillingDay`` per patient and day."""
        by_day: dict[tuple[int, date], set[str]] = {}
        for patient_id, service_day, code in ((int(r[0]), r[1], r[2]) for r in rows):
            if isinstance(service_day, datetime):
                service_day = service_day.date()
            codes = by_day.setdefault((patient_id, service_day), set())
            if code is not None and str(code).strip():
                codes.add(str(code).strip().upper())
        out: dict[int, list[BillingDay]] = {}
        for (patient_id, service_day), codes in sorted(by_day.items(), key=lambda kv: kv[0]):
            out.setdefault(patient_id, []).append(BillingDay(service_day, frozenset(codes), has_any_charge=True))
        return out


if __name__ == "__main__":
    pass
