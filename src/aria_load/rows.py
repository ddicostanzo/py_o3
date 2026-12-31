"""Row builders of the Aria -> O3 loader: one ``PatientBundle`` to the O3 rows to write (spec 2026-12-04-aria-load.md,
5.1-5.7, 7.2-7.4).

``build_bundle`` turns one patient's bundle into a ``BuiltBundle``: an ordered tuple of ``O3Row`` (parents before
children) plus the bundle-level report facts that come from no row (``build_bundle_rows`` returns just the rows). An
``O3Row`` is plain data: the O3 table, how to find an existing row, the Aria source key for the ``AriaSourceKey``
sidecar, the loader-owned and shared column values, the parent row it hangs from and the facts the run report needs.
Nothing here touches a database, logs or prints.

Row data contract for the writer (``o3_writer``)
------------------------------------------------
* ``owned`` maps DDL column name to value for every loader-owned column of the table (spec 5), including the ones
  whose value is NULL: a NULL means "the loader's value is NULL", so a changed source becomes an UPDATE to NULL.
  No other column is ever set (INSERT leaves the rest NULL, UPDATE never touches them). ``DoseCalculationVoxelSize``,
  ``DicomDoseUID``, ``DicomStructureSetUID`` and ``DicomImageSeriesUID`` are ingest-dicom's and are never present.
* ``shared`` holds the shared column of spec 7.4 that stays in its parent row (``RTTreatedPlan.PatientPositionId``),
  disjoint from ``owned``. The writer applies the 7.4 ownership rule to it and stores the written value in
  ``AriaSourceKey.SharedValues``; ``{}`` for every other table. The other shared attribute, the XRT Delivery Device,
  is multi-coded and lives in a value table, so it is in ``shared_sets`` (below), not in ``shared``.
* ``sets`` and ``shared_sets`` (#270, multi-value storage) carry the multi-coded attributes the loader sets: a column
  name to a de-duplicated tuple of O3 codes (every name of the set goes through ``RowSchema.coded_value``). A multi
  column is stored in its value table, never in the parent row, so it is in neither ``owned`` nor ``shared`` and never
  reaches the parent's INSERT, UPDATE or SELECT. ``sets`` holds every loader-owned multi column of the table, an empty
  tuple when the loader has no value (the writer then stamps and removes a stored code); ``shared_sets`` holds the
  shared one (the value table ``RTTreatedPlanDetailsXRT_DeliveryDevice``): the writer replaces it only under the
  shared rule (spec D8; an empty set never changes the stored one). An empty set counts as missing for the required
  check. Both are ``{}`` for a skip row.
* Values are Python types: ``str`` (a coded ``...Id`` column holds the O3 ``NumericCode`` of the standard value,
  e.g. ``O3_0010100_00001``, never its name; the builders work with readable value names and ``RowSchema`` converts
  them when the row is built, #253), ``int`` (``bit`` columns hold 0 or 1), ``Decimal`` (ages at 4 places, doses as read), ``datetime.date`` (every date and datetime2 column) or
  ``None``.
* The parent foreign key columns (``PatientId``, ``RTCourseId``, ``RTTreatedPlanId``, ...) are never in ``owned``.
  ``parents`` is a tuple of ``(column, RowRef)`` pairs, one per parent (``RowRef(table, source_key)`` is ``row.ref``
  of an earlier row of the same bundle); the writer fills every column on INSERT from the resolved O3 id of its
  parent and checks every one when the row resolves through the sidecar. ``()`` for ``Patient``. ``parent`` and
  ``parent_column`` are the first pair (the single-parent spelling): give either ``parents`` or ``parent`` plus
  ``parent_column`` and the other is derived (see ``O3Row``).
* Finding an existing row (spec 7.3): first the sidecar (``source_table``, ``source_key``, ``table``); otherwise
  adopt by natural key. ``natural_key`` maps column name to value (a subset of ``owned``) and ``natural_scope`` says
  where it applies:

  ``root``
      ``natural_key`` alone identifies the row (``Patient``: MRN).
  ``parent``
      the parent's resolved id (``parent_column``) plus ``natural_key`` identify the row. ``RTCourse`` is (patient,
      Name); ``PatientInformation`` and the two plan details tables have an empty ``natural_key`` (the parent's only
      row); a target dose is (plan, VolumeName).
  ``patient_checked``
      ``natural_key`` alone identifies the row (``RTTreatedPlan``: DicomPlanUID); the writer then checks that the
      row's course belongs to this patient (``plan belongs to another patient`` refuses the patient).
  ``none``
      the row is never adopted: it is found through the sidecar only, else inserted (a stale sidecar row is
      re-pointed at the new row). ``natural_key`` is empty.

  A natural key value of ``None`` (a blank name, a plan without ``PlanUID``) can not adopt; the sidecar or INSERT
  path applies. A NOT NULL column whose value is ``None`` is reported by ``missing_required_values`` and refused by
  the writer as ``required value missing: <Table>.<Column>``.
* A **skip row** is an ``O3Row`` with ``skip_reason`` set (a fixed, PHI-free reason; the builders keep them as ``SKIP_*`` constants here): the builder decided
  not to write that entity. It carries ``table``, ``source_table``, ``source_key``, ``patient_source_key`` and
  ``parents`` only (``owned``, ``shared``, ``natural_key``, ``facts`` and ``unmapped`` empty). It is exempt from the
  required-value check, is never written, is counted as a skip, and its children are skipped with the same reason.
* ``history_user`` is ``py-o3 load-aria``. The writer binds it to ``HistoryUser`` on INSERT and on every UPDATE
  (it is not in ``owned`` and is not compared).
* ``source_table`` / ``source_key`` / ``patient_source_key`` are strings for the sidecar. The patient source key is
  ``DimPatient.ctrPatientSer`` on every row of the patient. The details and target dose rows share the plan's
  serial and are told apart by ``table`` (the sidecar unique key includes the O3 table).
* ``facts`` and ``unmapped`` are for the report only and contain no value other than fixed labels. ``unmapped`` is
  ``(map name, label, count)`` triples (labels as ``UnmappedCounter`` reports them, ``<other>`` off a map's allowed
  list); the caller adds them to the run counters only for a patient it commits. A label is counted only when the
  column it feeds ends NULL (a course intent whose objective the schedule fills, or a technique a machine override
  fills, is not "unmapped"; #167).

Column names are never typed here: ``RowSchema`` resolves them from the ``O3DataModel`` with the DDL's own naming
(``column_name_for``, ``ChildRelationshipToColumn``, the table generator's identity column), and the builders refer
to attributes by their O3 string code.

Coded columns (#253): maps, ``rules`` and the builders keep the readable O3 value names. ``_make_row`` is the one place
that turns them into codes, through ``RowSchema.coded_value``: the attribute is taken from the column itself (an
attribute with standard values is coded), so a code of another attribute can not reach a column. A name the attribute
does not list raises ``UnknownStandardValue`` (a ``ValueError``; the runner refuses the patient as an internal
error); it is never written as NULL or as text.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from typing import Literal, NamedTuple

from api.data_model import O3DataModel
from api.standard_value_codes import StandardValueCodes
from aria_load import rules
from aria_load.maps import OTHER_LABEL, AriaMaps, UnmappedCounter
from aria_load.models import CourseRecord, PatientBundle, PlanRecord, PrescriptionRecord
from dicom_ingest.coded_values import delivery_device_for, position_to_o3
from helpers.enums import SupportedSQLServers
from sql.column_spec import ColumnSpec
from sql.data_model_to_sql.table_generator import KeyElementTableCreator

HISTORY_USER = "py-o3 load-aria"
DEFAULT_PATIDS = "Aria"

# O3 table names (the key element string codes, which the DDL uses for table names)
PATIENT = "Patient"
PATIENT_INFORMATION = "PatientInformation"
COURSE = "RTCourse"
PLAN = "RTTreatedPlan"
XRT_DETAILS = "RTTreatedPlanDetailsXRT"
BRACHY_DETAILS = "RTTreatedPlanDetailsBrachytherapy"
TARGET_DOSE = "RTTreatedPlanTargetDose"
PRESCRIPTION = "RTPrescription"
PHASE = "RTPhase"
PRESCRIPTION_TARGET_DOSE = "RTPrescriptionTargetDose"
PHASE_TARGET_DOSE = "RTPhaseTargetDose"
WRITTEN_TABLES = (PATIENT, PATIENT_INFORMATION, COURSE, PLAN, XRT_DETAILS, BRACHY_DETAILS, TARGET_DOSE,
                  PRESCRIPTION, PHASE, PRESCRIPTION_TARGET_DOSE, PHASE_TARGET_DOSE)

# Builder skip reasons (Prescription and Phase spec 3.4). The strings are defined once, in ``rules`` (the rules
# return them); they are re-exported here as the builders' constants.
SKIP_NO_FRACTIONS = rules.SKIP_NO_FRACTIONS
SKIP_NO_APPROVAL_DATE = rules.SKIP_NO_APPROVAL_DATE
SKIP_NO_NAME = rules.SKIP_NO_NAME
SKIP_SEVERAL_TOTAL_DOSES = rules.SKIP_SEVERAL_TOTAL_DOSES
SKIP_NO_TARGET_NAME = rules.SKIP_NO_TARGET_NAME
SKIP_NO_DOSE_UNIT = rules.SKIP_NO_DOSE_UNIT
SKIP_DOSE_NOT_NUMERIC = rules.SKIP_DOSE_NOT_NUMERIC
SKIP_DOSE_OUT_OF_RANGE = rules.SKIP_DOSE_OUT_OF_RANGE
SKIP_DOSE_IMPLAUSIBLE = rules.SKIP_DOSE_IMPLAUSIBLE

NaturalScope = Literal["root", "parent", "patient_checked", "none"]


class TableColumns(NamedTuple):
    """The attributes (O3 string codes) the loader sets on a table: ``owned`` and ``shared`` (spec 5, 7.4)."""

    owned: tuple[str, ...]
    shared: tuple[str, ...] = ()


TABLE_COLUMNS: dict[str, TableColumns] = {
    PATIENT: TableColumns((
        "Patient_MRN", "Patient_PatIDS", "Patient_DateOfBirth", "Patient_YearOfBirth", "Patient_DateOfDeath",
        "Patient_AgeAtDeath", "Patient_CauseOfDeath", "Patient_SexAtBirth", "Patient_Race", "Patient_Ethnicity")),
    PATIENT_INFORMATION: TableColumns((
        "PatientInformation_DateOfRecord", "PatientInformation_AgeAtRecord", "PatientInformation_VitalStatus",
        "PatientInformation_HasBeenOnAnyClinicalTrial", "PatientInformation_PostalCodeDomicile",
        "PatientInformation_LanguageSpokenAtHome")),
    COURSE: TableColumns((
        "RTCourse_Name", "RTCourse_DateOfRecord", "RTCourse_AgeAtRecord", "RTCourse_Facility",
        "RTCourse_FacilityPostalCode", "RTCourse_FacilityAddress", "RTCourse_Objective",
        "RTCourse_NSessionsInCourse", "RTCourse_InvolvesReIrradiation")),
    PLAN: TableColumns((
        "RTTreatedPlan_Name", "RTTreatedPlan_NFractionsIntended", "RTTreatedPlan_NFractionsDelivered",
        "RTTreatedPlan_Modality", "RTTreatedPlan_DoseDeliveryCategory", "RTTreatedPlan_IsPlanSum",
        "RTTreatedPlan_IsPlanRepCumulativePhase", "RTTreatedPlan_IsPlanRepCumulativeCourse",
        "RTTreatedPlan_DicomPlan_UID", "RTTreatedPlan_AdaptationOrRevision",
        "RTTreatedPlan_ReasonForAdaptationOrRevision"), ("RTTreatedPlan_PatientPosition",)),
    XRT_DETAILS: TableColumns((
        "RTTreatedPlanDetailsXRT_Technique", "RTTreatedPlanDetailsXRT_IMRTLeafMotion",
        "RTTreatedPlanDetailsXRT_Energy"), ("RTTreatedPlanDetailsXRT_DeliveryDevice",)),
    BRACHY_DETAILS: TableColumns((
        "RTTreatedPlanDetailsBrachytherapy_Technique", "RTTreatedPlanDetailsBrachytherapy_DeliveryDevice",
        "RTTreatedPlanDetailsBrachytherapy_Energy")),
    TARGET_DOSE: TableColumns((
        "RTTreatedPlanTargetDose_VolumeName", "RTTreatedPlanTargetDose_VolumeDose",
        "RTTreatedPlanTargetDose_DoseUnit")),
    PRESCRIPTION: TableColumns((
        "RTPrescription_Name", "RTPrescription_NTxSessions", "RTPrescription_DateOfRecord",
        "RTPrescription_AgeAtRecord", "RTPrescription_IsPlanPrescription", "RTPrescription_IsPhasePrescription",
        "RTPrescription_IsCourseCumulativePrescription", "RTPrescription_NSessionsPerDay",
        "RTPrescription_NSessionsPerWeek")),
    PHASE: TableColumns((
        "RTPhase_Name", "RTPhase_DateOfRecord", "RTPhase_AgeAtRecord", "RTPhase_NumberOfFractions",
        "RTPhase_Modality", "RTPhase_Technique")),
    PRESCRIPTION_TARGET_DOSE: TableColumns((
        "RTPrescriptionTargetDose_VolumeName", "RTPrescriptionTargetDose_VolumeDose",
        "RTPrescriptionTargetDose_DoseUnit")),
    PHASE_TARGET_DOSE: TableColumns((
        "RTPhaseTargetDose_VolumeName", "RTPhaseTargetDose_VolumeDose", "RTPhaseTargetDose_DoseUnit")),
}

# Attributes whose value the builders always fill with a non-null value when the DWH row is sound. Every NOT NULL
# column of a written table must be listed here (or be the parent key); the rule-6 columns, whose source can be
# NULL, must not be. ``required_column_gaps`` checks this against the schema and ``missing_required_values``
# catches the unsound DWH row at run time.
NON_NULL_SOURCES: dict[str, tuple[str, ...]] = {
    PATIENT: ("Patient_MRN", "Patient_PatIDS"),
    PATIENT_INFORMATION: ("PatientInformation_DateOfRecord",),
    COURSE: ("RTCourse_DateOfRecord", "RTCourse_NSessionsInCourse"),
    PLAN: ("RTTreatedPlan_Name", "RTTreatedPlan_NFractionsDelivered", "RTTreatedPlan_IsPlanSum",
           "RTTreatedPlan_IsPlanRepCumulativePhase", "RTTreatedPlan_IsPlanRepCumulativeCourse"),
    XRT_DETAILS: (),
    BRACHY_DETAILS: (),
    TARGET_DOSE: ("RTTreatedPlanTargetDose_VolumeName", "RTTreatedPlanTargetDose_VolumeDose",
                  "RTTreatedPlanTargetDose_DoseUnit"),
    PRESCRIPTION: ("RTPrescription_Name", "RTPrescription_NTxSessions", "RTPrescription_DateOfRecord"),
    PHASE: ("RTPhase_Name", "RTPhase_DateOfRecord", "RTPhase_NumberOfFractions"),
    PRESCRIPTION_TARGET_DOSE: (),
    PHASE_TARGET_DOSE: ("RTPhaseTargetDose_VolumeName", "RTPhaseTargetDose_VolumeDose",
                        "RTPhaseTargetDose_DoseUnit"),
}

_NATURAL_CODES: dict[str, tuple[str, ...]] = {
    PATIENT: ("Patient_MRN",),
    COURSE: ("RTCourse_Name",),
    PLAN: ("RTTreatedPlan_DicomPlan_UID",),
    TARGET_DOSE: ("RTTreatedPlanTargetDose_VolumeName",),
}
_NATURAL_SCOPE: dict[str, NaturalScope] = {
    PATIENT: "root", PATIENT_INFORMATION: "parent", COURSE: "parent", PLAN: "patient_checked",
    XRT_DETAILS: "parent", BRACHY_DETAILS: "parent", TARGET_DOSE: "parent",
    PRESCRIPTION: "none", PHASE: "none", PRESCRIPTION_TARGET_DOSE: "none", PHASE_TARGET_DOSE: "none",
}
# A value is the parent table, or a tuple of parent tables when the table has several parents (the order is the order
# of ``O3Row.parents``; the first one is ``parent`` / ``parent_column``).
_PARENT_TABLE: dict[str, str | tuple[str, ...]] = {
    PATIENT_INFORMATION: PATIENT, COURSE: PATIENT, PLAN: COURSE, XRT_DETAILS: PLAN, BRACHY_DETAILS: PLAN,
    TARGET_DOSE: PLAN, PRESCRIPTION: (COURSE, PATIENT), PHASE: COURSE, PRESCRIPTION_TARGET_DOSE: PRESCRIPTION,
    PHASE_TARGET_DOSE: PHASE,
}


# ------------------------------------------------------------------ column names from the schema

@dataclass(frozen=True)
class ValueTable:
    """The value table of one multi-coded attribute of a written table (#270), as the DDL names it.

    Attributes
    ----------
    table : str
        The parent table.
    name : str
        The value table (``Patient_Race``), from ``ValueTableCreator.table_name``.
    parent_column : str
        The value table's parent id column (``PatientId``).
    column : str
        The value column, which keeps the attribute's column name (``RaceId``); it is the column name in ``sets``.
    required : bool
        ``AttributeToSQLColumn.required`` of the attribute: the writer refuses an empty set.
    """

    table: str
    name: str
    parent_column: str
    column: str
    required: bool


class RowSchema:
    """The DDL columns of every table the loader writes, built once from an ``O3DataModel``.

    The ``ColumnSpec`` of each column is read from the same objects that render the CREATE TABLE text
    (``KeyElementTableCreator``), so names, nullability and defaults here are the DDL's.

    Parameters
    ----------
    model : O3DataModel
        The parsed O3 schema (the Fixed 2026 file).
    phi_allowed : bool, optional
        The target O3 is built ``--phi-allowed`` (the loader requires it), which makes MRN and PatIDS NOT NULL.
    sql_server_type : SupportedSQLServers, optional
        The dialect the column text is built for; names are the same in both dialects for these tables.

    Raises
    ------
    KeyError
        A written table is missing from ``model``.
    """

    def __init__(self, model: O3DataModel, *, phi_allowed: bool = True,
                 sql_server_type: SupportedSQLServers = SupportedSQLServers.MSSQL) -> None:
        self._by_code: dict[str, dict[str, str]] = {}
        self._specs: dict[str, tuple[ColumnSpec, ...]] = {}
        self._parents: dict[str, dict[str, str]] = {}
        self._identity: dict[str, str] = {}
        self._attribute_of: dict[str, dict[str, str]] = {}
        self._value_tables: dict[str, tuple[ValueTable, ...]] = {}
        self._codes = StandardValueCodes(model)
        for table in WRITTEN_TABLES:
            element = model.key_elements_by_string_code[table]
            creator = KeyElementTableCreator(sql_server_type, element, phi_allowed=phi_allowed)
            creator.sql_table()  # builds creator.columns exactly as the DDL does
            self._identity[table] = creator.identity_column.split()[0]
            self._by_code[table] = {}
            self._attribute_of[table] = {}
            self._parents[table] = {}
            specs = []
            for column in creator.columns:
                specs.append(column.column_spec)
                if hasattr(column, "attribute"):
                    self._by_code[table][column.attribute.string_code] = column.column_name
                    self._attribute_of[table][column.column_name] = column.attribute.string_code
                else:
                    self._parents[table][column.relationship.predicate_element] = column.column_spec.name
            self._specs[table] = tuple(specs)
            # a multi-coded attribute has no column in the parent table (creator.columns left it out), but the loader
            # still names it by its attribute: register it here, never in ``_specs`` (#270). The creators are asked
            # once, for this schema object; nothing is cached across schemas.
            multi = creator.multi_coded_attributes
            tables = creator.value_table_creators()
            for column in multi:
                self._by_code[table][column.attribute.string_code] = column.column_name
                self._attribute_of[table][column.column_name] = column.attribute.string_code
            self._value_tables[table] = tuple(
                ValueTable(table, v.table_name, v.parent_id_column, v.column_name, column.required)
                for column, v in zip(multi, tables, strict=True))

    def column(self, table: str, string_code: str) -> str:
        """The DDL column name of the attribute ``string_code`` of ``table`` (``column_name_for``).

        Parameters
        ----------
        table : str
            An O3 table name from ``WRITTEN_TABLES``.
        string_code : str
            The attribute's O3 string code, e.g. ``Patient_MRN``.

        Returns
        -------
        str
            The unquoted column name, e.g. ``MRN`` or ``SexAtBirthId``.

        Raises
        ------
        KeyError
            The table or attribute is unknown.
        """
        return self._by_code[table][string_code]

    def attribute_of(self, table: str, column: str) -> str:
        """The O3 string code of the attribute stored in ``column`` of ``table`` (the inverse of ``column``).

        Parameters
        ----------
        table : str
            An O3 table name from ``WRITTEN_TABLES``.
        column : str
            The DDL column name of an attribute column, e.g. ``SexAtBirthId``.

        Returns
        -------
        str
            The attribute's O3 string code, e.g. ``Patient_SexAtBirth``.

        Raises
        ------
        KeyError
            The table is unknown, or the column is not an attribute column of it (a parent or identity column).
        """
        return self._attribute_of[table][column]

    def coded_value(self, table: str, column: str, value: object) -> object:
        """The value to store in ``column`` of ``table``: the O3 code of ``value`` for a coded column, else ``value``.

        The attribute is the column's own (read from the table's ``KeyElementTableCreator`` columns), so only a code
        of that attribute can be returned. A column is coded when ``StandardValueCodes.is_coded`` says so (its list holds a
        value that is not a placeholder, ``base.o3_standard_value.is_coded``); the ``Id`` suffix alone does not mean
        coded. The check is made here, not left to ``code_for``.

        Parameters
        ----------
        table : str
            An O3 table name from ``WRITTEN_TABLES``.
        column : str
            The DDL column name, e.g. ``SexAtBirthId``.
        value : object
            The builder's value: a readable O3 value name (or None) for a coded column.

        Returns
        -------
        object
            ``value`` unchanged for a column that is not coded; for a coded column None, or the NumericCode of
            the value name, as the lookup table stores it.

        Raises
        ------
        KeyError
            The table or column is unknown.
        UnknownStandardValue
            A coded column's value is not a name its attribute lists (or is listed under two codes). The message
            names the attribute and the value name, never a patient value.
        """
        attribute = self.attribute_of(table, column)
        if not self._codes.is_coded(attribute):
            return value
        if value is None:
            return None
        return self._codes.code_for(attribute, value)

    def coded_set(self, table: str, column: str, value: object) -> tuple[str, ...]:
        """The set to store for the multi column ``column`` of ``table``: the O3 codes of ``value``, de-duplicated.

        ``value`` is what a builder knows: None (no value, the empty set), one value name, or several. Each name goes
        through ``coded_value`` (so an unlisted name raises ``UnknownStandardValue``); two names that give one code
        are written once. Order is the first occurrence.

        Parameters
        ----------
        table : str
            An O3 table name from ``WRITTEN_TABLES``.
        column : str
            The DDL column name of a multi-coded attribute, e.g. ``RaceId``.
        value : object
            None, a value name, or an iterable of value names.

        Returns
        -------
        tuple[str, ...]
            The codes; empty for None.

        Raises
        ------
        KeyError
            The table or column is unknown.
        UnknownStandardValue
            A name is not one the attribute lists.
        """
        names = () if value is None else (value,) if isinstance(value, str) else tuple(value)
        codes = (self.coded_value(table, column, name) for name in names if name is not None)
        return tuple(dict.fromkeys(code for code in codes if code is not None))

    def value_tables(self, table: str) -> tuple[ValueTable, ...]:
        """Every value table of ``table`` (one per multi-coded attribute, attribute order)."""
        return self._value_tables[table]

    def is_multi(self, table: str, column: str) -> bool:
        """Whether ``column`` of ``table`` is a multi-coded attribute stored in a value table."""
        return any(v.column == column for v in self._value_tables[table])

    def value_table(self, table: str, column: str) -> ValueTable:
        """The value table of the multi column ``column`` of ``table``.

        Raises
        ------
        KeyError
            ``column`` is not a multi-coded column of ``table``.
        """
        for found in self._value_tables[table]:
            if found.column == column:
                return found
        raise KeyError(column)

    def value_table_names(self) -> tuple[str, ...]:
        """The names of every value table of the written tables."""
        return tuple(v.name for table in WRITTEN_TABLES for v in self._value_tables[table])

    def parent_column(self, table: str, parent_table: str) -> str:
        """The foreign key column of ``table`` that points at ``parent_table`` (``ChildRelationshipToColumn``).

        Parameters
        ----------
        table : str
            The child table.
        parent_table : str
            The parent table's string code, e.g. ``RTCourse``.

        Returns
        -------
        str
            e.g. ``RTCourseId``.

        Raises
        ------
        KeyError
            ``table`` is not a child of ``parent_table``.
        """
        return self._parents[table][parent_table]

    def identity_column(self, table: str) -> str:
        """The identity (primary key) column of ``table``, named by the table generator (``<Table>Id``)."""
        return self._identity[table]

    def specs(self, table: str) -> tuple[ColumnSpec, ...]:
        """Every non-identity column of ``table`` in DDL order: parent foreign keys, then attributes."""
        return self._specs[table]

    def required_columns(self, table: str) -> tuple[str, ...]:
        """The NOT NULL columns without a DEFAULT that the loader must supply, parent foreign keys excluded."""
        parents = set(self._parents[table].values())
        return tuple(s.name for s in self._specs[table] if not s.nullable and s.default is None
                     and s.name not in parents)

    def required_multi_columns(self, table: str) -> tuple[str, ...]:
        """The required multi-coded columns of ``table``: the writer refuses an empty set for each (#270 D4)."""
        return tuple(v.column for v in self._value_tables[table] if v.required)


def required_column_gaps(
    schema: RowSchema, sources: Mapping[str, Iterable[str]] | None = None,
) -> list[tuple[str, str]]:
    """The NOT NULL columns of the written tables that have no non-null source in the row builders (spec 7.2).

    A column is covered when the builders set it (``TABLE_COLUMNS``) and its attribute is declared always non-null
    (``NON_NULL_SOURCES``).

    Parameters
    ----------
    schema : RowSchema
        The columns of the target schema.
    sources : Mapping[str, Iterable[str]] | None, optional
        Table to string codes with a non-null source; defaults to ``NON_NULL_SOURCES``.

    Returns
    -------
    list[tuple[str, str]]
        ``(table, column)`` pairs, empty when the schema's required columns are all covered.
    """
    declared = NON_NULL_SOURCES if sources is None else sources
    gaps = []
    for table in WRITTEN_TABLES:
        built = TABLE_COLUMNS[table]
        produced = {schema.column(table, c) for c in built.owned + built.shared}
        covered = {schema.column(table, c) for c in declared.get(table, ())} & produced
        required = (*schema.required_columns(table), *schema.required_multi_columns(table))
        gaps.extend((table, name) for name in required if name not in covered)
    return gaps


def missing_required_values(row: O3Row, schema: RowSchema) -> tuple[str, ...]:
    """The NOT NULL columns of ``row``'s table that the row leaves NULL or does not set (spec 7.2, run time).

    Parameters
    ----------
    row : O3Row
        A row from the builders.
    schema : RowSchema
        The columns of the target schema.

    Returns
    -------
    tuple[str, ...]
        Column names in DDL order; empty when the row can be written (always empty for a skip row). The writer refuses the patient with
        ``required value missing: <Table>.<Column>`` for the first one.
    """
    if row.skip_reason is not None:
        return ()  # a skip row writes nothing, so it has no required values
    values = {**row.owned, **row.shared}
    missing = [name for name in schema.required_columns(row.table) if values.get(name) is None]
    sets = {**row.sets, **row.shared_sets}  # an empty set is missing, a multi column absent from the row too (#270 D4)
    missing.extend(name for name in schema.required_multi_columns(row.table) if not sets.get(name))
    return tuple(missing)


# ------------------------------------------------------------------ row data

@dataclass(frozen=True)
class RowRef:
    """Identifies a row inside one patient's bundle: the O3 table and the Aria source key (a string)."""

    table: str
    source_key: str


@dataclass(frozen=True)
class RowFacts:
    """What the run report needs about a row; fixed labels only, never a DWH value.

    ``objective_source`` (course): ``intent``, ``schedule`` or ``none``. ``facility_source`` (course):
    ``delivered``, ``plan`` or ``none``. ``plan_class`` (plan): ``ebrt``, ``brachy`` or ``radpharm``.
    ``dose_category_path`` (plan): the ``rules.DoseCategoryResult.path``. ``site_unknown`` (plan): a stereotactic
    plan whose site could not be resolved (category NULL, to be counted).
    """

    objective_source: str | None = None
    facility_source: str | None = None
    plan_class: str | None = None
    dose_category_path: str | None = None
    site_unknown: bool = False


@dataclass(frozen=True)
class O3Row:
    """One O3 row to write; see the module docstring for the writer contract.

    Attributes
    ----------
    table : str
        The O3 table name.
    natural_key : dict[str, object]
        Column name to value used to adopt an existing row (a subset of ``owned``); see ``natural_scope``.
    natural_scope : str
        ``root``, ``parent``, ``patient_checked`` or ``none`` (sidecar only, never adopted).
    source_table, source_key, patient_source_key : str
        The ``AriaSourceKey`` sidecar key of the row and of its patient.
    owned : dict[str, object]
        Loader-owned columns (column name to value, NULLs included).
    shared : dict[str, object]
        Shared columns (spec 7.4), disjoint from ``owned``.
    parent : RowRef | None
        The first parent row, or None for ``Patient`` (the single-parent spelling of ``parents``).
    parent_column : str | None
        The foreign key column of ``parent``.
    history_user : str
        The ``HistoryUser`` value.
    facts : RowFacts
        Report facts.
    unmapped : tuple[tuple[str, str, int], ...]
        ``(map name, label, count)`` NULL outcomes of coded lookups for this row.
    parents : tuple[tuple[str, RowRef], ...]
        ``(foreign key column, parent ref)`` for every parent; the writer fills and checks each column. Pass either
        ``parents`` or ``parent`` plus ``parent_column`` (both None or both set); the other spelling is derived in
        ``__post_init__``, so ``parent`` / ``parent_column`` always equal the first pair (None when there is none).
        A built row carries both spellings, so ``dataclasses.replace(row, parents=new)`` is refused when the first
        pair changes; pass ``parent=None, parent_column=None`` with ``parents`` to replace them.
    skip_reason : str | None
        Set on a skip row: the builder's reason for not writing this entity (see the module docstring).
    sets : dict[str, tuple[str, ...]]
        Loader-owned multi-coded columns (value-table storage, #270): column name to a de-duplicated tuple of codes.
        Never part of ``owned``.
    shared_sets : dict[str, tuple[str, ...]]
        The shared multi-coded column, same shape as ``sets``; written under the shared rule (spec D8), see
        ``O3Writer``.

    Raises
    ------
    ValueError
        ``parent`` is given without ``parent_column`` (or the reverse), or both spellings are given and disagree.
    """

    table: str
    natural_key: dict[str, object]
    natural_scope: NaturalScope
    source_table: str
    source_key: str
    patient_source_key: str
    owned: dict[str, object]
    shared: dict[str, object]
    parent: RowRef | None = None
    parent_column: str | None = None
    history_user: str = HISTORY_USER
    facts: RowFacts = field(default_factory=RowFacts)
    unmapped: tuple[tuple[str, str, int], ...] = ()
    parents: tuple[tuple[str, RowRef], ...] = ()
    skip_reason: str | None = None
    sets: dict[str, tuple[str, ...]] = field(default_factory=dict)
    shared_sets: dict[str, tuple[str, ...]] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if (self.parent is None) != (self.parent_column is None):
            raise ValueError("parent and parent_column must be given together")
        parents = tuple(self.parents)
        if self.parent is not None:
            single = ((self.parent_column, self.parent),)
            if parents and parents[:1] != single:
                raise ValueError("parent and parent_column differ from the first of parents "
                                 "(to replace parents, also pass parent=None and parent_column=None)")
            parents = parents or single
        object.__setattr__(self, "parents", parents)
        if parents:
            object.__setattr__(self, "parent_column", parents[0][0])
            object.__setattr__(self, "parent", parents[0][1])

    @property
    def ref(self) -> RowRef:
        """This row's reference, which children use as their ``parent``."""
        return RowRef(self.table, self.source_key)


# ------------------------------------------------------------------ helpers

def _date(value: date | datetime | None) -> date | None:
    return value.date() if isinstance(value, datetime) else value


def _text(value: str | None) -> str | None:
    """``value`` unchanged when it has any non-blank character, else None."""
    return value if value is not None and value.strip() else None


def _decimal(value: Decimal | int | float | None) -> Decimal | None:
    if value is None or isinstance(value, Decimal):
        return value
    return Decimal(repr(value)) if isinstance(value, float) else Decimal(value)


def _record_other(counter: UnmappedCounter, name: str) -> None:
    """Count one ``<other>`` outcome for a lookup that is not a ``CodedMap`` (nothing but the map name is kept)."""
    key = (name, OTHER_LABEL)
    counter.counts[key] = counter.counts.get(key, 0) + 1


def _unmapped(counter: UnmappedCounter) -> tuple[tuple[str, str, int], ...]:
    return tuple(sorted((name, label, n) for (name, label), n in counter.counts.items()))


def _make_row(
    schema: RowSchema, table: str, values: Mapping[str, object], *, bundle: PatientBundle, source_table: str,
    source_key: int, parent: RowRef | tuple[RowRef, ...] | None, facts: RowFacts | None = None,
    counter: UnmappedCounter | None = None, skip_reason: str | None = None,
) -> O3Row:
    """Assemble an ``O3Row``: resolve the string codes in ``values`` to column names and split owned from shared.

    ``parent`` is one ``RowRef`` or, for a table with several parents (``_PARENT_TABLE`` holds a tuple), one ref per
    parent table in any order; each foreign key column comes from the parent ref's table. With ``skip_reason`` the
    result is a skip row: ``values`` must be empty, nothing is checked against ``TABLE_COLUMNS`` and ``facts`` and
    ``counter`` are not used.
    """
    refs: tuple[RowRef, ...] = () if parent is None else (parent,) if isinstance(parent, RowRef) else tuple(parent)
    expected = _PARENT_TABLE.get(table, ())
    expected = (expected,) if isinstance(expected, str) else expected
    if sorted(r.table for r in refs) != sorted(expected):
        raise ValueError(f"row parents do not match the parent tables of {table}")
    # the declared order of the parent tables, not the caller's, so the first parent is always the same one
    refs = tuple(sorted(refs, key=lambda r: expected.index(r.table)))
    parents = tuple((schema.parent_column(table, r.table), r) for r in refs)
    if skip_reason is not None:
        if values:
            raise ValueError("a skip row carries no values")
        return O3Row(
            table=table, natural_key={}, natural_scope=_NATURAL_SCOPE[table], source_table=source_table,
            source_key=str(source_key), patient_source_key=str(bundle.patient.ctr_patient_ser), owned={}, shared={},
            parents=parents, skip_reason=skip_reason)
    declared = TABLE_COLUMNS[table]
    if set(values) != set(declared.owned) | set(declared.shared):
        raise ValueError(f"row values do not match the declared columns of {table}")
    # the one place a value name becomes an O3 code (#253); the natural key reads the same converted values
    # a multi column goes to ``sets`` / ``shared_sets`` as a tuple of codes, never into ``owned`` / ``shared`` (#270)
    multi = {c for c in declared.owned + declared.shared if schema.is_multi(table, schema.column(table, c))}
    converted = {c: schema.coded_set(table, schema.column(table, c), values[c]) if c in multi
                 else schema.coded_value(table, schema.column(table, c), values[c])
                 for c in declared.owned + declared.shared}
    owned = {schema.column(table, c): converted[c] for c in declared.owned if c not in multi}
    shared = {schema.column(table, c): converted[c] for c in declared.shared if c not in multi}
    sets = {schema.column(table, c): converted[c] for c in declared.owned if c in multi}
    shared_sets = {schema.column(table, c): converted[c] for c in declared.shared if c in multi}
    return O3Row(
        table=table,
        natural_key={schema.column(table, c): converted[c] for c in _NATURAL_CODES.get(table, ())},
        natural_scope=_NATURAL_SCOPE[table],
        source_table=source_table,
        source_key=str(source_key),
        patient_source_key=str(bundle.patient.ctr_patient_ser),
        owned=owned,
        shared=shared,
        parents=parents,
        facts=facts or RowFacts(),
        unmapped=_unmapped(counter) if counter else (),
        sets=sets,
        shared_sets=shared_sets,
    )


def _patient_ref(bundle: PatientBundle) -> RowRef:
    return RowRef(PATIENT, str(bundle.patient.ctr_patient_ser))


def _course_of(bundle: PatientBundle, plan: PlanRecord) -> CourseRecord:
    for course in bundle.courses:
        if course.ctr_course_ser == plan.ctr_course_ser:
            return course
    raise ValueError("plan without a course in the bundle")


def _plan_class(bundle: PatientBundle, plan: PlanRecord, maps: AriaMaps) -> str:
    return rules.classify_plan(plan, bundle.records_of(plan), maps)


# ------------------------------------------------------------------ builders

def build_patient_row(
    bundle: PatientBundle, maps: AriaMaps, schema: RowSchema, patids: str | None = DEFAULT_PATIDS,
) -> O3Row:
    """The ``Patient`` row (spec 5.1).

    MRN is ``DimPatient.PatientId`` unchanged (None when blank); ``PatIDS`` is ``patids``, ``Aria`` when blank.
    ``PatIDS`` is set on insert only: the writer never overwrites it, and an existing Patient whose stored value
    differs from this one refuses the patient (``o3_writer.REFUSAL_PATIDS``).
    Dates are ``date`` values, ``AgeAtDeath`` needs both dates, ``EthnicityId`` is ``Hispanic or Latino`` when the
    race label is Hispanic (which then leaves the race set, the value table ``Patient_Race``, empty). Natural key:
    MRN (scope ``root``).

    Parameters
    ----------
    bundle : PatientBundle
        The patient's DWH bundle.
    maps : AriaMaps
        The coded maps.
    schema : RowSchema
        The column-name resolver.
    patids : str | None, optional
        The ``PatIDS`` value; blank or None gives ``Aria``.

    Returns
    -------
    O3Row
        The row; ``unmapped`` counts the sex and race labels that map to NULL (never the ethnicity map).
    """
    p = bundle.patient
    counter = UnmappedCounter()
    counter.record(maps.sex, p.gender)
    counter.record(maps.race, p.race)  # race only: the ethnicity map lists every race label (review-1 N1)
    dob = _date(p.date_of_birth)
    values = {
        "Patient_MRN": _text(p.patient_id),
        "Patient_PatIDS": _text(patids) or DEFAULT_PATIDS,
        "Patient_DateOfBirth": dob,
        "Patient_YearOfBirth": None if dob is None else dob.year,
        "Patient_DateOfDeath": rules.date_of_death(p),
        "Patient_AgeAtDeath": rules.age_at_death(p),
        "Patient_CauseOfDeath": _text(p.death_cause),
        "Patient_SexAtBirth": maps.sex.lookup(p.gender),
        "Patient_Race": maps.race.lookup(p.race),
        "Patient_Ethnicity": maps.ethnicity.lookup(p.race),
    }
    return _make_row(schema, PATIENT, values, bundle=bundle, source_table="DimPatient", source_key=p.ctr_patient_ser,
                     parent=None, counter=counter)


def build_patient_information_row(bundle: PatientBundle, maps: AriaMaps, schema: RowSchema) -> O3Row:
    """The ``PatientInformation`` snapshot row (spec 5.2): the patient's only row, a child of ``Patient``.

    ``DateOfRecord`` is the date of ``DimPatient.HstryDateTime``. ``AgeAtRecord`` is the age at ``DateOfRecord``
    (``rules.age_years``, 4 places), NULL when the date of birth or ``DateOfRecord`` is NULL or ``DateOfRecord`` is
    before the date of birth. The other columns come from the
    DWH patient (vital status, clinical trial, postal code, language); the rest are not set.

    Parameters
    ----------
    bundle : PatientBundle
        The patient's DWH bundle.
    maps : AriaMaps
        The coded maps.
    schema : RowSchema
        The column-name resolver.

    Returns
    -------
    O3Row
        The row; ``unmapped`` counts a language that maps to NULL.
    """
    p = bundle.patient
    counter = UnmappedCounter()
    counter.record(maps.language, p.language)
    record_date = _date(p.hstry_datetime)
    age = None if record_date is None else rules.age_years(record_date, p.date_of_birth)
    values = {
        "PatientInformation_DateOfRecord": record_date,
        "PatientInformation_AgeAtRecord": age,
        "PatientInformation_VitalStatus": rules.vital_status(p),
        "PatientInformation_HasBeenOnAnyClinicalTrial": rules.has_been_on_clinical_trial(p),
        "PatientInformation_PostalCodeDomicile": _text(p.postal_code),
        "PatientInformation_LanguageSpokenAtHome": maps.language.lookup(p.language),
    }
    return _make_row(schema, PATIENT_INFORMATION, values, bundle=bundle, source_table="DimPatient",
                     source_key=p.ctr_patient_ser, parent=_patient_ref(bundle), counter=counter)


def build_course_row(bundle: PatientBundle, course: CourseRecord, maps: AriaMaps, schema: RowSchema) -> O3Row:
    """The ``RTCourse`` row (spec 5.3, 5.4), a child of ``Patient``; natural key (patient, Name).

    The first delivered record gives ``DateOfRecord`` and ``AgeAtRecord``; the facility comes from
    ``rules.course_facility`` (name kept when the hospital is not on ``facilities.json``, then postal code and
    address are NULL); the objective from ``rules.course_objective`` over the course's EBRT plans.

    Parameters
    ----------
    bundle : PatientBundle
        The patient's DWH bundle.
    course : CourseRecord
        A course of ``bundle``.
    maps : AriaMaps
        The coded maps.
    schema : RowSchema
        The column-name resolver.

    Returns
    -------
    O3Row
        The row; ``facts`` carry the objective and facility sources, ``unmapped`` a course intent that leaves the
        objective NULL and (once, as ``<other>``) a hospital name that is not on the facility map.
    """
    plans = bundle.plans_of(course)
    records = [r for plan in plans for r in bundle.records_of(plan)]
    counter = UnmappedCounter()
    first = rules.first_delivered(records)
    record_date = None if first is None else first.record_time.date()
    age = None if record_date is None else rules.age_years(record_date, bundle.patient.date_of_birth)
    facility = rules.course_facility(records, plans, maps)
    address = facility.facility
    ebrt_plans = [p for p in plans if _plan_class(bundle, p, maps) == "ebrt"]
    objective = rules.course_objective(course.intent_label, ebrt_plans, maps)
    if objective.value is None:  # an intent label the schedule fallback made up for is not unmapped
        counter.record(maps.course_intent, course.intent_label)
    if facility.hospital_name is not None and address is None:
        _record_other(counter, "facilities")
    values = {
        "RTCourse_Name": _text(course.course_id),
        "RTCourse_DateOfRecord": record_date,
        "RTCourse_AgeAtRecord": age,
        "RTCourse_Facility": facility.hospital_name,
        "RTCourse_FacilityPostalCode": None if address is None else address.postal_code,
        "RTCourse_FacilityAddress": None if address is None else address.address,
        "RTCourse_Objective": objective.value,
        "RTCourse_NSessionsInCourse": rules.count_sessions(records),
        "RTCourse_InvolvesReIrradiation": None,
    }
    facts = RowFacts(objective_source=objective.source, facility_source=facility.source)
    return _make_row(schema, COURSE, values, bundle=bundle, source_table="DimCourse", source_key=course.ctr_course_ser,
                     parent=_patient_ref(bundle), facts=facts, counter=counter)


def build_plan_row(bundle: PatientBundle, plan: PlanRecord, maps: AriaMaps, schema: RowSchema) -> O3Row:
    """The ``RTTreatedPlan`` row (spec 5.5), a child of its course; natural key ``DicomPlanUID`` (scope
    ``patient_checked``).

    ``PatientPositionId`` is the one shared column (``position_to_o3`` of ``TreatmentOrientation``). The ingest-owned
    ``DoseCalculationVoxelSize``, ``DicomDoseUID``, ``DicomStructureSetUID`` and ``DicomImageSeriesUID`` are not set.

    Parameters
    ----------
    bundle : PatientBundle
        The patient's DWH bundle.
    plan : PlanRecord
        A treated plan of ``bundle``.
    maps : AriaMaps
        The coded maps.
    schema : RowSchema
        The column-name resolver.

    Returns
    -------
    O3Row
        The row; ``facts`` carry the plan class, the dose-category path and the unknown-site flag.

    Raises
    ------
    ValueError
        The plan's course is not in the bundle.
    """
    course = _course_of(bundle, plan)
    records = bundle.records_of(plan)
    category = rules.dose_delivery_category(plan, course, records, bundle.billing_days, maps,
                                            rules.other_srs_days(bundle, plan))
    counter = UnmappedCounter()
    position = position_to_o3(plan.treatment_orientation)
    if _text(plan.treatment_orientation) and position is None:
        _record_other(counter, "patient_position")
    values = {
        "RTTreatedPlan_Name": _text(plan.plan_setup_id),
        "RTTreatedPlan_NFractionsIntended": plan.no_fractions,
        "RTTreatedPlan_NFractionsDelivered": rules.n_fractions_delivered(plan, records),
        "RTTreatedPlan_Modality": rules.plan_modality(plan, records, bundle.brachy_of(plan), maps),
        "RTTreatedPlan_DoseDeliveryCategory": category.category,
        "RTTreatedPlan_IsPlanSum": 0,
        "RTTreatedPlan_IsPlanRepCumulativePhase": 0,
        "RTTreatedPlan_IsPlanRepCumulativeCourse": 0,
        "RTTreatedPlan_DicomPlan_UID": _text(plan.plan_uid),
        "RTTreatedPlan_AdaptationOrRevision": None,
        "RTTreatedPlan_ReasonForAdaptationOrRevision": None,
        "RTTreatedPlan_PatientPosition": position,
    }
    facts = RowFacts(plan_class=_plan_class(bundle, plan, maps), dose_category_path=category.path,
                     site_unknown=category.site_unknown)
    return _make_row(schema, PLAN, values, bundle=bundle, source_table="DimPlan", source_key=plan.ctr_plan_setup_ser,
                     parent=RowRef(COURSE, str(course.ctr_course_ser)), facts=facts, counter=counter)


def build_plan_details_row(bundle: PatientBundle, plan: PlanRecord, maps: AriaMaps, schema: RowSchema) -> O3Row | None:
    """The details row of a plan (spec 5.6): ``RTTreatedPlanDetailsXRT`` for an EBRT plan,
    ``RTTreatedPlanDetailsBrachytherapy`` for a brachy plan, None for a RADPHARM plan.

    The XRT Delivery Device is the shared set (value table ``RTTreatedPlanDetailsXRT_DeliveryDevice``):
    ``delivery_device_map.json`` by the treating machine's ``MachineId`` (an empty set when there is no real machine
    or it is unmapped). The brachytherapy delivery device is an empty set.
    Natural key: the plan's only details row (empty ``natural_key``, scope ``parent``). ``unmapped`` counts an
    ``RTTreatmentTechnique`` that leaves the technique NULL, and ``xrt_energy`` (``<other>``, once per plan) when
    the energy ends NULL and ``rules.has_dropped_energy`` (an electron or proton record below 500 keV).

    Parameters
    ----------
    bundle : PatientBundle
        The patient's DWH bundle.
    plan : PlanRecord
        A treated plan of ``bundle``.
    maps : AriaMaps
        The coded maps.
    schema : RowSchema
        The column-name resolver.

    Returns
    -------
    O3Row | None
        The row, or None for a RADPHARM plan.
    """
    records = bundle.records_of(plan)
    plan_class = rules.classify_plan(plan, records, maps)
    if plan_class == "radpharm":
        return None
    counter = UnmappedCounter()
    parent = RowRef(PLAN, str(plan.ctr_plan_setup_ser))
    facts = RowFacts(plan_class=plan_class)
    if plan_class == "brachy":
        counter.record(maps.brachy_technique, plan.treatment_technique)
        isotope = rules.dominant_brachy_isotope(bundle.brachy_of(plan), maps)
        if isotope is not None and not isotope.resolved:
            _record_other(counter, "brachy_sources")
        values = {
            "RTTreatedPlanDetailsBrachytherapy_Technique": rules.brachy_technique(plan, maps),
            "RTTreatedPlanDetailsBrachytherapy_DeliveryDevice": None,
            "RTTreatedPlanDetailsBrachytherapy_Energy": None if isotope is None else isotope.name,
        }
        return _make_row(schema, BRACHY_DETAILS, values, bundle=bundle, source_table="DimPlan",
                         source_key=plan.ctr_plan_setup_ser, parent=parent, facts=facts, counter=counter)
    technique = rules.xrt_technique(plan, records, maps)
    if technique is None:
        counter.record(maps.xrt_technique, plan.rt_treatment_technique)
    energy = rules.xrt_energy(plan, records, maps)
    if energy is None and rules.has_dropped_energy(records):
        _record_other(counter, "xrt_energy")
    machine = rules.treating_machine(records)
    device = None if machine is None else delivery_device_for(maps.delivery_devices, machine.machine_id)
    if machine is not None and device is None:
        _record_other(counter, "delivery_device")
    values = {
        "RTTreatedPlanDetailsXRT_Technique": technique,
        "RTTreatedPlanDetailsXRT_IMRTLeafMotion": None,
        "RTTreatedPlanDetailsXRT_Energy": energy,
        "RTTreatedPlanDetailsXRT_DeliveryDevice": device,
    }
    return _make_row(schema, XRT_DETAILS, values, bundle=bundle, source_table="DimPlan",
                     source_key=plan.ctr_plan_setup_ser, parent=parent, facts=facts, counter=counter)


def build_target_dose_row(bundle: PatientBundle, plan: PlanRecord, maps: AriaMaps, schema: RowSchema) -> O3Row | None:
    """The ``RTTreatedPlanTargetDose`` row (spec 5.6), for an EBRT plan with a ``VolumeId`` and a
    ``PrimaryRefPointPlanned``; None otherwise.

    ``VolumeDose`` is the planned dose to the primary reference point (in Gy for EBRT), not a volume
    prescription. ``DoseUnitId`` is ``CGE`` for a proton plan (``TreatmentType`` Proton or Proton modality), else
    ``Gy``. Natural key: (plan, ``VolumeName``) (scope ``parent``). A zero dose is still a dose.

    Parameters
    ----------
    bundle : PatientBundle
        The patient's DWH bundle.
    plan : PlanRecord
        A treated plan of ``bundle``.
    maps : AriaMaps
        The coded maps.
    schema : RowSchema
        The column-name resolver.

    Returns
    -------
    O3Row | None
        The row; a skip row (``SKIP_DOSE_IMPLAUSIBLE``) when the dose is below 0 or above ``rules.DOSE_MAX_GY``; None
        when the plan is not an EBRT plan or lacks the volume or the dose.
    """
    records = bundle.records_of(plan)
    if rules.classify_plan(plan, records, maps) != "ebrt":
        return None
    volume, dose = _text(plan.volume_id), _decimal(plan.primary_ref_point_planned)
    if volume is None or dose is None:
        return None
    parent = RowRef(PLAN, str(plan.ctr_plan_setup_ser))
    if rules.is_implausible_dose(dose):
        return _skip_row(schema, TARGET_DOSE, bundle, source_table="DimPlan", source_key=plan.ctr_plan_setup_ser,
                         parent=parent, reason=SKIP_DOSE_IMPLAUSIBLE)
    modality = rules.plan_modality(plan, records, bundle.brachy_of(plan), maps)
    proton = (plan.treatment_type or "").strip().casefold() == "proton" or modality == "Proton"
    values = {
        "RTTreatedPlanTargetDose_VolumeName": volume,
        "RTTreatedPlanTargetDose_VolumeDose": dose,
        "RTTreatedPlanTargetDose_DoseUnit": "CGE" if proton else "Gy",
    }
    return _make_row(schema, TARGET_DOSE, values, bundle=bundle, source_table="DimPlan",
                     source_key=plan.ctr_plan_setup_ser, parent=parent, facts=RowFacts(plan_class="ebrt"))


def _skip_row(
    schema: RowSchema, table: str, bundle: PatientBundle, *, source_table: str, source_key: int,
    parent: RowRef | tuple[RowRef, ...], reason: str,
) -> O3Row:
    return _make_row(schema, table, {}, bundle=bundle, source_table=source_table, source_key=source_key,
                     parent=parent, skip_reason=reason)


def build_prescription_rows(
    bundle: PatientBundle, prescription: PrescriptionRecord, course: CourseRecord, maps: AriaMaps, schema: RowSchema,
) -> tuple[O3Row, ...]:
    """The rows of one Approved prescription hanging from ``course`` (Prescription and Phase spec 5): the
    ``RTPrescription`` row, the ``RTPhase`` row, then per role-2 anatomy with a total-dose item its
    ``RTPrescriptionTargetDose`` and ``RTPhaseTargetDose`` rows (in ``ctrPrescriptionAnatomySer`` order).

    ``RTPrescription`` has two parents (the course, then the patient); the other three tables one each. All four use
    natural scope ``none``. ``Name`` is ``PrescriptionName``, else the first linked plan's ``PlanSetupId``;
    ``DateOfRecord`` is the date of ``ApprovedOn`` and ``AgeAtRecord`` the age at it; the flags are 0 / 1 / 0
    (plan, phase, course cumulative) and the sessions-per columns NULL. ``RTPhase`` ``ModalityId`` and
    ``TechniqueId`` come from the linked plans (``rules.phase_modality``, ``rules.phase_technique``); its
    ``unmapped`` counts ``rx_technique`` once as ``<other>`` only when the label is off the map's allowed list.
    ``VolumeDose`` is a ``Decimal`` in Gy and ``DoseUnitId`` is always ``Gy``.

    A prescription-level skip (``rules.prescription_skip_reason``) turns every one of those rows, target doses
    included, into a skip row with the same reason, so no real child row of a skipped prescription exists. An
    anatomy-level skip turns only that anatomy's two target-dose rows into skip rows, their parents the real
    prescription and phase rows.

    Parameters
    ----------
    bundle : PatientBundle
        The patient's DWH bundle.
    prescription : PrescriptionRecord
        An Approved prescription of ``bundle``.
    course : CourseRecord
        The course the rows hang from (``rules.placed_courses(...)[0]``).
    maps : AriaMaps
        The coded maps.
    schema : RowSchema
        The column-name resolver.

    Returns
    -------
    tuple[O3Row, ...]
        Parents before children.

    Raises
    ------
    AmbiguousSourceRow
        The anatomy rows of the prescription are ambiguous (``rules.target_doses``).
    """
    linked = rules.linked_plans(bundle, prescription)
    reason = rules.prescription_skip_reason(prescription, linked)
    doses = rules.target_doses(bundle.anatomies_of(prescription))
    serial = prescription.ctr_prescription_ser
    course_ref = RowRef(COURSE, str(course.ctr_course_ser))
    rx_parents = (course_ref, _patient_ref(bundle))
    rx_ref, phase_ref = RowRef(PRESCRIPTION, str(serial)), RowRef(PHASE, str(serial))
    if reason is not None:
        built = [_skip_row(schema, PRESCRIPTION, bundle, source_table="DimPrescription", source_key=serial,
                           parent=rx_parents, reason=reason),
                 _skip_row(schema, PHASE, bundle, source_table="DimPrescription", source_key=serial,
                           parent=course_ref, reason=reason)]
        for dose in doses:
            built.append(_skip_row(schema, PRESCRIPTION_TARGET_DOSE, bundle, source_table="DimPrescriptionAnatomy",
                                   source_key=dose.ctr_prescription_anatomy_ser, parent=rx_ref, reason=reason))
            built.append(_skip_row(schema, PHASE_TARGET_DOSE, bundle, source_table="DimPrescriptionAnatomy",
                                   source_key=dose.ctr_prescription_anatomy_ser, parent=phase_ref, reason=reason))
        return tuple(built)
    name = rules.prescription_name(prescription, linked)
    record_date = rules.approval_date(prescription)
    age = rules.age_years(record_date, bundle.patient.date_of_birth)
    technique = rules.phase_technique(bundle, linked, prescription, maps)
    counter = UnmappedCounter()
    if technique.rx_unmapped:   # never ``counter.record(maps.rx_technique, ...)``: it counts allowed labels too
        _record_other(counter, "rx_technique")
    prescription_values = {
        "RTPrescription_Name": name,
        "RTPrescription_NTxSessions": prescription.number_of_fractions,
        "RTPrescription_DateOfRecord": record_date,
        "RTPrescription_AgeAtRecord": age,
        "RTPrescription_IsPlanPrescription": 0,
        "RTPrescription_IsPhasePrescription": 1,
        "RTPrescription_IsCourseCumulativePrescription": 0,
        "RTPrescription_NSessionsPerDay": None,
        "RTPrescription_NSessionsPerWeek": None,
    }
    phase_values = {
        "RTPhase_Name": name,
        "RTPhase_DateOfRecord": record_date,
        "RTPhase_AgeAtRecord": age,
        "RTPhase_NumberOfFractions": prescription.number_of_fractions,
        "RTPhase_Modality": rules.phase_modality(bundle, linked, maps),
        "RTPhase_Technique": technique.technique,
    }
    built = [
        _make_row(schema, PRESCRIPTION, prescription_values, bundle=bundle, source_table="DimPrescription",
                  source_key=serial, parent=rx_parents),
        _make_row(schema, PHASE, phase_values, bundle=bundle, source_table="DimPrescription", source_key=serial,
                  parent=course_ref, counter=counter),
    ]
    for dose in doses:
        key = dose.ctr_prescription_anatomy_ser
        if dose.skip_reason is not None:
            built.append(_skip_row(schema, PRESCRIPTION_TARGET_DOSE, bundle, source_table="DimPrescriptionAnatomy",
                                   source_key=key, parent=rx_ref, reason=dose.skip_reason))
            built.append(_skip_row(schema, PHASE_TARGET_DOSE, bundle, source_table="DimPrescriptionAnatomy",
                                   source_key=key, parent=phase_ref, reason=dose.skip_reason))
            continue
        for table, prefix, parent in ((PRESCRIPTION_TARGET_DOSE, "RTPrescriptionTargetDose", rx_ref),
                                      (PHASE_TARGET_DOSE, "RTPhaseTargetDose", phase_ref)):
            values = {
                f"{prefix}_VolumeName": dose.volume_name,
                f"{prefix}_VolumeDose": dose.dose,
                f"{prefix}_DoseUnit": rules.TARGET_DOSE_UNIT,
            }
            built.append(_make_row(schema, table, values, bundle=bundle, source_table="DimPrescriptionAnatomy",
                                   source_key=key, parent=parent))
    return tuple(built)


@dataclass(frozen=True)
class BuiltBundle:
    """One patient's built rows and the report facts that come from no row (Prescription and Phase spec 8).

    Attributes
    ----------
    rows : tuple[O3Row, ...]
        Every row, parents before children, skip rows included.
    status_counts : tuple[tuple[str, int], ...]
        ``(status label, count)`` of the reached prescriptions that are not Approved, sorted by label (``Retired``,
        ``Draft``, ``ErrorOut``, ``Reviewed``, ``<null>``, ``<other>``). The caller adds them to the report only for a
        patient it commits.
    several_courses : int
        Approved prescriptions linked to more than one loaded course (the rows are written once, in the earliest
        course); a count for the report, committed patients only.
    unapproved : tuple[tuple[str, int], ...]
        ``(status label, ctrPrescriptionSer)`` of each reached non-Approved prescription, sorted; the spec 6 lookup of
        loaded prescriptions that left Approved. Serials are for a parameterized query only, never for the report.
    covered_keys : tuple[tuple[str, str, str], ...]
        ``(O3Table, SourceTable, SourceKey)`` of both target-dose tables for every anatomy serial (any role or item)
        of each skipped Approved prescription (#232). A row loaded in an earlier run under such an anatomy is then
        not an orphan; these keys are not skips (no count, no ``--private-report`` line). Committed patients only.
    """

    rows: tuple[O3Row, ...]
    status_counts: tuple[tuple[str, int], ...] = ()
    several_courses: int = 0
    unapproved: tuple[tuple[str, int], ...] = ()
    covered_keys: tuple[tuple[str, str, str], ...] = ()


def build_bundle(
    bundle: PatientBundle, maps: AriaMaps, schema: RowSchema, *, patids: str | None = DEFAULT_PATIDS,
) -> BuiltBundle:
    """Every row of one patient, parents before children, with the bundle-level facts.

    Order: ``Patient``, ``PatientInformation``, then per course (bundle order) the ``RTCourse`` row followed, per
    plan of the course, by its ``RTTreatedPlan`` row, details row and target dose row (when they exist), and then,
    for every Approved prescription placed in that course (bundle order, ``build_prescription_rows``), its
    ``RTPrescription``, ``RTPhase`` and target-dose rows. A bundle without prescriptions yields exactly the rows
    ``build_bundle_rows`` always did.

    Parameters
    ----------
    bundle : PatientBundle
        The patient's DWH bundle.
    maps : AriaMaps
        The coded maps.
    schema : RowSchema
        The column-name resolver, built once per run.
    patids : str | None, optional
        The ``Patient.PatIDS`` value; blank or None gives ``Aria``.

    Returns
    -------
    BuiltBundle
        The rows and the facts.

    Raises
    ------
    AmbiguousSourceRow
        A prescription or anatomy source row is not unique (``rules.check_unambiguous_sources``, over every status);
        the caller refuses the patient. Raised before any row is built. A ``ValueError`` subclass: catch it before
        any generic ``ValueError`` handler.
    ValueError
        A plan's course is not in the bundle, or an Approved prescription names no course of the bundle (the reader
        never produces either).
    """
    rules.check_unambiguous_sources(bundle)
    course_serials = {c.ctr_course_ser for c in bundle.courses}
    if any(p.ctr_course_ser not in course_serials for p in bundle.plans):
        raise ValueError("plan without a course in the bundle")
    selection = rules.select_prescriptions(bundle)
    by_course: dict[int, list[PrescriptionRecord]] = {}
    several = 0
    for prescription in selection.approved:
        placed = rules.placed_courses(bundle, prescription)
        if not placed:
            raise ValueError("prescription without a course in the bundle")
        several += len(placed) > 1
        by_course.setdefault(placed[0].ctr_course_ser, []).append(prescription)
    built = [build_patient_row(bundle, maps, schema, patids), build_patient_information_row(bundle, maps, schema)]
    covered: list[tuple[str, str, str]] = []
    for course in bundle.courses:
        built.append(build_course_row(bundle, course, maps, schema))
        for plan in bundle.plans_of(course):
            built.append(build_plan_row(bundle, plan, maps, schema))
            for row in (build_plan_details_row(bundle, plan, maps, schema),
                        build_target_dose_row(bundle, plan, maps, schema)):
                if row is not None:
                    built.append(row)
        for prescription in by_course.get(course.ctr_course_ser, ()):
            prescription_rows = build_prescription_rows(bundle, prescription, course, maps, schema)
            built.extend(prescription_rows)
            if prescription_rows[0].skip_reason is not None:
                for serial in sorted({a.ctr_prescription_anatomy_ser for a in bundle.anatomies_of(prescription)}):
                    covered.extend((table, "DimPrescriptionAnatomy", str(serial))
                                   for table in (PRESCRIPTION_TARGET_DOSE, PHASE_TARGET_DOSE))
    return BuiltBundle(rows=tuple(built), status_counts=selection.status_counts, several_courses=several,
                       unapproved=selection.unapproved, covered_keys=tuple(dict.fromkeys(covered)))


def build_bundle_rows(
    bundle: PatientBundle, maps: AriaMaps, schema: RowSchema, *, patids: str | None = DEFAULT_PATIDS,
) -> tuple[O3Row, ...]:
    """The rows of ``build_bundle`` alone (kept for callers that need no bundle-level facts).

    Parameters
    ----------
    bundle : PatientBundle
        The patient's DWH bundle.
    maps : AriaMaps
        The coded maps.
    schema : RowSchema
        The column-name resolver, built once per run.
    patids : str | None, optional
        The ``Patient.PatIDS`` value; blank or None gives ``Aria``.

    Returns
    -------
    tuple[O3Row, ...]
        ``build_bundle(...).rows``.

    Raises
    ------
    AmbiguousSourceRow, ValueError
        As ``build_bundle``.
    """
    return build_bundle(bundle, maps, schema, patids=patids).rows


if __name__ == "__main__":
    pass
