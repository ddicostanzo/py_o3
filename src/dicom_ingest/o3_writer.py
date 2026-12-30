"""Write one plan's DICOM facts, structures and DVH results into the O3 MSSQL database.

One connection and one transaction per plan. Patient and plan matching refuse on any ambiguity before a
write. Every statement is parameterized; SQL text holds only literal table and column names. Nothing logged
here carries an MRN, UID, ROI name, path or exception message (see ``dicom_ingest.run_log``).

The coded ``...Id`` columns hold the O3 NumericCode (#253), each code taken from that column's own attribute
(``coded_values.code_for``). ``write_plan`` resolves every code of a plan before it connects, so a name that does
not resolve refuses the plan by exception class name (``UnknownStandardValue``) before anything is written.

The plan columns, the structures and the DVH rows are each read first and written only when they differ, so a
repeated ingest adds no temporal history and keeps the row ids.
"""
from __future__ import annotations

import contextlib
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

from dicom_ingest import run_log
from dicom_ingest.coded_values import (
    COMPARISON_EQUAL,
    COMPARISON_TYPE_ATTRIBUTE,
    DELIVERY_DEVICE_ATTRIBUTE,
    DELIVERY_DEVICE_COLUMN,
    DELIVERY_DEVICE_VALUE_TABLE,
    DOSE_UNITS,
    DOSE_UNITS_ATTRIBUTE,
    HISTORY_USER,
    PATIENT_POSITION_ATTRIBUTE,
    STRUCTURE_TYPE_ATTRIBUTE,
    XRT_TABLE,
    code_for,
    delivery_device_for,
    normalize_delivery_device_map,
    position_to_o3,
    structure_type_to_o3,
)
from dicom_ingest.models import PlanFacts, PlanOutcome, PlanStatus, SlotResult
from dicom_ingest.slots import RX_TYPES
from sql import o3_probes
from sql.data_model_to_sql.foreign_keys import value_table_parent_column

logger = logging.getLogger(__name__)

CODED_FK_PARENT_TABLE = o3_probes.CODED_FK_PARENT_TABLE
CODED_FK_COLUMN = "SexAtBirthId"  # the DDL name of Patient_SexAtBirth

_SELECT_PATIENT = "SELECT PatientId FROM Patient WHERE MRN = ?"
_SELECT_PLAN = (
    "SELECT p.RTTreatedPlanId, c.PatientId FROM RTTreatedPlan p "
    "JOIN RTCourse c ON c.RTCourseId = p.RTCourseId WHERE p.DicomPlanUID = ?"
)
# The Delivery Device value set (#270 D5, D8, D9). Table and column names come from the DDL rules; every value is
# a parameter. The plan's XRT rows are listed without a lock; each row is then locked by its identity
# (UPDLOCK, HOLDLOCK on the primary key, as load-aria locks a parent row) before its set is read. A HOLDLOCK on
# ``RTTreatedPlanId`` would take range locks on its index, or on the whole XRT table in a database built before the
# foreign key indexes, until the plan commits.
# Two concepts, equal by design (the value table's foreign key references the identity): the XRT table's own identity
# column, and the parent-id column of its value table.
_XRT_IDENTITY_COLUMN = f"{XRT_TABLE}Id"
_XRT_PARENT_COLUMN = value_table_parent_column(XRT_TABLE)
_SELECT_XRT_ROWS = f"SELECT {_XRT_IDENTITY_COLUMN} FROM {XRT_TABLE} WHERE RTTreatedPlanId = ?"
_LOCK_XRT_ROW = (
    f"SELECT {_XRT_IDENTITY_COLUMN} FROM {XRT_TABLE} WITH (UPDLOCK, HOLDLOCK) WHERE {_XRT_IDENTITY_COLUMN} = ?"
)
_SELECT_DEVICE_SET = (
    f"SELECT {DELIVERY_DEVICE_COLUMN} FROM {DELIVERY_DEVICE_VALUE_TABLE} WHERE {_XRT_PARENT_COLUMN} = ?"
)
_INSERT_DEVICE = (
    f"INSERT INTO {DELIVERY_DEVICE_VALUE_TABLE} ({_XRT_PARENT_COLUMN}, {DELIVERY_DEVICE_COLUMN}, HistoryUser) "
    "VALUES (?, ?, ?)"
)
_STAMP_DEVICE = (
    f"UPDATE {DELIVERY_DEVICE_VALUE_TABLE} SET HistoryUser = ? "
    f"WHERE {_XRT_PARENT_COLUMN} = ? AND {DELIVERY_DEVICE_COLUMN} = ?"
)
_DELETE_DEVICE = (
    f"DELETE FROM {DELIVERY_DEVICE_VALUE_TABLE} WHERE {_XRT_PARENT_COLUMN} = ? AND {DELIVERY_DEVICE_COLUMN} = ?"
)
_SELECT_STRUCTURES = (
    "SELECT RTPlanningStructureSet.Name, RTPlanningStructureSet.DICOMRS, RTPlanningStructure.Name, "
    "RTPlanningStructure.LocInstName, RTPlanningStructure.TypeId, RTPlanningStructureSet.RTPlanningStructureSetId "
    "FROM RTPlanningStructureSet LEFT JOIN RTPlanningStructure "
    "ON RTPlanningStructure.RTPlanningStructureSetId = RTPlanningStructureSet.RTPlanningStructureSetId "
    "WHERE RTPlanningStructureSet.RTTreatedPlanId = ? ORDER BY RTPlanningStructure.RTPlanningStructureId"
)
_DELETE_STRUCTURES = (
    "DELETE FROM RTPlanningStructure WHERE RTPlanningStructureSetId IN "
    "(SELECT RTPlanningStructureSetId FROM RTPlanningStructureSet WHERE RTTreatedPlanId = ?)"
)
_DELETE_STRUCTURE_SET = "DELETE FROM RTPlanningStructureSet WHERE RTTreatedPlanId = ?"
_INSERT_STRUCTURE_SET = (
    "INSERT INTO RTPlanningStructureSet (RTTreatedPlanId, Name, DICOMRS, HistoryUser) "
    "OUTPUT INSERTED.RTPlanningStructureSetId VALUES (?, ?, ?, ?)"
)
_INSERT_STRUCTURE = (
    "INSERT INTO RTPlanningStructure (RTPlanningStructureSetId, Name, LocInstName, TypeId, HistoryUser) "
    "VALUES (?, ?, ?, ?, ?)"
)
_SELECT_CURVES = (
    "SELECT DVHCurve.StructureName, DVHCurve.Volume, DVHCurve.DoseUnitsId, DVHCurve.AlphaBeta, DVHCurve.MinDose, "
    "DVHCurve.MaxDose, DVHCurve.MeanDose, DVHCurve.STDevDose, DVHCurve.MedianDose, DVHCurve.CumulativeDVH, "
    "DVHIngestSource.Template, DVHIngestSource.ROIName, DVHIngestSource.ROINumber, DVHIngestSource.InGridFraction, "
    "DVHIngestSource.TotalVolumeCC FROM DVHCurve LEFT JOIN DVHIngestSource "
    "ON DVHIngestSource.DVHCurveId = DVHCurve.DVHCurveId WHERE DVHCurve.RTTreatedPlanId = ? "
    "ORDER BY DVHCurve.DVHCurveId"
)
_SELECT_METRICS = (
    "SELECT StructureName, Name, Value, ComparisonTypeId FROM DVHMetric WHERE RTTreatedPlanId = ? "
    "ORDER BY DVHMetricId"
)
_DELETE_SIDECAR = (
    "DELETE FROM DVHIngestSource WHERE DVHCurveId IN (SELECT DVHCurveId FROM DVHCurve WHERE RTTreatedPlanId = ?)"
)
_DELETE_METRICS = "DELETE FROM DVHMetric WHERE RTTreatedPlanId = ?"
_DELETE_CURVES = "DELETE FROM DVHCurve WHERE RTTreatedPlanId = ?"
_INSERT_CURVE = (
    "INSERT INTO DVHCurve (RTTreatedPlanId, StructureName, Volume, DoseUnitsId, AlphaBeta, MinDose, MaxDose, "
    "MeanDose, STDevDose, MedianDose, CumulativeDVH, HistoryUser) OUTPUT INSERTED.DVHCurveId "
    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
)
_INSERT_SIDECAR = (
    "INSERT INTO DVHIngestSource (DVHCurveId, Template, ROIName, ROINumber, InGridFraction, TotalVolumeCC, "
    "HistoryUser) VALUES (?, ?, ?, ?, ?, ?, ?)"
)
_INSERT_METRIC = (
    "INSERT INTO DVHMetric (RTTreatedPlanId, StructureName, Name, Value, ComparisonTypeId, HistoryUser) "
    "VALUES (?, ?, ?, ?, ?, ?)"
)

# Fields a written slot must carry; every matching DVHCurve / DVHIngestSource column is NOT NULL.
_REQUIRED_SLOT_FIELDS = (
    "volume_cc", "min_dose", "max_dose", "mean_dose", "stdev_dose", "median_dose", "curve",
    "in_grid_fraction", "total_volume_cc",
)


REASON_SLOT_INCOMPLETE = "slot result incomplete"
REASON_EVERY_SLOT_FAILED = "every DVH slot failed"
REASON_CLI_TARGET_SLOT = "a DVH slot came from --target (dry run only)"
_SLOT_FAILURE_PREFIX = "DVH computation failed ("


def slot_failure_reason(exc: BaseException) -> str:
    """Skip reason of a slot whose contour read or DVH raised: the exception class name only (the message can
    quote PHI)."""
    return f"{_SLOT_FAILURE_PREFIX}{run_log.exception_reason(exc)})"


def pre_db_refusal(facts: PlanFacts, slots: list[SlotResult]) -> str | None:
    """The fixed reason ``write_plan`` refuses a plan for before it connects, or None.

    The dry run calls this too, so both modes refuse the same plans for the same reason. The one writer-only
    refusal is ``REASON_CLI_TARGET_SLOT`` (``write_plan`` checks it itself): a dry run with ``--target`` must pass.

    Args:
        facts: Discovery facts for the plan.
        slots: DVH slots for the plan.

    Returns:
        ``REASON_EVERY_SLOT_FAILED`` when the plan has slots and every one raised (``slot_failure_reason``),
        ``REASON_SLOT_INCOMPLETE`` when a slot to write lacks a NOT NULL field, else None.
    """
    if facts.dvh_status != "ok":
        return None
    if slots and all(s.skip_reason is not None and s.skip_reason.startswith(_SLOT_FAILURE_PREFIX) for s in slots):
        return REASON_EVERY_SLOT_FAILED
    if any(getattr(s, f) is None for s in slots if s.skip_reason is None for f in _REQUIRED_SLOT_FIELDS):
        return REASON_SLOT_INCOMPLETE
    return None


def _same_rows(stored: list[Any], wanted: list[tuple]) -> bool:
    """Whether the rows read back equal the rows to write, in order, with each float as its decimal(19,9) column
    stores it.

    shortcut: text compares exactly, so a value the varchar code page cannot hold is rewritten on every run; upgrade
    when the text columns become nvarchar.
    """
    return [tuple(map(_as_stored, row)) for row in stored] == [tuple(map(_as_stored, row)) for row in wanted]


def _as_stored(value: Any) -> Any:
    if not isinstance(value, float):
        return value
    return Decimal(repr(float(value))).quantize(Decimal("1e-9"), rounding=ROUND_HALF_UP)  # float(): numpy's repr


class O3Unreachable(Exception):
    """``O3Writer.schema_refusal`` could not open its connection or cursor.

    Carries only the class name of the driver or factory error that caused it, never its message (the message can
    quote a connection string or PHI). It is raised outside the ``except`` that caught that error, so its
    ``__cause__`` and ``__context__`` are None and no traceback chains the driver text onto it.

    Parameters
    ----------
    error_class : str
        ``type(original_exception).__name__``.

    Attributes
    ----------
    error_class : str
        The original exception's class name; the CLI prints it in ``o3_probes.MSG_O3``.
    """

    def __init__(self, error_class: str):
        super().__init__(error_class)
        self.error_class = error_class


class _Refused(Exception):
    """Internal: the plan is refused for a fixed, PHI-free reason."""


@dataclass(frozen=True)
class _PlanCodes:
    """The O3 codes one plan binds, resolved before the connection opens.

    Attributes:
        position: ``RTTreatedPlan.PatientPositionId``, or None when the DICOM position is unmapped.
        device: the code written to the value table ``RTTreatedPlanDetailsXRT_DeliveryDevice`` (column
            ``DeliveryDeviceId``), or None when the machine is not in the map.
        structure_types: ``RTPlanningStructure.TypeId`` of each ROI of the structure set, in its order (None for an
            unmapped interpreted type).
        dose_units: ``DVHCurve.DoseUnitsId``.
        comparison: ``DVHMetric.ComparisonTypeId``.
    """

    position: str | None
    device: str | None
    dose_units: str
    comparison: str
    structure_types: list[str | None] = field(default_factory=list)


class O3Writer:
    """Writes plans into O3, one transaction per plan.

    Parameters
    ----------
    connection_factory : Callable[[], Any]
        Returns a new DB-API connection (autocommit off) each call, e.g.
        ``MSSQLConnection.create_connection(ServerToConnect.O3).connection``. Called once per plan.
    template_name : str
        DVH template name stored in ``DVHIngestSource.Template``.
    machine_map : dict[str, str] | None
        Validated TreatmentMachineName -> O3 Delivery Device map (``load_delivery_device_map``). Names match
        case-insensitively, ignoring surrounding whitespace; keys that collide that way raise
        ``DeliveryDeviceMapError``.
    """

    def __init__(self, connection_factory: Callable[[], Any], template_name: str,
                 machine_map: dict[str, str] | None = None):
        self._connection_factory = connection_factory
        self._template_name = template_name
        self._machine_map = normalize_delivery_device_map(machine_map or {})

    def schema_refusal(self) -> str | None:
        """Why this O3 database cannot take the writer's codes, or None (read-only probe, one short connection).

        Computes the packaged schema's expected SHA first (before any connection opens; a missing or unreadable
        schema file raises its own error and no connection is made). Then runs the shared ``sql.o3_probes`` steps
        in order and returns the first failure: the newest ``O3SchemaVersion`` row has that SHA (``phi_allowed`` is
        not required), ``Patient`` and ``StandardValuesLookup`` are visible to the login, and
        ``Patient.SexAtBirthId`` is a foreign key to ``StandardValuesLookup.NumericCode``, and ``Patient`` Race has its
        value table ``Patient_Race`` (#270). Each step catches its own SQL error, so a driver message (it can quote a
        value) is never kept.

        Returns
        -------
        str or None
            The fixed message of the first step that failed; None when all pass.

        Raises
        ------
        O3Unreachable
            The connection factory or ``cursor()`` failed. It carries the original class name only and is raised
            outside the ``except`` that caught the error; a connection that did open is rolled back and closed
            first. The CLI prints ``o3_probes.MSG_O3`` with that class name. Any other error (the schema file, a
            probe bug) propagates unchanged.
        """
        expected_sha = o3_probes.expected_schema_sha256(o3_probes.PACKAGED_SCHEMA_FILE)
        conn = None
        cur = None
        unreachable = ""
        try:
            conn = self._connection_factory()
            cur = conn.cursor()
        except Exception as exc:  # noqa: BLE001 - class name only; the message can quote a connection string
            unreachable = type(exc).__name__
        try:
            if cur is not None:
                return (o3_probes.check_version(cur, expected_sha, require_phi=False)
                        or o3_probes.check_visible(cur)
                        or o3_probes.check_coded_fk(cur, CODED_FK_COLUMN)
                        or o3_probes.check_race_value_table(cur))
        finally:
            self._rollback(conn)  # ends the read transaction
            self._close(conn)
        raise O3Unreachable(unreachable or "NoneType")  # outside the except above: no __cause__ or __context__

    def _resolve_codes(self, facts: PlanFacts) -> _PlanCodes:
        """Every O3 code the plan binds; raises ``UnknownStandardValue`` for a name its attribute does not list."""
        position = position_to_o3(facts.patient_position)
        device = delivery_device_for(self._machine_map, facts.machine_name)
        types: list[str | None] = []
        if facts.structure_set is not None:
            types = [code_for(STRUCTURE_TYPE_ATTRIBUTE, structure_type_to_o3(roi.interpreted_type))
                     for roi in facts.structure_set.rois]
        return _PlanCodes(
            position=code_for(PATIENT_POSITION_ATTRIBUTE, position),
            device=code_for(DELIVERY_DEVICE_ATTRIBUTE, device),
            dose_units=code_for(DOSE_UNITS_ATTRIBUTE, DOSE_UNITS),
            comparison=code_for(COMPARISON_TYPE_ATTRIBUTE, COMPARISON_EQUAL),
            structure_types=types)

    def write_plan(self, facts: PlanFacts, slots: list[SlotResult]) -> PlanOutcome:
        """Write one plan and log its outcome (``plan #n: <status> (<reason>)``). Never raises.

        Args:
            facts: Discovery facts for the plan.
            slots: DVH slots for the plan. DVH rows are written only when ``facts.dvh_status == "ok"``; the
                RTPlanningStructure names use every slot given, written or not.

        Returns:
            WRITTEN, PARTIAL (something was skipped with a reason) or REFUSED (nothing written; this includes
            ``pre_db_refusal`` and any slot with ``target_source == "cli"``, checked before connecting).
        """
        n = facts.plan_ordinal
        conn = None
        try:
            if any(s.target_source == "cli" for s in slots):
                raise _Refused(REASON_CLI_TARGET_SLOT)
            refusal = pre_db_refusal(facts, slots)
            if refusal is not None:
                raise _Refused(refusal)
            write_slots = [s for s in slots if s.skip_reason is None] if facts.dvh_status == "ok" else []
            codes = self._resolve_codes(facts)  # before the connection: an unresolvable name writes nothing
            conn = self._connection_factory()
            cur = conn.cursor()
            reasons = self._write(cur, facts, slots, write_slots, codes)
            conn.commit()
        except _Refused as exc:
            self._rollback(conn)
            outcome = PlanOutcome(PlanStatus.REFUSED, [str(exc)])
        except Exception as exc:  # noqa: BLE001 - any DB or data error refuses the plan; class name only is logged
            self._rollback(conn)
            outcome = PlanOutcome(PlanStatus.REFUSED, [run_log.exception_reason(exc)])
        else:
            outcome = PlanOutcome(PlanStatus.PARTIAL if reasons else PlanStatus.WRITTEN, reasons)
        finally:
            self._close(conn)
        run_log.log_plan(logger, n, outcome.status, "; ".join(outcome.reasons) or "ok",
                         level=logging.ERROR if outcome.status is PlanStatus.REFUSED else logging.INFO)
        return outcome

    @staticmethod
    def _rollback(conn: Any) -> None:
        if conn is not None:
            # the connection is being discarded; the original error stands
            with contextlib.suppress(Exception):
                conn.rollback()

    @staticmethod
    def _close(conn: Any) -> None:
        if conn is not None:
            # nothing left to protect once committed or rolled back
            with contextlib.suppress(Exception):
                conn.close()

    def _warn(self, facts: PlanFacts, reason: str) -> None:
        run_log.log_plan(logger, facts.plan_ordinal, "warning", reason, level=logging.WARNING)

    def _write(self, cur: Any, facts: PlanFacts, slots: list[SlotResult], write_slots: list[SlotResult],
               codes: _PlanCodes) -> list[str]:
        """Run the plan's statements on ``cur``; returns the fixed reasons for parts skipped."""
        reasons = list(facts.skip_reasons)

        cur.execute(_SELECT_PATIENT, facts.patient_id)
        patients = cur.fetchall()
        if len(patients) != 1:
            raise _Refused("patient not matched")
        patient_id = patients[0][0]

        cur.execute(_SELECT_PLAN, facts.rtplan_uid)
        plans = cur.fetchall()
        if len(plans) != 1:
            raise _Refused("plan not matched")
        plan_id, plan_patient_id = plans[0][0], plans[0][1]
        if plan_patient_id != patient_id:
            raise _Refused("plan belongs to another patient")

        self._update_plan(cur, facts, plan_id, codes)
        self._update_ebrt(cur, facts, plan_id, codes)

        if facts.structure_set is not None:
            self._write_structures(cur, facts, plan_id, slots, codes)
        else:
            reasons.append("no structure set read")

        if facts.dvh_status == "ok" and not write_slots:
            # nothing to replace them with, so existing DVH rows are kept rather than wiped
            reasons.append("no DVH slots to write")
        elif facts.dvh_status == "ok":
            self._write_dvh(cur, facts, plan_id, slots, codes)
            if len(write_slots) < len(slots):
                reasons.append(f"{len(slots) - len(write_slots)} slot(s) skipped")
        else:
            reasons.append("dvh not written")
        return reasons

    def _update_plan(self, cur: Any, facts: PlanFacts, plan_id: Any, codes: _PlanCodes) -> None:
        columns: list[str] = []
        params: list[Any] = []
        if facts.rtdose_uid is not None and facts.dose_pixel_spacing is not None:
            columns += ["DicomDoseUID", "DoseCalculationVoxelSize"]
            params += [facts.rtdose_uid, sum(facts.dose_pixel_spacing) / len(facts.dose_pixel_spacing)]
        if facts.structure_set is not None:
            columns.append("DicomStructureSetUID")
            params.append(facts.structure_set.uid)
        if codes.position is not None:
            columns.append("PatientPositionId")
            params.append(codes.position)
        else:
            self._warn(facts, "patient position not mapped, column unchanged")
        if not columns:
            return
        # the lock makes a second ingest of the same plan wait until this one commits, also when nothing is updated
        cur.execute(f"SELECT {', '.join(columns)} FROM RTTreatedPlan WITH (UPDLOCK, HOLDLOCK) "
                    "WHERE RTTreatedPlanId = ?", plan_id)
        if not _same_rows(cur.fetchall(), [tuple(params)]):
            sets = ", ".join(f"{column} = ?" for column in columns)
            cur.execute(f"UPDATE RTTreatedPlan SET {sets}, HistoryUser = ? WHERE RTTreatedPlanId = ?",
                        *params, HISTORY_USER, plan_id)

    def _update_ebrt(self, cur: Any, facts: PlanFacts, plan_id: Any, codes: _PlanCodes) -> None:
        device = codes.device
        if device is None:
            self._warn(facts, "machine not in delivery device map, EBRT row skipped")
            return
        self._replace_device_sets(cur, facts, plan_id, device)

    def _replace_device_sets(self, cur: Any, facts: PlanFacts, plan_id: Any, device: str) -> None:
        """Make the Delivery Device set of every XRT row of the plan equal to ``{device}`` (D8), in the plan's
        transaction.

        The plan's XRT rows are listed, then each row is locked by its identity with UPDLOCK, HOLDLOCK before its
        set is read (D9). Per row the set is read, every other code gets its ``HistoryUser`` stamped and is DELETEd
        (D5), then the code is INSERTed when missing. The removals come first because the database collation usually
        ignores case while the comparison here is byte for byte: a stored ``abc`` for the device ``ABC`` would make
        the INSERT hit the primary key. An equal set is not written. ``RTTreatedPlanDetailsXRT`` itself
        is never updated.
        """
        cur.execute(_SELECT_XRT_ROWS, plan_id)
        xrt_ids = [row[0] for row in cur.fetchall()]
        if not xrt_ids:
            self._warn(facts, "no EBRT row for plan, skipped")
            return
        for xrt_id in xrt_ids:
            cur.execute(_LOCK_XRT_ROW, xrt_id)
            cur.fetchall()
            cur.execute(_SELECT_DEVICE_SET, xrt_id)
            stored = {row[0] for row in cur.fetchall()}
            if stored == {device}:
                continue
            for other in sorted(stored - {device}):
                cur.execute(_STAMP_DEVICE, HISTORY_USER, xrt_id, other)
                cur.execute(_DELETE_DEVICE, xrt_id, other)
            if device not in stored:
                cur.execute(_INSERT_DEVICE, xrt_id, device, HISTORY_USER)

    def _write_structures(self, cur: Any, facts: PlanFacts, plan_id: Any, slots: list[SlotResult],
                          codes: _PlanCodes) -> None:
        ss = facts.structure_set
        # Name = template group of the first non-Rx slot on the ROI (so Rectum + Rectum1 are both "Rectum"),
        # whether or not that slot's DVH was written; otherwise the ROI name (LocInstName always is).
        group_by_roi: dict[int, str] = {}
        for s in slots:
            if s.group_name not in RX_TYPES:
                group_by_roi.setdefault(s.roi_number, s.group_name)
        structures = [(group_by_roi.get(roi.number, roi.name), roi.name, type_code)
                      for roi, type_code in zip(ss.rois, codes.structure_types, strict=True)]
        cur.execute(_SELECT_STRUCTURES, plan_id)
        stored = cur.fetchall()
        one_set = len({row[-1] for row in stored}) == 1
        # a set without structures reads as one row whose structure columns are NULL
        if one_set and _same_rows([row[:-1] for row in stored],
                                  [(ss.label, ss.uid, *s) for s in structures or [(None, None, None)]]):
            return
        cur.execute(_DELETE_STRUCTURES, plan_id)
        cur.execute(_DELETE_STRUCTURE_SET, plan_id)
        cur.execute(_INSERT_STRUCTURE_SET, plan_id, ss.label, ss.uid, HISTORY_USER)
        set_id = cur.fetchone()[0]
        for structure in structures:
            cur.execute(_INSERT_STRUCTURE, set_id, *structure, HISTORY_USER)

    def _write_dvh(self, cur: Any, facts: PlanFacts, plan_id: Any, slots: list[SlotResult], codes: _PlanCodes) -> None:
        curves: list[tuple] = []
        sidecars: list[tuple] = []
        metrics: list[tuple] = []
        for i, s in enumerate(slots, start=1):  # same 1-based slot numbers as the CLI log
            if s.skip_reason is not None:
                self._warn(facts, f"{run_log.slot_ref(i, s.roi_number)} skipped, nothing written ({s.skip_reason})")
                continue
            curves.append((s.slot_name, s.volume_cc, codes.dose_units, 0, s.min_dose, s.max_dose, s.mean_dose,
                           s.stdev_dose, s.median_dose, s.curve))
            sidecars.append((self._template_name, s.roi_name, s.roi_number, s.in_grid_fraction, s.total_volume_cc))
            for objective, value in s.metrics.items():
                if value is None:
                    self._warn(facts, f"{run_log.slot_ref(i, s.roi_number)} metric has no value, row not written")
                    continue
                metrics.append((s.slot_name, objective, value, codes.comparison))

        cur.execute(_SELECT_CURVES, plan_id)
        stored_curves = cur.fetchall()
        cur.execute(_SELECT_METRICS, plan_id)
        if (_same_rows(stored_curves, [c + side for c, side in zip(curves, sidecars, strict=True)])
                and _same_rows(cur.fetchall(), metrics)):
            return
        cur.execute(_DELETE_SIDECAR, plan_id)
        cur.execute(_DELETE_METRICS, plan_id)
        cur.execute(_DELETE_CURVES, plan_id)
        for curve, sidecar in zip(curves, sidecars, strict=True):
            cur.execute(_INSERT_CURVE, plan_id, *curve, HISTORY_USER)
            cur.execute(_INSERT_SIDECAR, cur.fetchone()[0], *sidecar, HISTORY_USER)
        for metric in metrics:
            cur.execute(_INSERT_METRIC, plan_id, *metric, HISTORY_USER)


if __name__ == "__main__":
    pass
