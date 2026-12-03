"""Write one plan's DICOM facts, structures and DVH results into the O3 MSSQL database.

One connection and one transaction per plan. Patient and plan matching refuse on any ambiguity before a
write. Every statement is parameterized; SQL text holds only literal table and column names. Nothing logged
here carries an MRN, UID, ROI name, path or exception message (see ``dicom_ingest.run_log``).
"""
from __future__ import annotations

import contextlib
import logging
from collections.abc import Callable
from typing import Any

from dicom_ingest import run_log
from dicom_ingest.coded_values import (
    COMPARISON_EQUAL,
    DOSE_UNITS,
    HISTORY_USER,
    position_to_o3,
    structure_type_to_o3,
)
from dicom_ingest.models import PlanFacts, PlanOutcome, PlanStatus, SlotResult
from dicom_ingest.slots import RX_TYPES

logger = logging.getLogger(__name__)

_SELECT_PATIENT = "SELECT PatientId FROM Patient WHERE MRN = ?"
_SELECT_PLAN = (
    "SELECT p.RTTreatedPlanId, c.PatientId FROM RTTreatedPlan p "
    "JOIN RTCourse c ON c.RTCourseId = p.RTCourseId WHERE p.DicomPlanUID = ?"
)
_UPDATE_EBRT = "UPDATE RTTreatedPlanDetailsXRT SET DeliveryDeviceId = ?, HistoryUser = ? WHERE RTTreatedPlanId = ?"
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


class _Refused(Exception):
    """Internal: the plan is refused for a fixed, PHI-free reason."""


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
        Validated TreatmentMachineName -> O3 Delivery Device map (``load_delivery_device_map``).
    """

    def __init__(self, connection_factory: Callable[[], Any], template_name: str,
                 machine_map: dict[str, str] | None = None):
        self._connection_factory = connection_factory
        self._template_name = template_name
        self._machine_map = machine_map or {}

    def write_plan(self, facts: PlanFacts, slots: list[SlotResult]) -> PlanOutcome:
        """Write one plan and log its outcome (``plan #n: <status> (<reason>)``). Never raises.

        Args:
            facts: Discovery facts for the plan.
            slots: DVH slots for the plan. DVH rows are written only when ``facts.dvh_status == "ok"``; the
                RTPlanningStructure names use every slot given, written or not.

        Returns:
            WRITTEN, PARTIAL (something was skipped with a reason) or REFUSED (nothing written).
        """
        n = facts.plan_ordinal
        conn = None
        try:
            write_slots = [s for s in slots if s.skip_reason is None] if facts.dvh_status == "ok" else []
            for s in write_slots:
                if any(getattr(s, f) is None for f in _REQUIRED_SLOT_FIELDS):
                    raise _Refused("slot result incomplete")
            conn = self._connection_factory()
            cur = conn.cursor()
            reasons = self._write(cur, facts, slots, write_slots)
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

    def _write(self, cur: Any, facts: PlanFacts, slots: list[SlotResult], write_slots: list[SlotResult]) -> list[str]:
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

        self._update_plan(cur, facts, plan_id)
        self._update_ebrt(cur, facts, plan_id)

        if facts.structure_set is not None:
            self._write_structures(cur, facts, plan_id, slots)
        else:
            reasons.append("no structure set read")

        if facts.dvh_status == "ok" and not write_slots:
            # nothing to replace them with, so existing DVH rows are kept rather than wiped
            reasons.append("no DVH slots to write")
        elif facts.dvh_status == "ok":
            self._write_dvh(cur, facts, plan_id, slots)
            if len(write_slots) < len(slots):
                reasons.append(f"{len(slots) - len(write_slots)} slot(s) skipped")
        else:
            reasons.append("dvh not written")
        return reasons

    def _update_plan(self, cur: Any, facts: PlanFacts, plan_id: Any) -> None:
        sets: list[str] = []
        params: list[Any] = []
        if facts.rtdose_uid is not None and facts.dose_pixel_spacing is not None:
            sets += ["DicomDoseUID = ?", "DoseCalculationVoxelSize = ?"]
            params += [facts.rtdose_uid, sum(facts.dose_pixel_spacing) / len(facts.dose_pixel_spacing)]
        if facts.structure_set is not None:
            sets.append("DicomStructureSetUID = ?")
            params.append(facts.structure_set.uid)
        position = position_to_o3(facts.patient_position)
        if position is not None:
            sets.append("PatientPositionId = ?")
            params.append(position)
        else:
            self._warn(facts, "patient position not mapped, column unchanged")
        if sets:
            cur.execute(f"UPDATE RTTreatedPlan SET {', '.join(sets)}, HistoryUser = ? WHERE RTTreatedPlanId = ?",
                        *params, HISTORY_USER, plan_id)

    def _update_ebrt(self, cur: Any, facts: PlanFacts, plan_id: Any) -> None:
        device = self._machine_map.get(facts.machine_name) if facts.machine_name else None
        if device is None:
            self._warn(facts, "machine not in delivery device map, EBRT row skipped")
            return
        cur.execute(_UPDATE_EBRT, device, HISTORY_USER, plan_id)
        if cur.rowcount == 0:
            self._warn(facts, "no EBRT row for plan, skipped")

    def _write_structures(self, cur: Any, facts: PlanFacts, plan_id: Any, slots: list[SlotResult]) -> None:
        ss = facts.structure_set
        # Name = template group of the first non-Rx slot on the ROI (so Rectum + Rectum1 are both "Rectum"),
        # whether or not that slot's DVH was written; otherwise the ROI name (LocInstName always is).
        group_by_roi: dict[int, str] = {}
        for s in slots:
            if s.group_name not in RX_TYPES:
                group_by_roi.setdefault(s.roi_number, s.group_name)
        cur.execute(_DELETE_STRUCTURES, plan_id)
        cur.execute(_DELETE_STRUCTURE_SET, plan_id)
        cur.execute(_INSERT_STRUCTURE_SET, plan_id, ss.label, ss.uid, HISTORY_USER)
        set_id = cur.fetchone()[0]
        for roi in ss.rois:
            cur.execute(_INSERT_STRUCTURE, set_id, group_by_roi.get(roi.number, roi.name), roi.name,
                        structure_type_to_o3(roi.interpreted_type), HISTORY_USER)

    def _write_dvh(self, cur: Any, facts: PlanFacts, plan_id: Any, slots: list[SlotResult]) -> None:
        cur.execute(_DELETE_SIDECAR, plan_id)
        cur.execute(_DELETE_METRICS, plan_id)
        cur.execute(_DELETE_CURVES, plan_id)
        for i, s in enumerate(slots, start=1):  # same 1-based slot numbers as the CLI log
            if s.skip_reason is not None:
                self._warn(facts, f"{run_log.slot_ref(i, s.roi_number)} skipped, nothing written ({s.skip_reason})")
                continue
            cur.execute(_INSERT_CURVE, plan_id, s.slot_name, s.volume_cc, DOSE_UNITS, 0, s.min_dose, s.max_dose,
                        s.mean_dose, s.stdev_dose, s.median_dose, s.curve, HISTORY_USER)
            curve_id = cur.fetchone()[0]
            cur.execute(_INSERT_SIDECAR, curve_id, self._template_name, s.roi_name, s.roi_number,
                        s.in_grid_fraction, s.total_volume_cc, HISTORY_USER)
            for objective, value in s.metrics.items():
                if value is None:
                    self._warn(facts, f"{run_log.slot_ref(i, s.roi_number)} metric has no value, row not written")
                    continue
                cur.execute(_INSERT_METRIC, plan_id, s.slot_name, objective, value, COMPARISON_EQUAL, HISTORY_USER)


if __name__ == "__main__":
    pass
