"""Per-patient DWH bundle of the Aria -> O3 loader (spec 2026-12-04-aria-load.md, 3, 4, 5).

Frozen dataclasses holding every DWH field the stage-1 rules and writers use, one record per DWH row. They are
plain data: no behavior beyond grouping helpers, no I/O. Field names follow the DWH column names in snake case.
Doses and energies are ``Decimal`` (``rules`` also accepts ``int`` or ``float``), dates are ``datetime.date`` and
timestamps ``datetime.datetime``. The placeholder (``NA``) dimension rows are never loaded; a record's machine is
the placeholder when its ``machine_id`` is blank or ``NA`` (see ``rules.is_placeholder_machine``).
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal


@dataclass(frozen=True)
class PatientRecord:
    """One RO ``DimPatient`` row with the fields of spec 5.1 and 5.2.

    ``dim_patient_id`` is the join key (``ctr_patient_ser`` collides with MO rows, spec 3). ``patient_id`` is the
    MRN and is PHI. ``postal_code`` comes from ``DimLocation`` through the RO ``FactPatient.DimLocationID``.
    """

    dim_patient_id: int
    ctr_patient_ser: int
    patient_id: str
    date_of_birth: date | datetime | None = None
    death_date: date | datetime | None = None
    death_status: str | None = None
    death_cause: str | None = None
    gender: str | None = None
    race: str | None = None
    language: str | None = None
    clinical_trial: str | None = None
    hstry_datetime: datetime | None = None
    postal_code: str | None = None


@dataclass(frozen=True)
class CourseRecord:
    """One ``DimCourse`` row with the course intent, diagnosis site and primary diagnosis code (spec 5.3, 5.4, 5.7).

    ``primary_icd_code`` and ``primary_icd_scheme`` come from the course's primary ``FactCourseDiagnosis`` row
    (scheme 19 ICD-9-CM, 20 ICD-10, 60 ICD-10-CM). A primary whose object status is Deleted is ignored; of the rest
    an Active one is taken first, then the lowest ``FactCourseDiagnosisID``; a NULL status is kept. With no usable
    primary both are None and the site falls through to its next source (spec 5.7).
    """

    ctr_course_ser: int
    course_id: str
    intent_label: str | None = None
    dx_site_label: str | None = None
    primary_icd_code: str | None = None
    primary_icd_scheme: int | None = None
    hstry_datetime: datetime | None = None


@dataclass(frozen=True)
class PlanRecord:
    """One ``DimPlan`` row (spec 5.5, 5.6, 5.7).

    ``planned_machine_id`` is the ``MachineId`` of ``DimPlanMachineID`` and ``planned_machine_hospital_name`` its
    hospital (used by the facility fallback of spec 5.3). ``primary_ref_point_planned`` is in Gy for EBRT.
    """

    ctr_plan_setup_ser: int
    ctr_course_ser: int
    plan_setup_id: str
    plan_uid: str | None = None
    plan_intent: str | None = None
    treatment_type: str | None = None
    treatment_technique: str | None = None
    rt_treatment_technique: str | None = None
    energy_mode: str | None = None
    volume_id: str | None = None
    primary_ref_point_planned: Decimal | None = None
    no_fractions: int | None = None
    no_fractions_treated: int | None = None
    treatment_orientation: str | None = None
    planned_machine_id: str | None = None
    planned_machine_hospital_name: str | None = None
    hstry_datetime: datetime | None = None
    ctr_prescription_ser: int | None = None  # via FactTreatmentHistory; used by the Prescription/Phase stage (5.8)


@dataclass(frozen=True)
class TreatmentRecord:
    """One ``FactTreatmentHistory`` row, not yet filtered (spec 3).

    ``rules.delivered_records`` and ``rules.treatment_records`` apply the delivered and treatment-record
    definitions. ``dim_actual_machine_id`` is ``DimActualMachineID``, ``actual_machine_id`` the machine's
    ``MachineId`` (equipment name) and ``machine_hospital_name`` its hospital. ``nominal_energy`` is in keV.
    ``is_fff`` is True when the delivered fluence add-on of the record (``DimAddOn`` ``AddOnType``
    ``PrimaryFluenceMode``, ``AddOnId`` ``FFF``, in any of ``DimActualAddOnID1``-``10``) says FFF.
    ``has_fluence_mode`` is True when the record has any ``PrimaryFluenceMode`` add-on there, FFF or not (the
    treatment-records query's fluence column: 2 sets both flags, 1 sets this one only, 0 or NULL neither); the
    planned add-on slots are not read. The record's fluence state is FFF when ``is_fff`` (whatever
    ``has_fluence_mode`` is), other when ``has_fluence_mode`` and not ``is_fff``, else none; nothing coerces the two
    flags. ``rules.xrt_energy`` uses the state for photon treatment records of 1000 keV or more.
    """

    ctr_plan_setup_ser: int
    record_time: datetime | None = None
    record_status: str | None = None
    treatment_delivery_type: str | None = None
    radiation_type: str | None = None
    nominal_energy: Decimal | None = None
    fraction_number: int | None = None
    dim_actual_machine_id: int | None = None
    actual_machine_id: str | None = None
    machine_hospital_name: str | None = None
    ctr_prescription_ser: int | None = None  # the record's own prescription; linked plans (spec 4) are per record
    is_fff: bool = False
    has_fluence_mode: bool = False


@dataclass(frozen=True)
class BrachyRecord:
    """One ``FactBrachyTreatment`` row of a plan (spec 5.6)."""

    ctr_plan_setup_ser: int
    source_isotope_name: str | None = None
    delivered_number_of_pulses: int | None = None


@dataclass(frozen=True)
class PrescriptionRecord:
    """One reached ``DimPrescription`` row of a patient's loaded courses (Prescription and Phase spec 3.1).

    Reached means joined through ``FactPatientPrescription`` to a ``DimCourse`` of the bundle; ``ctr_course_sers``
    holds the serial of every loaded course the row is linked to, ascending. Every status is read (the Approved
    filter is the builder's); the placeholder (``NA``) name never reaches a bundle. ``dim_prescription_id`` keeps two
    ``DimPrescription`` rows of one ``ctr_prescription_ser`` apart, so the builder can refuse that case.
    ``prescription_name`` is None for a NULL or blank name (the name falls back to the plan id, spec 5).
    """

    dim_prescription_id: int
    ctr_prescription_ser: int
    ctr_course_sers: tuple[int, ...] = ()
    prescription_name: str | None = None
    status: str | None = None
    number_of_fractions: int | None = None
    technique: str | None = None
    approved_on: date | datetime | None = None


@dataclass(frozen=True)
class PrescriptionAnatomyRecord:
    """One ``DimPrescriptionAnatomy`` row of a reached prescription (Prescription and Phase spec 3.1, 3.4, 5).

    ``anatomy_role`` is an ``int`` whether the driver returns the ``VDT_ENUM`` column as a number or as text, so role
    2 (the target role) compares equal either way; None when the value is NULL or not a whole number.
    ``item_value`` is the DWH text (``VDT_STRING64``), not parsed here: the builder decides what is a dose.
    """

    ctr_prescription_ser: int
    ctr_prescription_anatomy_ser: int
    ctr_prescription_anatomy_item_ser: int | None = None
    anatomy_role: int | None = None
    anatomy_name: str | None = None
    item_type: str | None = None
    item_value: str | None = None
    item_value_unit: str | None = None


@dataclass(frozen=True)
class BillingDay:
    """One calendar day of a patient's ``FactActivityBilling`` rows (spec 5.7).

    ``stereotactic_codes`` holds the procedure codes of that day that are stereotactic delivery charges
    (77371, 77372, 77373, G0173, G0251; ``rules`` filters again). ``has_any_charge`` is True when the patient
    has any billing row that day.
    """

    service_date: date
    stereotactic_codes: frozenset[str] = frozenset()
    has_any_charge: bool = False

    def __post_init__(self) -> None:
        # FactActivityBilling.FromDateOfService is a datetime: keep only the calendar day, or no plan day matches
        if isinstance(self.service_date, datetime):
            object.__setattr__(self, "service_date", self.service_date.date())


@dataclass(frozen=True)
class PatientBundle:
    """Everything the stage-1 loader reads for one patient, grouped in memory (spec 7.3).

    ``courses`` and ``plans`` are the patient's courses and treated plans, ``treatment_records`` every
    ``FactTreatmentHistory`` row of those plans, ``brachy_records`` their ``FactBrachyTreatment`` rows and
    ``billing_days`` the patient's billing by day. ``prescriptions`` are the reached prescriptions of those courses
    (all statuses) and ``anatomies`` their ``DimPrescriptionAnatomy`` rows (Prescription and Phase spec 3.1).
    """

    patient: PatientRecord
    courses: tuple[CourseRecord, ...] = ()
    plans: tuple[PlanRecord, ...] = ()
    treatment_records: tuple[TreatmentRecord, ...] = ()
    brachy_records: tuple[BrachyRecord, ...] = ()
    billing_days: tuple[BillingDay, ...] = ()
    prescriptions: tuple[PrescriptionRecord, ...] = ()
    anatomies: tuple[PrescriptionAnatomyRecord, ...] = ()

    def plans_of(self, course: CourseRecord) -> tuple[PlanRecord, ...]:
        """The plans of ``course``."""
        return tuple(p for p in self.plans if p.ctr_course_ser == course.ctr_course_ser)

    def records_of(self, plan: PlanRecord) -> tuple[TreatmentRecord, ...]:
        """The treatment-history rows of ``plan``."""
        return tuple(r for r in self.treatment_records if r.ctr_plan_setup_ser == plan.ctr_plan_setup_ser)

    def brachy_of(self, plan: PlanRecord) -> tuple[BrachyRecord, ...]:
        """The brachytherapy rows of ``plan``."""
        return tuple(r for r in self.brachy_records if r.ctr_plan_setup_ser == plan.ctr_plan_setup_ser)

    def anatomies_of(self, prescription: PrescriptionRecord) -> tuple[PrescriptionAnatomyRecord, ...]:
        """The anatomy rows of ``prescription`` (by ``ctrPrescriptionSer``)."""
        return tuple(a for a in self.anatomies if a.ctr_prescription_ser == prescription.ctr_prescription_ser)


if __name__ == "__main__":
    pass
