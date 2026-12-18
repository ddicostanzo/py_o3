"""The run orchestration and the report of ``py-o3 load-aria`` (spec 2026-12-04-aria-load.md 4, 7.3, 7.5, 7.6, 8).

Reader and writer are mocked (``aria_fakes``); rows come from the real builders. SYNTHETIC_ / FAKE_ values only.
"""
from __future__ import annotations

import dataclasses
import io
import json
from datetime import datetime, timedelta

import pytest

from api.data_model import O3DataModel
from aria_load import o3_writer
from aria_load import rows as rows_mod
from aria_load import runner as runner_mod
from aria_load.dwh_reader import Cohort, DwhReadError, ExcludedPatient, ExclusionSummary
from aria_load.maps import CodedMap, load_maps
from aria_load.models import PatientBundle
from aria_load.o3_writer import O3ConnectionLost, O3Writer, PatientResult
from aria_load.report import LoadReport, RefusedPatient, SkippedEntity, write_private_report
from aria_load.rows import COURSE, PATIENT, PLAN, RowFacts, RowSchema
from aria_load.runner import PROGRESS_EVERY, DryRunWriter, count_orphans, run_load
from tests.aria_load.aria_fakes import (
    FIXED_SCHEMA,
    PATIENT_ADOPT,
    RUN_START,
    SKIP_REASON,
    FakeConnection,
    FakeReader,
    FakeWriter,
    MemoryO3,
    WriterFakeConnection,
    WriterFakeDb,
    o3_answers,
    skip_row,
)
from tests.aria_load.test_rows import make_anat, make_course, make_patient, make_plan, make_rx, rec, rx_bundle

LEAK = "SYNTHETIC_SECRET_IN_AN_EXCEPTION_MESSAGE"


@pytest.fixture(scope="module")
def maps():
    return load_maps()


@pytest.fixture(scope="module")
def schema():
    return RowSchema(O3DataModel(str(FIXED_SCHEMA), clean=True))


def bundle(n: int, *, mrn: str | None = None, course_kw=None, plan_kw=None, patient_kw=None) -> PatientBundle:
    """One synthetic patient with one course and one plan; ``n`` makes every serial and MRN distinct."""
    patient = make_patient(dim_patient_id=n, ctr_patient_ser=1000 + n, patient_id=mrn or f"SYNTHETIC_MRN_{n}",
                           **(patient_kw or {}))
    course = make_course(ctr_course_ser=2000 + n, **(course_kw or {}))
    plan = make_plan(ctr_plan_setup_ser=3000 + n, ctr_course_ser=2000 + n, plan_uid=f"FAKE_UID_{n}",
                     **(plan_kw or {}))
    records = (rec(plan=3000 + n, fx=1), rec(plan=3000 + n, fx=2, t=datetime(2026, 3, 3, 8, 0)))
    return PatientBundle(patient, (course,), (plan,), records)


def run(maps, schema, bundles, *, writer=None, dry_run=False, full_run=True, orphan_connection=None, reader=None,
        cohort=None, **kw):
    reader = reader or FakeReader(bundles=bundles, cohort=cohort)
    writer = writer if writer is not None else (DryRunWriter(schema) if dry_run else FakeWriter())
    lines: list[str] = []
    result = run_load(reader, writer, maps, schema, reader.cohort, dry_run=dry_run, full_run=full_run,
                      run_start=RUN_START, orphan_connection=orphan_connection, emit=lines.append, **kw)
    return result, lines, writer, reader


class TestWriteRun:
    def test_every_patient_is_written_and_counted(self, maps, schema):
        result, _, writer, reader = run(maps, schema, [bundle(1), bundle(2), bundle(3)])
        r = result.report
        assert (r.mode, r.cohort_size, r.patients_read, r.patients_committed, r.patients_refused) == \
            ("write", 3, 3, 3, 0)
        assert len(writer.written) == 3
        assert reader.read_ids == (1, 2, 3)
        assert r.tables[PATIENT].inserted == 3 and r.tables[PLAN].inserted == 3
        assert r.aborted is None

    def test_table_counts_come_from_the_writer(self, maps, schema):
        writer = FakeWriter()
        writer.counts[COURSE].adopted = 4
        writer.counts[COURSE].updated = 2
        writer.counts[COURSE].unchanged = 1
        writer.counts[COURSE].skipped = 5
        result, *_ = run(maps, schema, [bundle(1)], writer=writer)
        t = result.report.tables[COURSE]
        assert (t.adopted, t.updated, t.unchanged, t.skipped) == (4, 2, 1, 5)

    def test_patids_reaches_the_patient_row(self, maps, schema):
        _, _, writer, _ = run(maps, schema, [bundle(1)], patids="FAKE_IDS")
        assert writer.written[0][0].owned["PatIDS"] == "FAKE_IDS"

    def test_default_patids_is_aria(self, maps, schema):
        _, _, writer, _ = run(maps, schema, [bundle(1)])
        assert writer.written[0][0].owned["PatIDS"] == "Aria"

    def test_a_patient_missing_from_the_reader_output_is_not_counted_as_read(self, maps, schema):
        result, *_ = run(maps, schema, [bundle(1)], cohort=Cohort((1, 2, 3)))
        assert result.report.cohort_size == 3 and result.report.patients_read == 1

    def test_unknown_mrns_are_carried_from_the_cohort(self, maps, schema):
        result, *_ = run(maps, schema, [bundle(1)], cohort=Cohort((1,), unknown_mrn_count=4))
        assert result.report.unknown_mrns == 4


class TestRefusals:
    def refusal(self, reason, table=PLAN):
        return PatientResult(False, reason, table, ())

    def test_refused_patient_is_counted_by_fixed_reason_and_listed_privately(self, maps, schema):
        writer = FakeWriter(results={"SYNTHETIC_MRN_2": self.refusal("plan belongs to another patient")})
        result, _, _, _ = run(maps, schema, [bundle(1), bundle(2)], writer=writer)
        r = result.report
        assert (r.patients_committed, r.patients_refused) == (1, 1)
        assert r.refusals == {"plan belongs to another patient": 1}
        assert result.refused == [RefusedPatient("SYNTHETIC_MRN_2", "plan belongs to another patient")]
        assert r.tables[PLAN].refused == 1

    def test_patids_refusal_is_counted_and_the_mrn_reaches_only_the_private_report(self, maps, schema):
        reason = o3_writer.REFUSAL_PATIDS
        writer = FakeWriter(results={"SYNTHETIC_MRN_2": self.refusal(reason, PATIENT)})
        result, lines, _, _ = run(maps, schema, [bundle(1), bundle(2)], writer=writer, progress_every=1)
        r = result.report
        assert (r.patients_committed, r.patients_refused) == (1, 1)
        assert r.refusals == {reason: 1}
        assert r.tables[PATIENT].refused == 1
        assert result.refused == [RefusedPatient("SYNTHETIC_MRN_2", reason)]
        assert len(lines) == 2  # one progress line per patient: the emit stream is checked, not empty
        public = json.dumps(r.to_dict()) + "\n".join(r.summary_lines()) + "\n".join(lines)
        assert reason in public and "SYNTHETIC_MRN_2" not in public
        private = io.StringIO()
        write_private_report(private, result.refused)
        assert private.getvalue() == (
            f"mrn,reason,table,source_table,source_key,valid_mrn\nSYNTHETIC_MRN_2,{reason},,,,\n")

    def test_a_real_writer_refuses_the_patient_whose_o3_patids_differs_and_commits_the_other(self, maps, schema):
        # the runner drives a real O3Writer on the shared writer fake database; only the second patient's O3 row
        # (found by MRN) holds a PatIDS other than this run's
        reason = o3_writer.REFUSAL_PATIDS
        patids_col = schema.column(PATIENT, "Patient_PatIDS")
        owned = list(rows_mod.build_bundle_rows(bundle(2), maps, schema)[0].owned)
        stored = tuple("Other" if name == patids_col else None for name in owned)
        db = WriterFakeDb()
        # PatIDS adopt answer keyed on the MRN parameter: SYNTHETIC_MRN_1 is not in O3 (inserted), _2 is
        db.when(PATIENT_ADOPT, lambda p: [(77, None)] if p[1] == "SYNTHETIC_MRN_2" else [])
        db.when(f"FROM {PATIENT} WHERE", lambda p: [stored] if p == (77,) else [])
        conn = WriterFakeConnection(db)
        result, lines, _, _ = run(maps, schema, [bundle(1), bundle(2)], writer=O3Writer(conn, schema, RUN_START),
                                   progress_every=1)
        r = result.report
        assert (r.patients_read, r.patients_committed, r.patients_refused) == (2, 1, 1)
        assert r.refusals == {reason: 1}
        assert r.tables[PATIENT].refused == 1
        assert result.refused == [RefusedPatient("SYNTHETIC_MRN_2", reason)]
        assert (conn.commits, conn.rollbacks) == (1, 1)
        assert not db.sql("UPDATE Patient SET")  # the refused Patient is never updated
        assert [p for s, p in db.sql("INSERT INTO Patient ")][0].count("SYNTHETIC_MRN_1") == 1
        assert len(lines) == 2  # one progress line per patient: the emit stream is checked, not empty
        public = json.dumps(r.to_dict()) + "\n".join(r.summary_lines()) + "\n".join(lines)
        assert reason in public and "SYNTHETIC_MRN_2" not in public

    def test_refusals_are_not_failures(self, maps, schema):
        writer = FakeWriter(results={"SYNTHETIC_MRN_1": self.refusal("database error: ProgrammingError")})
        result, *_ = run(maps, schema, [bundle(1)], writer=writer)
        assert result.report.aborted is None

    def test_facts_and_unmapped_of_a_refused_patient_are_not_reported(self, maps, schema):
        bad = dict(patient_kw={"race": "SYNTHETIC_RACE"}, course_kw={"intent_label": "Curative"})
        writer = FakeWriter(results={"SYNTHETIC_MRN_2": self.refusal("ambiguous existing row: RTCourse", COURSE)})
        result, *_ = run(maps, schema, [bundle(1, **bad), bundle(2, **bad)], writer=writer)
        r = result.report
        assert r.unmapped == {("race", "<other>"): 1}
        assert r.objectives["intent"] == 1

    def test_unexpected_exception_refuses_the_patient_by_class_name_and_continues(self, maps, schema):
        writer = FakeWriter(results={"SYNTHETIC_MRN_1": ValueError(LEAK)})
        result, _, _, _ = run(maps, schema, [bundle(1), bundle(2)], writer=writer)
        r = result.report
        assert r.refusals == {"internal error: ValueError": 1}
        assert r.patients_committed == 1 and r.aborted is None
        assert LEAK not in json.dumps(r.to_dict()) and LEAK not in "\n".join(r.summary_lines())

    def test_row_build_failure_is_an_internal_error_refusal(self, maps, schema):
        orphan_plan = bundle(1)
        broken = dataclasses.replace(orphan_plan, courses=())
        result, *_ = run(maps, schema, [broken, bundle(2)])
        assert result.report.refusals == {"internal error: ValueError": 1}
        assert result.refused == [RefusedPatient("SYNTHETIC_MRN_1", "internal error: ValueError")]

    @pytest.mark.parametrize("dry_run", [False, True])
    def test_an_unresolvable_coded_value_refuses_that_patient_as_an_internal_error(self, maps, schema, dry_run):
        """UnknownStandardValue from the row builders is the existing internal error refusal, no new reason (#253)."""
        broken = dataclasses.replace(maps, sex=CodedMap("sex", "Patient_SexAtBirth", {"Male": "SYNTHETIC_NOT_O3"}))
        good, bad = bundle(1, patient_kw={"gender": "Female"}), bundle(2, patient_kw={"gender": "Male"})
        result, lines, writer, _ = run(broken, schema, [good, bad], dry_run=dry_run)
        r = result.report
        assert r.refusals == {"internal error: UnknownStandardValue": 1}
        assert r.patients_committed == 1 and r.patients_refused == 1 and r.internal_errors == 1
        assert result.refused == [RefusedPatient("SYNTHETIC_MRN_2", "internal error: UnknownStandardValue")]
        assert r.aborted is None
        public = json.dumps(r.to_dict()) + "\n".join(r.summary_lines()) + "\n".join(lines)
        assert "SYNTHETIC_NOT_O3" not in public and "SYNTHETIC_MRN_2" not in public
        if not dry_run:
            assert len(writer.written) == 1  # the refused patient reached no writer

    def test_required_value_refusal_in_the_writer_flows_through(self, maps, schema):
        reason = "required value missing: RTTreatedPlan.Name"
        writer = FakeWriter(results={"SYNTHETIC_MRN_1": self.refusal(reason)})
        result, *_ = run(maps, schema, [bundle(1)], writer=writer)
        assert result.report.refusals == {reason: 1}


class TestFatalErrors:
    def test_o3_connection_lost_aborts_after_the_counts_so_far(self, maps, schema):
        writer = FakeWriter(results={"SYNTHETIC_MRN_3": O3ConnectionLost("OperationalError")})
        result, _, w, _ = run(maps, schema, [bundle(1), bundle(2), bundle(3), bundle(4)], writer=writer,
                              orphan_connection=FakeConnection(o3_answers()))
        r = result.report
        assert r.aborted is not None and "OperationalError" in r.aborted
        assert r.patients_committed == 2 and len(w.written) == 3  # the 4th is never attempted
        assert r.tables[PATIENT].inserted == 2
        assert r.orphans is None

    def test_dwh_read_error_mid_run_aborts(self, maps, schema):
        error = DwhReadError("DWH query failed: plans (ProgrammingError)")
        reader = FakeReader(bundles=[bundle(1), bundle(2)], fail_after=1, error=error)
        result, *_ = run(maps, schema, [], reader=reader, orphan_connection=FakeConnection(o3_answers()))
        r = result.report
        assert r.aborted == "DWH query failed: plans (ProgrammingError)"
        assert r.patients_committed == 1 and r.orphans is None

    def test_other_reader_exception_is_reported_by_class_name_only(self, maps, schema):
        reader = FakeReader(bundles=[bundle(1), bundle(2)], fail_after=1, error=KeyError(LEAK))
        result, *_ = run(maps, schema, [], reader=reader)
        assert result.report.aborted == "DWH read failed (KeyError)"
        assert LEAK not in json.dumps(result.report.to_dict())

    def test_fact_aggregation_failure_is_run_failed_not_dwh_read_failed(self, maps, schema, monkeypatch):
        def boom(report, rows):
            raise RuntimeError(LEAK)
        monkeypatch.setattr(runner_mod, "_add_facts", boom)
        result, *_ = run(maps, schema, [bundle(1), bundle(2)])
        r = result.report
        assert r.aborted == "run failed (RuntimeError)"
        assert r.patients_read == 1 and LEAK not in json.dumps(r.to_dict())

    def test_progress_emit_failure_is_run_failed(self, maps, schema):
        def boom(line):
            raise OSError(LEAK)
        reader = FakeReader(bundles=[bundle(1), bundle(2)])
        result = run_load(reader, FakeWriter(), maps, schema, reader.cohort, dry_run=False, full_run=True,
                          run_start=RUN_START, emit=boom, progress_every=1)
        assert result.report.aborted == "run failed (OSError)"
        assert result.report.patients_read == 1

    def test_reader_failure_after_a_clean_patient_keeps_the_read_label(self, maps, schema):
        reader = FakeReader(bundles=[bundle(1), bundle(2)], fail_after=1, error=ValueError(LEAK))
        result, *_ = run(maps, schema, [], reader=reader, progress_every=1)
        assert result.report.aborted == "DWH read failed (ValueError)"

    def test_abort_labels_are_distinct_fixed_templates(self):
        assert runner_mod.ABORT_READ == "DWH read failed ({error_class})"
        assert runner_mod.ABORT_INTERNAL == "run failed ({error_class})"

    def test_keyboard_interrupt_aborts_with_the_counts_so_far(self, maps, schema):
        writer = FakeWriter(results={"SYNTHETIC_MRN_2": KeyboardInterrupt()})
        result, *_ = run(maps, schema, [bundle(1), bundle(2), bundle(3)], writer=writer)
        assert result.report.aborted == "interrupted" and result.report.patients_committed == 1


class TestInternalErrors:
    def test_every_internal_error_refusal_is_counted(self, maps, schema):
        writer = FakeWriter(results={"SYNTHETIC_MRN_1": ValueError(LEAK), "SYNTHETIC_MRN_2": KeyError(LEAK)})
        result, *_ = run(maps, schema, [bundle(1), bundle(2), bundle(3)], writer=writer)
        r = result.report
        assert r.internal_errors == 2 and r.patients_refused == 2 and r.patients_committed == 1
        assert r.to_dict()["internal_errors"] == 2

    def test_row_build_failure_counts(self, maps, schema):
        broken = dataclasses.replace(bundle(1), courses=())
        result, *_ = run(maps, schema, [broken, bundle(2)])
        assert result.report.internal_errors == 1

    def test_ordinary_refusals_do_not_count(self, maps, schema):
        refusal = PatientResult(False, "plan belongs to another patient", PLAN, ())
        writer = FakeWriter(results={"SYNTHETIC_MRN_1": refusal})
        result, *_ = run(maps, schema, [bundle(1), bundle(2)], writer=writer)
        assert result.report.patients_refused == 1 and result.report.internal_errors == 0

    def test_writer_that_raises_on_every_patient(self, maps, schema):
        writer = FakeWriter(results={f"SYNTHETIC_MRN_{n}": RuntimeError(LEAK) for n in (1, 2, 3)})
        result, *_ = run(maps, schema, [bundle(1), bundle(2), bundle(3)], writer=writer)
        r = result.report
        assert r.patients_read == r.internal_errors == r.patients_refused == 3
        assert r.patients_committed == 0 and r.aborted is None


class TestDatabaseErrors:
    """#206: refusals with a ``database error: <ClassName>`` reason are counted in ``database_errors``."""

    def test_database_error_refusals_are_counted_apart_from_internal_errors(self, maps, schema):
        db = PatientResult(False, "database error: ProgrammingError", PATIENT, ())
        writer = FakeWriter(results={"SYNTHETIC_MRN_1": db, "SYNTHETIC_MRN_2": ValueError(LEAK)})
        result, *_ = run(maps, schema, [bundle(1), bundle(2), bundle(3)], writer=writer)
        r = result.report
        assert r.database_errors == 1 and r.internal_errors == 1 and r.patients_refused == 2
        assert r.to_dict()["database_errors"] == 1

    def test_ordinary_refusals_do_not_count(self, maps, schema):
        refusal = PatientResult(False, "plan belongs to another patient", PLAN, ())
        result, *_ = run(maps, schema, [bundle(1)], writer=FakeWriter(results={"SYNTHETIC_MRN_1": refusal}))
        assert result.report.patients_refused == 1 and result.report.database_errors == 0


class TestEntitySkips:
    """#205: entity skips of committed patients are counted by reason and listed for the private report."""

    XRT = "RTTreatedPlanDetailsXRT"
    REASON = o3_writer.SKIP_DETAILS_CONFLICT

    def skip(self, key="7001"):
        return PatientResult(True, None, None, ((self.XRT, self.REASON),), ((self.XRT, "DimPlan", key),))

    def test_skips_are_counted_and_listed_with_the_mrn_and_source_key(self, maps, schema):
        writer = FakeWriter(results={"SYNTHETIC_MRN_1": self.skip("7001"), "SYNTHETIC_MRN_3": self.skip("7003")})
        result, *_ = run(maps, schema, [bundle(1), bundle(2), bundle(3)], writer=writer)
        r = result.report
        assert r.skips == {self.REASON: 2} and r.to_dict()["skips"] == {self.REASON: 2}
        assert r.patients_committed == 3 and result.refused == []
        assert result.skipped == [SkippedEntity("SYNTHETIC_MRN_1", self.REASON, self.XRT, "DimPlan", "7001"),
                                  SkippedEntity("SYNTHETIC_MRN_3", self.REASON, self.XRT, "DimPlan", "7003")]
        public = json.dumps(r.to_dict()) + "\n".join(r.summary_lines())
        assert self.REASON in public and "SYNTHETIC_MRN" not in public and "7001" not in public

    def test_a_refused_patient_lists_no_skips(self, maps, schema):
        refusal = PatientResult(False, "plan belongs to another patient", PLAN, ())
        result, *_ = run(maps, schema, [bundle(1)], writer=FakeWriter(results={"SYNTHETIC_MRN_1": refusal}))
        assert result.skipped == [] and result.report.skips == {}

    def test_summary_line_only_when_there_are_skips(self, maps, schema):
        result, *_ = run(maps, schema, [bundle(1)])
        lines = result.report.summary_lines()
        assert lines and not any(x.startswith("entity skips") for x in lines)
        result, *_ = run(maps, schema, [bundle(1)], writer=FakeWriter(results={"SYNTHETIC_MRN_1": self.skip()}))
        assert (f"entity skips (left for a manual fix; listed in --private-report): {self.REASON}: 1"
                in result.report.summary_lines())

    def test_private_report_lists_refused_patients_then_skipped_entities(self):
        private = io.StringIO()
        write_private_report(private, [RefusedPatient("SYNTHETIC_MRN_2", "plan belongs to another patient")],
                             [SkippedEntity("SYNTHETIC_MRN_1", self.REASON, self.XRT, "DimPlan", "7001")])
        assert private.getvalue() == (
            "mrn,reason,table,source_table,source_key,valid_mrn\n"
            "SYNTHETIC_MRN_2,plan belongs to another patient,,,,\n"
            f"SYNTHETIC_MRN_1,{self.REASON},{self.XRT},DimPlan,7001,\n")


XRT_TABLE = "RTTreatedPlanDetailsXRT"
TARGET_TABLE = "RTTreatedPlanTargetDose"
PLAN_FAMILY = (PLAN, XRT_TABLE, TARGET_TABLE)


def _skip_plan(bundle_: PatientBundle, maps, schema, patids: str = "Aria"):
    """The real rows of a one-plan patient with the plan row replaced by a skip row; its children stay real."""
    return tuple(
        skip_row(PLAN, r.source_key, parents=r.parents, patient_source_key=r.patient_source_key)
        if r.table == PLAN else r for r in rows_mod.build_bundle_rows(bundle_, maps, schema, patids=patids))


class TestBuilderSkipRows:
    """Skip rows from a builder: both writers count them identically, and ``_add_facts`` ignores them."""

    def test_dry_run_counts_the_skip_row_and_skips_its_children(self, maps, schema):
        result = DryRunWriter(schema).write_patient(_skip_plan(bundle(1), maps, schema))
        assert result.committed
        assert result.skips == tuple((t, SKIP_REASON) for t in PLAN_FAMILY)
        assert result.skipped_keys == tuple((t, "DimPlan", "3001") for t in PLAN_FAMILY)

    def test_dry_run_and_write_report_the_same_skips(self, maps, schema):
        dry, *_ = run(maps, schema, [bundle(1)], dry_run=True, build_rows=_skip_plan)
        db = WriterFakeDb()
        real, *_ = run(maps, schema, [bundle(1)], writer=O3Writer(WriterFakeConnection(db), schema, RUN_START),
                       build_rows=_skip_plan)
        assert dry.report.skips == real.report.skips == {SKIP_REASON: 3}
        assert dry.skipped == real.skipped
        assert [(x.table, x.source_table, x.source_key) for x in real.skipped] == [
            (t, "DimPlan", "3001") for t in PLAN_FAMILY]
        for table in PLAN_FAMILY:
            assert dry.report.tables[table].skipped == real.report.tables[table].skipped == 1
            assert dry.report.tables[table].inserted == real.report.tables[table].inserted == 0
        assert dry.report.patients_committed == real.report.patients_committed == 1
        assert not [s for s, _ in db.statements if s.startswith(f"INSERT INTO {PLAN} ")]

    def test_a_skipped_row_loaded_earlier_is_not_an_orphan(self, maps, schema):
        stale = [_stale(PLAN, "1001", "3001"), _stale(PLAN, "1001", "9")]
        conn = FakeConnection(o3_answers(orphan_rows=stale))
        result, *_ = run(maps, schema, [bundle(1)], dry_run=True, orphan_connection=conn, build_rows=_skip_plan)
        assert result.report.orphans[PLAN] == 1  # only the row the run did not skip

    def test_add_facts_ignores_a_skip_row(self):
        report = LoadReport(mode="write", full_run=True, cohort_size=1)
        loud = dataclasses.replace(
            skip_row(PLAN, "1"),
            facts=RowFacts(objective_source="intent", facility_source="plan", plan_class="ebrt",
                           dose_category_path="x", site_unknown=True),
            unmapped=(("some_map", "label", 2),))
        before = json.dumps(report.to_dict(), sort_keys=True)
        runner_mod._add_facts(report, [loud])
        assert json.dumps(report.to_dict(), sort_keys=True) == before
        assert report.unmapped == {} and report.stereotactic_unknown_site == 0
        runner_mod._add_facts(report, [dataclasses.replace(loud, skip_reason=None)])  # the same row, not a skip row
        assert report.unmapped == {("some_map", "label"): 2} and report.plan_classes == {"ebrt": 1}

    def test_a_committed_run_adds_no_facts_for_the_skipped_plan(self, maps, schema):
        result, *_ = run(maps, schema, [bundle(1)], dry_run=True, build_rows=_skip_plan)
        assert result.report.plan_classes == {} and result.report.dose_category_paths == {}

    def test_the_public_report_carries_the_reason_and_counts_only(self, maps, schema):
        result, *_ = run(maps, schema, [bundle(1)], dry_run=True, build_rows=_skip_plan)
        public = json.dumps(result.report.to_dict()) + "\n".join(result.report.summary_lines())
        assert SKIP_REASON in public and "3001" not in public and "SYNTHETIC_MRN" not in public


class TestObjectivesAndSites:
    def test_objective_counts_by_intent_schedule_and_none(self, maps, schema):
        by_intent = bundle(1, course_kw={"intent_label": "Curative"})
        by_schedule = bundle(2, course_kw={"intent_label": None},
                             plan_kw={"no_fractions": 10, "primary_ref_point_planned": 30})
        neither = bundle(3, course_kw={"intent_label": None}, plan_kw={"no_fractions": 7})
        result, *_ = run(maps, schema, [by_intent, by_schedule, neither, bundle(4, course_kw={"intent_label": "x"}, plan_kw={"no_fractions": 7})])
        assert result.report.objectives == {"intent": 1, "schedule": 1, "none": 2}

    def test_unknown_site_stereotactic_count(self, maps, schema):
        srs = dict(rt_treatment_technique="SRS VMAT", no_fractions=1, no_fractions_treated=1,
                   volume_id="SYNTHETIC_TARGET", primary_ref_point_planned=18)
        built = rows_mod.build_bundle_rows(bundle(1, plan_kw=srs), maps, schema)
        assert any(r.facts.site_unknown for r in built), "fixture must produce an unknown-site stereotactic plan"
        result, *_ = run(maps, schema, [bundle(1, plan_kw=srs), bundle(2)])
        assert result.report.stereotactic_unknown_site == 1

    def test_plan_classes_and_category_paths_are_counted(self, maps, schema):
        result, *_ = run(maps, schema, [bundle(1), bundle(2)])
        assert result.report.plan_classes == {"ebrt": 2}
        assert sum(result.report.dose_category_paths.values()) == 2


class TestDryRun:
    def test_everything_counts_as_would_insert(self, maps, schema):
        result, _, writer, _ = run(maps, schema, [bundle(1), bundle(2)], dry_run=True)
        r = result.report
        assert r.mode == "dry-run" and r.patients_committed == 2
        assert r.tables[PATIENT].inserted == 2 and r.tables[PLAN].inserted == 2
        assert all(t.updated == t.adopted == t.unchanged == t.skipped == 0 for t in r.tables.values())

    def test_required_value_check_refuses_like_the_writer(self, maps, schema):
        blank_plan_name = bundle(1, plan_kw={"plan_setup_id": "  "})
        result, *_ = run(maps, schema, [blank_plan_name, bundle(2)], dry_run=True)
        r = result.report
        assert r.refusals == {"required value missing: RTTreatedPlan.Name": 1}
        assert r.tables[PLAN].refused == 1 and r.tables[PLAN].inserted == 1
        assert result.refused == [RefusedPatient("SYNTHETIC_MRN_1", "required value missing: RTTreatedPlan.Name")]

    def test_dry_run_writer_has_the_writer_interface(self, schema):
        w = DryRunWriter(schema)
        assert set(w.counts) == set(rows_mod.WRITTEN_TABLES)
        assert w.write_patient(()).committed is True

    def test_an_unknown_parent_raises_like_the_writer_and_counts_nothing(self, maps, schema):
        built = rows_mod.build_bundle_rows(bundle(1), maps, schema)
        orphan = dataclasses.replace(built[-1], parents=(("PatientId", rows_mod.RowRef(PATIENT, "SYNTHETIC_9")),),
                                     parent=None, parent_column=None, skip_reason=None)
        w = DryRunWriter(schema)
        with pytest.raises(ValueError, match="not an earlier row"):
            w.write_patient((*built, orphan))
        assert all(t.inserted == t.skipped == t.refused == 0 for t in w.counts.values())

    def test_an_unknown_parent_is_an_internal_refusal_in_a_dry_run(self, maps, schema):
        def with_orphan(*args, **kwargs):
            built = rows_mod.build_bundle(*args, **kwargs)
            first = built.rows[0]
            orphan = dataclasses.replace(first, source_key="SYNTHETIC_ORPHAN", parent=None, parent_column=None,
                                         parents=(("PatientId", rows_mod.RowRef(PATIENT, "SYNTHETIC_9")),))
            return dataclasses.replace(built, rows=(*built.rows, orphan))

        result, *_ = run(maps, schema, [bundle(1), bundle(2)], dry_run=True, build_rows=with_orphan)
        assert result.report.refusals == {runner_mod.REFUSAL_INTERNAL.format(error_class="ValueError"): 2}
        assert result.report.patients_committed == 0

    def test_a_skipped_parent_still_skips_its_children_not_raises(self, maps, schema):
        result = DryRunWriter(schema).write_patient(_skip_plan(bundle(1), maps, schema))
        assert result.committed and result.skips

    def test_no_orphans_in_a_dry_run(self, maps, schema):
        result, *_ = run(maps, schema, [bundle(1)], dry_run=True)
        assert result.report.orphans is None


def _stale(table: str, patient_key: str, source_key: str = "1") -> tuple[str, str, str, str]:
    """A stale sidecar row as the orphan query returns it: (O3Table, PatientSourceKey, SourceTable, SourceKey)."""
    source_table = {"RTCourse": "DimCourse", "Patient": "DimPatient"}.get(table, "DimPlan")
    return table, patient_key, source_table, source_key


class TestOrphans:
    def orphans(self, maps, schema, bundles, rows_, *, full_run=True, writer=None):
        conn = FakeConnection(o3_answers(orphan_rows=rows_))
        result, _, _, _ = run(maps, schema, bundles, orphan_connection=conn, full_run=full_run, writer=writer)
        return result, conn

    def test_counted_per_table_after_a_full_run(self, maps, schema):
        stale = [_stale("RTCourse", "9001"), _stale("RTCourse", "9002"), _stale("RTTreatedPlan", "9002")]
        result, conn = self.orphans(maps, schema, [bundle(1)], stale)
        assert result.report.orphans["RTCourse"] == 2 and result.report.orphans["RTTreatedPlan"] == 1
        assert result.report.orphans["Patient"] == 0
        sql, params = next((s, p) for s, p in conn.statements if "LastSeenAt" in s)
        assert params == (RUN_START,) and "<" in sql

    def test_never_deletes(self, maps, schema):
        _, conn = self.orphans(maps, schema, [bundle(1)], [_stale("RTCourse", "9001")])
        for sql, _ in conn.statements:
            assert sql.lstrip().upper().startswith("SELECT"), "orphans are counted, never deleted"
            assert "DELETE" not in sql.upper() and "UPDATE" not in sql.upper()

    def test_refused_patients_are_excluded(self, maps, schema):
        stale = [_stale("RTCourse", "1002"), _stale("RTTreatedPlan", "1002"), _stale("RTCourse", "9001")]
        writer = FakeWriter(results={"SYNTHETIC_MRN_2": PatientResult(False, "plan belongs to another patient",
                                                                      PLAN, ())})
        result, _ = self.orphans(maps, schema, [bundle(1), bundle(2)], stale, writer=writer)
        assert result.report.orphans["RTCourse"] == 1 and result.report.orphans["RTTreatedPlan"] == 0

    def test_skipped_entities_are_excluded_not_their_patient(self, maps, schema):
        stale = [_stale("RTTreatedPlanDetailsXRT", "1001", "7001"), _stale("RTCourse", "1001")]
        writer = FakeWriter(results={"SYNTHETIC_MRN_1": PatientResult(
            True, None, None, (("RTTreatedPlanDetailsXRT", "details type conflict"),),
            (("RTTreatedPlanDetailsXRT", "DimPlan", "7001"),))})
        result, _ = self.orphans(maps, schema, [bundle(1)], stale, writer=writer)
        assert result.report.orphans["RTTreatedPlanDetailsXRT"] == 0 and result.report.orphans["RTCourse"] == 1

    def test_only_the_skipped_row_is_excluded_not_its_table_for_the_patient(self, maps, schema):
        # Plan 7001's details row was skipped; plan 7002 left the DWH, so its old details row is still an orphan.
        stale = [_stale("RTTreatedPlanDetailsXRT", "1001", "7001"), _stale("RTTreatedPlanDetailsXRT", "1001", "7002")]
        writer = FakeWriter(results={"SYNTHETIC_MRN_1": PatientResult(
            True, None, None, (("RTTreatedPlanDetailsXRT", "details type conflict"),),
            (("RTTreatedPlanDetailsXRT", "DimPlan", "7001"),))})
        result, _ = self.orphans(maps, schema, [bundle(1)], stale, writer=writer)
        assert result.report.orphans["RTTreatedPlanDetailsXRT"] == 1

    @pytest.mark.parametrize("kw", [dict(full_run=False)])
    def test_not_counted_after_a_partial_run(self, maps, schema, kw):
        result, conn = self.orphans(maps, schema, [bundle(1)], [_stale("RTCourse", "9001")], **kw)
        assert result.report.orphans is None
        assert not [s for s, _ in conn.statements if "LastSeenAt" in s]

    def test_count_orphans_directly(self):
        conn = FakeConnection(o3_answers(orphan_rows=[_stale("RTCourse", "5", "51"), _stale("RTCourse", "6", "61"),
                                                      _stale("RTCourse", "5", "52")]))
        counts, in_o3 = count_orphans(conn, RUN_START, refused_patients={"6"},
                                      skipped_entities={("RTCourse", "DimCourse", "52")}, excluded_patients=set())
        assert counts["RTCourse"] == 1 and set(rows_mod.WRITTEN_TABLES) <= set(counts)
        assert in_o3.patients == 0 and set(in_o3.rows) == set(rows_mod.WRITTEN_TABLES)
        assert set(in_o3.rows.values()) == {0} and in_o3.patient_keys == frozenset()

    def test_failure_of_the_orphan_query_is_fatal_and_class_name_only(self, maps, schema):
        conn = FakeConnection([("FROM AriaSourceKey", RuntimeError(LEAK))])
        result, *_ = run(maps, schema, [bundle(1)], orphan_connection=conn)
        assert result.report.aborted == "orphan count failed (RuntimeError)"
        assert LEAK not in json.dumps(result.report.to_dict())

    def test_read_transaction_is_ended(self, maps, schema):
        _, conn = self.orphans(maps, schema, [bundle(1)], [])
        assert conn.rollbacks >= 1


def _excluded(n: int, *, group: str = "qa", rule: str = "R10", valid: bool = False) -> ExcludedPatient:
    """An excluded cohort patient; ``ctr_patient_ser`` 5000 + n is the key of its AriaSourceKey rows."""
    return ExcludedPatient(f"SYNTHETIC_MRN_X{n}", str(5000 + n), group, rule, valid)


def _cohort(excluded=(), summary: ExclusionSummary | None = None, ids=(1,)) -> Cohort:
    kw = {} if summary is None else {"exclusion_summary": summary}
    return Cohort(tuple(ids), excluded=tuple(excluded), **kw)


class TestExclusions:
    """Decisions 12 and 14: the summary is copied into the report; excluded patients' sidecar rows are not orphans."""

    def orphans(self, maps, schema, rows_, excluded, *, full_run=True, dry_run=False, writer=None, summary=None):
        conn = FakeConnection(o3_answers(orphan_rows=rows_))
        result, _, _, _ = run(maps, schema, [bundle(1)], orphan_connection=None if dry_run else conn,
                              full_run=full_run, dry_run=dry_run, writer=writer,
                              cohort=_cohort(excluded, summary))
        return result, conn

    def test_the_cohort_summary_is_copied_into_the_report_field_by_field(self, maps, schema):
        summary = ExclusionSummary.empty(rules_version="v-test", override_file=True)
        summary.by_group.update({"qa": 7, "archived": 2, "unsure": 1})
        summary.by_rule["R10"] = 6
        summary.excluded_valid_mrn["R5"] = 3
        summary.overrides.update({"exclude": 1, "include": 2, "include_unneeded": 3, "not_in_cohort": 4})
        summary.loaded_by_rule.update({"R4": 5, "R11": 6, "include": 2})
        result, *_ = run(maps, schema, [bundle(1)], cohort=_cohort(summary=summary))
        got = result.report.exclusions
        assert (got.by_group, got.by_rule, got.excluded_valid_mrn, got.overrides, got.loaded_by_rule) == (
            summary.by_group, summary.by_rule, summary.excluded_valid_mrn, summary.overrides, summary.loaded_by_rule)
        assert (got.rules_version, got.override_file) == ("v-test", True)
        d = result.report.to_dict()["exclusions"]
        assert d["by_group"]["qa"] == 7 and d["overrides"]["not_in_cohort"] == 4 and d["rules_version"] == "v-test"
        # a copy: the report does not alias the cohort's dicts
        got.by_group["qa"] = 99
        got.loaded_by_rule["R4"] = 99
        assert summary.by_group["qa"] == 7 and summary.loaded_by_rule["R4"] == 5

    def test_a_default_cohort_gives_a_zero_summary(self, maps, schema):
        result, *_ = run(maps, schema, [bundle(1)])
        d = result.report.to_dict()["exclusions"]
        assert set(d["by_group"].values()) == {0} and d["override_file"] is False and d["already_in_o3"] is None

    def test_the_excluded_patients_are_carried_for_the_private_report(self, maps, schema):
        patients = [_excluded(1), _excluded(2, group="archived", rule="R2a", valid=True)]
        result, *_ = run(maps, schema, [bundle(1)], cohort=_cohort(patients))
        assert result.excluded == patients

    def test_excluded_patients_are_not_read_or_written(self, maps, schema):
        result, _, writer, reader = run(maps, schema, [bundle(1)], cohort=_cohort([_excluded(1)]))
        assert reader.read_ids == (1,) and len(writer.written) == 1 and result.report.cohort_size == 1

    def test_their_rows_are_not_orphans_and_are_counted_as_already_in_o3(self, maps, schema):
        stale = [_stale("RTCourse", "5001", "1"), _stale("RTCourse", "5001", "2"), _stale("RTTreatedPlan", "5001"),
                 _stale("Patient", "5002", "9"), _stale("RTCourse", "9001")]
        result, _ = self.orphans(maps, schema, stale, [_excluded(1), _excluded(2), _excluded(3)])
        r = result.report
        assert r.orphans["RTCourse"] == 1 and r.orphans["RTTreatedPlan"] == 0 and r.orphans["Patient"] == 0
        in_o3 = r.to_dict()["exclusions"]["already_in_o3"]
        assert in_o3["patients"] == 2  # the third excluded patient has no row in O3
        assert in_o3["rows"]["RTCourse"] == 2 and in_o3["rows"]["RTTreatedPlan"] == 1
        assert in_o3["rows"]["Patient"] == 1
        assert set(in_o3["rows"]) == set(rows_mod.WRITTEN_TABLES)
        assert sum(in_o3["rows"].values()) == 4

    def test_the_private_report_gets_a_row_for_each_excluded_patient_already_in_o3_only(self, maps, schema):
        stale = [_stale("RTCourse", "5001"), _stale("RTCourse", "5001", "2")]
        in_o3, absent = _excluded(1, valid=True), _excluded(2)
        result, _ = self.orphans(maps, schema, stale, [absent, in_o3])
        assert result.excluded_in_o3 == [in_o3]
        private = io.StringIO()
        write_private_report(private, result.refused, result.skipped, result.no_longer_approved,
                             excluded=result.excluded, already_in_o3=result.excluded_in_o3)
        assert private.getvalue().splitlines()[1:] == [
            "SYNTHETIC_MRN_X2,excluded: qa (R10),,,,no",
            "SYNTHETIC_MRN_X1,excluded: qa (R10),,,,yes",
            "SYNTHETIC_MRN_X1,excluded patient already in O3,,,,yes"]

    def test_a_patient_with_several_rows_is_one_patient(self, maps, schema):
        stale = [_stale("RTCourse", "5001", str(n)) for n in range(5)]
        result, _ = self.orphans(maps, schema, stale, [_excluded(1)])
        assert result.report.to_dict()["exclusions"]["already_in_o3"]["patients"] == 1

    def test_a_loaded_patient_sharing_a_ctr_patient_ser_with_an_excluded_one_keeps_its_orphans(self, maps, schema):
        # bundle(1) is read with ctrPatientSer 1001; an excluded cohort row carries the same serial
        shared = ExcludedPatient("SYNTHETIC_MRN_X1", "1001", "qa", "R10", False)
        result, _ = self.orphans(maps, schema, [_stale("RTCourse", "1001", "9")], [shared])
        assert result.report.orphans["RTCourse"] == 1
        assert result.report.to_dict()["exclusions"]["already_in_o3"]["patients"] == 0
        assert result.excluded_in_o3 == [] and result.excluded == [shared]

    def test_a_non_excluded_patient_keeps_counting_as_an_orphan(self, maps, schema):
        result, _ = self.orphans(maps, schema, [_stale("RTCourse", "5001")], [_excluded(9)])
        assert result.report.orphans["RTCourse"] == 1
        assert result.report.to_dict()["exclusions"]["already_in_o3"]["patients"] == 0
        assert result.excluded_in_o3 == []

    def test_the_key_is_the_ctr_patient_ser_text(self, maps, schema):
        # an excluded patient with serial "1002" (no patient read has it) is matched by its text
        result, _ = self.orphans(maps, schema, [_stale("RTCourse", "1002")],
                                 [ExcludedPatient("SYNTHETIC_MRN_Y", "1002", "qa", "R10", False)])
        assert result.report.orphans["RTCourse"] == 0
        assert result.report.to_dict()["exclusions"]["already_in_o3"]["patients"] == 1

    def test_none_in_a_dry_run(self, maps, schema):
        result, _ = self.orphans(maps, schema, [], [_excluded(1)], dry_run=True)
        assert result.report.already_in_o3 is None and result.excluded_in_o3 == []
        assert result.report.to_dict()["exclusions"]["already_in_o3"] is None

    def test_none_and_no_query_in_a_partial_run(self, maps, schema):
        result, conn = self.orphans(maps, schema, [_stale("RTCourse", "5001")], [_excluded(1)], full_run=False)
        assert result.report.to_dict()["exclusions"]["already_in_o3"] is None and result.excluded_in_o3 == []
        assert not [s for s, _ in conn.statements if "LastSeenAt" in s]

    def test_none_when_the_run_aborted(self, maps, schema):
        reader = FakeReader(bundles=[bundle(1)], cohort=_cohort([_excluded(1)]), fail_after=0, error=RuntimeError(LEAK))
        conn = FakeConnection(o3_answers(orphan_rows=[_stale("RTCourse", "5001")]))
        result, *_ = run(maps, schema, [], reader=reader, orphan_connection=conn)
        assert result.report.aborted and result.report.already_in_o3 is None

    def test_a_failed_orphan_query_leaves_both_none(self, maps, schema):
        conn = FakeConnection([("FROM AriaSourceKey", RuntimeError(LEAK))])
        result, *_ = run(maps, schema, [bundle(1)], orphan_connection=conn, cohort=_cohort([_excluded(1)]))
        assert result.report.orphans is None and result.report.already_in_o3 is None

    def test_count_orphans_directly_splits_by_the_excluded_keys(self):
        rows_ = [_stale("RTCourse", "5", "51"), _stale("RTCourse", "6", "61"), _stale("RTTreatedPlan", "6", "62"),
                 _stale("RTCourse", "7", "71")]
        conn = FakeConnection(o3_answers(orphan_rows=rows_))
        orphans, in_o3 = count_orphans(conn, RUN_START, refused_patients=set(), skipped_entities=set(),
                                       excluded_patients={"6", "8"})
        assert orphans["RTCourse"] == 2 and orphans["RTTreatedPlan"] == 0
        assert (in_o3.patients, in_o3.rows["RTCourse"], in_o3.rows["RTTreatedPlan"]) == (1, 1, 1)
        assert in_o3.patient_keys == frozenset({"6"})

    def test_excluded_wins_over_the_refused_and_skipped_sets(self):
        conn = FakeConnection(o3_answers(orphan_rows=[_stale("RTCourse", "6", "61")]))
        orphans, in_o3 = count_orphans(conn, RUN_START, refused_patients=set(),
                                       skipped_entities={("RTCourse", "DimCourse", "61")}, excluded_patients={"6"})
        assert orphans["RTCourse"] == 0 and in_o3.rows["RTCourse"] == 1

    def test_no_mrn_reaches_the_report_dict_or_summary(self, maps, schema):
        stale = [_stale("RTCourse", "5001")]
        result, _ = self.orphans(maps, schema, stale, [_excluded(1)])
        public = json.dumps(result.report.to_dict()) + "\n".join(result.report.summary_lines())
        assert "SYNTHETIC" not in public and "5001" not in public


class TestProgress:
    def test_default_is_every_500_patients(self):
        assert PROGRESS_EVERY == 500

    def test_a_line_every_n_patients_with_counts_only(self, maps, schema):
        result, lines, *_ = run(maps, schema, [bundle(n) for n in range(1, 6)], progress_every=2)
        progress = [x for x in lines if x.startswith("progress")]
        assert len(progress) == 2
        assert progress[0] == "progress: 2/5 patients, 2 committed, 0 refused"
        assert all("SYNTHETIC" not in x and "FAKE" not in x for x in lines)

    def test_default_interval_emits_at_500(self, maps, schema):
        built = bundle(1)
        many = [dataclasses.replace(built, patient=dataclasses.replace(built.patient, patient_id=f"SYNTHETIC_M{n}"))
                for n in range(PROGRESS_EVERY + 1)]
        _, lines, *_ = run(maps, schema, many, dry_run=True, cohort=Cohort(tuple(range(len(many)))))
        assert [x for x in lines if x.startswith("progress")] == [
            f"progress: 500/{len(many)} patients, 500 committed, 0 refused"]


class TestReport:
    def make(self) -> LoadReport:
        report = LoadReport(mode="write", full_run=True, cohort_size=3)
        report.refusals = {"plan belongs to another patient": 1}
        report.unmapped = {("race", "<other>"): 2, ("language", "Somali"): 1}
        report.objectives = {"intent": 1, "schedule": 1, "none": 1}
        report.orphans = {"RTCourse": 2}
        return report

    def test_json_shape(self):
        d = self.make().to_dict()
        assert d["mode"] == "write" and d["full_run"] is True and d["cohort_size"] == 3
        assert d["refusals"] == {"plan belongs to another patient": 1}
        assert {"map": "race", "label": "<other>", "count": 2} in d["unmapped"]
        assert d["objectives"] == {"intent": 1, "schedule": 1, "none": 1}
        assert d["orphans"] == {"RTCourse": 2} and d["aborted"] is None
        assert set(d["tables"]) == set(rows_mod.WRITTEN_TABLES)
        assert set(d["tables"][PATIENT]) == {"inserted", "adopted", "updated", "unchanged", "skipped", "refused"}
        json.dumps(d)

    def test_internal_errors_is_a_top_level_int_and_patients_keeps_three_keys(self):
        report = self.make()
        report.internal_errors = 2
        d = report.to_dict()
        assert d["internal_errors"] == 2 and isinstance(d["internal_errors"], int)
        assert set(d["patients"]) == {"read", "committed", "refused"}
        assert d["schema_version"] == 1
        assert self.make().to_dict()["internal_errors"] == 0
        assert self.make().to_dict()["skips"] == {}
        assert self.make().to_dict()["database_errors"] == 0

    def test_summary_patients_line_shows_internal_errors_only_when_nonzero(self):
        report = self.make()
        report.patients_read, report.patients_committed, report.patients_refused = 3, 1, 2
        line = next(x for x in report.summary_lines() if x.startswith("patients:"))
        assert line == "patients: 3 read of 3 selected, 1 committed, 2 refused"
        report.internal_errors = 2
        line = next(x for x in report.summary_lines() if x.startswith("patients:"))
        assert line == "patients: 3 read of 3 selected, 1 committed, 2 refused, 2 internal errors"
        report.internal_errors, report.database_errors = 1, 1
        line = next(x for x in report.summary_lines() if x.startswith("patients:"))
        assert line == "patients: 3 read of 3 selected, 1 committed, 2 refused, 1 internal error, 1 database error"
        report.internal_errors = 0
        line = next(x for x in report.summary_lines() if x.startswith("patients:"))
        assert line == "patients: 3 read of 3 selected, 1 committed, 2 refused, 1 database error"

    def test_summary_lines_mention_every_section(self):
        text = "\n".join(self.make().summary_lines())
        for needle in ("Patient", "refused", "plan belongs to another patient", "race", "<other>", "intent",
                       "schedule", "orphan", "RTCourse"):
            assert needle in text

    def test_summary_has_orphan_note_for_partial_runs(self):
        report = self.make()
        report.full_run, report.orphans = False, None
        assert "orphan" in "\n".join(report.summary_lines()).lower()

    def test_report_carries_no_synthetic_value(self, maps, schema):
        built = bundle(1, patient_kw={"race": "SYNTHETIC_RACE", "language": "SYNTHETIC_LANGUAGE"},
                       plan_kw={"treatment_orientation": "SYNTHETIC_POSITION"})
        result, *_ = run(maps, schema, [built])
        text = json.dumps(result.report.to_dict()) + "\n".join(result.report.summary_lines())
        for value in ("SYNTHETIC", "FAKE_UID", "1001", "2001", "3001"):
            assert value not in text
        assert ("language", "<other>") in result.report.unmapped


# ------------------------------------------------------------------ Prescription and Phase stage (spec 2026-12-09)

RX = rows_mod.PRESCRIPTION
RX_FAMILY = (rows_mod.PRESCRIPTION, rows_mod.PHASE, rows_mod.PRESCRIPTION_TARGET_DOSE, rows_mod.PHASE_TARGET_DOSE)
# Distinctive serials and names: the PHI tests assert none of them reaches the console or --report.
SER_APPROVED, SER_RETIRED, SER_DRAFT, SER_ERROR = 4242001, 4242002, 4242003, 4242004
ANAT_APPROVED = 4242501
RX_NAME, ANATOMY_NAME = "SYNTHETIC_PRESCRIPTION_NAME", "SYNTHETIC_ANATOMY_NAME"
SERIALS = tuple(str(n) for n in (SER_APPROVED, SER_RETIRED, SER_DRAFT, SER_ERROR, ANAT_APPROVED, 4242901, 4242502))


def approved(ser=SER_APPROVED, **kw):
    return make_rx(ser=ser, **{"name": RX_NAME, **kw})


def anatomy(ser=SER_APPROVED, number=ANAT_APPROVED, **kw):
    return make_anat(ser=ser, anatomy=number, item=number + 400, **{"name": ANATOMY_NAME, **kw})


def rx_patient(prescriptions, anatomies=(), mrn="SYNTHETIC_MRN_1"):
    built = rx_bundle(prescriptions, anatomies, linked=False)
    n = int(mrn.rsplit("_", 1)[1])
    return dataclasses.replace(
        built, patient=make_patient(patient_id=mrn, dim_patient_id=n, ctr_patient_ser=100 + n))


def mixed_bundle(mrn="SYNTHETIC_MRN_1"):
    """One Approved prescription with a target, two Retired and a Draft one."""
    return rx_patient([approved(), make_rx(ser=SER_RETIRED, status="Retired"),
                       make_rx(ser=SER_DRAFT, status="Draft"), make_rx(ser=SER_ERROR, status="retired ")],
                      [anatomy()], mrn)


def two_course_bundle(prescriptions, anatomies=()):
    c1, c2 = make_course(), make_course(ctr_course_ser=22, course_id="SYNTHETIC_COURSE_2")
    plans = (make_plan(), make_plan(ctr_plan_setup_ser=12, ctr_course_ser=22, plan_uid="FAKE_UID_2"))
    records = (rec(plan=11), rec(plan=12, t=datetime(2026, 3, 5, 8, 0)))
    return PatientBundle(make_patient(), (c1, c2), plans, records, (), prescriptions=tuple(prescriptions),
                         anatomies=tuple(anatomies))


class TestRunnerConstants:
    def test_the_new_fixed_reasons_live_in_the_runner_not_the_writer(self):
        assert runner_mod.REFUSAL_AMBIGUOUS_SOURCE == "ambiguous source row"
        assert runner_mod.NO_LONGER_APPROVED_REASON == "prescription no longer approved"
        for name in ("REFUSAL_AMBIGUOUS_SOURCE", "NO_LONGER_APPROVED_REASON"):
            assert name not in vars(o3_writer)
        assert not [v for v in vars(o3_writer).values()
                    if v in ("ambiguous source row", "prescription no longer approved")]


class TestAmbiguousSourceRefusal:
    def ambiguous(self):
        return rx_patient([approved(), approved(dim_id=9), make_rx(ser=SER_RETIRED, status="Retired")], [anatomy()])

    @pytest.mark.parametrize("dry_run", [False, True])
    def test_the_patient_is_refused_with_the_fixed_reason_and_the_run_goes_on(self, maps, schema, dry_run):
        good = rx_patient([approved(ser=4242010)], [anatomy(ser=4242010, number=4242511)], mrn="SYNTHETIC_MRN_2")
        result, _, writer, _ = run(maps, schema, [self.ambiguous(), good], dry_run=dry_run)
        r = result.report
        assert r.refusals == {"ambiguous source row": 1}
        assert r.patients_read == 2 and r.patients_committed == 1 and r.patients_refused == 1
        assert r.internal_errors == 0 and r.database_errors == 0
        assert result.refused == [RefusedPatient("SYNTHETIC_MRN_1", "ambiguous source row")]

    def test_a_refused_patient_adds_no_facts_and_reaches_no_writer(self, maps, schema):
        result, _, writer, _ = run(maps, schema, [self.ambiguous()])
        assert result.report.prescriptions_not_loaded == {} and result.report.prescriptions_several_courses == 0
        assert writer.written == []
        assert result.report.tables[RX].refused == 0

    def test_it_is_caught_before_the_generic_value_error_handler(self, maps, schema):
        def failing(bundle_, maps_, schema_, patids="Aria"):
            raise ValueError("SYNTHETIC_SECRET_IN_AN_EXCEPTION_MESSAGE")
        result, *_ = run(maps, schema, [bundle(1)], build_rows=failing)
        assert result.report.refusals == {"internal error: ValueError": 1} and result.report.internal_errors == 1

    def test_a_subclass_instance_from_any_builder_is_refused_the_same_way(self, maps, schema):
        from aria_load.rules import AmbiguousSourceRow

        def failing(bundle_, maps_, schema_, patids="Aria"):
            raise AmbiguousSourceRow()
        result, *_ = run(maps, schema, [bundle(1)], build_rows=failing)
        assert result.report.refusals == {runner_mod.REFUSAL_AMBIGUOUS_SOURCE: 1}
        assert result.report.internal_errors == 0


class TestBundleFacts:
    LABELS = {"Retired": 2, "Draft": 1}

    @pytest.mark.parametrize("dry_run", [False, True])
    def test_status_counts_are_added_for_a_committed_patient(self, maps, schema, dry_run):
        result, *_ = run(maps, schema, [mixed_bundle()], dry_run=dry_run)
        assert result.report.prescriptions_not_loaded == self.LABELS
        assert result.report.to_dict()["prescriptions_not_loaded_by_status"] == self.LABELS

    def test_a_refused_patient_adds_none_and_a_committed_one_adds_its_own(self, maps, schema):
        refusal = PatientResult(False, "plan belongs to another patient", PLAN, ())
        writer = FakeWriter(results={"SYNTHETIC_MRN_2": refusal})
        result, *_ = run(maps, schema, [mixed_bundle(), mixed_bundle("SYNTHETIC_MRN_2")], writer=writer)
        assert result.report.patients_committed == 1
        assert result.report.prescriptions_not_loaded == self.LABELS  # one patient's, not two

    def test_a_required_value_refusal_in_a_dry_run_adds_none(self, maps, schema):
        good = mixed_bundle()   # a blank RTTreatedPlan Name (NOT NULL) refuses the patient on the required-value check
        broken = dataclasses.replace(good, plans=tuple(dataclasses.replace(p, plan_setup_id=" ") for p in good.plans))
        result, *_ = run(maps, schema, [broken], dry_run=True)
        assert result.report.patients_refused == 1 and result.report.prescriptions_not_loaded == {}

    @pytest.mark.parametrize("dry_run", [False, True])
    def test_several_courses_is_counted_once_per_prescription(self, maps, schema, dry_run):
        built = two_course_bundle([approved(courses=(21, 22)), approved(ser=4242010, courses=(22,))],
                                  [anatomy(), anatomy(ser=4242010, number=4242511)])
        result, *_ = run(maps, schema, [built], dry_run=dry_run)
        assert result.report.prescriptions_several_courses == 1
        assert result.report.to_dict()["prescriptions_linked_from_several_courses"] == 1
        assert result.report.tables[RX].inserted == 2  # written once each, not once per course

    def test_the_writer_gets_the_unapproved_prescriptions_of_each_patient(self, maps, schema):
        writer = FakeWriter()
        run(maps, schema, [mixed_bundle(), bundle(2)], writer=writer)
        assert writer.unapproved == [
            (("Draft", SER_DRAFT), ("Retired", SER_RETIRED), ("Retired", SER_ERROR)), ()]

    def test_a_dry_run_reads_no_o3_and_lists_nothing(self, maps, schema):
        result, *_ = run(maps, schema, [mixed_bundle()], dry_run=True)
        assert result.no_longer_approved == []
        assert result.report.prescriptions_no_longer_approved == {}
        assert DryRunWriter(schema).write_patient(
            rows_mod.build_bundle_rows(mixed_bundle(), maps, schema), (("Retired", SER_RETIRED),)
        ).no_longer_approved == ()

    def test_a_bundle_without_prescriptions_changes_nothing_but_the_new_zero_keys(self, maps, schema):
        result, *_ = run(maps, schema, [bundle(1)])
        d = result.report.to_dict()
        assert d["prescriptions_not_loaded_by_status"] == {} and d["prescriptions_linked_from_several_courses"] == 0
        assert d["loaded_prescriptions_no_longer_approved"] == {}


class TestNoLongerApprovedInTheRun:
    def hit(self, *keys):
        return PatientResult(True, None, None, (), (), tuple(("Retired", k) for k in keys))

    def test_a_hit_is_counted_by_status_and_listed_privately_but_is_not_a_skip(self, maps, schema):
        writer = FakeWriter(results={"SYNTHETIC_MRN_1": self.hit(str(SER_RETIRED)),
                                     "SYNTHETIC_MRN_2": PatientResult(True, None, None, (), (), (
                                         ("Draft", str(SER_DRAFT)),))})
        result, *_ = run(maps, schema, [mixed_bundle(), mixed_bundle("SYNTHETIC_MRN_2")], writer=writer)
        r = result.report
        assert r.prescriptions_no_longer_approved == {"Retired": 1, "Draft": 1}
        assert result.no_longer_approved == [
            SkippedEntity("SYNTHETIC_MRN_1", "prescription no longer approved", "RTPrescription", "DimPrescription",
                          str(SER_RETIRED)),
            SkippedEntity("SYNTHETIC_MRN_2", "prescription no longer approved", "RTPrescription", "DimPrescription",
                          str(SER_DRAFT))]
        assert r.skips == {} and result.skipped == [] and r.refusals == {}
        assert all(c.skipped == 0 for c in r.tables.values())

    def test_a_refused_patient_counts_and_lists_none(self, maps, schema):
        refused = PatientResult(False, "plan belongs to another patient", PLAN, (), (), (("Retired", "1"),))
        result, *_ = run(maps, schema, [mixed_bundle()], writer=FakeWriter(results={"SYNTHETIC_MRN_1": refused}))
        assert result.report.prescriptions_no_longer_approved == {} and result.no_longer_approved == []

    def test_the_rows_still_count_as_orphans(self, maps, schema):
        stale = [("RTPrescription", "101", "DimPrescription", str(SER_RETIRED)),
                 ("RTPhase", "101", "DimPrescription", str(SER_RETIRED))]
        writer = FakeWriter(results={"SYNTHETIC_MRN_1": self.hit(str(SER_RETIRED))})
        result, *_ = run(maps, schema, [mixed_bundle()], writer=writer,
                         orphan_connection=FakeConnection(o3_answers(orphan_rows=stale)))
        assert result.report.orphans[RX] == 1 and result.report.orphans[rows_mod.PHASE] == 1

    def test_the_summary_and_json_carry_the_status_and_count_only(self, maps, schema):
        writer = FakeWriter(results={"SYNTHETIC_MRN_1": self.hit(str(SER_RETIRED))})
        result, lines, *_ = run(maps, schema, [mixed_bundle()], writer=writer)
        text = json.dumps(result.report.to_dict()) + "\n".join(result.report.summary_lines()) + "\n".join(lines)
        assert "loaded prescriptions no longer approved (listed in --private-report): Retired 1" in text
        assert not [x for x in SERIALS if x in text] and "SYNTHETIC" not in text


class TestCoveredKeysAndOrphans:
    """#232: target-dose rows of a skipped prescription's anatomies are not orphans, and not skips either."""

    def stale(self, patient_key="101"):
        return [(rows_mod.PRESCRIPTION_TARGET_DOSE, patient_key, "DimPrescriptionAnatomy", "4242502"),
                (rows_mod.PHASE_TARGET_DOSE, patient_key, "DimPrescriptionAnatomy", "4242502")]

    def skipped_bundle(self):
        lost = anatomy(number=4242502, item_type="DOSE PER FRACTION")   # loaded earlier; no total dose any more
        return rx_patient([approved(fx=0)], [anatomy(), lost])

    def test_a_committed_patients_covered_keys_are_not_orphans(self, maps, schema):
        result, *_ = run(maps, schema, [self.skipped_bundle()],
                         orphan_connection=FakeConnection(o3_answers(orphan_rows=self.stale())))
        assert result.report.orphans[rows_mod.PRESCRIPTION_TARGET_DOSE] == 0
        assert result.report.orphans[rows_mod.PHASE_TARGET_DOSE] == 0

    def test_without_the_skip_the_same_rows_are_orphans(self, maps, schema):
        loaded = rx_patient([approved()], [anatomy(), anatomy(number=4242502, item_type="DOSE PER FRACTION")])
        result, *_ = run(maps, schema, [loaded],
                         orphan_connection=FakeConnection(o3_answers(orphan_rows=self.stale())))
        assert result.report.orphans[rows_mod.PRESCRIPTION_TARGET_DOSE] == 1
        assert result.report.orphans[rows_mod.PHASE_TARGET_DOSE] == 1

    def test_covered_keys_are_not_skips_or_private_report_lines(self, maps, schema):
        result, *_ = run(maps, schema, [self.skipped_bundle()], dry_run=True)   # DryRunWriter reports skips
        assert result.report.skips == {"prescription without fraction count": 4}   # RX, phase, 2 rows of ANAT
        assert sorted({e.source_key for e in result.skipped}) == [str(SER_APPROVED), str(ANAT_APPROVED)]


class TestPrescriptionReportKeys:
    def make(self) -> LoadReport:
        return LoadReport(mode="write", full_run=True, cohort_size=1)

    def test_json_has_the_three_new_keys_and_every_old_key(self):
        d = self.make().to_dict()
        assert d["prescriptions_not_loaded_by_status"] == {}
        assert d["prescriptions_linked_from_several_courses"] == 0
        assert d["loaded_prescriptions_no_longer_approved"] == {}
        assert set(d) == {
            "schema_version", "mode", "full_run", "cohort_size", "unknown_mrns", "internal_errors",
            "database_errors", "patients", "tables", "refusals", "skips", "unmapped", "objectives",
            "stereotactic_unknown_site", "plan_classes", "dose_category_paths", "facility_sources", "orphans",
            "aborted", "prescriptions_not_loaded_by_status", "prescriptions_linked_from_several_courses",
            "loaded_prescriptions_no_longer_approved", "exclusions"}

    def test_json_values_are_sorted_by_label(self):
        report = self.make()
        report.prescriptions_not_loaded = {"Retired": 2, "Draft": 1}
        report.prescriptions_no_longer_approved = {"Retired": 1, "ErrorOut": 3}
        d = report.to_dict()
        assert list(d["prescriptions_not_loaded_by_status"]) == ["Draft", "Retired"]
        assert list(d["loaded_prescriptions_no_longer_approved"]) == ["ErrorOut", "Retired"]

    def test_each_console_line_prints_only_when_non_zero(self):
        report = self.make()
        quiet = "\n".join(report.summary_lines())
        for needle in ("prescriptions not loaded", "linked from several courses", "no longer approved"):
            assert needle not in quiet
        report.prescriptions_not_loaded = {"Retired": 2, "Draft": 1}
        lines = report.summary_lines()
        assert "prescriptions not loaded by status: Draft 1, Retired 2" in lines
        assert not [x for x in lines if "several courses" in x or "no longer approved" in x]
        report.prescriptions_several_courses = 3
        assert "prescriptions linked from several courses: 3" in report.summary_lines()
        report.prescriptions_no_longer_approved = {"Retired": 1}
        assert ("loaded prescriptions no longer approved (listed in --private-report): Retired 1"
                in report.summary_lines())

    def test_the_four_new_tables_are_in_the_per_table_report_with_zeros(self, maps, schema):
        result, *_ = run(maps, schema, [bundle(1)], orphan_connection=FakeConnection(o3_answers()))
        zero = {"inserted": 0, "adopted": 0, "updated": 0, "unchanged": 0, "skipped": 0, "refused": 0}
        d = result.report.to_dict()
        text = "\n".join(result.report.summary_lines())
        for table in RX_FAMILY:
            assert d["tables"][table] == zero and d["orphans"][table] == 0
            assert f"  {table}: 0 / 0 / 0 / 0 / 0 / 0" in text

    def test_the_private_report_lists_refusals_then_skips_then_no_longer_approved(self):
        private = io.StringIO()
        write_private_report(
            private, [RefusedPatient("SYNTHETIC_MRN_2", "ambiguous source row")],
            [SkippedEntity("SYNTHETIC_MRN_1", "prescription without name", RX, "DimPrescription", "7")],
            [SkippedEntity("SYNTHETIC_MRN_3", runner_mod.NO_LONGER_APPROVED_REASON, RX, "DimPrescription", "8")])
        assert private.getvalue() == (
            "mrn,reason,table,source_table,source_key,valid_mrn\n"
            "SYNTHETIC_MRN_2,ambiguous source row,,,,\n"
            "SYNTHETIC_MRN_1,prescription without name,RTPrescription,DimPrescription,7,\n"
            "SYNTHETIC_MRN_3,prescription no longer approved,RTPrescription,DimPrescription,8,\n")


class TestRevisionRerun:
    """Spec 6: an old head that left Approved is listed, the new head is inserted, and a further run is unchanged."""

    FIRST = RUN_START
    SECOND = RUN_START + timedelta(days=1)
    THIRD = RUN_START + timedelta(days=2)

    def revised(self):
        return rx_patient(
            [approved(status="Retired"), approved(ser=4242010, name="SYNTHETIC_NEW_HEAD")],
            [anatomy(), anatomy(ser=4242010, number=4242502)])

    def go(self, maps, schema, mem, built, start):
        reader = FakeReader(bundles=[built])
        lines: list[str] = []
        writer = O3Writer(WriterFakeConnection(mem), schema, start)
        result = run_load(reader, writer, maps, schema, reader.cohort, dry_run=False, full_run=True, run_start=start,
                          orphan_connection=WriterFakeConnection(mem), emit=lines.append)
        return result, lines

    def test_the_rerun_lists_the_old_rows_inserts_the_new_head_and_a_further_run_is_unchanged(self, maps, schema):
        mem = MemoryO3(schema)
        first, _ = self.go(maps, schema, mem, rx_patient([approved()], [anatomy()]), self.FIRST)
        assert first.report.patients_committed == 1 and first.report.aborted is None
        assert all(first.report.tables[t].inserted == 1 for t in RX_FAMILY)
        assert first.no_longer_approved == [] and first.report.orphans[RX] == 0

        second, lines = self.go(maps, schema, mem, self.revised(), self.SECOND)
        r = second.report
        assert r.patients_committed == 1 and r.aborted is None and r.refusals == {}
        assert all(r.tables[t].inserted == 1 for t in RX_FAMILY)  # the new head's four rows
        assert r.tables[RX].updated == 0 and r.tables[RX].unchanged == 0  # the old head is not in this bundle
        assert second.no_longer_approved == [SkippedEntity(
            "SYNTHETIC_MRN_1", runner_mod.NO_LONGER_APPROVED_REASON, RX, "DimPrescription", str(SER_APPROVED))]
        assert r.prescriptions_no_longer_approved == {"Retired": 1}
        assert r.prescriptions_not_loaded == {"Retired": 1}
        assert r.skips == {} and second.skipped == []
        assert all(r.orphans[t] == 1 for t in RX_FAMILY)  # the old head's rows are still orphans, never deleted
        assert not [s for s, _ in mem.statements if s.startswith("DELETE")]

        third, _ = self.go(maps, schema, mem, self.revised(), self.THIRD)
        r3 = third.report
        for table, counts in r3.tables.items():
            assert counts.inserted == 0 and counts.updated == 0 and counts.refused == 0, table
        assert all(r3.tables[t].unchanged == 1 for t in RX_FAMILY)
        assert third.no_longer_approved == second.no_longer_approved  # it repeats until a person fixes it
        assert r3.prescriptions_no_longer_approved == {"Retired": 1} and r3.orphans == r.orphans

    def test_console_and_report_carry_no_serial_or_name(self, maps, schema):
        mem = MemoryO3(schema)
        self.go(maps, schema, mem, rx_patient([approved()], [anatomy()]), self.FIRST)
        second, lines = self.go(maps, schema, mem, self.revised(), self.SECOND)
        public = (json.dumps(second.report.to_dict(), sort_keys=True) + "\n".join(second.report.summary_lines())
                  + "\n".join(lines))
        assert "loaded prescriptions no longer approved (listed in --private-report): Retired 1" in public
        for value in (*SERIALS, RX_NAME, ANATOMY_NAME, "SYNTHETIC", "FAKE_", "DimPrescription"):
            assert value not in public, value
        private = io.StringIO()
        write_private_report(private, second.refused, second.skipped, second.no_longer_approved)
        assert f"SYNTHETIC_MRN_1,prescription no longer approved,RTPrescription,DimPrescription,{SER_APPROVED}" in (
            private.getvalue())
