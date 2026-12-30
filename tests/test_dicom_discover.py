"""Tests for discovery, UID pairing and the consistency gate (src/dicom_ingest/discover.py).

All data is synthetic (task-02 builders). Both folder layouts are exercised.
"""
import logging
import os
import shutil
from pathlib import Path

import numpy as np
import pytest
from pydicom.dataset import FileDataset, FileMetaDataset
from pydicom.uid import ExplicitVRLittleEndian, generate_uid

from dicom_ingest import discover as D
from dicom_ingest.discover import discover
from tests.dicom_ingest_fixtures import (
    DoseRef,
    RoiSpec,
    box_contours,
    build_plan_set,
    build_rtdose,
    build_rtstruct,
)

LAYOUTS = ["transport", "dataprep"]
DOSE = {"dose_gy": np.ones((2, 3, 3))}


def _rois():
    return [
        RoiSpec(1, "SYNTHETIC_PTV", box_contours((0, 0, 0), (10, 10, 10)), "PTV"),
        RoiSpec(2, "SYNTHETIC_ORGAN", box_contours((20, 0, 0), (10, 10, 10)), "ORGAN"),
        RoiSpec(3, "SYNTHETIC_EMPTY", [], "ORGAN"),
    ]


def _build(root, layout="transport", **kw):
    kw.setdefault("rois", _rois())
    kw.setdefault("dose", DOSE)
    kw.setdefault("plan_kwargs", {"dose_references": [DoseRef(1)]})
    return build_plan_set(root, layout=layout, **kw)


def _phi_needles(tmp_path, *sets):
    needles = [str(tmp_path), "SYNTHETIC_PATIENT_A", "SYNTHETIC^PATIENT^A", "SYNTHETIC_OTHER",
               "SYNTHETIC_PTV", "SYNTHETIC_ORGAN", "SYNTHETIC_EMPTY"]
    for ps in sets:
        for f in (ps.plan, ps.struct, ps.dose):
            if f is not None:
                needles += [f.sop_instance_uid, f.study_instance_uid, f.series_instance_uid,
                            f.frame_of_reference_uid, f.patient_id, f.path.name, str(f.path)]
    return [n for n in needles if n]


def assert_no_phi(caplog, needles):
    for rec in caplog.records:
        text = rec.getMessage()
        assert rec.exc_info is None
        for needle in needles:
            assert needle not in text, f"log line leaked {type(needle).__name__}"


@pytest.fixture(autouse=True)
def _debug_logs(caplog):
    caplog.set_level(logging.DEBUG)


# --------------------------------------------------------------------------------- pairing


@pytest.mark.parametrize("layout", LAYOUTS)
def test_pairs_plan_struct_dose_in_both_layouts(tmp_path, layout):
    ps = _build(tmp_path, layout)
    res = discover(tmp_path)
    assert res.refused == []
    assert len(res.plans) == 1
    plan = res.plans[0]
    f = plan.facts
    assert f.plan_ordinal == 1
    assert f.rtplan_uid == ps.plan.sop_instance_uid
    assert f.patient_id == "SYNTHETIC_PATIENT_A"
    assert f.rtplan_path == ps.plan.path
    assert f.rtstruct_path == ps.struct.path
    assert f.rtdose_path == ps.dose.path
    assert f.rtdose_uid == ps.dose.sop_instance_uid
    assert f.dose_pixel_spacing == (2.0, 2.0)
    assert f.patient_position == "HFS"
    assert f.machine_name == "SYNTHETIC_LINAC"
    assert f.structure_set.uid == ps.struct.sop_instance_uid
    assert f.structure_set.label == "SYNTHETIC_SS"
    assert [(r.number, r.name, r.interpreted_type) for r in f.structure_set.rois] == [
        (1, "SYNTHETIC_PTV", "PTV"), (2, "SYNTHETIC_ORGAN", "ORGAN"), (3, "SYNTHETIC_EMPTY", "ORGAN")]
    assert f.dvh_status == "pending"
    assert f.skip_reasons == []
    assert plan.dose_reference_rois == [1]
    assert plan.nonempty_roi_numbers == frozenset({1, 2})


def test_plain_python_types(tmp_path):
    _build(tmp_path)
    f = discover(tmp_path).plans[0].facts
    assert type(f.patient_id) is str and type(f.rtplan_uid) is str and type(f.rtdose_uid) is str
    assert all(type(v) is float for v in f.dose_pixel_spacing)
    assert all(type(r.number) is int and type(r.name) is str for r in f.structure_set.rois)
    assert type(f.structure_set.label) is str and type(f.structure_set.uid) is str


def test_transport_pairs_several_plans_in_one_flat_folder(tmp_path):
    a = _build(tmp_path, "transport")
    b = _build(tmp_path, "transport")
    res = discover(tmp_path)
    assert len(res.plans) == 2
    by_uid = {p.facts.rtplan_uid: p.facts for p in res.plans}
    for ps in (a, b):
        f = by_uid[ps.plan.sop_instance_uid]
        assert f.rtstruct_path == ps.struct.path
        assert f.rtdose_path == ps.dose.path


def test_dataprep_ordinals_follow_sorted_path_order_and_are_stable(tmp_path):
    # Build plan_2 first so creation order differs from path order.
    p2 = _build(tmp_path, "dataprep", plan_number=2)
    p1 = _build(tmp_path, "dataprep", plan_number=1)
    first = discover(tmp_path)
    assert [p.facts.plan_ordinal for p in first.plans] == [1, 2]
    assert first.plans[0].facts.rtplan_uid == p1.plan.sop_instance_uid
    assert first.plans[1].facts.rtplan_uid == p2.plan.sop_instance_uid
    second = discover(tmp_path)
    assert [p.facts.rtplan_uid for p in second.plans] == [p.facts.rtplan_uid for p in first.plans]


def test_refused_plan_consumes_an_ordinal(tmp_path):
    _build(tmp_path, "dataprep", plan_number=1, dose_kwargs={"patient_id": "SYNTHETIC_OTHER"})
    _build(tmp_path, "dataprep", plan_number=2)
    res = discover(tmp_path)
    assert [r.plan_ordinal for r in res.refused] == [1]
    assert [p.facts.plan_ordinal for p in res.plans] == [2]


# ------------------------------------------------------------------------ headers only, skipping


def test_reads_headers_only(tmp_path, monkeypatch):
    _build(tmp_path)
    calls = []
    real = D.dcmread

    def spy(*args, **kwargs):
        calls.append(kwargs)
        return real(*args, **kwargs)

    monkeypatch.setattr(D, "dcmread", spy)
    discover(tmp_path)
    assert len(calls) == 3
    assert all(c.get("stop_before_pixels") is True for c in calls)


def test_unreadable_and_non_dicom_files_are_skipped_and_counted(tmp_path, caplog):
    ps = _build(tmp_path)
    (tmp_path / "SYNTHETIC_PATIENT_A" / "notes.txt").write_text("SYNTHETIC_PATIENT_A free text")
    (tmp_path / "SYNTHETIC_PATIENT_A" / "empty.dcm").write_bytes(b"")
    (tmp_path / "SYNTHETIC_PATIENT_A" / "garbage.dcm").write_bytes(b"\x00" * 200)
    ct = tmp_path / "SYNTHETIC_PATIENT_A" / "CT.dcm"
    meta = FileMetaDataset()
    meta.TransferSyntaxUID = ExplicitVRLittleEndian
    ds = FileDataset(str(ct), {}, file_meta=meta, preamble=b"\0" * 128)
    ds.Modality = "CT"
    ds.SOPInstanceUID = generate_uid()
    ds.PatientID = "SYNTHETIC_PATIENT_A"
    ds.save_as(ct)
    res = discover(tmp_path)
    assert len(res.plans) == 1 and res.refused == []
    assert res.unreadable_files == 3
    assert res.other_files == 1
    assert_no_phi(caplog, _phi_needles(tmp_path, ps))


def test_not_a_directory_raises_without_path(tmp_path):
    with pytest.raises(NotADirectoryError) as exc:
        discover(tmp_path / "missing")
    assert str(tmp_path) not in str(exc.value)


def test_a_folder_that_cannot_be_listed_raises_without_path(tmp_path, monkeypatch, caplog):
    ps = _build(tmp_path, "dataprep", plan_number=1)
    locked = tmp_path / "SYNTHETIC_LOCKED"
    locked.mkdir()
    real = os.scandir

    def scandir(path="."):
        if Path(path) == locked:
            raise PermissionError(13, "denied", str(path))
        return real(path)

    monkeypatch.setattr(os, "scandir", scandir)
    with pytest.raises(D.DiscoveryError) as exc:
        discover(tmp_path)
    assert str(exc.value) == "a folder in the input folder cannot be listed" and exc.value.__cause__ is None
    assert_no_phi(caplog, _phi_needles(tmp_path, ps))


def test_a_file_that_cannot_be_stat_ed_counts_as_unreadable(tmp_path, monkeypatch):
    _build(tmp_path)
    (tmp_path / "gone.dcm").write_bytes(b"")
    real = Path.stat

    def stat(self, **kw):
        if self.name == "gone.dcm":
            raise FileNotFoundError(2, "gone")
        return real(self, **kw)

    monkeypatch.setattr(Path, "stat", stat)
    res = discover(tmp_path)
    assert (len(res.plans), res.files_seen, res.unreadable_files) == (1, 4, 1)


# ---------------------------------------------------------------------------- dose eligibility


@pytest.mark.parametrize("dose_type", ["PHYSICAL", "EFFECTIVE"])
def test_physical_and_effective_plan_doses_are_eligible(tmp_path, dose_type):
    ps = _build(tmp_path, dose_kwargs={"dose_type": dose_type})
    f = discover(tmp_path).plans[0].facts
    assert f.rtdose_uid == ps.dose.sop_instance_uid
    assert f.dvh_status == "pending"


@pytest.mark.parametrize("kwargs", [{"dose_type": "ERROR"}, {"summation_type": "BEAM"},
                                    {"summation_type": "FRACTION"}])
@pytest.mark.parametrize("layout", LAYOUTS)
def test_ineligible_dose_skips_dvh_with_reason(tmp_path, layout, kwargs):
    _build(tmp_path, layout, dose_kwargs=kwargs)
    res = discover(tmp_path)
    f = res.plans[0].facts
    assert res.refused == []
    assert f.rtdose_uid is None and f.dose_pixel_spacing is None and f.rtdose_path is None
    assert f.dvh_status == "skipped"
    assert f.skip_reasons == [D.REASON_NO_ELIGIBLE_DOSE]
    assert f.structure_set is not None


@pytest.mark.parametrize("layout", LAYOUTS)
def test_two_eligible_doses_skip_dvh_but_keep_the_rest(tmp_path, layout):
    ps = _build(tmp_path, layout)
    build_rtdose(ps.directory / "RD_2.dcm", np.ones((2, 3, 3)), patient_id="SYNTHETIC_PATIENT_A",
                 referenced_plan_uid=ps.plan.sop_instance_uid, frame_of_reference_uid=ps.frame_of_reference_uid)
    f = discover(tmp_path).plans[0].facts
    assert f.dvh_status == "skipped"
    assert f.skip_reasons == [D.REASON_MULTIPLE_DOSES]
    assert f.rtdose_uid is None and f.dose_pixel_spacing is None and f.rtdose_path is None
    assert f.structure_set is not None and f.machine_name == "SYNTHETIC_LINAC"


def test_duplicate_sop_copy_is_not_a_second_dose_or_struct(tmp_path):
    ps = _build(tmp_path, "transport")
    shutil.copy(ps.dose.path, ps.directory / "RD_copy.dcm")
    shutil.copy(ps.struct.path, ps.directory / "RS_copy.dcm")
    shutil.copy(ps.plan.path, ps.directory / "RP_copy.dcm")
    res = discover(tmp_path)
    assert len(res.plans) == 1
    assert res.duplicate_files == 3
    f = res.plans[0].facts
    assert f.rtdose_uid == ps.dose.sop_instance_uid
    assert f.dvh_status == "pending" and f.skip_reasons == []
    # the first copy in sorted path order is the one kept
    assert f.rtdose_path == min(ps.dose.path, ps.directory / "RD_copy.dcm")


def test_conflicting_duplicate_sop_uid_keeps_the_first_copy(tmp_path):
    """#9: a second file with the same SOPInstanceUID but different content is counted as a duplicate; the copy
    first in sorted path order is the one paired and gated, whatever the later copy holds."""
    from pydicom import dcmread
    ps = _build(tmp_path, "transport")
    ds = dcmread(ps.dose.path)
    ds.PatientID = "SYNTHETIC_OTHER"
    ds.FrameOfReferenceUID = generate_uid()
    later = ps.dose.path.with_name("zz_" + ps.dose.path.name)
    assert later > ps.dose.path
    ds.save_as(later)
    res = discover(tmp_path)
    assert res.duplicate_files == 1 and res.refused == []
    (plan,) = res.plans
    f = plan.facts
    assert f.rtdose_path == ps.dose.path and f.rtdose_uid == ps.dose.sop_instance_uid
    assert f.dvh_status == "pending" and f.skip_reasons == []


def test_roi_item_without_roi_number_is_a_malformed_struct_not_an_unreadable_file(tmp_path, caplog):
    """#9: the RTSTRUCT is read; the plan says why its structures are skipped instead of "not found"."""
    from pydicom import dcmread
    ps = _build(tmp_path)
    ds = dcmread(ps.struct.path)
    del ds.StructureSetROISequence[1].ROINumber
    ds.save_as(ps.struct.path)
    res = discover(tmp_path)
    assert res.unreadable_files == 0 and res.refused == []
    f = res.plans[0].facts
    assert f.skip_reasons == [D.REASON_STRUCT_MALFORMED_ROI]
    assert D.REASON_STRUCT_NOT_FOUND not in f.skip_reasons
    assert f.structure_set is None and f.rtstruct_path is None and f.dvh_status == "skipped"
    assert f.rtdose_uid == ps.dose.sop_instance_uid  # the dose part is unaffected
    assert_no_phi(caplog, _phi_needles(tmp_path, ps))


def test_single_valued_dose_pixel_spacing_is_reported_not_an_unreadable_file(tmp_path, caplog):
    """#9: a one-value PixelSpacing reads as a float (len() raised before). The dose stays paired, without a
    voxel size, and the plan carries the reason instead of "no RTDOSE found"."""
    from pydicom import dcmread
    ps = _build(tmp_path)
    ds = dcmread(ps.dose.path)
    ds.PixelSpacing = 2.0
    ds.save_as(ps.dose.path)
    res = discover(tmp_path)
    assert res.unreadable_files == 0 and res.refused == []
    f = res.plans[0].facts
    assert f.skip_reasons == [D.REASON_DOSE_BAD_PIXEL_SPACING]
    assert D.REASON_NO_DOSE not in f.skip_reasons
    assert f.rtdose_uid == ps.dose.sop_instance_uid and f.dose_pixel_spacing is None
    assert f.structure_set is not None
    assert_no_phi(caplog, _phi_needles(tmp_path, ps))


def test_dose_referencing_several_plans_is_not_paired(tmp_path):
    from pydicom import dcmread
    from pydicom.dataset import Dataset
    ps = _build(tmp_path, "transport")
    ds = dcmread(ps.dose.path)
    extra = Dataset()
    extra.ReferencedSOPClassUID = ds.ReferencedRTPlanSequence[0].ReferencedSOPClassUID
    extra.ReferencedSOPInstanceUID = generate_uid()
    ds.ReferencedRTPlanSequence = [*ds.ReferencedRTPlanSequence, extra]  # a plan-sum style dose
    ds.save_as(ps.dose.path)
    f = discover(tmp_path).plans[0].facts
    assert f.rtdose_uid is None and f.skip_reasons == [D.REASON_NO_DOSE]


# ------------------------------------------------------------------------------ missing parts


@pytest.mark.parametrize("layout", LAYOUTS)
def test_missing_rtstruct_skips_structure_part(tmp_path, layout):
    _build(tmp_path, layout, rois=None)
    f = discover(tmp_path).plans[0].facts
    assert f.structure_set is None and f.rtstruct_path is None
    assert f.skip_reasons == [D.REASON_STRUCT_NOT_FOUND]
    assert f.dvh_status == "skipped"
    assert f.rtdose_uid is not None  # dose still paired: DicomDoseUID can be written


def test_plan_without_structure_reference_skips_structure_part(tmp_path):
    ps = _build(tmp_path, plan_kwargs={"referenced_structure_set_uid": None, "dose_references": [DoseRef(1)]})
    f = discover(tmp_path).plans[0].facts
    assert f.structure_set is None and f.rtstruct_path is None
    assert f.skip_reasons == [D.REASON_NO_STRUCT_REFERENCE]
    assert ps.struct is not None


@pytest.mark.parametrize("layout", LAYOUTS)
def test_missing_rtdose_skips_dvh(tmp_path, layout):
    _build(tmp_path, layout, dose=None)
    f = discover(tmp_path).plans[0].facts
    assert f.rtdose_uid is None and f.rtdose_path is None and f.dose_pixel_spacing is None
    assert f.skip_reasons == [D.REASON_NO_DOSE]
    assert f.dvh_status == "skipped"
    assert f.structure_set is not None


def test_plan_without_anything_else_still_yields_plan_facts(tmp_path):
    _build(tmp_path, rois=None, dose=None)
    f = discover(tmp_path).plans[0].facts
    assert f.patient_position == "HFS" and f.machine_name == "SYNTHETIC_LINAC"
    assert f.skip_reasons == [D.REASON_STRUCT_NOT_FOUND, D.REASON_NO_DOSE]


@pytest.mark.parametrize("kw", [{"include_observations": False}, {"include_roi_sequence": False}])
def test_rtstruct_without_roi_sequences_skips_structure_part(tmp_path, kw):
    _build(tmp_path, struct_kwargs=kw)
    res = discover(tmp_path)
    f = res.plans[0].facts
    assert res.refused == []
    assert f.structure_set is None and f.rtstruct_path is None
    assert f.skip_reasons == [D.REASON_STRUCT_NO_ROI_SEQUENCES]
    assert f.dvh_status == "skipped"
    assert f.patient_position == "HFS"  # plan metadata still processed
    assert f.rtdose_uid is not None


# -------------------------------------------------------------------------- consistency gate


@pytest.mark.parametrize("layout", LAYOUTS)
@pytest.mark.parametrize("which", ["struct_kwargs", "dose_kwargs"])
def test_patient_id_mismatch_refuses_plan(tmp_path, caplog, layout, which):
    ps = _build(tmp_path, layout, **{which: {"patient_id": "SYNTHETIC_OTHER"}})
    res = discover(tmp_path)
    assert res.plans == []
    assert [r.reasons for r in res.refused] == [[D.REASON_PATIENT_MISMATCH]]
    assert res.refused[0].plan_ordinal == 1
    assert any("plan #1: refused" in r.getMessage() for r in caplog.records)
    assert_no_phi(caplog, _phi_needles(tmp_path, ps))


@pytest.mark.parametrize("layout", LAYOUTS)
def test_frame_of_reference_mismatch_refuses_plan(tmp_path, caplog, layout):
    ps = _build(tmp_path, layout, dose_kwargs={"frame_of_reference_uid": generate_uid()})
    res = discover(tmp_path)
    assert res.plans == []
    assert [r.reasons for r in res.refused] == [[D.REASON_FOR_MISMATCH]]
    assert_no_phi(caplog, _phi_needles(tmp_path, ps))


def test_both_mismatches_listed(tmp_path):
    _build(tmp_path, dose_kwargs={"patient_id": "SYNTHETIC_OTHER", "frame_of_reference_uid": generate_uid()})
    refused = discover(tmp_path).refused
    assert refused[0].reasons == [D.REASON_PATIENT_MISMATCH, D.REASON_FOR_MISMATCH]


def test_wrong_patient_dose_is_not_hidden_behind_two_eligible_doses(tmp_path):
    ps = _build(tmp_path, "transport")
    build_rtdose(ps.directory / "RD_2.dcm", np.ones((2, 3, 3)), patient_id="SYNTHETIC_OTHER",
                 referenced_plan_uid=ps.plan.sop_instance_uid, frame_of_reference_uid=ps.frame_of_reference_uid)
    res = discover(tmp_path)
    assert res.plans == [] and res.refused[0].reasons == [D.REASON_PATIENT_MISMATCH]


def test_mismatching_ineligible_dose_does_not_refuse(tmp_path):
    ps = _build(tmp_path, "transport")
    build_rtdose(ps.directory / "RD_beam.dcm", np.ones((2, 3, 3)), patient_id="SYNTHETIC_OTHER",
                 summation_type="BEAM", referenced_plan_uid=ps.plan.sop_instance_uid)
    res = discover(tmp_path)
    assert res.refused == [] and res.plans[0].facts.rtdose_uid == ps.dose.sop_instance_uid


def test_gate_applies_to_present_parts_when_dose_is_missing(tmp_path):
    _build(tmp_path, dose=None, struct_kwargs={"patient_id": "SYNTHETIC_OTHER"})
    res = discover(tmp_path)
    assert res.plans == [] and res.refused[0].reasons == [D.REASON_PATIENT_MISMATCH]


def test_gate_applies_to_present_parts_when_struct_is_missing(tmp_path):
    _build(tmp_path, rois=None, dose_kwargs={"patient_id": "SYNTHETIC_OTHER"})
    res = discover(tmp_path)
    assert res.refused[0].reasons == [D.REASON_PATIENT_MISMATCH]


def test_missing_patient_id_refuses(tmp_path):
    _build(tmp_path, plan_kwargs={"patient_id": ""}, struct_kwargs={"patient_id": ""},
           dose_kwargs={"patient_id": ""})
    res = discover(tmp_path)
    assert res.plans == [] and res.refused[0].reasons == [D.REASON_PATIENT_MISMATCH]


def test_missing_frame_of_reference_on_both_refuses(tmp_path):
    ps = _build(tmp_path)
    # strip the FoR from both files
    from pydicom import dcmread
    st = dcmread(ps.struct.path)
    del st.ReferencedFrameOfReferenceSequence
    for item in st.StructureSetROISequence:
        del item.ReferencedFrameOfReferenceUID
    st.save_as(ps.struct.path)
    do = dcmread(ps.dose.path)
    del do.FrameOfReferenceUID
    do.save_as(ps.dose.path)
    res = discover(tmp_path)
    assert res.plans == [] and res.refused[0].reasons == [D.REASON_FOR_MISMATCH]


def test_struct_with_two_frames_of_reference_refuses(tmp_path):
    ps = _build(tmp_path)
    from pydicom import dcmread
    from pydicom.dataset import Dataset
    st = dcmread(ps.struct.path)
    extra = Dataset()
    extra.FrameOfReferenceUID = generate_uid()
    st.ReferencedFrameOfReferenceSequence = [*st.ReferencedFrameOfReferenceSequence, extra]
    st.save_as(ps.struct.path)
    res = discover(tmp_path)
    assert res.refused[0].reasons == [D.REASON_FOR_MISMATCH]


def test_gate_still_runs_when_struct_part_unusable(tmp_path):
    # An RTSTRUCT lacking the ROI sequences is skipped, but the gate still ran on its patient id.
    _build(tmp_path, struct_kwargs={"include_observations": False, "patient_id": "SYNTHETIC_OTHER"})
    res = discover(tmp_path)
    assert res.refused[0].reasons == [D.REASON_PATIENT_MISMATCH]


# ------------------------------------------------------------------------- plan metadata


def test_ambiguous_position_and_machine_stay_none(tmp_path):
    _build(tmp_path, plan_kwargs={"patient_position": ["HFS", "HFP"], "machine_name": ["SYNTH_A", "SYNTH_B"]})
    f = discover(tmp_path).plans[0].facts
    assert f.patient_position is None and f.machine_name is None


def test_repeated_identical_position_and_machine_are_kept(tmp_path):
    _build(tmp_path, plan_kwargs={"patient_position": ["FFS", "FFS"], "machine_name": ["SYNTH_A", "SYNTH_A"]})
    f = discover(tmp_path).plans[0].facts
    assert f.patient_position == "FFS" and f.machine_name == "SYNTH_A"


def test_missing_position_and_machine_are_none(tmp_path):
    _build(tmp_path, plan_kwargs={"patient_position": None, "machine_name": None})
    f = discover(tmp_path).plans[0].facts
    assert f.patient_position is None and f.machine_name is None


def test_dose_references_keep_every_entry_including_no_roi(tmp_path):
    _build(tmp_path, plan_kwargs={"dose_references": [DoseRef(1), DoseRef(None), DoseRef(1), DoseRef(2)]})
    plan = discover(tmp_path).plans[0]
    assert plan.dose_reference_rois == [1, None, 1, 2]


def test_roi_with_empty_contour_data_still_counts_as_having_a_contour_item(tmp_path):
    # Only a missing/empty ContourSequence marks an ROI empty at discovery; contour validity is task-04's job.
    from tests.dicom_ingest_fixtures import ContourSpec
    pts = np.array([[0, 0, 0], [1, 0, 0], [1, 1, 0]], dtype=float)
    rois = [RoiSpec(1, "SYNTHETIC_PTV", [ContourSpec(pts)], "PTV"), RoiSpec(2, "SYNTHETIC_ORGAN", [])]
    _build(tmp_path, rois=rois)
    assert discover(tmp_path).plans[0].nonempty_roi_numbers == frozenset({1})


def test_orphan_rtstruct_and_rtdose_make_no_plan(tmp_path):
    out = tmp_path / "SYNTHETIC_PATIENT_A"
    build_rtstruct(out / "RS.dcm", _rois())
    build_rtdose(out / "RD.dcm", np.ones((2, 3, 3)), referenced_plan_uid=generate_uid())
    res = discover(tmp_path)
    assert res.plans == [] and res.refused == []


def test_summary_log_has_counts_only(tmp_path, caplog):
    ps = _build(tmp_path)
    discover(tmp_path)
    assert caplog.records
    assert_no_phi(caplog, _phi_needles(tmp_path, ps))
