"""Round-trip tests for the synthetic DICOM builders (every file goes through save_as + dcmread)."""
from pathlib import Path

import numpy as np
import pydicom
import pytest
from pydicom.uid import generate_uid

from tests.dicom_ingest_fixtures import (
    ContourSpec,
    DoseRef,
    RoiSpec,
    box_contours,
    build_plan_set,
    build_rtdose,
    build_rtplan,
    build_rtstruct,
    field_dose,
    plan_dir,
    plane_centers,
    polygon_contour,
    ring_contours,
    sphere_contours,
)


def read(path, **kw):
    return pydicom.dcmread(path, **kw)


def flat_dose(shape=(3, 4, 5), value=2.0, **kw):
    return dict(dose_gy=np.full(shape, value), **kw)


class TestRtstruct:
    def test_round_trip(self, tmp_path):
        rois = [
            RoiSpec(1, "SYNTHETIC_PTV", box_contours((0, 0, 15), (30, 30, 30)), "PTV"),
            RoiSpec(2, "SYNTHETIC_RING", ring_contours((0, 0, 15), (30, 30, 30), (10, 10, 30)), "ORGAN"),
            RoiSpec(3, "SYNTHETIC_EMPTY", [], "ORGAN"),
        ]
        b = build_rtstruct(tmp_path / "rs.dcm", rois, label="SYNTHETIC_LABEL")
        assert Path(b.path).read_bytes()[128:132] == b"DICM"
        ds = read(b.path)
        assert ds.Modality == "RTSTRUCT" and ds.SOPInstanceUID == b.sop_instance_uid
        assert ds.file_meta.MediaStorageSOPInstanceUID == b.sop_instance_uid
        assert ds.PatientID.startswith("SYNTHETIC_") and str(ds.PatientName).startswith("SYNTHETIC")
        assert ds.StructureSetLabel == "SYNTHETIC_LABEL"
        assert [r.ROIName for r in ds.StructureSetROISequence] == ["SYNTHETIC_PTV", "SYNTHETIC_RING", "SYNTHETIC_EMPTY"]
        assert ds.ReferencedFrameOfReferenceSequence[0].FrameOfReferenceUID == b.frame_of_reference_uid
        assert all(r.ReferencedFrameOfReferenceUID == b.frame_of_reference_uid for r in ds.StructureSetROISequence)
        assert [o.RTROIInterpretedType for o in ds.RTROIObservationsSequence] == ["PTV", "ORGAN", "ORGAN"]
        cs = ds.ROIContourSequence
        assert len(cs[0].ContourSequence) == 10 and len(cs[1].ContourSequence) == 20
        assert "ContourSequence" not in cs[2]
        c = cs[0].ContourSequence[0]
        assert c.NumberOfContourPoints == 4 and len(c.ContourData) == 12
        assert c.ContourGeometricType == "CLOSED_PLANAR"
        assert float(c.ContourData[2]) == pytest.approx(1.5)

    def test_missing_sequences_and_observation_flag(self, tmp_path):
        rois = [RoiSpec(1, "SYNTHETIC_A", box_contours((0, 0, 3), (6, 6, 6))),
                RoiSpec(2, "SYNTHETIC_B", box_contours((0, 0, 3), (6, 6, 6)), observation=False)]
        ds = read(build_rtstruct(tmp_path / "a.dcm", rois, include_observations=False).path)
        assert "RTROIObservationsSequence" not in ds and "StructureSetROISequence" in ds
        ds = read(build_rtstruct(tmp_path / "b.dcm", rois, include_roi_sequence=False).path)
        assert "StructureSetROISequence" not in ds and "RTROIObservationsSequence" in ds
        ds = read(build_rtstruct(tmp_path / "c.dcm", rois).path)
        assert [o.ReferencedROINumber for o in ds.RTROIObservationsSequence] == [1]

    def test_contour_defects_and_overrides(self, tmp_path):
        sq = polygon_contour([(0, 0), (4, 0), (4, 4), (0, 4)], 1.0)
        rois = [RoiSpec(1, "SYNTHETIC_A", [
            ContourSpec(sq.points, number_of_points=7),          # NumberOfContourPoints mismatch
            ContourSpec(sq.points, empty_data=True),             # empty ContourData
            ContourSpec(sq.points, geometric_type="OPEN_PLANAR"),
        ])]
        uids = {k: generate_uid() for k in ("s", "st", "se", "f")}
        b = build_rtstruct(tmp_path / "rs.dcm", rois, patient_id="SYNTHETIC_OTHER",
                           sop_instance_uid=uids["s"], study_instance_uid=uids["st"],
                           series_instance_uid=uids["se"], frame_of_reference_uid=uids["f"])
        assert (b.sop_instance_uid, b.study_instance_uid, b.series_instance_uid, b.frame_of_reference_uid) == \
            (uids["s"], uids["st"], uids["se"], uids["f"])
        ds = read(b.path)
        assert ds.PatientID == "SYNTHETIC_OTHER" == b.patient_id
        c0, c1, c2 = ds.ROIContourSequence[0].ContourSequence
        assert c0.NumberOfContourPoints == 7 and len(c0.ContourData) == 12
        # vault note: an empty multi-valued element reads back as None after the round trip
        assert c1.ContourData is None and c1.NumberOfContourPoints == 0
        assert c2.ContourGeometricType == "OPEN_PLANAR"


class TestShapes:
    def test_plane_centers_and_cube(self):
        assert plane_centers(0, 30, 3) == pytest.approx([1.5 + 3 * i for i in range(10)])
        zs = [c.points[0, 2] for c in box_contours((0, 0, 15), (30, 30, 30), 3.0)]
        assert zs == pytest.approx(plane_centers(0, 30, 3))

    def test_sphere_circles_stay_inside(self):
        cs = sphere_contours((1, 2, 3), 20.0, 2.0)
        assert len(cs) == 20
        for c in cs:
            r = np.hypot(c.points[:, 0] - 1, c.points[:, 1] - 2)
            assert np.allclose(r, r[0]) and r[0] < 20.0

    def test_explicit_planes(self):
        assert [c.points[0, 2] for c in box_contours((0, 0, 0), (2, 2, 2), z_planes=[0.0, 7.0])] == [0.0, 7.0]


class TestRtplan:
    def test_round_trip(self, tmp_path):
        sid = generate_uid()
        b = build_rtplan(tmp_path / "rp.dcm", referenced_structure_set_uid=sid,
                         dose_references=[DoseRef(5, 60.0), DoseRef(None, 10.0), DoseRef(5, 54.0, "ORGAN_AT_RISK")],
                         patient_position="FFS", machine_name="SYNTHETIC_MACH")
        assert Path(b.path).read_bytes()[128:132] == b"DICM"
        ds = read(b.path)
        assert ds.Modality == "RTPLAN" and ds.PatientID.startswith("SYNTHETIC_")
        assert ds.ReferencedStructureSetSequence[0].ReferencedSOPInstanceUID == sid == b.referenced_uid
        refs = ds.DoseReferenceSequence
        assert refs[0].ReferencedROINumber == 5 and "ReferencedROINumber" not in refs[1]
        assert [r.ReferencedROINumber for r in refs if "ReferencedROINumber" in r] == [5, 5]
        assert float(refs[0].TargetPrescriptionDose) == 60.0
        assert ds.PatientSetupSequence[0].PatientPosition == "FFS"
        assert ds.BeamSequence[0].TreatmentMachineName == "SYNTHETIC_MACH"
        assert ds.FrameOfReferenceUID == b.frame_of_reference_uid

    def test_optional_sequences_omitted(self, tmp_path):
        ds = read(build_rtplan(tmp_path / "rp.dcm", dose_references=None, patient_position=None,
                               machine_name=None).path)
        for name in ("DoseReferenceSequence", "PatientSetupSequence", "BeamSequence", "ReferencedStructureSetSequence"):
            assert name not in ds

    def test_multiple_setups_and_machines(self, tmp_path):
        ds = read(build_rtplan(tmp_path / "rp.dcm", patient_position=["HFS", "HFP"],
                               machine_name=["SYNTHETIC_M1", "SYNTHETIC_M2"]).path)
        assert [s.PatientPosition for s in ds.PatientSetupSequence] == ["HFS", "HFP"]
        assert [b.TreatmentMachineName for b in ds.BeamSequence] == ["SYNTHETIC_M1", "SYNTHETIC_M2"]


class TestRtdose:
    def test_round_trip_values(self, tmp_path):
        rng = np.random.default_rng(0)
        arr = rng.uniform(0, 70, (3, 4, 5))
        pid = generate_uid()
        b = build_rtdose(tmp_path / "rd.dcm", arr, pixel_spacing=(2, 3), image_position=(10, 20, 30),
                         orientation=(-1, 0, 0, 0, 1, 0), frame_offsets=[0, 2.5, 5], referenced_plan_uid=pid)
        assert Path(b.path).read_bytes()[128:132] == b"DICM"
        ds = read(b.path)
        assert ds.Modality == "RTDOSE" and ds.PatientID.startswith("SYNTHETIC_")
        assert (ds.NumberOfFrames, ds.Rows, ds.Columns) == (3, 4, 5)
        assert [float(v) for v in ds.PixelSpacing] == [2, 3]
        assert [float(v) for v in ds.ImagePositionPatient] == [10, 20, 30]
        assert [float(v) for v in ds.ImageOrientationPatient] == [-1, 0, 0, 0, 1, 0]
        assert [float(v) for v in ds.GridFrameOffsetVector] == [0, 2.5, 5]
        assert (ds.DoseUnits, ds.DoseType, ds.DoseSummationType) == ("GY", "PHYSICAL", "PLAN")
        assert ds.ReferencedRTPlanSequence[0].ReferencedSOPInstanceUID == pid == b.referenced_uid
        assert ds.FrameOfReferenceUID == b.frame_of_reference_uid
        px = np.frombuffer(ds.PixelData, dtype="<u4").reshape(3, 4, 5)
        assert np.allclose(px * float(ds.DoseGridScaling), arr, atol=1e-6, rtol=1e-6)

    def test_16_bit_and_enum_overrides(self, tmp_path):
        ds = read(build_rtdose(tmp_path / "rd.dcm", np.full((2, 2, 2), 1.0), bits_allocated=16,
                               dose_units="RELATIVE", dose_type="ERROR", summation_type="FRACTION").path)
        assert ds.BitsAllocated == 16 and len(ds.PixelData) == 16
        assert (ds.DoseUnits, ds.DoseType, ds.DoseSummationType) == ("RELATIVE", "ERROR", "FRACTION")
        assert "ReferencedRTPlanSequence" not in ds

    @pytest.mark.parametrize("delta", [-8, 8])
    def test_pixel_buffer_truncated_or_oversized(self, tmp_path, delta):
        ds = read(build_rtdose(tmp_path / "rd.dcm", np.full((2, 3, 4), 1.0), pixel_byte_delta=delta).path)
        assert len(ds.PixelData) == 2 * 3 * 4 * 4 + delta

    def test_odd_delta_is_repadded_by_writer(self, tmp_path):
        # Pins the gotcha documented in build_rtdose: -1 byte is padded back to full length.
        ds = read(build_rtdose(tmp_path / "rd.dcm", np.full((2, 3, 4), 1.0), pixel_byte_delta=-1).path)
        assert len(ds.PixelData) == 2 * 3 * 4 * 4

    def test_default_offsets_and_scaling_for_zero_dose(self, tmp_path):
        ds = read(build_rtdose(tmp_path / "rd.dcm", np.zeros((3, 2, 2)), frame_spacing=3.0).path)
        assert [float(v) for v in ds.GridFrameOffsetVector] == [0, 3, 6]
        assert float(ds.DoseGridScaling) == 1.0

    def test_uid_and_patient_overrides(self, tmp_path):
        f, s = generate_uid(), generate_uid()
        b = build_rtdose(tmp_path / "rd.dcm", np.ones((1, 2, 2)), patient_id="SYNTHETIC_OTHER",
                         frame_of_reference_uid=f, sop_instance_uid=s)
        ds = read(b.path)
        assert (ds.PatientID, ds.FrameOfReferenceUID, ds.SOPInstanceUID) == ("SYNTHETIC_OTHER", f, s)


class TestFieldDose:
    X, Y, Z = [0, 3, 6, 9, 12], [0, 2, 4, 6], [0, 2.5, 5]

    @staticmethod
    def f(x, y, z):
        return 100 + 10 * x + 20 * y + 30 * z

    def _patient_space(self, tmp_path, **kw):
        """Read the written file back and return {(x, y, z): dose in Gy} using only DICOM
        geometry (relative offsets along the row x column normal, or absolute z)."""
        d = field_dose(self.f, self.X, self.Y, self.Z, **kw)
        ds = read(build_rtdose(tmp_path / "rd.dcm", **d).path)
        iop = [float(v) for v in ds.ImageOrientationPatient]
        ipp = [float(v) for v in ds.ImagePositionPatient]
        dr, dc = (float(v) for v in ds.PixelSpacing)
        offs = [float(v) for v in ds.GridFrameOffsetVector]
        normal_z = iop[0] * iop[4]
        px = np.frombuffer(ds.PixelData, dtype="<u4").reshape(len(offs), ds.Rows, ds.Columns) * float(ds.DoseGridScaling)
        out = {}
        for k, off in enumerate(offs):
            z = ipp[2] + off * normal_z if kw.get("offsets", "relative") == "relative" else off
            for r in range(ds.Rows):
                for c in range(ds.Columns):
                    out[(round(ipp[0] + c * dc * iop[0], 6), round(ipp[1] + r * dr * iop[4], 6), round(z, 6))] = px[k, r, c]
        return out

    @pytest.mark.parametrize("kw", [
        {}, {"flip_x": True}, {"flip_y": True}, {"flip_x": True, "flip_y": True}, {"descending": True},
        {"flip_x": True, "descending": True}, {"flip_y": True, "descending": True},
        {"flip_x": True, "flip_y": True, "descending": True},
        {"offsets": "absolute"}, {"offsets": "absolute", "descending": True},
    ])
    def test_every_layout_samples_the_same_patient_space_field(self, tmp_path, kw):
        got = self._patient_space(tmp_path, **kw)
        assert len(got) == 5 * 4 * 3
        for (x, y, z), v in got.items():
            assert v == pytest.approx(self.f(x, y, z), rel=1e-6)

    def test_flip_geometry(self, tmp_path):
        d = field_dose(self.f, self.X, self.Y, self.Z, flip_x=True)
        assert d["orientation"] == (-1, 0, 0, 0, 1, 0) and d["image_position"] == (12, 0, 0)
        assert d["pixel_spacing"] == (2, 3) and d["frame_offsets"] == [0, -2.5, -5]
        d = field_dose(self.f, self.X, self.Y, self.Z, flip_x=True, flip_y=True, descending=True)
        assert d["image_position"] == (12, 6, 5) and d["frame_offsets"] == [0, -2.5, -5]  # +z normal, frames toward -z
        d = field_dose(self.f, self.X, self.Y, self.Z, offsets="absolute", descending=True)
        assert d["frame_offsets"] == [5, 2.5, 0] and d["image_position"][2] == 5

    @pytest.mark.parametrize("flip", [{"flip_x": True}, {"flip_y": True}, {"flip_x": True, "flip_y": True}])
    def test_absolute_offsets_refuse_flipped_orientation(self, flip):
        with pytest.raises(ValueError, match="absolute"):
            field_dose(self.f, self.X, self.Y, self.Z, offsets="absolute", **flip)

    def test_returns_kwargs_with_file_order_array(self):
        d = field_dose(self.f, self.X, self.Y, self.Z)
        assert d["dose_gy"].shape == (3, 4, 5)
        assert d["dose_gy"][1, 2, 3] == self.f(9, 4, 2.5)


class TestLayouts:
    ROIS = [RoiSpec(1, "SYNTHETIC_PTV", box_contours((0, 0, 3), (6, 6, 6)), "PTV")]
    DOSE = dict(dose_gy=np.full((2, 3, 3), 1.0))

    def test_transport_flat_folder(self, tmp_path):
        a = build_plan_set(tmp_path, layout="transport", rois=self.ROIS, dose=self.DOSE)
        b = build_plan_set(tmp_path, layout="transport", plan_number=2, rois=self.ROIS, dose=self.DOSE)
        assert a.directory == b.directory == tmp_path / "SYNTHETIC_PATIENT_A"
        files = sorted(p.name for p in a.directory.iterdir())
        assert len(files) == 6 and len(set(files)) == 6
        assert {f[:2] for f in files} == {"RP", "RS", "RD"}

    def test_dataprep_tree(self, tmp_path):
        a = build_plan_set(tmp_path, layout="dataprep", plan_number=1, rois=self.ROIS, dose=self.DOSE)
        b = build_plan_set(tmp_path, layout="dataprep", plan_number=2, rois=self.ROIS, dose=self.DOSE)
        assert a.directory == tmp_path / "SYNTHETIC_PATIENT_A" / "plan_1"
        assert b.directory == plan_dir(tmp_path, "dataprep", plan_number=2)
        assert sorted(p.name for p in b.directory.iterdir()) == ["RD.dcm", "RP.dcm", "RS.dcm"]

    def test_bad_layout_raises(self, tmp_path):
        with pytest.raises(ValueError):
            plan_dir(tmp_path, "nope")

    @pytest.mark.parametrize("layout", ["transport", "dataprep"])
    def test_consistent_trio_cross_references(self, tmp_path, layout):
        s = build_plan_set(tmp_path, layout=layout, rois=self.ROIS, dose=self.DOSE,
                           plan_kwargs=dict(dose_references=[DoseRef(1)], machine_name="SYNTHETIC_M"))
        rp, rs, rd = read(s.plan.path), read(s.struct.path), read(s.dose.path)
        assert rp.ReferencedStructureSetSequence[0].ReferencedSOPInstanceUID == rs.SOPInstanceUID == s.struct.sop_instance_uid
        assert rd.ReferencedRTPlanSequence[0].ReferencedSOPInstanceUID == rp.SOPInstanceUID == s.plan.sop_instance_uid
        assert rp.PatientID == rs.PatientID == rd.PatientID
        assert rs.ReferencedFrameOfReferenceSequence[0].FrameOfReferenceUID == rd.FrameOfReferenceUID == s.frame_of_reference_uid
        assert rp.StudyInstanceUID == rs.StudyInstanceUID == rd.StudyInstanceUID == s.study_instance_uid
        assert rp.DoseReferenceSequence[0].ReferencedROINumber == 1

    def test_negative_overrides(self, tmp_path):
        other_for, wrong = generate_uid(), generate_uid()
        s = build_plan_set(tmp_path, rois=self.ROIS, dose=self.DOSE,
                           dose_kwargs=dict(patient_id="SYNTHETIC_OTHER", frame_of_reference_uid=other_for,
                                            referenced_plan_uid=wrong),
                           plan_kwargs=dict(referenced_structure_set_uid=None))
        rd, rp = read(s.dose.path), read(s.plan.path)
        assert rd.PatientID == "SYNTHETIC_OTHER" and rd.FrameOfReferenceUID == other_for != s.frame_of_reference_uid
        assert rd.ReferencedRTPlanSequence[0].ReferencedSOPInstanceUID == wrong != s.plan.sop_instance_uid
        assert "ReferencedStructureSetSequence" not in rp
        assert s.dose.patient_id == "SYNTHETIC_OTHER"

    def test_missing_parts(self, tmp_path):
        s = build_plan_set(tmp_path, layout="dataprep", rois=None, dose=None)
        assert s.struct is None and s.dose is None
        assert [p.name for p in s.directory.iterdir()] == ["RP.dcm"]
        # the plan still references the (absent) structure set
        assert read(s.plan.path).ReferencedStructureSetSequence[0].ReferencedSOPInstanceUID

    def test_extra_dose_next_to_set(self, tmp_path):
        s = build_plan_set(tmp_path, layout="dataprep", rois=self.ROIS, dose=self.DOSE)
        extra = build_rtdose(s.directory / "RD_2.dcm", **self.DOSE, referenced_plan_uid=s.plan.sop_instance_uid)
        assert read(extra.path).SOPInstanceUID != s.dose.sop_instance_uid
