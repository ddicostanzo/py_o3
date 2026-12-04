"""Tests for the RTDOSE grid reader (task-05). Synthetic data only."""
from __future__ import annotations

import ast
import itertools
from pathlib import Path

import numpy as np
import pytest
from pydicom import dcmread

from dvh_core import accumulator, dose_grid
from dvh_core import constants as dvh_constants
from dvh_core.constants import MAX_DOSE_CGY
from dvh_core.dose_grid import read_dose_grid
from tests.dvh_core_fixtures import build_rtdose, field_dose


def _cube(frames=3, rows=4, cols=5):
    """Dose whose stored pixel value is the flat file index (scaling 0.01 Gy -> index cGy)."""
    return np.arange(frames * rows * cols, dtype=float).reshape(frames, rows, cols) * 0.01


def _build(tmp_path, name="rd.dcm", **kw):
    kw.setdefault("dose_grid_scaling", 0.01)
    dose = kw.pop("dose_gy", None)
    return build_rtdose(tmp_path / name, _cube() if dose is None else dose, **kw).path


def _rejected(result, fragment=None):
    assert result.grid is None
    assert isinstance(result.reason, str) and result.reason
    if fragment:
        assert fragment in result.reason
    return result.reason


class TestDoseValues:
    def test_dose_is_pixel_times_scaling_in_cgy(self, tmp_path):
        # 16-bit, explicit scaling 0.5 mGy-ish: pixel 7 * 0.002 Gy = 0.014 Gy = 1.4 cGy
        dose = np.zeros((2, 2, 2))
        dose[1, 0, 1] = 0.014
        path = _build(tmp_path, dose_gy=dose, bits_allocated=16, dose_grid_scaling=0.002)
        res = read_dose_grid(path)
        assert res.reason is None
        assert res.grid.dose_cgy.dtype == np.float64
        assert res.grid.dose_cgy[1, 0, 1] == pytest.approx(1.4)
        assert res.grid.dose_cgy.sum() == pytest.approx(1.4)

    def test_relative_units_rejected(self, tmp_path):
        _rejected(read_dose_grid(_build(tmp_path, dose_units="RELATIVE")), "units")

    def test_dose_above_supported_maximum_rejected(self, tmp_path):
        dose = _cube() * 0.0
        dose[0, 0, 0] = 1500.0  # Gy, i.e. above the 1000 Gy accumulator bound
        _rejected(read_dose_grid(_build(tmp_path, dose_gy=dose, dose_grid_scaling=0.05)), "maximum")

    def test_negative_dose_rejected(self, tmp_path):
        ds = dcmread(_build(tmp_path, dose_gy=_cube() * 0.0, bits_allocated=16))
        ds.PixelRepresentation = 1
        raw = bytearray(ds.PixelData)
        raw[0:2] = b"\xff\xff"  # int16 -1
        ds.PixelData = bytes(raw)
        _rejected(read_dose_grid(ds), "negative")

    def test_unknown_units_rejected(self, tmp_path):
        _rejected(read_dose_grid(_build(tmp_path, dose_units="FOO")), "units")

    def test_missing_scaling_rejected(self, tmp_path):
        ds = dcmread(_build(tmp_path))
        del ds.DoseGridScaling
        _rejected(read_dose_grid(ds))

    def test_returns_plain_python_spacing(self, tmp_path):
        res = read_dose_grid(_build(tmp_path, pixel_spacing=(2.0, 3.0)))
        assert res.grid.pixel_spacing == (2.0, 3.0)
        assert all(type(v) is float for v in res.grid.pixel_spacing)


class TestRejections:
    @pytest.mark.parametrize("kw", [
        {"dose_type": "ERROR"},
        {"dose_type": "FOO"},
        {"summation_type": "BEAM"},
        {"summation_type": "FRACTION"},
        {"orientation": (0.8660254, 0.5, 0, -0.5, 0.8660254, 0)},
        {"orientation": (1, 0, 0, 0, 0, 1)},
        {"orientation": (0, 1, 0, 1, 0, 0)},
    ])
    def test_unusable_variants_return_reason_without_raising(self, tmp_path, kw):
        _rejected(read_dose_grid(_build(tmp_path, **kw)))

    def test_physical_and_effective_accepted(self, tmp_path):
        for t in ("PHYSICAL", "EFFECTIVE"):
            assert read_dose_grid(_build(tmp_path, dose_type=t)).reason is None

    def test_garbage_file_returns_reason(self, tmp_path):
        p = tmp_path / "junk.dcm"
        p.write_bytes(b"not dicom at all")
        _rejected(read_dose_grid(p))

    def test_missing_file_returns_reason(self, tmp_path):
        _rejected(read_dose_grid(tmp_path / "nope.dcm"))

    def test_reasons_carry_no_values_or_paths(self, tmp_path):
        res = read_dose_grid(_build(tmp_path, dose_units="RELATIVE", patient_id="SYNTHETIC_ZZZ"))
        assert "SYNTHETIC" not in res.reason and str(tmp_path) not in res.reason

    def test_offset_vector_length_mismatch_rejected(self, tmp_path):
        _rejected(read_dose_grid(_build(tmp_path, frame_offsets=[0, 2.5])))

    def test_duplicate_frame_positions_rejected(self, tmp_path):
        _rejected(read_dose_grid(_build(tmp_path, frame_offsets=[0, 2.5, 2.5])))

    def test_missing_offset_vector_rejected_for_multiframe(self, tmp_path):
        ds = dcmread(_build(tmp_path))
        del ds.GridFrameOffsetVector
        _rejected(read_dose_grid(ds))


class TestFramePosition:
    def test_relative_flipped_axis_goes_toward_minus_z(self, tmp_path):
        path = _build(tmp_path, image_position=(0, 0, 100), orientation=(-1, 0, 0, 0, 1, 0), frame_offsets=[0, 2.5, 5])
        grid = read_dose_grid(path).grid
        assert list(grid.z) == [95.0, 97.5, 100.0]

    def test_relative_unflipped_goes_toward_plus_z(self, tmp_path):
        path = _build(tmp_path, image_position=(0, 0, 100), frame_offsets=[0, 2.5, 5])
        assert list(read_dose_grid(path).grid.z) == [100.0, 102.5, 105.0]

    def test_absolute_form_identity_accepted(self, tmp_path):
        path = _build(tmp_path, image_position=(0, 0, 30), frame_offsets=[30, 32.5, 35])
        assert list(read_dose_grid(path).grid.z) == [30.0, 32.5, 35.0]

    @pytest.mark.parametrize("orientation", [(-1, 0, 0, 0, 1, 0), (1, 0, 0, 0, -1, 0), (-1, 0, 0, 0, -1, 0)])
    def test_absolute_form_rejected_for_other_orientations(self, tmp_path, orientation):
        path = _build(tmp_path, image_position=(0, 0, 30), orientation=orientation, frame_offsets=[30, 32.5, 35])
        _rejected(read_dose_grid(path))

    def test_first_offset_neither_zero_nor_ipp_z_rejected(self, tmp_path):
        path = _build(tmp_path, image_position=(0, 0, 30), frame_offsets=[7, 9.5, 12])
        _rejected(read_dose_grid(path))

    def test_descending_frames_sorted_with_pixels(self, tmp_path):
        # frame k holds value k*1000; descending storage puts the highest z first
        dose = np.stack([np.full((2, 2), k * 10.0) for k in range(3)])  # Gy; k=0 is the first stored frame
        path = _build(tmp_path, dose_gy=dose, dose_grid_scaling=0.01, image_position=(0, 0, 20), frame_offsets=[20, 10, 0])
        grid = read_dose_grid(path).grid
        assert list(grid.z) == [0.0, 10.0, 20.0]
        # stored frame 2 (z=0) holds 20 Gy = 2000 cGy and must now be first
        assert [float(grid.dose_cgy[k, 0, 0]) for k in range(3)] == pytest.approx([2000.0, 1000.0, 0.0])


class TestLiteralCoordinates:
    """IPP (10,20,30), PixelSpacing [2,3], IOP [-1,0,0,0,1,0], offsets [0,2.5,5], 4 rows x 5 columns."""

    @pytest.fixture
    def grid(self, tmp_path):
        path = _build(
            tmp_path, image_position=(10, 20, 30), pixel_spacing=(2, 3),
            orientation=(-1, 0, 0, 0, 1, 0), frame_offsets=[0, 2.5, 5],
        )
        res = read_dose_grid(path)
        assert res.reason is None
        return res.grid

    def test_axes_are_ascending_and_exact(self, grid):
        assert list(grid.x) == [-2.0, 1.0, 4.0, 7.0, 10.0]
        assert list(grid.y) == [20.0, 22.0, 24.0, 26.0]
        assert list(grid.z) == [25.0, 27.5, 30.0]
        assert grid.dose_cgy.shape == (3, 4, 5)

    def test_voxel_at_frame1_row1_col2_is_at_4_22_27_5(self, grid):
        # stored value of file voxel [frame 1, row 1, col 2] = 1*20 + 1*5 + 2 = 27 cGy (cube index)
        got = grid.sample(np.array([[4.0, 22.0, 27.5]]))
        assert got[0] == pytest.approx(27.0)
        # patient-space array position: z ascending flips frames, x ascending flips columns
        assert grid.dose_cgy[1, 1, 2] == pytest.approx(27.0)  # frame 1 is the middle one; col 2 is the middle one

    def test_other_voxels_follow_the_same_mapping(self, grid):
        # file voxel [0,0,0] (value 0) is at IPP = (10, 20, 30); file voxel [2,3,4] (value 59) at (-2, 26, 25)
        assert grid.sample(np.array([[10.0, 20.0, 30.0]]))[0] == pytest.approx(0.0)
        assert grid.sample(np.array([[-2.0, 26.0, 25.0]]))[0] == pytest.approx(59.0)
        # file voxel [0,1,3] = 5+3 = 8 at x=10-9=1, y=22, z=30
        assert grid.sample(np.array([[1.0, 22.0, 30.0]]))[0] == pytest.approx(8.0)

    def test_row_spacing_is_y_step_column_spacing_is_x_step(self, grid):
        assert grid.pixel_spacing == (2.0, 3.0)
        assert np.diff(grid.y).tolist() == [2.0] * 3
        assert np.diff(grid.x).tolist() == [3.0] * 4


class TestSampling:
    @pytest.fixture
    def grid(self, tmp_path):
        def f(x, y, z):
            return 1.0 + 0.01 * x + 0.02 * y + 0.03 * z  # linear in Gy

        d = field_dose(f, np.arange(0, 11, 2.0), np.arange(0, 7, 3.0), np.arange(0, 10, 2.5))
        return read_dose_grid(build_rtdose(tmp_path / "rd.dcm", **d).path).grid

    def test_trilinear_interpolation_of_linear_field(self, grid):
        got = grid.sample(np.array([[3.0, 1.0, 4.0], [10.0, 3.0, 7.5]]))
        want = 100 * (1.0 + 0.01 * np.array([3.0, 10.0]) + 0.02 * np.array([1.0, 3.0]) + 0.03 * np.array([4.0, 7.5]))
        assert got == pytest.approx(want, rel=1e-6)

    def test_outside_is_nan_edges_inclusive(self, grid):
        pts = np.array([[-0.1, 1, 1], [10.1, 1, 1], [5, 6.1, 1], [5, 1, 7.6], [0, 0, 0], [10, 6, 7.5]])
        got = grid.sample(pts)
        assert np.isnan(got[:4]).all()
        assert np.isfinite(got[4:]).all()

    def test_in_grid_mask(self, grid):
        pts = np.array([[5, 1, 1], [50, 1, 1]])
        assert grid.contains(pts).tolist() == [True, False]

    def test_single_frame_grid(self, tmp_path):
        path = _build(tmp_path, dose_gy=_cube(1, 3, 3), frame_offsets=[0])
        res = read_dose_grid(path)
        assert res.reason is None
        assert res.grid.sample(np.array([[0.0, 0.0, 0.0], [0.0, 0.0, 1.0]]))[0] == pytest.approx(0.0)
        assert np.isnan(res.grid.sample(np.array([[0.0, 0.0, 1.0]]))[0])

    def test_single_frame_z_tolerance(self, tmp_path):
        grid = read_dose_grid(_build(tmp_path, dose_gy=_cube(1, 3, 3), frame_offsets=[0])).grid
        pts = np.array([[0.0, 0.0, 0.004], [0.0, 0.0, -0.004], [0.0, 0.0, 0.2]])
        assert grid.contains(pts).tolist() == [False, False, False]  # default: GRID_EPS_MM
        assert grid.contains(pts, z_tol_mm=0.05).tolist() == [True, True, False]
        got = grid.sample(pts, z_tol_mm=0.05)
        assert got[:2] == pytest.approx(grid.sample(np.zeros((2, 3))))
        assert np.isnan(got[2])

    def test_z_tolerance_clamps_to_the_end_frames_of_a_multi_frame_grid(self, grid):
        pts = np.array([[5.0, 1.0, -0.004], [5.0, 1.0, 7.504], [5.0, 1.0, 7.6]])
        assert grid.contains(pts).tolist() == [False, False, False]
        assert grid.contains(pts, z_tol_mm=0.05).tolist() == [True, True, False]
        got = grid.sample(pts, z_tol_mm=0.05)
        assert got[:2] == pytest.approx(grid.sample(np.array([[5.0, 1.0, 0.0], [5.0, 1.0, 7.5]])))
        assert np.isnan(got[2])

    def test_zero_z_tolerance_is_never_tighter_than_grid_eps(self, tmp_path):
        grid = read_dose_grid(_build(tmp_path, dose_gy=_cube(1, 3, 3), frame_offsets=[0])).grid
        assert grid.contains(np.array([[0.0, 0.0, 1e-9]]), z_tol_mm=0.0).tolist() == [True]

    @pytest.mark.parametrize("tol", [-0.01, float("nan"), float("inf")])
    def test_z_tolerance_must_be_finite_and_non_negative(self, grid, tol):
        with pytest.raises(ValueError):
            grid.contains(np.zeros((1, 3)), z_tol_mm=tol)
        with pytest.raises(ValueError):
            grid.sample(np.zeros((1, 3)), z_tol_mm=tol)


class TestFlipEquivalence:
    @staticmethod
    def _field(x, y, z):
        # distinct gradient per axis plus an off-center bump: mirroring or row/column swaps change it
        return 10 + 0.3 * x + 0.7 * y + 1.1 * z + 5.0 * np.exp(-(((x - 3) / 2) ** 2 + ((y - 10) / 3) ** 2 + ((z - 2) / 2) ** 2))

    AXES = (np.arange(0, 10, 2.0), np.arange(0, 15, 3.0), np.arange(0, 8, 2.0))

    def _read(self, tmp_path, **kw):
        d = field_dose(self._field, *self.AXES, **kw)
        res = read_dose_grid(build_rtdose(tmp_path / "rd.dcm", **d).path)
        assert res.reason is None
        return res.grid

    def test_all_eight_layouts_give_identical_patient_space_dose(self, tmp_path):
        base = self._read(tmp_path)
        rng = np.random.default_rng(0)
        pts = np.column_stack([rng.uniform(0, 8, 40), rng.uniform(0, 12, 40), rng.uniform(0, 6, 40)])
        want = base.sample(pts)
        for fx, fy, desc in itertools.product([False, True], repeat=3):
            g = self._read(tmp_path, flip_x=fx, flip_y=fy, descending=desc)
            np.testing.assert_allclose(g.x, base.x)
            np.testing.assert_allclose(g.y, base.y)
            np.testing.assert_allclose(g.z, base.z)
            np.testing.assert_allclose(g.dose_cgy, base.dose_cgy, rtol=1e-9)
            np.testing.assert_allclose(g.sample(pts), want, rtol=1e-9)

    def test_absolute_offsets_match_relative(self, tmp_path):
        base = self._read(tmp_path)
        for desc in (False, True):
            g = self._read(tmp_path, descending=desc, offsets="absolute")
            np.testing.assert_allclose(g.dose_cgy, base.dose_cgy, rtol=1e-9)
            np.testing.assert_allclose(g.z, base.z)

    def test_field_values_land_at_their_patient_coordinates(self, tmp_path):
        g = self._read(tmp_path, flip_x=True, descending=True)
        got = g.sample(np.array([[4.0, 6.0, 2.0]]))[0]
        assert got == pytest.approx(100 * float(self._field(4.0, 6.0, 2.0)), rel=1e-6)


class TestPixelBuffer:
    def test_exact_length_accepted(self, tmp_path):
        assert read_dose_grid(_build(tmp_path, pixel_byte_delta=0)).reason is None

    def test_even_padding_beyond_plus_one_rejected(self, tmp_path):
        _rejected(read_dose_grid(_build(tmp_path, pixel_byte_delta=2)), "pixel")

    @pytest.mark.parametrize("delta", [-2, -4, -400])
    def test_truncated_rejected(self, tmp_path, delta):
        _rejected(read_dose_grid(_build(tmp_path, pixel_byte_delta=delta)), "pixel")

    def test_missing_pixel_data_rejected(self, tmp_path):
        ds = dcmread(_build(tmp_path))
        del ds.PixelData
        _rejected(read_dose_grid(ds))

    @staticmethod
    def _eight_bit(tmp_path, pixel_bytes):
        """3x3x3 grid, 8 bits: expected = 27 bytes (odd), so +1 is the pad byte a writer adds."""
        ds = dcmread(_build(tmp_path, dose_gy=_cube(3, 3, 3), bits_allocated=16))
        ds.BitsAllocated, ds.BitsStored, ds.HighBit = 8, 8, 7
        ds.PixelData = pixel_bytes
        return ds

    def test_plus_one_boundary_accepted_and_plus_two_rejected(self, tmp_path):
        vals = bytes(range(27))
        ok = read_dose_grid(self._eight_bit(tmp_path, vals + b"\0"))
        assert ok.reason is None
        assert ok.grid.dose_cgy.ravel().tolist() == pytest.approx([float(v) for v in vals])
        assert read_dose_grid(self._eight_bit(tmp_path, vals)).reason is None
        _rejected(read_dose_grid(self._eight_bit(tmp_path, vals + b"\0\0")), "pixel")
        _rejected(read_dose_grid(self._eight_bit(tmp_path, vals[:-1])), "pixel")

    def test_odd_expected_length_saved_by_pydicom_round_trips(self, tmp_path):
        ds = self._eight_bit(tmp_path, bytes(range(27)))
        out = tmp_path / "eight.dcm"
        ds.save_as(out)
        res = read_dose_grid(out)  # pydicom padded to 28 bytes on write = expected + 1
        assert res.reason is None
        assert res.grid.dose_cgy.ravel().tolist() == pytest.approx([float(v) for v in range(27)])


class TestMultiValuedTags:
    def test_list_valued_tags_are_converted_not_type_checked(self, tmp_path):
        ds = dcmread(_build(tmp_path, image_position=(1, 2, 3), pixel_spacing=(2, 4)))
        ds.PixelSpacing = [2.0, 4.0]
        ds.ImagePositionPatient = [1.0, 2.0, 3.0]
        ds.ImageOrientationPatient = [1, 0, 0, 0, 1, 0]
        ds.GridFrameOffsetVector = [0.0, 2.5, 5.0]
        res = read_dose_grid(ds)
        assert res.reason is None
        assert list(res.grid.z) == [3.0, 5.5, 8.0]
        assert res.grid.pixel_spacing == (2.0, 4.0)

    def test_no_multivalue_isinstance_in_source(self):
        src = Path(dose_grid.__file__).read_text(encoding="utf-8")
        assert "MultiValue" not in src


class TestDosePolicy:
    """#55 task-02: the acceptance checks are parameters; the default reproduces the fixed checks."""

    def test_default_policy_values(self):
        policy = dose_grid.DosePolicy()
        assert policy == dose_grid.DEFAULT_DOSE_POLICY
        assert policy.summation_types == ("PLAN",)
        assert policy.dose_types == ("PHYSICAL", "EFFECTIVE")
        assert policy.units == ("GY",)
        assert policy.max_dose_cgy == MAX_DOSE_CGY == 100_000.0

    def test_policy_is_frozen(self):
        with pytest.raises(AttributeError):
            dose_grid.DEFAULT_DOSE_POLICY.units = ("CGY",)  # type: ignore[misc]

    def test_extra_summation_type_accepted_only_when_allowed(self, tmp_path):
        path = _build(tmp_path, summation_type="BRACHY")
        assert read_dose_grid(path).reason == dose_grid.SUMMATION
        res = read_dose_grid(path, policy=dose_grid.DosePolicy(summation_types=("PLAN", "BRACHY")))
        assert res.reason is None and res.grid is not None

    def test_narrower_dose_types_reject_effective(self, tmp_path):
        path = _build(tmp_path, dose_type="EFFECTIVE")
        assert read_dose_grid(path).reason is None
        assert read_dose_grid(path, policy=dose_grid.DosePolicy(dose_types=("PHYSICAL",))).reason == dose_grid.DOSE_TYPE

    def test_lower_max_dose_rejects_with_dose_range(self, tmp_path):
        path = _build(tmp_path, dose_gy=np.full((2, 2, 2), 20.0), dose_grid_scaling=0.001)
        assert read_dose_grid(path).reason is None
        assert read_dose_grid(path, policy=dose_grid.DosePolicy(max_dose_cgy=1000.0)).reason == dose_grid.DOSE_RANGE

    def test_policy_is_keyword_only(self, tmp_path):
        with pytest.raises(TypeError):
            read_dose_grid(_build(tmp_path), dose_grid.DEFAULT_DOSE_POLICY)  # type: ignore[misc]

    @pytest.mark.parametrize("kw", [{"max_dose_cgy": float("nan")}, {"max_dose_cgy": float("inf")},
                                    {"max_dose_cgy": 0.0}, {"max_dose_cgy": MAX_DOSE_CGY * 2},
                                    {"units": ("GY", "CGY")}, {"units": ("CGY",)}, {"units": ()}])
    def test_unsafe_policy_values_are_rejected(self, kw):
        # a NaN cap would switch the range check off; a cGy unit would scale the dose 100x (#76 review)
        with pytest.raises(ValueError):
            dose_grid.DosePolicy(**kw)

    def test_bare_string_is_rejected(self):
        with pytest.raises(TypeError):
            dose_grid.DosePolicy(dose_types="PHYSICAL")  # type: ignore[arg-type]

    def test_dose_grid_does_not_import_metrics(self):
        tree = ast.parse(Path(dose_grid.__file__).read_text(encoding="utf-8"))
        imported = {n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)}
        imported |= {a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names}
        assert "dvh_core.metrics" not in imported and "dvh_core.accumulator" not in imported
        assert "dvh_core.constants" in imported

    def test_max_dose_is_defined_once(self):
        assert accumulator.MAX_DOSE_CGY is dvh_constants.MAX_DOSE_CGY
        assert dose_grid.MAX_DOSE_CGY is dvh_constants.MAX_DOSE_CGY
