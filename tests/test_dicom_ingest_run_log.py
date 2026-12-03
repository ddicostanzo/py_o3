"""Tests for dicom_ingest.run_log and dicom_ingest.models (synthetic data only)."""
import logging
import warnings

import pydicom
import pytest
from pydicom import config as pydicom_config
from pydicom.dataset import Dataset, FileMetaDataset
from pydicom.uid import ExplicitVRLittleEndian, generate_uid

from dicom_ingest import models, run_log


@pytest.fixture
def pydicom_defaults():
    """Reset pydicom to its defaults around a test and restore whatever was set before."""
    logger = logging.getLogger("pydicom")
    saved = (pydicom_config.settings.reading_validation_mode, logger.level, logger.disabled, logger.propagate)
    pydicom_config.settings.reading_validation_mode = pydicom_config.WARN
    logger.setLevel(logging.NOTSET)
    logger.disabled = False
    logger.propagate = True
    yield
    pydicom_config.settings.reading_validation_mode = saved[0]
    logger.setLevel(saved[1])
    logger.disabled, logger.propagate = saved[2], saved[3]


@pytest.fixture
def invalid_vr_file(tmp_path):
    """A file whose UI and PN values violate their VR, so reading them warns under default settings."""
    ds = Dataset()
    ds.file_meta = FileMetaDataset()
    ds.file_meta.TransferSyntaxUID = ExplicitVRLittleEndian
    ds.SOPClassUID = generate_uid()
    ds.SOPInstanceUID = generate_uid()
    previous = pydicom_config.settings.writing_validation_mode
    pydicom_config.settings.writing_validation_mode = pydicom_config.IGNORE
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")  # building the bad file is not under test
            ds.FrameOfReferenceUID = "SYNTHETIC_bad uid!"
            ds.PatientName = "SYNTHETIC_" + "A" * 80
            path = tmp_path / "SYNTHETIC_invalid_vr.dcm"
            ds.save_as(path, enforce_file_format=True)
    finally:
        pydicom_config.settings.writing_validation_mode = previous
    return path


def _read_invalid_tags(path):
    ds = pydicom.dcmread(path)
    return ds.FrameOfReferenceUID, ds.PatientName


@pytest.fixture
def bogus_charset_file(tmp_path):
    """A file whose SpecificCharacterSet is unknown: decoding a text element warns from pydicom/charset.py.

    pydicom emits that warning in every reading validation mode, IGNORE included, so only the warnings
    filter in ``configure_pydicom`` keeps it (and the value it quotes) off stderr.
    """
    ds = Dataset()
    ds.file_meta = FileMetaDataset()
    ds.file_meta.TransferSyntaxUID = ExplicitVRLittleEndian
    ds.SOPClassUID = generate_uid()
    ds.SOPInstanceUID = generate_uid()
    path = tmp_path / "SYNTHETIC_bogus_charset"
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")  # building the file is not under test
        ds.SpecificCharacterSet = "SYNTHETIC_BOGUS"
        ds.StudyDescription = "SYNTHETIC_STUDY"
        ds.save_as(path, enforce_file_format=True)
    return path


def _read_text(path):
    return str(pydicom.dcmread(path).StudyDescription)


class TestConfigurePydicom:
    def test_default_pydicom_does_warn_and_log(self, pydicom_defaults, invalid_vr_file, recwarn, caplog):
        # Control: without configure_pydicom the fixture is noisy, so the quiet test below is not vacuous.
        caplog.set_level(logging.DEBUG)
        _read_invalid_tags(invalid_vr_file)
        assert len(recwarn) >= 1
        assert caplog.records
        assert all("pydicom" in w.filename for w in recwarn.list)

    def test_configured_pydicom_is_silent_on_lazy_tag_access(self, pydicom_defaults, invalid_vr_file, recwarn, caplog):
        caplog.set_level(logging.DEBUG)
        run_log.configure_pydicom()
        recwarn.clear()
        caplog.clear()
        _read_invalid_tags(invalid_vr_file)
        assert len(recwarn) == 0
        assert caplog.records == []

    def test_charset_warning_survives_ignore_mode_without_the_filter(self, pydicom_defaults, bogus_charset_file,
                                                                     recwarn, monkeypatch):
        # Control: everything configure_pydicom does except the warnings filter still lets pydicom warn.
        monkeypatch.setattr(run_log.warnings, "filterwarnings", lambda *a, **k: None)
        run_log.configure_pydicom()
        recwarn.clear()
        _read_text(bogus_charset_file)
        assert any("Unknown encoding" in str(w.message) for w in recwarn.list)
        assert all("pydicom" in w.filename for w in recwarn.list)

    def test_warnings_filter_silences_charset_warning(self, pydicom_defaults, bogus_charset_file, recwarn, caplog):
        caplog.set_level(logging.DEBUG)
        run_log.configure_pydicom()
        recwarn.clear()
        caplog.clear()
        assert _read_text(bogus_charset_file)
        assert len(recwarn) == 0
        assert caplog.records == []

    def test_sets_ignore_mode_and_silences_logger(self, pydicom_defaults):
        run_log.configure_pydicom()
        assert pydicom_config.settings.reading_validation_mode == pydicom_config.IGNORE
        assert logging.getLogger("pydicom").level > logging.CRITICAL


class TestPlanMessages:
    def test_format(self):
        assert run_log.format_plan_message(3, "refused", "no matching patient") == "plan #3: refused (no matching patient)"

    def test_status_enum_is_rendered_by_value(self):
        assert run_log.format_plan_message(1, models.PlanStatus.PARTIAL, "dvh skipped") == "plan #1: partial (dvh skipped)"

    def test_exception_reduced_to_class_name(self):
        assert run_log.exception_reason(KeyError("anything")) == "KeyError"

    def test_slot_ref_uses_only_numbers(self):
        assert run_log.slot_ref(2) == "slot #2"
        assert run_log.slot_ref(2, roi_number=14) == "slot #2 (ROI 14)"


class TestNoPhiInLogs:
    def test_exception_message_never_reaches_caplog(self, tmp_path, caplog):
        mrn = "SYNTHETIC_MRN_0001"
        uid = generate_uid()
        secret_path = str(tmp_path / "SYNTHETIC_patient_dir" / "plan.dcm")
        exc = OSError(f"cannot read {secret_path} for {mrn} / {uid}")
        logger = logging.getLogger("dicom_ingest.test")
        with caplog.at_level(logging.DEBUG):
            run_log.log_plan(logger, 4, "refused", run_log.exception_reason(exc))
            run_log.log_plan_exception(logger, 5, exc)
        assert caplog.records
        assert [r.getMessage() for r in caplog.records] == [
            "plan #4: refused (OSError)",
            "plan #5: refused (OSError)",
        ]
        for record in caplog.records:
            assert record.exc_info is None
            assert not any(secret in str(record.args) for secret in (mrn, uid, secret_path))
        for secret in (mrn, uid, secret_path, "SYNTHETIC_patient_dir"):
            assert secret not in caplog.text

    def test_log_plan_warning_level(self, caplog):
        with caplog.at_level(logging.DEBUG):
            run_log.log_plan(logging.getLogger("dicom_ingest.test"), 1, "partial", "dvh skipped", level=logging.WARNING)
        assert caplog.records[0].levelno == logging.WARNING


class TestModels:
    def test_plan_facts_defaults_are_not_shared(self):
        a = models.PlanFacts(plan_ordinal=1, patient_id="SYNTHETIC_P1", rtplan_uid="1.2.3")
        b = models.PlanFacts(plan_ordinal=2, patient_id="SYNTHETIC_P2", rtplan_uid="1.2.4")
        a.skip_reasons.append("x")
        assert b.skip_reasons == []
        assert a.rtdose_uid is None and a.structure_set is None and a.dvh_status == "pending"

    def test_structure_set_holds_rois(self):
        roi = models.RoiFacts(number=7, name="SYNTHETIC_roi", interpreted_type="ORGAN")
        ss = models.StructureSetFacts(label="SYNTHETIC_set", uid="1.2.5", rois=[roi])
        assert ss.rois[0].number == 7

    def test_slot_result_skip_and_metrics(self):
        slot = models.SlotResult(slot_name="Rectum", roi_name="SYNTHETIC_roi", roi_number=7, group_name="Rectum")
        assert slot.skip_reason is None and slot.metrics == {} and slot.objectives == []
        slot.metrics["D95%[cGy]"] = None  # Dxcc beyond the volume has no value

    def test_plan_outcome(self):
        outcome = models.PlanOutcome(status=models.PlanStatus.REFUSED, reasons=["patient not matched"])
        assert outcome.status.value == "refused"
