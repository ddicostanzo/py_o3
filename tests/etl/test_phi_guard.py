"""The shipped registry keeps HIPAA Safe Harbor patient identifiers out of extract SQL (#42)."""

import dataclasses
import os
import re
from unittest.mock import MagicMock

import pytest

from etl.manifest import load_semantic_manifest
from etl.mapping.crosswalk import Crosswalk
from etl.pipeline.extractor import Extractor
from etl.registry import load_model_registry

RES = os.path.join(os.path.dirname(__file__), "..", "..", "src", "Resources")

# HIPAA Safe Harbor patient identifiers as named in the Variance DWH manifests.
PATIENT_IDENTIFIERS = [
    "PatientId", "PatientId2", "PatientFirstName", "PatientLastName", "PatientMiddleName",
    "PatientFullName", "PatientName", "PatientDateOfBirth", "PatientDOB", "DateOfBirth",
    "PatientDeathDate", "BirthPlace", "PostalCode", "PatientAddressComment",
    "PatientEmergencyContactAddress", "TransportationPhone",
    # Reachable only through models that no entry point uses today; denied so that adding
    # an entry point (e.g. on dwPatientModel) cannot leak them.
    "PatientCity", "PatientCounty", "PatientAdmissionDate", "PatientDischargeDate",
    "PatientRoomNumber", "PatientComment", "PatientNotes", "PatientPresentEmployerName",
    "PatientEmergencyContactComment", "PatientEmergencyContactRelationship",
    "PatientEmergencyContactEntrusted", "PayorPolicyNumber", "PayorCurrentAccountNumber",
    "PayorInsuredName", "FatherName", "MotherName", "MotherMaidenName", "FamilyMemberDOB",
    "DimDateID_FamilyMemberDOB", "TransportationName",
]
_IDENTIFIERS_LOWER = {n.lower() for n in PATIENT_IDENTIFIERS}
_TOKEN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def _one_attribute_o3():
    """O3 stub with one attribute: with min_confidence=0 every DWH column yields one entry."""
    attr = MagicMock()
    attr.value_name = "Anything"
    attr.value_data_type = "String"
    key_element = MagicMock()
    key_element.list_attributes = [attr]
    o3 = MagicMock()
    o3.key_elements = {"Patient": key_element}
    return o3


@pytest.fixture(scope="module")
def real_registry():
    return load_model_registry(os.path.join(RES, "model_registry.json"))


@pytest.fixture(scope="module")
def real_manifest():
    return load_semantic_manifest(
        os.path.join(RES, "semantic_manifest_from_variandw_schema.json"),
        os.path.join(RES, "semantic_manifest_with_models.json"),
    )


class TestRealRegistryBlocksPatientIdentifiers:
    def test_no_patient_identifier_reaches_extract_sql(self, real_registry, real_manifest):
        suggestions = Crosswalk(
            real_manifest, real_registry, _one_attribute_o3(), min_confidence=0.0
        ).generate_suggestions()
        # Worst case: a curator confirms every suggestion.
        confirmed = [dataclasses.replace(e, status="confirmed") for e in suggestions]
        extractor = Extractor(confirmed, real_manifest, real_registry)

        leaked = set()
        for entry_point in real_registry.entry_points:
            sql = extractor.generate_query(entry_point).sql
            leaked |= {n for n in PATIENT_IDENTIFIERS if re.search(rf"\b{n}\b", sql)}

        assert leaked == set()

    def test_no_patient_identifier_is_suggested(self, real_registry, real_manifest):
        suggestions = Crosswalk(
            real_manifest, real_registry, _one_attribute_o3(), min_confidence=0.0
        ).generate_suggestions()
        names = {s.dwh_column for s in suggestions} | {
            s.model_alias for s in suggestions if s.model_alias
        }
        assert names.isdisjoint(PATIENT_IDENTIFIERS)

    def test_no_manifest_select_or_column_exposes_an_identifier(self, real_registry, real_manifest):
        """Independent of which entry points exist: nothing that passes the policy names one."""
        exposed = set()
        default_policy = real_registry.policy_for(None)
        for table in real_manifest.tables.values():
            for col in table.columns:
                if not default_policy.denies(col.name) and col.name.lower() in _IDENTIFIERS_LOWER:
                    exposed.add(col.name)
        for model in real_manifest.models:
            policy = real_registry.policy_for(model.name)
            for select in model.selects:
                if policy.denies(select.alias, select.alias, select.expr):
                    continue
                names = [select.alias, *_TOKEN.findall(select.expr or "")]
                exposed |= {n for n in names if n and n.lower() in _IDENTIFIERS_LOWER}
        assert exposed == set()

    def test_surrogate_key_stays_allowed(self, real_registry):
        for model_name in real_registry.models:
            assert not real_registry.policy_for(model_name).denies("DimPatientID")

    def test_doctor_names_stay_allowed(self, real_registry):
        policy = real_registry.policy_for(None)
        assert not policy.denies("OncologistFirstName", "OncologistFirstName", "FirstName")
