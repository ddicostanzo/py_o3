"""O3 coded values the ingest stores, and the DICOM-to-O3 maps that produce them.

Every constant here is an O3 standard value *name* and must resolve to a NumericCode of the matching attribute (a
test checks this through ``StandardValueCodes``). The coded columns store the O3 NumericCode, so the writer turns a
name into its code with ``code_for`` just before it binds it; the maps and the shipped delivery device map stay names.
"""
from __future__ import annotations

import functools
import json
import warnings
from pathlib import Path

from api.data_model import O3DataModel
from api.standard_value_codes import StandardValueCodes, UnknownStandardValue
from base.o3_standard_value import is_multi_coded
from sql.data_model_to_sql.attribute_to_column import column_name_for
from sql.data_model_to_sql.foreign_keys import value_table_name
from sql.o3_probes import PACKAGED_SCHEMA_FILE

O3_SCHEMA_PATH = PACKAGED_SCHEMA_FILE  # the file load-aria checks the database against

# The attribute (string code) behind each coded column the ingest writes. The same column name can exist on other
# tables with another attribute (TypeId, DoseUnitsId), so a column's code is always looked up under its own attribute.
PATIENT_POSITION_ATTRIBUTE = "RTTreatedPlan_PatientPosition"  # RTTreatedPlan.PatientPositionId
DELIVERY_DEVICE_ATTRIBUTE = "RTTreatedPlanDetailsXRT_DeliveryDevice"  # RTTreatedPlanDetailsXRT.DeliveryDeviceId
STRUCTURE_TYPE_ATTRIBUTE = "RTPlanningStructure_Type"  # RTPlanningStructure.TypeId
DOSE_UNITS_ATTRIBUTE = "DVHCurve_DoseUnits"  # DVHCurve.DoseUnitsId
COMPARISON_TYPE_ATTRIBUTE = "DVHMetric_ComparisonType"  # DVHMetric.ComparisonTypeId

# The Delivery Device value table (#270): the column and table names come from the DDL rules, never from literals.
XRT_TABLE = "RTTreatedPlanDetailsXRT"
DELIVERY_DEVICE_COLUMN = column_name_for(DELIVERY_DEVICE_ATTRIBUTE, True)  # DeliveryDeviceId
DELIVERY_DEVICE_VALUE_TABLE = value_table_name(XRT_TABLE, DELIVERY_DEVICE_COLUMN)  # RTTreatedPlanDetailsXRT_DeliveryDevice

HISTORY_USER = "py-o3 ingest-dicom"
DOSE_UNITS = "cGy"
COMPARISON_EQUAL = "="  # DVHMetric.ComparisonTypeId: every metric is a measured value on the plan's DVH

# RTTreatedPlan.PatientPositionId, from the DICOM PatientPosition code.
POSITION_MAP: dict[str, str] = {
    "HFS": "Supine", "FFS": "Supine",
    "HFP": "Prone", "FFP": "Prone",
    "HFDL": "Decubitus", "HFDR": "Decubitus", "FFDL": "Decubitus", "FFDR": "Decubitus",
}

# RTPlanningStructure.TypeId, from RTROIInterpretedType.
STRUCTURE_TYPE_MAP: dict[str, str] = {
    "PTV": "Target", "CTV": "Target", "GTV": "Target", "ITV": "Target",
    "ORGAN": "Organ At Risk", "AVOIDANCE": "Organ At Risk",
    "MARKER": "Image Guidance", "REGISTRATION": "Image Guidance", "ISOCENTER": "Image Guidance",
    "CONTROL": "Dose Tuning", "DOSE_REGION": "Dose Tuning",
}

# RTTreatedPlanDetailsXRT.DeliveryDeviceId: the O3 Delivery Device list, which a machine map may point at.
DELIVERY_DEVICES: tuple[str, ...] = ("Linac", "Ring Linac", "MR Linac", "Robotic Linac", "kV", "Multi-Source")

DELIVERY_DEVICE_MAP_PATH = Path(__file__).resolve().parent.parent / "Resources" / "delivery_device_map.json"


class DeliveryDeviceMapError(ValueError):
    """The machine-to-delivery-device map is malformed or names a value outside the O3 list."""


@functools.lru_cache(maxsize=1)
def standard_value_codes() -> StandardValueCodes:
    """The resolver of the packaged ``O3_20261106_Fixed.json``, built once per process with ``clean=True``.

    ``clean=True`` is how the DDL (and so ``StandardValuesLookup``) is built, which is what makes a resolved code
    equal to the stored lookup code. ``load-aria`` builds the same resolver, so both loaders write one code for one
    value (``AriaSourceKey.SharedValues`` compares them).
    """
    with warnings.catch_warnings():  # clean=True warns once per normalised attribute; keep stderr quiet
        warnings.simplefilter("ignore", UserWarning)
        return StandardValueCodes(O3DataModel(str(O3_SCHEMA_PATH), clean=True))


def code_for(attribute_string_code: str, value_name: str | None) -> str | None:
    """The O3 NumericCode of ``value_name`` for the coded column of ``attribute_string_code``; None for None.

    Raises:
        UnknownStandardValue: The attribute does not list the name. The message names the attribute and the O3 value
            name (never DICOM data).
    """
    return standard_value_codes().code_for(attribute_string_code, value_name)


@functools.lru_cache(maxsize=1)
def _delivery_device_attribute():
    """The model's ``RTTreatedPlanDetailsXRT_DeliveryDevice`` attribute (packaged schema, ``clean=True``).

    Only the attribute is cached. Whether it has value-table storage is asked per use (``delivery_device_is_multi``),
    never remembered.
    """
    with warnings.catch_warnings():  # clean=True warns once per normalised attribute; keep stderr quiet
        warnings.simplefilter("ignore", UserWarning)
        model = O3DataModel(str(O3_SCHEMA_PATH), clean=True)
    found = [a for key_element in model.key_elements.values() for a in key_element.list_attributes
             if a.string_code == DELIVERY_DEVICE_ATTRIBUTE]
    if len(found) != 1:
        raise ValueError(f"Attribute {DELIVERY_DEVICE_ATTRIBUTE} is not unique in the model")
    return found[0]


def delivery_device_is_multi() -> bool:
    """Whether ``RTTreatedPlanDetailsXRT`` Delivery Device is stored in a value table (``is_multi_coded``).

    Evaluated on every call: nothing derived from the answer is cached.
    """
    return is_multi_coded(_delivery_device_attribute())


def _norm(code: str) -> str:
    """The match key of a DICOM code or machine name: surrounding whitespace dropped, upper case."""
    return code.strip().upper()


def position_to_o3(code: str | None) -> str | None:
    """Map a DICOM patient position code (case and surrounding whitespace ignored) to an O3 Patient Position
    value, or None when unmapped."""
    return POSITION_MAP.get(_norm(code)) if code else None


def structure_type_to_o3(interpreted_type: str | None) -> str | None:
    """Map an RTROIInterpretedType to an O3 Planning Structure Type value, or None (NULL) when unmapped."""
    return STRUCTURE_TYPE_MAP.get(_norm(interpreted_type)) if interpreted_type else None


def normalize_delivery_device_map(data: dict[str, str]) -> dict[str, str]:
    """Key a machine map by normalized machine name (``strip().upper()``), refusing keys that collide.

    Args:
        data: TreatmentMachineName -> O3 Delivery Device.

    Returns:
        The same mapping keyed by normalized name.

    Raises:
        DeliveryDeviceMapError: Two keys normalize to the same name (e.g. ``"A"`` and ``" a"``): which one a plan
            matches would be arbitrary.
    """
    out: dict[str, str] = {}
    for key, value in data.items():
        norm = _norm(key)
        if norm in out:
            raise DeliveryDeviceMapError(
                "delivery device map has machine names that differ only in case or surrounding whitespace")
        out[norm] = value
    return out


def delivery_device_for(machine_map: dict[str, str], machine_name: str | None) -> str | None:
    """The O3 Delivery Device of ``machine_name`` (case and surrounding whitespace ignored), or None.

    Args:
        machine_map: A map from ``normalize_delivery_device_map`` / ``load_delivery_device_map``.
        machine_name: The plan's TreatmentMachineName, or None.
    """
    return machine_map.get(_norm(machine_name)) if machine_name else None


def load_delivery_device_map(path: Path | str | None = None) -> dict[str, str]:
    """Load the TreatmentMachineName -> O3 Delivery Device map and validate every value.

    Args:
        path: Map file; ``src/Resources/delivery_device_map.json`` (the shipped map) when None.

    Returns:
        The machine-name to delivery-device mapping, keyed by normalized machine name (``delivery_device_for``).

    Raises:
        DeliveryDeviceMapError: The file is not a JSON object of strings, a value is not in the O3 list or has no
            NumericCode there, or two machine names differ only in case or surrounding whitespace. The run must abort.
    """
    with open(path or DELIVERY_DEVICE_MAP_PATH, encoding="utf-8") as fh:
        data = json.load(fh)
    if not isinstance(data, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in data.items()):
        raise DeliveryDeviceMapError("delivery device map must be a JSON object of strings")
    if any(v not in DELIVERY_DEVICES for v in data.values()):
        raise DeliveryDeviceMapError("delivery device map has a value not in the O3 Delivery Device list")
    try:  # the column stores the code, so every output must resolve now, before any write
        for value in data.values():
            code_for(DELIVERY_DEVICE_ATTRIBUTE, value)
    except UnknownStandardValue:
        raise DeliveryDeviceMapError(
            "delivery device map has a value that is not an O3 Delivery Device standard value") from None
    return normalize_delivery_device_map(data)


if __name__ == "__main__":
    pass
