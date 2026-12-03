"""O3 coded values the ingest stores, and the DICOM-to-O3 maps that produce them.

Every constant here must appear in the matching O3 StandardValuesList (a test checks this against
``O3_20261106_Fixed.json``). Coded columns store the plain O3 value name.
"""
from __future__ import annotations

import json
from pathlib import Path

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


def position_to_o3(code: str | None) -> str | None:
    """Map a DICOM patient position code to an O3 Patient Position value, or None when unmapped."""
    return POSITION_MAP.get(code) if code else None


def structure_type_to_o3(interpreted_type: str | None) -> str | None:
    """Map an RTROIInterpretedType to an O3 Planning Structure Type value, or None (NULL) when unmapped."""
    return STRUCTURE_TYPE_MAP.get(interpreted_type.strip().upper()) if interpreted_type else None


def load_delivery_device_map(path: Path | str | None = None) -> dict[str, str]:
    """Load the TreatmentMachineName -> O3 Delivery Device map and validate every value.

    Args:
        path: Map file; the shipped (empty) map when None.

    Returns:
        The machine-name to delivery-device mapping.

    Raises:
        DeliveryDeviceMapError: The file is not a JSON object of strings, or a value is not in the O3 list.
            The run must abort.
    """
    with open(path or DELIVERY_DEVICE_MAP_PATH, encoding="utf-8") as fh:
        data = json.load(fh)
    if not isinstance(data, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in data.items()):
        raise DeliveryDeviceMapError("delivery device map must be a JSON object of strings")
    if any(v not in DELIVERY_DEVICES for v in data.values()):
        raise DeliveryDeviceMapError("delivery device map has a value not in the O3 Delivery Device list")
    return data


if __name__ == "__main__":
    pass
