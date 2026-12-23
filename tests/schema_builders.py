"""Synthetic O3 schema builders shared by the schema, migration and DDL tests.

Import as ``from tests.schema_builders import _attr, _ke``.
"""
from __future__ import annotations


def _attr(code: str, numeric: str, dtype: str = "String", values: tuple[str, ...] = (), allow: str = "No",
          codes: tuple[str, ...] | None = None) -> dict:
    """An attribute dict; value ``i`` gets the code ``<numeric>_<i>`` unless ``codes`` names one per value."""
    codes = codes if codes is not None else tuple(f"{numeric}_{i}" for i in range(len(values)))
    return {
        "ValueName": code.split("_", 1)[1], "ValueType": "Attribute", "StringCode": code, "NumericCode": numeric,
        "Definition": "", "ValuePriority": "Required", "MoreThanOneValueAllowed": "No", "ValueDataType": dtype,
        "StandardValuesUse": "None Specified",
        "StandardValuesList": [f"{v} {{{c}}}" for v, c in zip(values, codes, strict=True)],
        "ReferenceSystemForValues": None, "AllowNullValues": allow, "ValueExample": "",
        "SCTID": None, "NCITC": None, "NCIMT": None,
    }


def _ke(code: str, numeric: str, attrs: list[dict], parents: tuple[str, ...] = ()) -> dict:
    header = {"SubjectElement": "Subject Element", "RelationshipCategory": "Relationship",
              "PredicateElement": "Predicate Element", "Cardinality": "Cardinality"}
    rels = [header] + [{"SubjectElement": code, "RelationshipCategory": "ChildElement-Of",
                        "PredicateElement": p, "Cardinality": "ManyToOne"} for p in parents]
    return {
        "KeyElementName": code,
        "keyelementdetail": {"ValueName": code, "ValueType": "Key Element", "StringCode": code,
                             "NumericCode": numeric, "Definition": "", "ValuePriority": "Required",
                             "MoreThanOneValueAllowed": "Yes", "IsLongitudinalKeyElement": False,
                             "SCTID": "_", "NCITC": "_", "NCIMT": "_"},
        "list_attributes": attrs, "list_longitudinalattributes": [], "list_relationships": rels,
    }
