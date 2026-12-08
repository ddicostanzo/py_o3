"""Build the cleaned ``_Fixed`` copy of an O3 schema file, plus a manifest.

Usage::

    python tools/fix_o3_schema.py --raw <2026 raw> --prior-raw <2025 raw> \\
        --prior-fixed <2025 _Fixed> --out <path>.json

The manifest is written next to ``--out`` with the ``.json`` suffix replaced by ``.md``.
Spec: docs/specs/2026-12-02-o3-2026-schema.md ("Schema files"); rule 6: docs/specs/2026-12-04-aria-load.md section 6.1.
"""
from __future__ import annotations

import argparse
import copy
import hashlib
import json
import re
import sys
from collections import Counter
from pathlib import Path

EXPECTED_RAW_SHA256 = "bafaadd982df07f76fc5085165b328b5ebaaf2c490eb5cd76f364c3ba7f75433"

# Rule 1: (subject, predicate) pairs of ChildElement-Of relationships, each expected exactly once.
RELATIONSHIP_RENAMES = {
    ("DiagStagingLung", "DiagnosisAndStaging"): "DiagStaging",
    ("DiagStagingBreast", "DiagnosisAndStaging"): "DiagStaging",
}
RELATIONSHIP_REMOVALS = [("O3Measurement", "An O3 Key Element")]

TEXT_FIELDS = ("ReferenceSystemForValues", "StandardValuesUse")
NONE_TEXT = {"None", "None specified", "None Specified"}
REFERENCE_PREFIXES = ("Reference System", "Current ICD standard")
PLACEHOLDER = re.compile(r"(TG263|Boolean|None specified|None)(?: ?\{O3_[^}]*\})?")
LONG_VALUE = 200

# Rule 6 (docs/specs/2026-12-04-aria-load.md section 6.1): (key element StringCode, attribute StringCode, ValueName,
# reason). Each listed attribute becomes AllowNullValues "Yes". The Aria DWH cannot honestly fill these columns, and
# the loader never invents a placeholder value. An entry must match exactly one attribute or the build fails.
NULLABLE_RELAXATIONS = [
    ("Patient", "Patient_DateOfBirth", "Date of Birth",
     "the DWH holds a date of birth only for some patients, and a PHI-free build must not require one"),
    ("Patient", "Patient_YearOfBirth", "Year of Birth",
     "derived from the date of birth, which can be missing or withheld"),
    ("Patient", "Patient_AgeAtDeath", "Age At Date of Death",
     "applies only to deceased patients and needs both a birth and a death date"),
    ("Patient", "Patient_SexAtBirth", "Sex at Birth",
     "the DWH records current gender, not sex at birth; the loader maps it through sex.json when known, and a "
     "label that sex.json maps to NULL stays empty"),
    ("PatientInformation", "PatientInformation_VitalStatus", "Vital Status",
     "the DWH has no reliable vital status for every patient"),
    ("RTCourse", "RTCourse_Facility", "Radiation Therapy Course Facility",
     "courses whose delivered and planned machines have no hospital stay empty"),
    ("RTCourse", "RTCourse_FacilityPostalCode", "Radiation Therapy Course Facility Postal Code",
     "comes from a committed facility map; hospitals missing from it stay empty"),
    ("RTCourse", "RTCourse_InvolvesReIrradiation", "Course Involves ReIrradiation",
     "the DWH does not record whether a course re-irradiates a prior site"),
    ("RTPhase", "RTPhase_Technique", "Technique",
     "a phase's technique is not stored apart from its plans and is not inferred"),
    ("RTPhase", "RTPhase_Modality", "Modality",
     "a phase's modality is not stored apart from its plans and is not inferred"),
    ("RTTreatedPlan", "RTTreatedPlan_NFractionsIntended", "Number of Fractions Intended",
     "the DWH holds fractions delivered for a treated plan, not always the intended number"),
    ("RTTreatedPlan", "RTTreatedPlan_AdaptationOrRevision", "Adaptation Or Revision",
     "the DWH does not flag adapted or revised plans"),
    ("RTTreatedPlan", "RTTreatedPlan_ReasonForAdaptationOrRevision", "Reason For Adaptation Or Revision",
     "the DWH holds no reason, and the column only applies to adapted or revised plans"),
    ("RTTreatedPlan", "RTTreatedPlan_Modality", "Modality",
     "plans whose machine or technique cannot be mapped to an O3 modality stay empty"),
    ("RTTreatedPlan", "RTTreatedPlan_DoseDeliveryCategory", "Dose Delivery Category",
     "derived from billing, site and dose per fraction; brachy and radiopharmaceutical plans, unknown sites and doses outside the bands stay empty"),
    ("RTTreatedPlanDetailsXRT", "RTTreatedPlanDetailsXRT_Technique", "Technique",
     "plans whose technique cannot be mapped to an O3 value stay empty"),
    ("RTTreatedPlanDetailsXRT", "RTTreatedPlanDetailsXRT_DeliveryDevice", "Delivery Device",
     "machines missing from the delivery device map stay empty"),
    ("RTTreatedPlanDetailsXRT", "RTTreatedPlanDetailsXRT_Energy", "Energy",
     "the DWH holds no beam energy for some plans (O3 Energy is required in the raw schema)"),
    ("RTTreatedPlanDetailsBrachytherapy", "RTTreatedPlanDetailsBrachytherapy_Technique", "Technique",
     "plans whose technique cannot be mapped to an O3 value stay empty"),
    ("RTTreatedPlanDetailsBrachytherapy", "RTTreatedPlanDetailsBrachytherapy_DeliveryDevice", "Delivery Device",
     "brachytherapy devices in the DWH are applicators, which are not O3 delivery devices"),
    ("RTTreatedPlanDetailsBrachytherapy", "RTTreatedPlanDetailsBrachytherapy_Energy", "Energy",
     "the DWH holds no source energy for brachytherapy plans (O3 Energy is required in the raw schema)"),
]

STAT_KEYS = (
    "r1_rename", "r1_remove",
    "r2_ReferenceSystemForValues", "r2_StandardValuesUse",
    "r3_ReferenceSystemForValues", "r3_StandardValuesUse",
    "r4", "r4_filled", "r5", "r5_filled", "r6",
)

_ESCAPE = re.compile(r'\\\\|\\"|\\u[0-9a-f]{4}|[+<>&\']')


def encode(data) -> str:
    """Serialize like the AAPM export: indent=2, ASCII, uppercase hex, ``+<>&'"`` as ``\\u00XX``, CRLF.

    Parameters
    ----------
    data
        The JSON-compatible object to serialize.

    Returns
    -------
    str
        The text, with CRLF line endings.
    """
    def fix(m: re.Match) -> str:
        t = m.group(0)
        if t == "\\\\":
            return t
        if t == '\\"':
            return "\\u0022"
        if t.startswith("\\u"):
            return "\\u" + t[2:].upper()
        return f"\\u{ord(t):04X}"

    text = _ESCAPE.sub(fix, json.dumps(data, indent=2, ensure_ascii=True))
    return text.replace("\n", "\r\n")


def collapse(text: str) -> str:
    """Collapse runs of whitespace (including newlines) to one space and trim.

    Parameters
    ----------
    text : str
        The text to normalize.

    Returns
    -------
    str
        The normalized text.
    """
    return re.sub(r"\s+", " ", text).strip()


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _attributes(data: list[dict]):
    for ke in data:
        for attr in ke["list_attributes"]:
            yield ke, attr


def _label(ke: dict, attr: dict) -> str:
    return f"{ke['keyelementdetail']['StringCode']}.{attr['StringCode']}"


def _fillable(attr: dict, matched: set) -> bool:
    """Rules 4/5 guard: not matched by rule 2, and null or empty after rule 3."""
    return "ReferenceSystemForValues" not in matched and attr["ReferenceSystemForValues"] in (None, "")


def edit_relationships(data: list[dict], stats: Counter, log: list[str]) -> None:
    """Rule 1: apply the relationship edits in place; fail if an expected target is missing or duplicated.

    Each target is expected exactly once. A second match raises rather than being left unedited.

    Parameters
    ----------
    data : list[dict]
        The parsed schema, edited in place.
    stats : Counter
        Receives ``r1_rename`` and ``r1_remove`` counts.
    log : list[str]
        Receives one manifest line per edit.

    Raises
    ------
    ValueError
        If an edit target is not found, or is found more than once.
    """
    removals = set(RELATIONSHIP_REMOVALS)
    handled: set[tuple[str, str]] = set()
    for ke in data:
        for rel in list(ke["list_relationships"]):
            key = (rel["SubjectElement"], rel["PredicateElement"])
            if rel["RelationshipCategory"] != "ChildElement-Of":
                continue
            if key not in RELATIONSHIP_RENAMES and key not in removals:
                continue
            if key in handled:
                raise ValueError(f"duplicate relationship edit target: {key} (again in `{ke['KeyElementName']}`)")
            handled.add(key)
            if key in RELATIONSHIP_RENAMES:
                new = RELATIONSHIP_RENAMES[key]
                rel["PredicateElement"] = new
                stats["r1_rename"] += 1
                log.append(f"- renamed predicate `{key[1]}` to `{new}` for subject `{key[0]}` in `{ke['KeyElementName']}`")
            else:
                ke["list_relationships"].remove(rel)
                stats["r1_remove"] += 1
                log.append(f"- removed relationship `{key[0]}` -> `{key[1]}` from `{ke['KeyElementName']}`")
    missing = sorted((set(RELATIONSHIP_RENAMES) | removals) - handled)
    if missing:
        raise ValueError(f"expected relationship edit targets not found: {missing}")


def relax_nullability(data: list[dict], relaxations: list[tuple[str, str, str, str]], stats: Counter) -> None:
    """Rule 6: set ``AllowNullValues`` to ``"Yes"`` on each listed attribute, in place.

    Parameters
    ----------
    data : list[dict]
        The parsed schema, edited in place.
    relaxations : list[tuple[str, str, str, str]]
        ``(key element StringCode, attribute StringCode, ValueName, reason)`` entries.
    stats : Counter
        Receives the ``r6`` count.

    Raises
    ------
    ValueError
        If an entry matches no attribute, or more than one.
    """
    for element, code, name, _reason in relaxations:
        hits = [
            attr
            for ke, attr in _attributes(data)
            if ke["keyelementdetail"]["StringCode"] == element
            and attr["StringCode"] == code
            and attr["ValueName"] == name
        ]
        if len(hits) != 1:
            problem = "matches no attribute" if not hits else f"matches more than one attribute ({len(hits)})"
            raise ValueError(f"rule 6 entry ({element!r}, {code!r}, {name!r}) {problem}")
        hits[0]["AllowNullValues"] = "Yes"
        stats["r6"] += 1


def fix_schema(
    raw: list[dict],
    prior_raw: list[dict],
    prior_fixed: list[dict],
    relaxations: list[tuple[str, str, str, str]] | None = None,
) -> tuple[list[dict], dict]:
    """Apply edits 1-6 of the spec to a copy of the parsed raw schema.

    Parameters
    ----------
    raw : list[dict]
        The parsed new raw schema (not modified).
    prior_raw : list[dict]
        The parsed prior raw schema.
    prior_fixed : list[dict]
        The parsed prior ``_Fixed`` schema.
    relaxations : list[tuple[str, str, str, str]] | None
        Rule 6 entries; defaults to ``NULLABLE_RELAXATIONS``.

    Returns
    -------
    tuple[list[dict], dict]
        The edited schema and a report dict with ``stats`` (Counter), ``relationships``,
        ``guard_skips``, ``uncarried``, ``long_values`` and ``relaxations`` lists.
    """
    if relaxations is None:
        relaxations = NULLABLE_RELAXATIONS
    data = copy.deepcopy(raw)
    stats: Counter = Counter(dict.fromkeys(STAT_KEYS, 0))  # zero counts stay visible in the manifest
    rel_log: list[str] = []
    guard_skips: list[str] = []
    uncarried: list[str] = []
    long_values: list[str] = []

    edit_relationships(data, stats, rel_log)

    prior_raw_by_code = {
        (ke["keyelementdetail"]["NumericCode"], a["NumericCode"]): a for ke, a in _attributes(prior_raw)
    }
    prior_fixed_by_code = {
        (ke["keyelementdetail"]["NumericCode"], a["NumericCode"]): a for ke, a in _attributes(prior_fixed)
    }

    for ke, attr in _attributes(data):
        pair = (ke["keyelementdetail"]["NumericCode"], attr["NumericCode"])
        old_raw = prior_raw_by_code.get(pair)
        old_fixed = prior_fixed_by_code.get(pair)
        code_ok = old_raw is not None and old_raw["StringCode"] == attr["StringCode"]
        if old_raw is not None and not code_ok and any(old_raw[f] == attr[f] for f in TEXT_FIELDS):
            guard_skips.append(f"- `{_label(ke, attr)}` (2025: `{old_raw['StringCode']}`)")

        matched = set()
        for f in TEXT_FIELDS:
            if code_ok and old_fixed is not None and old_raw[f] == attr[f]:  # rule 2
                attr[f] = old_fixed[f]
                matched.add(f)
                stats["r2_" + f] += 1
            elif isinstance(attr[f], str):  # rule 3
                new = collapse(attr[f])
                new = "" if new in NONE_TEXT else new
                stats["r3_" + f] += new != attr[f]
                attr[f] = new

        values = attr["StandardValuesList"]
        removed = [v for v in values if v.startswith(REFERENCE_PREFIXES)]
        if removed:  # rule 4
            attr["StandardValuesList"] = [v for v in values if not v.startswith(REFERENCE_PREFIXES)]
            stats["r4"] += 1
            carried = None
            if _fillable(attr, matched):
                first = removed[0]
                text = collapse(first.split(":", 1)[1] if ":" in first else first)
                if text:
                    attr["ReferenceSystemForValues"] = text
                    carried = first
                    stats["r4_filled"] += 1
            uncarried += [f"- `{_label(ke, attr)}` rule 4: {json.dumps(v)}" for v in removed if v is not carried]

        values = attr["StandardValuesList"]
        placeholder = PLACEHOLDER.fullmatch(collapse(values[0])) if len(values) == 1 else None
        if placeholder:  # rule 5
            attr["StandardValuesList"] = []
            stats["r5"] += 1
            text = placeholder.group(1)
            if text not in NONE_TEXT and _fillable(attr, matched):  # a None-like placeholder is never reference text
                attr["ReferenceSystemForValues"] = text
                stats["r5_filled"] += 1
            else:
                uncarried.append(f"- `{_label(ke, attr)}` rule 5: {json.dumps(values[0])}")

        long_values += [
            f"- `{_label(ke, attr)}` {f}: {len(attr[f])} characters"
            for f in TEXT_FIELDS
            if isinstance(attr[f], str) and len(attr[f]) > LONG_VALUE
        ]

    relax_nullability(data, relaxations, stats)  # rule 6

    report = {
        "stats": stats,
        "relationships": rel_log,
        "guard_skips": guard_skips,
        "uncarried": uncarried,
        "long_values": long_values,
        "relaxations": list(relaxations),
    }
    return data, report


def build_manifest(inputs: list[tuple[str, str, str]], report: dict, expected: bool) -> str:
    """Render the deterministic manifest (no timestamps, basenames only).

    Parameters
    ----------
    inputs : list[tuple[str, str, str]]
        ``(role, basename, sha256)`` for each input file.
    report : dict
        The report returned by :func:`fix_schema`.
    expected : bool
        False when the raw file's SHA-256 is not ``EXPECTED_RAW_SHA256``.

    Returns
    -------
    str
        The manifest as Markdown with LF line endings.
    """
    stats = report["stats"]
    lines = ["# O3 schema fix manifest" + ("" if expected else " (unexpected input)"), ""]
    if not expected:
        lines += [f"The raw input's SHA-256 is not the expected `{EXPECTED_RAW_SHA256}`; it was processed anyway.", ""]
    lines += ["## Inputs", ""]
    lines += [f"- {role}: `{name}` SHA-256 `{sha}`" for role, name, sha in inputs]

    def section(title: str, body: list[str]) -> None:
        lines.extend(["", f"## {title}", ""] + (body or ["- none"]))

    section("Relationship edits (rule 1)", report["relationships"])
    section(
        "Nullability relaxations (rule 6)",
        [f"- `{ke}.{code}` ({name}): {reason}" for ke, code, name, reason in report["relaxations"]],
    )
    section("Counts per rule", [f"- {k}: {stats[k]}" for k in sorted(stats)])
    section("StringCode-guard skips (rule 2)", report["guard_skips"])
    section("Removed list entries not carried into ReferenceSystemForValues (rules 4/5)", report["uncarried"])
    section(f"Values over {LONG_VALUE} characters (hand review)", report["long_values"])
    return "\n".join(lines) + "\n"


def run(
    raw_path: Path,
    prior_raw_path: Path,
    prior_fixed_path: Path,
    out_path: Path,
    relaxations: list[tuple[str, str, str, str]] | None = None,
) -> None:
    """Read the inputs, verify the encoded output parses back, then write the fixed schema and its manifest.

    Parameters
    ----------
    raw_path : Path
        The new raw schema.
    prior_raw_path : Path
        The prior raw schema, source of rule 2 matches.
    prior_fixed_path : Path
        The prior ``_Fixed`` schema, source of rule 2 values.
    out_path : Path
        Output ``.json`` path; the manifest goes next to it with a ``.md`` suffix.
    relaxations : list[tuple[str, str, str, str]] | None
        Rule 6 entries; defaults to ``NULLABLE_RELAXATIONS``.
    """
    if out_path.suffix != ".json":
        raise ValueError("--out must end in .json")
    raw_bytes = raw_path.read_bytes()
    raw_text = raw_bytes.decode("utf-8")
    raw = json.loads(raw_text)
    if encode(raw) != raw_text:
        raise AssertionError("encoder does not reproduce the raw file byte for byte")
    prior_raw_bytes = prior_raw_path.read_bytes()
    prior_fixed_bytes = prior_fixed_path.read_bytes()
    prior_raw = json.loads(prior_raw_bytes.decode("utf-8-sig"))
    prior_fixed = json.loads(prior_fixed_bytes.decode("utf-8-sig"))

    fixed, report = fix_schema(raw, prior_raw, prior_fixed, relaxations)
    out_text = encode(fixed)
    # Verify before writing, so a failed check never leaves a bad output file behind.
    if json.loads(out_text) != fixed:
        raise AssertionError("output does not parse back to the edited data")
    # newline="" keeps CRLF as is.
    out_path.write_text(out_text, encoding="utf-8", newline="")
    if out_path.read_bytes().decode("utf-8") != out_text:  # catch a short or altered write
        out_path.unlink()
        raise AssertionError("written output does not match the encoded text")

    sha = _sha256(raw_bytes)
    inputs = [
        ("raw", raw_path.name, sha),
        ("prior raw", prior_raw_path.name, _sha256(prior_raw_bytes)),
        ("prior fixed", prior_fixed_path.name, _sha256(prior_fixed_bytes)),
    ]
    manifest = build_manifest(inputs, report, sha == EXPECTED_RAW_SHA256)
    out_path.with_suffix(".md").write_text(manifest, encoding="utf-8", newline="")


def main(argv: list[str] | None = None) -> int:
    """Command-line entry point.

    Parameters
    ----------
    argv : list[str] | None
        Arguments; defaults to ``sys.argv[1:]``.

    Returns
    -------
    int
        Process exit code (0 on success).
    """
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    for name in ("raw", "prior-raw", "prior-fixed", "out"):
        ap.add_argument("--" + name, type=Path, required=True)
    a = ap.parse_args(argv)
    run(a.raw, a.prior_raw, a.prior_fixed, a.out)
    return 0


if __name__ == "__main__":
    sys.exit(main())
