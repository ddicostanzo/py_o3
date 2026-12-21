"""Tests for tools/fix_o3_schema.py: synthetic rule tests plus the committed 2026 schema files (AC1-AC4)."""
import hashlib
import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path

import pytest

from base import o3_standard_value

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "tools" / "fix_o3_schema.py"
RES = ROOT / "src" / "Resources"
RAW = RES / "O3_20261106.json"
FIXED = RES / "O3_20261106_Fixed.json"
MANIFEST = RES / "O3_20261106_Fixed.md"
PRIOR_RAW = RES / "O3_20250128.json"
PRIOR_FIXED = RES / "O3_20250128_Fixed.json"
UPLOAD_SHA256 = "bafaadd982df07f76fc5085165b328b5ebaaf2c490eb5cd76f364c3ba7f75433"

sys.path.insert(0, str(ROOT / "tools"))
import fix_o3_schema as fx  # noqa: E402

# --- synthetic data ---------------------------------------------------------------------------------------------


def _attr(num, code, **kw):
    a = {
        "ValueName": code, "ValueType": "Attribute", "StringCode": code, "NumericCode": num,
        "ReferenceSystemForValues": None, "StandardValuesUse": None, "StandardValuesList": [],
    }
    a.update(kw)
    return a


def _ke(num, code, attrs=(), rels=()):
    return {
        "KeyElementName": code,
        "keyelementdetail": {"NumericCode": num, "StringCode": code},
        "list_attributes": list(attrs),
        "list_longitudinalattributes": [],
        "list_relationships": list(rels),
    }


def _rel(subject, predicate):
    return {"SubjectElement": subject, "RelationshipCategory": "ChildElement-Of",
            "PredicateElement": predicate, "Cardinality": "One to One"}


def _schema(attrs, with_rels=True):
    """One key element ``K`` holding ``attrs``, plus a key element carrying the three rule 1 targets."""
    rels = [_rel("DiagStagingLung", "DiagnosisAndStaging"), _rel("DiagStagingBreast", "DiagnosisAndStaging"),
            _rel("O3Measurement", "An O3 Key Element")] if with_rels else []
    return [_ke("K0", "K", attrs), _ke("R0", "R", rels=rels)]


def _fix(new_attrs, old_raw_attrs=(), old_fixed_attrs=(), relaxations=()):
    """Run fix_schema on synthetic data; rule 6 gets an empty list unless a test passes one."""
    return fx.fix_schema(_schema(new_attrs), _schema(old_raw_attrs, False), _schema(old_fixed_attrs, False),
                         relaxations=relaxations)


def _attrs(data):
    return {a["StringCode"]: a for a in data[0]["list_attributes"]}


# --- encoder, rule 1 --------------------------------------------------------------------------------------------


def test_encode_escapes_and_crlf():
    data = [{"k": 'a+b<c>&\'"\\', "u": "café\n"}]
    text = fx.encode(data)
    assert "\\u002B" in text and "\\u0022" in text and "\\u00E9" in text and "\\\\" in text
    assert "+" not in text and "\r\n" in text and "\n" not in text.replace("\r\n", "")
    assert json.loads(text) == data


def test_rule1_edits_relationships():
    data, report = _fix([])
    rels = data[1]["list_relationships"]
    assert [r["PredicateElement"] for r in rels] == ["DiagStaging", "DiagStaging"]
    assert report["stats"]["r1_rename"] == 2 and report["stats"]["r1_remove"] == 1


def test_rule1_missing_target_fails():
    with pytest.raises(ValueError, match="not found"):
        fx.fix_schema(_schema([], with_rels=False), _schema([], False), _schema([], False), relaxations=())


@pytest.mark.parametrize("dup", [("DiagStagingLung", "DiagnosisAndStaging"), ("O3Measurement", "An O3 Key Element")])
def test_rule1_duplicate_target_fails(dup):
    raw = _schema([])
    raw[0]["list_relationships"].append(_rel(*dup))  # a second copy, in another key element
    with pytest.raises(ValueError, match="duplicate"):
        fx.fix_schema(raw, _schema([], False), _schema([], False), relaxations=())


# --- rule 2 -----------------------------------------------------------------------------------------------------


def test_rule2_copies_prior_fixed_when_codes_and_raw_value_match():
    new = [_attr("N1", "A", ReferenceSystemForValues="  raw   text ", StandardValuesUse="None")]
    old_raw = [_attr("N1", "A", ReferenceSystemForValues="  raw   text ", StandardValuesUse="None")]
    old_fixed = [_attr("N1", "A", ReferenceSystemForValues="prior fixed", StandardValuesUse="kept by 2025")]
    data, report = _fix(new, old_raw, old_fixed)
    assert _attrs(data)["A"]["ReferenceSystemForValues"] == "prior fixed"
    assert _attrs(data)["A"]["StandardValuesUse"] == "kept by 2025"  # rule 3 would have made it ""
    assert report["stats"]["r2_ReferenceSystemForValues"] == 1 and report["stats"]["r2_StandardValuesUse"] == 1


def test_rule2_requires_equal_raw_value():
    new = [_attr("N1", "A", ReferenceSystemForValues="new   text")]
    old_raw = [_attr("N1", "A", ReferenceSystemForValues="old text")]
    old_fixed = [_attr("N1", "A", ReferenceSystemForValues="prior fixed")]
    data, _ = _fix(new, old_raw, old_fixed)
    assert _attrs(data)["A"]["ReferenceSystemForValues"] == "new text"  # rule 3 only


def test_rule2_key_element_numeric_code_must_match():
    new = [_attr("N1", "A", ReferenceSystemForValues="same")]
    old_raw = [_attr("N1", "A", ReferenceSystemForValues="same")]
    old_fixed = [_attr("N1", "A", ReferenceSystemForValues="prior fixed")]
    old_raw_schema = _schema(old_raw, False)
    old_raw_schema[0]["keyelementdetail"]["NumericCode"] = "OTHER"
    old_fixed_schema = _schema(old_fixed, False)
    old_fixed_schema[0]["keyelementdetail"]["NumericCode"] = "OTHER"
    data, _ = fx.fix_schema(_schema(new), old_raw_schema, old_fixed_schema, relaxations=())
    assert _attrs(data)["A"]["ReferenceSystemForValues"] == "same"


def test_rule2_finds_prior_fixed_by_numeric_code_even_when_its_stringcode_was_renamed():
    new = [_attr("N1", "A", ReferenceSystemForValues="same")]
    old_raw = [_attr("N1", "A", ReferenceSystemForValues="same")]
    old_fixed = [_attr("N1", "A_RENAMED_IN_2025", ReferenceSystemForValues="prior fixed")]
    data, _ = _fix(new, old_raw, old_fixed)
    assert _attrs(data)["A"]["ReferenceSystemForValues"] == "prior fixed"


def test_rule2_stringcode_mismatch_is_skipped_and_listed():
    new = [_attr("N1", "NewCode", ReferenceSystemForValues="same")]
    old_raw = [_attr("N1", "OldCode", ReferenceSystemForValues="same")]
    old_fixed = [_attr("N1", "OldCode", ReferenceSystemForValues="prior fixed")]
    data, report = _fix(new, old_raw, old_fixed)
    assert _attrs(data)["NewCode"]["ReferenceSystemForValues"] == "same"
    assert report["stats"]["r2_ReferenceSystemForValues"] == 0
    assert report["guard_skips"] == ["- `K.NewCode` (2025: `OldCode`)"]
    manifest = fx.build_manifest([("raw", "x.json", "0" * 64)], report, True)
    assert "`K.NewCode` (2025: `OldCode`)" in manifest


# --- rule 3 -----------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("raw_value", ["None", "None specified", "None Specified", "  None \n"])
def test_rule3_none_text_becomes_empty(raw_value):
    data, _ = _fix([_attr("N1", "A", ReferenceSystemForValues=raw_value, StandardValuesUse=raw_value)])
    assert _attrs(data)["A"]["ReferenceSystemForValues"] == ""
    assert _attrs(data)["A"]["StandardValuesUse"] == ""


def test_rule3_collapses_whitespace_and_keeps_null():
    data, _ = _fix([_attr("N1", "A", ReferenceSystemForValues=" one\r\n  two\tthree ", StandardValuesUse=None)])
    assert _attrs(data)["A"]["ReferenceSystemForValues"] == "one two three"
    assert _attrs(data)["A"]["StandardValuesUse"] is None


# --- rules 4 and 5 ----------------------------------------------------------------------------------------------


def test_rule4_removes_entries_and_fills_reference_system():
    values = ["Yes {O3_1_1}", "Reference Systems for Values: ICD-10  https://x.example {O3_1_2}", "Reference System: other"]
    data, report = _fix([_attr("N1", "A", StandardValuesList=values)])
    a = _attrs(data)["A"]
    assert a["StandardValuesList"] == ["Yes {O3_1_1}"]
    assert a["ReferenceSystemForValues"] == "ICD-10 https://x.example {O3_1_2}"
    assert report["stats"]["r4"] == 1 and report["stats"]["r4_filled"] == 1
    assert [u for u in report["uncarried"] if "rule 4" in u] == ['- `K.A` rule 4: "Reference System: other"']


def test_rule4_without_colon_strips_nothing():
    data, _ = _fix([_attr("N1", "A", StandardValuesList=["Current ICD standard value set e.g. ICD10 {O3_1_1}"])])
    assert _attrs(data)["A"]["ReferenceSystemForValues"] == "Current ICD standard value set e.g. ICD10 {O3_1_1}"


def test_rule4_does_not_overwrite_a_non_empty_value():
    data, report = _fix([_attr("N1", "A", ReferenceSystemForValues="keep",
                               StandardValuesList=["Reference System: ICD-10"])])
    assert _attrs(data)["A"]["ReferenceSystemForValues"] == "keep"
    assert len(report["uncarried"]) == 1


def test_rule4_and_5_do_not_overwrite_a_rule2_match_even_when_empty():
    new = [_attr("N1", "A", ReferenceSystemForValues="None specified", StandardValuesList=["Boolean {O3_1_1}"]),
           _attr("N2", "B", ReferenceSystemForValues=None, StandardValuesList=["Reference System: ICD-10"])]
    old_raw = [_attr("N1", "A", ReferenceSystemForValues="None specified"),
               _attr("N2", "B", ReferenceSystemForValues=None)]
    old_fixed = [_attr("N1", "A", ReferenceSystemForValues=""), _attr("N2", "B", ReferenceSystemForValues="")]
    data, report = _fix(new, old_raw, old_fixed)
    attrs = _attrs(data)
    assert attrs["A"]["ReferenceSystemForValues"] == "" and attrs["B"]["ReferenceSystemForValues"] == ""
    assert attrs["A"]["StandardValuesList"] == [] and attrs["B"]["StandardValuesList"] == []
    assert report["stats"]["r4_filled"] == 0 and report["stats"]["r5_filled"] == 0
    assert len(report["uncarried"]) == 2


@pytest.mark.parametrize("entry, expected", [
    ("TG263 {O3_1_1}", "TG263"), ("Boolean", "Boolean"), ("Boolean {O3_1_1}", "Boolean")])
def test_rule5_copies_placeholder_without_suffix(entry, expected):
    data, report = _fix([_attr("N1", "A", ReferenceSystemForValues="None specified", StandardValuesList=[entry])])
    a = _attrs(data)["A"]
    assert a["StandardValuesList"] == [] and a["ReferenceSystemForValues"] == expected
    assert report["stats"]["r5"] == 1 and report["stats"]["r5_filled"] == 1


@pytest.mark.parametrize("entry", ["None specified {O3_1_1}", "None {O3_1_1}", "None"])
def test_rule5_empties_but_never_copies_none_placeholders(entry):
    data, report = _fix([_attr("N1", "A", StandardValuesList=[entry])])
    a = _attrs(data)["A"]
    assert a["StandardValuesList"] == [] and a["ReferenceSystemForValues"] is None
    assert report["uncarried"] == [f'- `K.A` rule 5: "{entry}"']


def test_rule5_keeps_a_genuine_value_that_starts_with_none():
    data, report = _fix([_attr("N1", "A", StandardValuesList=["None of the above"])])
    a = _attrs(data)["A"]
    assert a["StandardValuesList"] == ["None of the above"] and a["ReferenceSystemForValues"] is None
    assert report["stats"]["r5"] == 0 and report["uncarried"] == []


def test_rule5_leaves_longer_lists_alone():
    values = ["TG263 {O3_1_1}", "Other {O3_1_2}"]
    data, _ = _fix([_attr("N1", "A", StandardValuesList=values)])
    assert _attrs(data)["A"]["StandardValuesList"] == values


# --- rule 6 -----------------------------------------------------------------------------------------------------

_SPEC_RELAXED = {
    "Patient": ["DateOfBirth", "YearOfBirth", "AgeAtDeath", "SexAtBirth"],
    "PatientInformation": ["VitalStatus"],
    "RTCourse": ["Facility", "FacilityPostalCode", "InvolvesReIrradiation"],
    "RTPhase": ["Technique", "Modality"],
    "RTTreatedPlan": ["NFractionsIntended", "AdaptationOrRevision", "ReasonForAdaptationOrRevision", "Modality",
                      "DoseDeliveryCategory"],
    "RTTreatedPlanDetailsXRT": ["Technique", "DeliveryDevice", "Energy"],
    "RTTreatedPlanDetailsBrachytherapy": ["Technique", "DeliveryDevice", "Energy"],
}


def _entry_codes():
    return {(e[0], e[1]) for e in fx.NULLABLE_RELAXATIONS}


def test_rule6_list_matches_spec_6_1():
    assert len(fx.NULLABLE_RELAXATIONS) == 21
    assert _entry_codes() == {(ke, f"{ke}_{a}") for ke, attrs in _SPEC_RELAXED.items() for a in attrs}
    assert all(len(e) == 4 and all(isinstance(x, str) and x for x in e) for e in fx.NULLABLE_RELAXATIONS)
    assert "r6" in fx.STAT_KEYS


def _nullable_schema():
    attrs = [_attr("N1", "K_A", ValueName="Alpha", AllowNullValues="No"),
             _attr("N2", "K_B", ValueName="Beta", AllowNullValues="No")]
    return _schema(attrs)


def test_rule6_sets_listed_entry_to_yes_and_leaves_others():
    data, report = fx.fix_schema(_nullable_schema(), _schema([], False), _schema([], False),
                                 relaxations=[("K", "K_A", "Alpha", "synthetic reason")])
    attrs = _attrs(data)
    assert attrs["K_A"]["AllowNullValues"] == "Yes" and attrs["K_B"]["AllowNullValues"] == "No"
    assert report["stats"]["r6"] == 1
    assert report["relaxations"] == [("K", "K_A", "Alpha", "synthetic reason")]


def test_rule6_does_not_modify_the_input():
    raw = _nullable_schema()
    fx.fix_schema(raw, _schema([], False), _schema([], False), relaxations=[("K", "K_A", "Alpha", "r")])
    assert raw[0]["list_attributes"][0]["AllowNullValues"] == "No"


@pytest.mark.parametrize("entry", [("K", "K_Missing", "Alpha", "r"), ("K", "K_A", "Wrong name", "r"),
                                   ("Other", "K_A", "Alpha", "r")])
def test_rule6_entry_matching_nothing_fails_naming_the_entry(entry):
    with pytest.raises(ValueError, match="rule 6") as exc:
        fx.fix_schema(_nullable_schema(), _schema([], False), _schema([], False), relaxations=[entry])
    assert entry[1] in str(exc.value) and entry[0] in str(exc.value)


def test_rule6_entry_matching_more_than_one_fails_naming_the_entry():
    raw = _schema([_attr("N1", "K_A", ValueName="Alpha", AllowNullValues="No"),
                   _attr("N2", "K_A", ValueName="Alpha", AllowNullValues="No")])
    with pytest.raises(ValueError, match="rule 6") as exc:
        fx.fix_schema(raw, _schema([], False), _schema([], False), relaxations=[("K", "K_A", "Alpha", "r")])
    assert "K_A" in str(exc.value) and "more than one" in str(exc.value)


def test_rule6_manifest_lists_each_relaxation_with_its_reason():
    _, report = fx.fix_schema(_nullable_schema(), _schema([], False), _schema([], False),
                              relaxations=[("K", "K_A", "Alpha", "SYNTHETIC reason text")])
    manifest = fx.build_manifest([("raw", "x.json", "0" * 64)], report, True)
    assert "## Nullability relaxations (rule 6)" in manifest
    assert "- `K.K_A` (Alpha): SYNTHETIC reason text" in manifest
    assert "- r6: 1" in manifest


def test_rule6_real_manifest_lists_all_21_with_reasons():
    text = MANIFEST.read_text(encoding="utf-8")
    assert "- r6: 21" in text
    body = text.split("## Nullability relaxations (rule 6)")[1].split("\n## ")[0]
    lines = [ln for ln in body.splitlines() if ln.startswith("- ")]
    assert len(lines) == 21
    for ke, code, name, reason in fx.NULLABLE_RELAXATIONS:
        assert f"- `{ke}.{code}` ({name}): {reason}" in lines


# --- run(): unexpected input, determinism, verification ---------------------------------------------------------


def _write_inputs(tmp: Path):
    raw = _schema([_attr("N1", "A", ReferenceSystemForValues="None")])
    (tmp / "raw.json").write_text(fx.encode(raw), encoding="utf-8", newline="")
    (tmp / "prior_raw.json").write_text(fx.encode(_schema([], False)), encoding="utf-8", newline="")
    (tmp / "prior_fixed.json").write_text(fx.encode(_schema([], False)), encoding="utf-8", newline="")
    return raw


def test_unexpected_input_is_processed_and_flagged(tmp_path):
    _write_inputs(tmp_path)
    out = tmp_path / "out" / "Fixed.json"
    out.parent.mkdir()
    fx.run(tmp_path / "raw.json", tmp_path / "prior_raw.json", tmp_path / "prior_fixed.json", out, relaxations=())
    manifest = out.with_suffix(".md").read_text(encoding="utf-8")
    assert manifest.splitlines()[0] == "# O3 schema fix manifest (unexpected input)"
    assert str(tmp_path) not in manifest and "raw.json" in manifest
    fixed = json.loads(out.read_bytes().decode("utf-8"))
    assert fixed[0]["list_attributes"][0]["ReferenceSystemForValues"] == ""
    # deterministic
    first = (out.read_bytes(), out.with_suffix(".md").read_bytes())
    fx.run(tmp_path / "raw.json", tmp_path / "prior_raw.json", tmp_path / "prior_fixed.json", out, relaxations=())
    assert first == (out.read_bytes(), out.with_suffix(".md").read_bytes())


def test_expected_input_header_has_no_flag():
    report = _fix([])[1]
    assert fx.build_manifest([("raw", "x.json", UPLOAD_SHA256)], report, True).splitlines()[0] == "# O3 schema fix manifest"


def test_run_rejects_raw_the_encoder_cannot_reproduce(tmp_path):
    _write_inputs(tmp_path)
    text = (tmp_path / "raw.json").read_bytes().decode("utf-8").replace("\r\n", "\n")
    (tmp_path / "raw.json").write_text(text, encoding="utf-8", newline="")
    with pytest.raises(AssertionError, match="byte for byte"):
        fx.run(tmp_path / "raw.json", tmp_path / "prior_raw.json", tmp_path / "prior_fixed.json", tmp_path / "o.json",
               relaxations=())


def test_run_reparse_check_fails_when_output_differs(tmp_path, monkeypatch):
    _write_inputs(tmp_path)
    real, calls = fx.encode, []

    def fake(data):  # the first call is the raw round-trip check; the second is the output
        calls.append(1)
        return real(data) if len(calls) == 1 else "[]"

    monkeypatch.setattr(fx, "encode", fake)
    with pytest.raises(AssertionError, match="parse back"):
        fx.run(tmp_path / "raw.json", tmp_path / "prior_raw.json", tmp_path / "prior_fixed.json", tmp_path / "o.json",
               relaxations=())
    assert not (tmp_path / "o.json").exists() and not (tmp_path / "o.md").exists()


def test_run_removes_output_when_the_written_file_differs(tmp_path, monkeypatch):
    _write_inputs(tmp_path)
    real_write = Path.write_text

    def short_write(self, text, *args, **kwargs):  # simulate a truncated write
        return real_write(self, text[:-1], *args, **kwargs)

    monkeypatch.setattr(Path, "write_text", short_write)
    with pytest.raises(AssertionError, match="written output"):
        fx.run(tmp_path / "raw.json", tmp_path / "prior_raw.json", tmp_path / "prior_fixed.json", tmp_path / "o.json",
               relaxations=())
    assert not (tmp_path / "o.json").exists() and not (tmp_path / "o.md").exists()


def test_out_must_be_json(tmp_path):
    with pytest.raises(ValueError):
        fx.run(tmp_path / "a", tmp_path / "b", tmp_path / "c", tmp_path / "out.txt")


# --- real files: AC1-AC4 ----------------------------------------------------------------------------------------


def _load(path):
    return json.loads(path.read_bytes().decode("utf-8-sig"))


def test_ac1_raw_is_the_upload_and_its_hash_is_in_the_manifest():
    assert hashlib.sha256(RAW.read_bytes()).hexdigest() == UPLOAD_SHA256
    assert fx.EXPECTED_RAW_SHA256 == UPLOAD_SHA256
    assert UPLOAD_SHA256 in MANIFEST.read_text(encoding="utf-8")


def test_ac2_script_regenerates_committed_files_byte_for_byte():
    assert SCRIPT.is_file(), "tools/fix_o3_schema.py is missing"
    with tempfile.TemporaryDirectory() as tmp:
        out = Path(tmp) / "O3_20261106_Fixed.json"
        subprocess.run(
            [sys.executable, "-I", str(SCRIPT), "--raw", str(RAW), "--prior-raw", str(PRIOR_RAW),
             "--prior-fixed", str(PRIOR_FIXED), "--out", str(out)],
            check=True, capture_output=True, text=True,
        )
        assert out.read_bytes() == FIXED.read_bytes()
        assert out.with_suffix(".md").read_bytes() == MANIFEST.read_bytes()
    assert not MANIFEST.read_text(encoding="utf-8").startswith("# O3 schema fix manifest (unexpected input)")
    assert str(ROOT) not in MANIFEST.read_text(encoding="utf-8")


def _is_removable(entry):
    return entry.startswith(fx.REFERENCE_PREFIXES) or fx.PLACEHOLDER.fullmatch(fx.collapse(entry)) is not None


def test_ac3_raw_and_fixed_differ_only_where_allowed():
    raw, fixed = _load(RAW), _load(FIXED)
    assert len(raw) == len(fixed)
    removed = 0
    rule6 = _entry_codes()
    rule6_seen: set = set()
    for rk, fk in zip(raw, fixed, strict=True):
        assert rk.keys() == fk.keys()
        for key in rk:
            if key not in ("list_attributes", "list_relationships"):
                assert rk[key] == fk[key], key
        expected_rels = []
        for r in rk["list_relationships"]:
            if r["PredicateElement"] == "An O3 Key Element" and r["SubjectElement"] == "O3Measurement":
                continue
            if r["PredicateElement"] == "DiagnosisAndStaging" and r["SubjectElement"] in (
                    "DiagStagingLung", "DiagStagingBreast"):
                r = {**r, "PredicateElement": "DiagStaging"}
            expected_rels.append(r)
        assert expected_rels == fk["list_relationships"]
        assert len(rk["list_attributes"]) == len(fk["list_attributes"])
        for ra, fa in zip(rk["list_attributes"], fk["list_attributes"], strict=True):
            assert ra.keys() == fa.keys()
            relaxed = (rk["keyelementdetail"]["StringCode"], ra["StringCode"]) in rule6
            changed_null = ra["AllowNullValues"] != fa["AllowNullValues"]
            assert changed_null == relaxed, ra["StringCode"]  # AllowNullValues differs only on the rule-6 list
            if relaxed:
                assert fa["AllowNullValues"] == "Yes"
                rule6_seen.add((rk["keyelementdetail"]["StringCode"], ra["StringCode"]))
            for key in ra:
                if key not in ("ReferenceSystemForValues", "StandardValuesUse", "StandardValuesList",
                               "AllowNullValues"):
                    assert ra[key] == fa[key], key
            gone, kept = [], iter(fa["StandardValuesList"])
            want = next(kept, None)
            for entry in ra["StandardValuesList"]:  # fixed list must be an in-order subsequence of raw
                if entry == want:
                    want = next(kept, None)
                else:
                    gone.append(entry)
            assert want is None, "fixed list is not a subsequence of the raw list"
            assert all(_is_removable(v) for v in gone)
            removed += len(gone)
    assert removed > 0
    assert rule6_seen == rule6 and len(rule6_seen) == 21


def test_ac4_standard_value_names_survive_and_encoding_is_kept():
    from api.data_model import O3DataModel

    raw_model, fixed_model = O3DataModel(str(RAW)), O3DataModel(str(FIXED))
    raw_json, fixed_json = _load(RAW), _load(FIXED)
    checked = 0
    for ke_raw, ke_fixed, rj, fj in zip(raw_model.key_elements.values(), fixed_model.key_elements.values(),
                                        raw_json, fixed_json, strict=True):
        for a_raw, a_fixed, ra, fa in zip(ke_raw.list_attributes, ke_fixed.list_attributes,
                                          rj["list_attributes"], fj["list_attributes"], strict=True):
            kept = set(fa["StandardValuesList"])
            expected = [str(sv) for sv, entry in zip(a_raw.standard_values_list, ra["StandardValuesList"], strict=True)
                        if entry in kept]
            assert [str(sv) for sv in a_fixed.standard_values_list] == expected, a_raw.string_code
            checked += len(expected)
    assert checked > 0
    raw_bytes, fixed_bytes = RAW.read_bytes(), FIXED.read_bytes()
    assert fixed_bytes.count(b"\\u002B") == raw_bytes.count(b"\\u002B") == 178
    assert fixed_bytes.count(b"\r\n") == fixed_bytes.count(b"\n") > 0
    assert re.search(rb"[+<>&']", fixed_bytes) is None


def test_fix_tool_prefixes_equal_the_shared_placeholder_markers():
    """tools/fix_o3_schema.py is standalone (it does not import src), so a test ties its wording to the library's."""
    assert fx.REFERENCE_PREFIXES == o3_standard_value._PLACEHOLDER_MARKERS
