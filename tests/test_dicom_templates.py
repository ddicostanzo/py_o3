"""Tests for the DVHMetrics template loader and matcher (src/dicom_ingest/templates.py).

Ports ShippedTemplatesTests.cs and the matching-semantics cases of RegexRuleTests.cs (see
docs/plans/dicom-dvh-ingest/reference/). Structure IDs here are the fixture's generic names.
"""
import hashlib
import json
import logging
import re

import pytest

from dicom_ingest import templates as T
from dicom_ingest.templates import (
    TEMPLATE_DIR,
    Group,
    Rule,
    TemplateError,
    load_shipped_template,
    load_template,
    parse_template,
    resolve_groups,
    shipped_template_names,
)
from dvh_core.metrics import parse_metric

TARGET_METRICS = (
    "D0.03cc[cGy]", "DMean[cGy]", "D100%[cGy]", "DMedian[cGy]", "D99%[cGy]",
    "D98%[cGy]", "D95%[cGy]", "D90%[cGy]", "D80%[cGy]", "D50%[cGy]",
)
EXPECTED_TEMPLATES = [
    "Default", "Thorax", "Head and Neck", "Pelvis - Prostate", "Pelvis - Gyn", "Pelvis - Rectum and Anus",
    "Breast", "CNS - Brain", "Abdomen", "SBRT - Lung", "SBRT - Spine", "SBRT - Liver", "SBRT - Pancreas",
    "SBRT - Prostate", "SBRT - Kidney and Adrenal", "SRS - Brain",
]
GLOBAL_EXCLUDE_NAMES = ["start", "opt", "tokens", "prv", "target", "plus", "minus"]
SLOW_PATTERN = "(?:a|aa)+c"  # catastrophic backtracking against a long run of 'a' with no 'c'
SLOW_ID = "a" * 60 + "b"


@pytest.fixture(autouse=True)
def _fresh_cache():
    T.reset_cache()
    yield
    T.reset_cache()


# --------------------------------------------------------------------------- vendored files


def test_sha256_of_every_vendored_file_matches_source_md():
    source = (TEMPLATE_DIR / "SOURCE.md").read_text(encoding="utf-8")
    listed = dict(re.findall(r"^\| `([^`]+)` \| `([0-9a-f]{64})` \|$", source, flags=re.MULTILINE))
    assert listed, "SOURCE.md lists no files"
    on_disk = {p.name for p in TEMPLATE_DIR.iterdir() if p.is_file() and p.name != "SOURCE.md"}
    assert on_disk == set(listed)
    for name, digest in listed.items():
        assert hashlib.sha256((TEMPLATE_DIR / name).read_bytes()).hexdigest() == digest, name
    assert re.search(r"Templates\.tar SHA-256: `[0-9a-f]{64}`", source)


def test_expected_templates_are_shipped():
    assert shipped_template_names() == sorted(EXPECTED_TEMPLATES)


# --------------------------------------------------------------------------- shipped templates


@pytest.fixture(scope="module")
def all_templates():
    return {name: load_shipped_template(name) for name in shipped_template_names()}


@pytest.mark.parametrize("name", EXPECTED_TEMPLATES)
def test_template_parses_and_targets_are_the_ten_target_metrics(name):
    template = load_shipped_template(name)
    assert set(template.targets) == {"PTV", "CTV", "GTV"}
    for rx_type in ("PTV", "CTV", "GTV"):
        assert template.target_objectives(rx_type) == TARGET_METRICS
    assert template.structures == {}


@pytest.mark.parametrize("name", EXPECTED_TEMPLATES)
def test_every_rule_is_regex_and_compiles_after_rewrite(name):
    for group in load_shipped_template(name).groups:
        assert any(r.type == "Include" for r in group.rules), group.name
        for rule in group.rules:
            assert rule.mode == "Regex" and rule.active
            assert T.validate_regex(rule.text) is None, (group.name, rule.text)
            assert "\\z" not in T.rewrite_pattern(rule.text.strip())
        assert group.members == () and group.priority == () and group.objectives


def test_default_holds_only_targets():
    default = load_shipped_template("Default")
    assert default.groups == () and default.structures == {}


def test_shipped_name_lookup_ignores_case_and_rejects_unknown():
    assert load_shipped_template("  thorax ").name == "Thorax"
    with pytest.raises(TemplateError):
        load_shipped_template("Nope")


# --------------------------------------------------------------------------- loader


def _doc(**overrides):
    doc = {"version": 1, "groups": [], "structures": [], "targets": {}}
    doc.update(overrides)
    return doc


def _group(name="G", rules=(), **extra):
    return {"name": name, "rules": list(rules), **extra}


def _rule(text="a", type_="Include", mode="Regex"):
    return {"type": type_, "mode": mode, "text": text}


def test_load_template_reads_utf8_bom(tmp_path):
    path = tmp_path / "Bom.json"
    path.write_bytes(b"\xef\xbb\xbf" + json.dumps(_doc(groups=[_group("Café")])).encode("utf-8"))
    template = load_template(path)
    assert template.name == "Bom" and template.groups[0].name == "Café"


@pytest.mark.parametrize("version", [None, 0, 2, "1", True, 1.0])
def test_version_other_than_1_is_rejected(version):
    doc = _doc()
    if version is None:
        del doc["version"]
    else:
        doc["version"] = version
    with pytest.raises(TemplateError):
        parse_template("X", doc)


@pytest.mark.parametrize("bad", [_rule(type_="Maybe"), _rule(mode="Fuzzy"), _rule(type_=None), _rule(mode=None)])
def test_unknown_rule_type_or_mode_is_rejected(bad):
    with pytest.raises(TemplateError):
        parse_template("X", _doc(groups=[_group(rules=[bad])]))


def test_duplicate_group_names_trimmed_case_insensitive_are_rejected():
    with pytest.raises(TemplateError):
        parse_template("X", _doc(groups=[_group("Rectum"), _group(" rectum ")]))


def test_invalid_regex_rule_is_rejected_naming_group_and_pattern():
    with pytest.raises(TemplateError, match=r'"Lungs".*lung_\[lr'):
        parse_template("X", _doc(groups=[_group("Lungs", [_rule("lung_[lr")])]))


def test_blank_regex_text_is_an_inactive_rule_not_an_error():
    group = parse_template("X", _doc(groups=[_group(rules=[_rule("  "), _rule(None)])])).groups[0]
    assert [r.active for r in group.rules] == [False, False]


def test_texts_are_trimmed_and_blank_or_null_ids_dropped():
    raw = _group(
        " Heart ",
        [_rule("  heart  ", mode=" regex "), _rule("x", type_="include", mode="exact")],
        members=[" A ", "", "  ", None, "B"],
        priority=["  P ", None],
        objectives=[" D95%[cGy] ", "", None],
    )
    template = parse_template(
        "X",
        _doc(groups=[raw], structures=[{"id": " S ", "objectives": [" V1cGy[%] ", None]}, {"id": " "}],
             targets={"PTV": [" DMean[cGy] ", ""]}),
    )
    group = template.groups[0]
    assert group.name == "Heart"
    assert [(r.type, r.mode, r.text) for r in group.rules] == [("Include", "Regex", "heart"), ("Include", "Exact", "x")]
    assert group.members == ("A", "B") and group.priority == ("P",) and group.objectives == ("D95%[cGy]",)
    assert template.structures == {"S": ("V1cGy[%]",)}
    assert template.target_objectives("PTV") == ("DMean[cGy]",) and template.target_objectives("XTV") == ()


def test_unreadable_or_non_json_file_is_a_template_error(tmp_path):
    bad = tmp_path / "Bad.json"
    bad.write_text("{not json", encoding="utf-8")
    with pytest.raises(TemplateError):
        load_template(bad)
    with pytest.raises(TemplateError):
        load_template(tmp_path / "Missing.json")


# --------------------------------------------------------------------------- one rule


def _regex(text, type_="Include"):
    return Rule(type_, "Regex", text)


@pytest.mark.parametrize(
    "structure_id, pattern, expected",
    [
        ("Lung_L", "lung_[lr]", True),
        ("LUNG_R", "lung_[lr]", True),
        ("  Lung_L  ", "lung_[lr]", True),  # ID is trimmed
        ("Lung_L_PRV", "lung_[lr]", False),  # whole ID only
        ("xLung_L", "lung_[lr]", False),
        ("Lung_L\n", "lung_[lr]", True),  # trailing newline is trimmed; \z is strict
        ("Lung_L", "lung_l|heart", True),  # alternation is grouped by fullmatch
        ("Heart_PRV", "lung_l|heart", False),
        ("Rectum", " rectum ", True),  # pattern text is trimmed
        ("LIVER", "liver", True),
        ("liver", "(?-i:LIVER)", False),  # inline case-sensitive group is honored
    ],
)
def test_regex_matches_whole_trimmed_id_ignoring_case(structure_id, pattern, expected):
    assert _regex(pattern).matches(structure_id) is expected


@pytest.mark.parametrize(
    "mode, text, structure_id, expected",
    [
        ("BeginsWith", " lung ", "LUNG_L", True),
        ("BeginsWith", "lung", " Lung_L", False),  # ID is not stripped outside Regex mode
        ("EndsWith", "_L", "lung_l", True),
        ("EndsWith", "_l", "lung_l ", False),
        ("Exact", "Heart", "HEART", True),
        ("Exact", "Heart", "Heart ", False),
        ("Contains", "ung", "LUNG", True),
        ("Contains", "xyz", "LUNG", False),
    ],
)
def test_non_regex_modes_compare_lowercased_without_stripping_the_id(mode, text, structure_id, expected):
    assert Rule("Include", mode, text).matches(structure_id) is expected


def test_blank_rule_is_inactive_and_never_matches():
    for mode in ("Regex", "BeginsWith", "Contains"):
        for type_ in ("Include", "Exclude"):
            assert Rule(type_, mode, "  ").matches("a") is False


def test_group_without_active_include_gets_no_rule_members():
    only_exclude = Group("G", (Rule("Exclude", "Regex", "zzz"),))
    blank_include = Group("G", (Rule("Include", "Regex", " "),))
    assert not only_exclude.is_rule_member("abc") and not blank_include.is_rule_member("abc")


def test_exclude_beats_include():
    group = Group("G", (_regex("lung.*"), _regex("lung_x", "Exclude")))
    assert group.is_rule_member("Lung_L") and not group.is_rule_member("Lung_X")


# --------------------------------------------------------------------------- \z rewrite


@pytest.mark.parametrize(
    "pattern, rewritten",
    [
        (r"a\z", r"a\Z"),
        (r"(?<!x)-(?!y\z).*", r"(?<!x)-(?!y\Z).*"),
        (r"a\\z", r"a\\z"),  # escaped backslash then literal z: untouched
        (r"a\\\z", r"a\\\Z"),
        (r"no anchor", r"no anchor"),
    ],
)
def test_rewrite_pattern(pattern, rewritten):
    assert T.rewrite_pattern(pattern) == rewritten


def test_validation_and_matching_compile_the_rewritten_pattern(monkeypatch):
    compiled = []
    real = T.regex.compile
    monkeypatch.setattr(T.regex, "compile", lambda pattern, *a, **k: compiled.append(pattern) or real(pattern, *a, **k))
    assert T.validate_regex(r"a\z") is None
    T.reset_cache()
    assert _regex(r"a\z").matches("a") is True
    assert len(compiled) == 2
    assert all(r"\Z" in p and r"\z" not in p for p in compiled), compiled


def test_z_anchor_is_strict_end_after_rewrite():
    assert T.validate_regex(r"a\z") is None
    assert _regex(r"a(?!b\z)b?c?").matches("ab") is False  # b is at the very end
    assert _regex(r"a(?!b\z)b?c?").matches("abc") is True
    assert _regex(r"a(?!\z).*").matches("a") is False


# --------------------------------------------------------------------------- invalid and timeout


@pytest.mark.parametrize("pattern", ["lung(", "[unclosed", "*x", "ab)?(?:.*", "abc)|(?:.*"])
def test_invalid_pattern_never_matches_and_is_reported_once(pattern, caplog):
    assert T.validate_regex(pattern) is not None
    with caplog.at_level(logging.WARNING, logger=T.logger.name):
        for type_ in ("Include", "Exclude", "Include"):
            for structure_id in ("Lung(", "abc", "ab", ""):
                assert _regex(pattern, type_).matches(structure_id) is False
    assert [pattern in r.getMessage() for r in caplog.records].count(True) == 1


def test_invalid_exclude_is_no_match_in_resolution():
    group = Group("Lungs", (Rule("Include", "BeginsWith", "lung"), _regex("[unclosed", "Exclude")))
    assert resolve_groups([group], ["Lung_L"]).members_of("Lungs") == ["Lung_L"]


def test_timeout_include_is_no_match_exclude_is_match_warn_once(monkeypatch, caplog):
    monkeypatch.setattr(T, "MATCH_TIMEOUT", 0.01)
    with caplog.at_level(logging.WARNING, logger=T.logger.name):
        assert _regex(SLOW_PATTERN, "Include").matches(SLOW_ID) is False
        assert _regex(SLOW_PATTERN, "Exclude").matches(SLOW_ID) is True
        assert _regex(SLOW_PATTERN, "Include").matches(SLOW_ID + "a") is False
    assert [SLOW_PATTERN in r.getMessage() for r in caplog.records].count(True) == 1
    assert SLOW_ID not in caplog.text

    T.reset_cache()  # also clears the warn-once set
    with caplog.at_level(logging.WARNING, logger=T.logger.name):
        _regex(SLOW_PATTERN).matches(SLOW_ID)
    assert [SLOW_PATTERN in r.getMessage() for r in caplog.records].count(True) == 2


def test_timeout_default_is_100_ms():
    assert T.MATCH_TIMEOUT == 0.1


def test_timeout_fails_safe_out_of_the_group(monkeypatch):
    monkeypatch.setattr(T, "MATCH_TIMEOUT", 0.01)
    assert not Group("G", (_regex(SLOW_PATTERN),)).is_rule_member(SLOW_ID)
    assert not Group("G", (_regex("a+"), _regex(SLOW_PATTERN, "Exclude"))).is_rule_member(SLOW_ID)


# --------------------------------------------------------------------------- fixture


def _read_fixture():
    expected, excludes = [], []
    for raw in (TEMPLATE_DIR / "StructureIdVariants.txt").read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("!exclude "):
            name, ins, outs = (p.strip() for p in line[len("!exclude "):].split("|"))
            assert ins.startswith("in:") and outs.startswith("out:"), line
            excludes.append((
                name,
                [s.strip() for s in ins[3:].split(";") if s.strip()],
                [s.strip() for s in outs[4:].split(";") if s.strip()],
            ))
        else:
            arrow = line.rfind("=>")
            assert arrow > 0, line
            expected.append((line[:arrow].strip(), line[arrow + 2:].strip()))
    return expected, excludes


@pytest.fixture(scope="module")
def fixture_data():
    expected, excludes = _read_fixture()
    ids = list(dict.fromkeys(
        [e[0] for e in expected] + [s for _, ins, outs in excludes for s in ins + outs]
    ))
    return expected, excludes, ids


def test_fixture_holds_generic_names_only(fixture_data):
    suspicious = re.compile(r"\d{3,}|\d{1,2}[/\-.]\d{1,2}[/\-.]\d{2,4}|[^A-Za-z0-9 _.,+\-]")
    for structure_id in fixture_data[2]:
        assert not suspicious.search(structure_id), "fixture ID looks like a date, number or free text"
        assert len(structure_id) <= 40


def test_fixture_has_no_duplicate_ids(fixture_data):
    keys = [e[0].lower() for e in fixture_data[0]]
    assert len(keys) == len(set(keys))


def test_every_group_owns_its_own_name_as_an_id(all_templates, fixture_data):
    expected = {k.lower(): v for k, v in fixture_data[0]}
    for template in all_templates.values():
        for group in template.groups:
            assert expected.get(group.name.lower()) == group.name, (template.name, group.name)
        membership = resolve_groups(template.groups, [g.name for g in template.groups])
        for group in template.groups:
            assert group.name in membership.members_of(group.name), (template.name, group.name)


def test_fixture_names_only_shipped_groups(all_templates, fixture_data):
    names = {g.name for t in all_templates.values() for g in t.groups}
    for structure_id, group in fixture_data[0]:
        assert group == "-" or group in names, structure_id


def test_no_template_has_overlaps_on_fixture_ids(all_templates, fixture_data):
    for template in all_templates.values():
        assert resolve_groups(template.groups, fixture_data[2]).overlaps == [], template.name


def test_every_fixture_id_lands_in_its_expected_group_in_every_template(all_templates, fixture_data):
    expected, _, ids = fixture_data
    failures = []
    for template in all_templates.values():
        names = {g.name for g in template.groups}
        membership = resolve_groups(template.groups, ids)
        for structure_id, group in expected:
            want = group if group != "-" and group in names else None
            if membership.group_of(structure_id) != want:
                failures.append(f"{template.name}: {structure_id!r} want {want} got {membership.group_of(structure_id)}")
    assert not failures, f"{len(failures)} mismatches, e.g. {failures[:5]}"


def _plain_excludes(all_templates):
    rectum = next(g for t in all_templates.values() for g in t.groups if g.name == "Rectum")
    excludes = [r for r in rectum.rules if r.type == "Exclude"]
    assert len(excludes) == len(GLOBAL_EXCLUDE_NAMES)
    return excludes


def test_each_global_exclude_has_in_and_out_fixture_cases(all_templates, fixture_data):
    plain = _plain_excludes(all_templates)
    cases = fixture_data[1]
    assert sorted(c[0] for c in cases) == sorted(GLOBAL_EXCLUDE_NAMES)
    for name, ins, outs in cases:
        assert ins and outs
        rule = plain[GLOBAL_EXCLUDE_NAMES.index(name)]
        for structure_id in ins:
            assert not rule.matches(structure_id), (name, structure_id)
        for structure_id in outs:
            assert rule.matches(structure_id), (name, structure_id)


@pytest.mark.parametrize(
    "name, kept, removed",
    [
        ("opt", "OpticNerve", "PTV_opt"),
        ("minus", "Parotid-L", "Bowel-PTV"),
        ("start", "Rectum", "zRectum"),
        ("tokens", "Shoulder_L", "CordRing"),
        ("prv", "Cord", "CordPV"),
        ("target", "Lungs", "PTV70"),
        ("plus", "Heart", "Heart+Peri"),
    ],
)
def test_global_exclude_key_cases_are_in_the_fixture(fixture_data, name, kept, removed):
    _, ins, outs = next(c for c in fixture_data[1] if c[0] == name)
    assert kept in ins and removed in outs


def test_hyphen_rule_keeps_lateral_suffixes_and_excludes_boolean_leaks(all_templates):
    minus = _plain_excludes(all_templates)[GLOBAL_EXCLUDE_NAMES.index("minus")]  # the shipped hyphen exclude
    assert not minus.matches("Parotid-L") and not minus.matches("Lung - Right")
    assert minus.matches("Lung-GTV")
    thorax = resolve_groups(all_templates["Thorax"].groups, ["Lung - Right", "Lung-GTV"])
    assert thorax.group_of("Lung - Right") == "Lung_R"
    assert thorax.group_of("Lung-GTV") == "Lungs-GTV"
    assert "Lung-GTV" not in thorax.members_of("Lungs")
    head_neck = resolve_groups(all_templates["Head and Neck"].groups, ["Parotid-L"])
    assert head_neck.group_of("Parotid-L") == "Parotid_L"


def test_rectum_before_rectum1_even_when_rectum1_has_more_patients(all_templates, fixture_data):
    counts = {"Rectum1": 4}
    checked = 0
    for template in all_templates.values():
        if not any(g.name == "Rectum" for g in template.groups):
            continue
        members = resolve_groups(template.groups, fixture_data[2], counts).members_of("Rectum")
        assert "Rectum" in members and "Rectum1" in members, template.name
        assert members.index("Rectum") < members.index("Rectum1"), template.name
        checked += 1
    assert checked


# --------------------------------------------------------------------------- resolution


def test_explicit_members_beat_rule_matches_and_excludes_do_not_remove_them():
    a = Group("A", (_regex("zzz"),), members=("Foo", "zRule"))
    b = Group("B", (_regex("foo"), _regex("zrule")))
    c = Group("C", (_regex("[a-z]+rule"), _regex("z.*", "Exclude")), members=("zrule",))
    result = resolve_groups([a, b, c], ["foo", "Bar", "zRule"])
    assert result.group_of("Foo") == "A" and result.group_of("ZRULE") == "A"
    assert result.ungrouped == ["Bar"]
    assert result.members_of("A") == ["foo", "zRule"]


def test_earlier_group_wins_rule_overlap_and_logs_without_ids(caplog):
    one = Group("One", (_regex("organ.*"),))
    two = Group("Two", (_regex("organ_x"),))
    with caplog.at_level(logging.WARNING, logger=T.logger.name):
        result = resolve_groups([one, two], ["Organ_X", "Organ_Y"])
    assert result.group_of("organ_x") == "One"
    assert [(o.winner, o.loser) for o in result.overlaps] == [("One", "Two")]
    assert "One over Two" in caplog.text and "organ" not in caplog.text.lower().replace("one over two", "")


def test_explicit_overlap_between_groups_is_reported():
    a = Group("A", (), members=("X",))
    b = Group("B", (), members=("x",))
    result = resolve_groups([a, b], ["X"])
    assert result.group_of("X") == "A" and [(o.winner, o.loser) for o in result.overlaps] == [("A", "B")]


def test_ids_differing_only_in_case_are_merged_first_spelling_kept():
    result = resolve_groups([Group("G", (_regex("heart"),))], ["Heart", "HEART", "heart"])
    assert result.members_of("g") == ["Heart"]


def test_member_order_priority_explicit_include_index_patients_then_id():
    group = Group(
        "G",
        (_regex("p|e|first|second|b|a"), _regex("n[12]|[ab]|first|second")),
        members=("e", "gone"),
        priority=("P",),
    )
    ids = ["b", "a", "n1", "e", "p", "second", "first"]
    order = resolve_groups([group], ids).members_of("G")
    # priority P; explicit e; include #1 matches (first, second, b, a, p->priority) before include #2 only (n1)
    assert order == ["p", "e", "a", "b", "first", "second", "n1"]
    by_count = resolve_groups([group], ids, {"b": 5, "second": 3}).members_of("G")
    assert by_count == ["p", "e", "b", "second", "a", "first", "n1"]


def test_rectum_then_rectum_numbered_copy_by_rule_order(all_templates):
    group = next(g for t in all_templates.values() for g in t.groups if g.name == "Rectum")
    assert resolve_groups([group], ["Rectum1", "Rectum"]).members_of("Rectum") == ["Rectum", "Rectum1"]


def test_groups_with_no_members_are_kept_in_order():
    result = resolve_groups([Group("A"), Group("B", (_regex("b"),))], ["B"])
    assert [g.name for g in result.groups] == ["A", "B"] and result.members_of("A") == []
    assert result.members_of("nope") == []


# --------------------------------------------------------------------------- metric grammar (moved from test_dicom_metrics.py, #55)

def test_every_vendored_objective_parses():
    seen = set()
    for name in T.shipped_template_names():
        template = T.load_shipped_template(name)
        objectives = [o for group in template.groups for o in group.objectives]
        objectives += [o for kind in T.TARGET_TYPES for o in template.target_objectives(kind)]
        for objective in objectives:
            assert parse_metric(objective).text == objective
            seen.add(objective)
    assert len(seen) > 50
