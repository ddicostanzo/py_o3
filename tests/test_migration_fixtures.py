"""Checks on the curated migration fixtures (task-04): both decisions files validate and cover what the tests need."""
from __future__ import annotations

import json
import re
import warnings
from pathlib import Path

import pytest

from cli import main
from migrations.decisions import implied_fk_renames, load_decisions

ROOT = Path(__file__).resolve().parent.parent
RESOURCES = ROOT / "src" / "Resources"
FIXTURES = Path(__file__).resolve().parent / "fixtures" / "migrations"
REAL = FIXTURES / "real" / "0001_O3_20250128_Fixed_to_O3_20261106_Fixed.json"
SYNTH_DIR = FIXTURES / "synthetic"
SYNTH = SYNTH_DIR / "0001_SYNTHETIC_O3_A_to_SYNTHETIC_O3_B.json"
REAL_FLAGS = dict(phi_allowed=True, include_patient_hash=True)  # the real 0001 was decided for a build without the lookup
SYNTH_FLAGS = dict(phi_allowed=True, include_lookup=True, include_patient_hash=True)


def _load(path, schemas_dir, flags):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return load_decisions(path, schemas_dir, **flags)


def _entries(decisions: dict):
    yield from decisions["renames"]["tables"]
    yield from decisions["renames"]["columns"]
    for section in ("toggles", "type_changes", "removals", "backfills"):
        yield from decisions[section]


def _by(section: list, *keys):
    return {tuple(e[k] for k in keys): e for e in section}


@pytest.fixture(scope="module")
def real():
    return _load(REAL, RESOURCES, REAL_FLAGS)


@pytest.fixture(scope="module")
def synth():
    return _load(SYNTH, SYNTH_DIR, SYNTH_FLAGS)


class TestRealFixture:
    def test_passes_validation_with_a_reason_on_every_decision(self, real):
        for entry in _entries(real.decisions):
            assert entry.get("reason") and entry["reason"].strip().upper() != "TODO", entry

    def test_relabel_accepted_as_a_rename(self, real):
        renames = _by(real.decisions["renames"]["columns"], "table", "from", "to")
        assert renames[("PatientInformation", "AlchoholDrinksPerWeekId", "HistoryOfTobaccoUseId")]["decision"] == "rename"

    def test_required_convert_and_copy(self, real):
        assert _by(real.decisions["type_changes"], "table", "column")[("DiagStagingHN", "HPVStatus")]["decision"] \
            == "convert"
        toggles = _by(real.decisions["toggles"], "table", "from", "to")
        assert toggles[("HCO_SiteCount", "SiteCountValueId", "SiteCountValue")]["decision"] == "copy"

    def test_coded_backfills_are_target_list_members(self, real):
        for entry in real.decisions["backfills"]:
            column = next(c for c in real.new.tables[entry["table"]].columns if c.name == entry["column"])
            if column.coded and "value" in entry:
                assert entry["value"] in column.values, entry


class TestSyntheticFixture:
    @pytest.mark.parametrize("schema", ["SYNTHETIC_O3_A.json", "SYNTHETIC_O3_B.json"])
    def test_builds_with_all_flags(self, tmp_path, schema):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            assert main(["-i", str(SYNTH_DIR / schema), "-o", str(tmp_path / "out.sql"), "--phi-allowed",
                         "--include-lookup", "--include-patient-hash"]) == 0

    def test_passes_validation(self, synth):
        for entry in _entries(synth.decisions):
            assert entry.get("reason") and entry["reason"].strip().upper() != "TODO", entry

    def test_covers_every_change_kind(self, synth):
        d = synth.decisions
        tables = {e["from"]: e["to"] for e in d["renames"]["tables"] if e["decision"] == "rename"}
        assert implied_fk_renames(synth.old, synth.new, tables), "table rename with a child FK"
        removals = {(e["table"], e["column"]): e["decision"] for e in d["removals"]}
        assert "drop" in {v for (t, c), v in removals.items() if c is None}, "table drop"
        assert "keep" in {v for (t, c), v in removals.items() if c is not None}, "keep removal"
        assert "drop" in {v for (t, c), v in removals.items() if c is not None}, "drop removal"
        backfilled = {(e["table"], e["column"]) for e in d["backfills"]}
        new_empty_toggle = [e for e in d["toggles"] if e["decision"] == "new_empty"]
        assert any((e["table"], e["to"]) in backfilled for e in new_empty_toggle), "new_empty NOT NULL + backfill"
        types = {(e["from_type"], e["to_type"]): e["decision"] for e in d["type_changes"]}
        assert "new_empty" in types.values(), "type-change new_empty"
        assert types.get(("decimal(19,9)", "int")) == "convert", "in-family narrowing convert"
        assert types.get(("varchar(max)", "int")) == "convert", "cross-family varchar -> int convert"

    def test_lookup_codes_relabeled_removed_and_added(self):
        def codes(name):
            text = (SYNTH_DIR / name).read_text()
            return dict((c, n) for n, c in re.findall(r'"([^"{]+) \{(O3_[0-9_]+)\}"', text))
        old, new = codes("SYNTHETIC_O3_A.json"), codes("SYNTHETIC_O3_B.json")
        assert any(old[c] != new[c] for c in set(old) & set(new)), "relabeled code"
        assert set(old) - set(new), "code removed"
        assert set(new) - set(old), "code added"


@pytest.mark.parametrize("path", sorted(FIXTURES.rglob("*.json")), ids=lambda p: p.name)
def test_no_phi_shaped_values(path):
    text = re.sub(r'"sha256": "[0-9a-f]{64}"', "", path.read_text())
    assert not re.search(r"\b\d{3}-\d{2}-\d{4}\b", text), "SSN-shaped value"
    assert not re.search(r"\b(19|20)\d{2}-\d{2}-\d{2}\b", text), "date-shaped value"
    assert not re.search(r"(?<![\d._])\d{7,10}(?!\d)", text), "MRN-shaped value"


def test_synthetic_names_carry_the_prefix():
    for name in ("SYNTHETIC_O3_A.json", "SYNTHETIC_O3_B.json"):
        for element in json.loads((SYNTH_DIR / name).read_text()):
            # Patient and DVHCurve keep their names: py_o3-owned sidecar tables reference them by name
            assert element["KeyElementName"] in ("Patient", "DVHCurve") or \
                element["KeyElementName"].startswith("SYNTHETIC_"), element["KeyElementName"]
