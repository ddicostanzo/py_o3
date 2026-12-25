"""Required scalar transitions (#278). Only synthetic schemas and test-scoped approvals."""
from __future__ import annotations

from dataclasses import replace
from itertools import product

import pytest

from api.workflow import canonical_build_flags
from migrations import decisions
from migrations.cli import main
from migrations.decisions import DecisionsError, draft_decisions, load_decisions, write_decisions
from migrations.mssql_script import MigrationScriptError, migration_script
from tests.test_migration_value_tables_script import LIST, PLACEHOLDER, P, R, _attribute, _batches, _table, _write

PHI = "No for systems allowing PHI. Yes for systems not allowing PHI"
REVERSE = "Yes for systems allowing PHI. No for systems not allowing PHI"
LABEL = "Not Specified"
CODE = "O3_1_1_2"


def scalar_case(folder, *, plain=False, rename=False, allow="No", storage="new_empty", flags=None, values=LIST):
    """Draft using real schema files. A DVHCurve makes the resulting pair usable in the container too."""
    flags = flags or {}
    target = R if rename else P
    dvh = _table("DVHCurve", 90, _attribute("DVHCurve", "Note", 91))
    old = _table(P, 1, _attribute(P, "Plan", 1, LIST, multi=True), _attribute(P, "Kind", 2, LIST))
    new = _table(target, 1, _attribute(target, "Plan", 1, PLACEHOLDER if plain else values, allow=allow),
                 _attribute(target, "Kind", 2, LIST))
    a, b = _write(folder / "Old.json", old, dvh), _write(folder / "New.json", new, dvh)
    step = draft_decisions(a, b, **flags)
    if rename:
        step["renames"]["tables"][0].update(decision="rename", reason="synthetic")
        step["flips"] = [{"table": target, "column": "PlanId"}]
        step["backfills"] = [{"table": target, "column": "PlanId", "require_empty": "TODO", "reason": "TODO"}]
    entry, = step["toggles" if plain else "flips"]
    entry.update(decision=storage, reason="synthetic")
    if plain and entry["from"] != entry["to"]:
        step["removals"] = [{"table": target, "column": entry["from"], "decision": "keep", "reason": "retain set"}]
    return step


def approve_marker(monkeypatch, step, flags):
    entry, = step["backfills"]
    del entry["require_empty"]
    entry.update(missing_value=LABEL, reason="reviewed synthetic absence")
    key = (step["from"]["sha256"], step["to"]["sha256"], canonical_build_flags(**flags),
           entry["table"], entry["column"], LABEL, CODE)
    monkeypatch.setitem(decisions.MISSING_APPROVALS, key, "SYN-278")
    return key


def generate(folder, step, **flags):
    checked = load_decisions(step, folder, **flags)
    return migration_script(checked, canonical_build_flags(**flags), schemas_dir=folder)


@pytest.mark.parametrize(("clean", "phi", "patient", "plain"), list(product((False, True), repeat=4)))
@pytest.mark.parametrize("allow", ["No", "Yes", PHI, REVERSE])
def test_effective_target_controls_draft_and_guards(tmp_path, clean, phi, patient, plain, allow):
    flags = dict(clean=clean, phi_allowed=phi, include_patient_hash=patient)
    step = scalar_case(tmp_path, plain=plain, flags=flags, allow=allow)
    required = allow == "No" or (allow == PHI and phi) or (allow == REVERSE and not phi)
    dst = "Plan" if clean and plain else "PlanId"
    if not required:
        assert not step["backfills"]
        assert "multi-parent" not in generate(tmp_path, step, **flags)
        return
    assert step["backfills"] == [{"table": P, "column": dst, "require_empty": "TODO", "reason": "TODO"}]
    step["backfills"][0].update(require_empty=True, reason="prove empty")
    sql = generate(tmp_path, step, **flags)
    batches = _batches(sql)
    pre = batches[2]
    for name in (P, P + "_Plan"):
        assert pre.count(f"FROM [dbo].[{name}] WITH (TABLOCKX, HOLDLOCK)") == 1
        for suffix in ("", "History"):
            assert f"COUNT_BIG(*) FROM [dbo].[{name}{suffix}] WHERE 1 = 1" in pre
    assert "sys.security_predicates" in pre and "VIEW DEFINITION" in pre
    assert pre.rindex("HOLDLOCK") < pre.index("pre-check") and "MERGE " in batches[3]
    dtype = "varchar(max)" if plain else "varchar(32)"
    add = next(i for i, b in enumerate(batches) if f"ADD [{dst}] {dtype} NULL;" in b)
    alter = next(i for i, b in enumerate(batches) if f"ALTER COLUMN [{dst}] {dtype} NOT NULL;" in b)
    assert add < alter and "WITH VALUES" not in sql
    assert "post-check required scalar" in batches[-1]
    assert ("_pre_New" in sql) == (dst == "PlanId")


@pytest.mark.parametrize("storage", ["new_empty", "copy"])
def test_renamed_parent_uses_old_physical_names_and_new_decision_keys(tmp_path, storage):
    step = scalar_case(tmp_path, rename=True, storage=storage)
    step["backfills"][0].update(require_empty=True, reason="synthetic")
    sql = generate(tmp_path, step)
    assert f"[dbo].[{P}_PlanHistory] WHERE 1 = 1" in sql
    assert f"[dbo].[{P}History] WHERE 1 = 1" in sql
    assert f"ALTER TABLE [dbo].[{R}] ALTER COLUMN [PlanId] varchar(32) NOT NULL" in sql
    assert ("flip-copy" in sql) == (storage == "copy")
    assert ("DROP TABLE" in sql) == (storage == "copy")
    step["backfills"][0]["table"] = P
    with pytest.raises(DecisionsError, match="stale decision"):
        load_decisions(step, tmp_path)


@pytest.mark.parametrize("change", [{"require_empty": 1}, {"require_empty": "true"}, {"require_empty": False},
                                    {"reason": " "}, {"reason": None}, {"reason": " todo "}, {"value": "sensitive"},
                                    {"nullable": True}, {"missing_value": LABEL}, {"unexpected": True}])
def test_refuse_malformed_strategies_without_echoing_values(tmp_path, change):
    step = scalar_case(tmp_path)
    entry = step["backfills"][0]
    entry.update(require_empty=True, reason="synthetic")
    entry.update(change)
    with pytest.raises(DecisionsError, match="backfills entry") as exc:
        load_decisions(step, tmp_path)
    assert "sensitive" not in str(exc.value)


def test_cleaned_toggle_cannot_use_regular_backfill_or_discard_source(tmp_path):
    flags = {"clean": True}
    step = scalar_case(tmp_path, plain=True, flags=flags)
    entry = step["backfills"][0]
    del entry["require_empty"]
    entry.update(value="Yes", reason="synthetic")
    with pytest.raises(DecisionsError, match="require_empty"):
        load_decisions(step, tmp_path, **flags)
    del entry["value"]
    entry["require_empty"] = True
    step["removals"][0]["decision"] = "drop"
    with pytest.raises(DecisionsError, match="keep removal"):
        load_decisions(step, tmp_path, **flags)


def test_approval_is_bound_to_exact_code_schema_flags_and_destination(tmp_path, monkeypatch):
    step = scalar_case(tmp_path)
    key = approve_marker(monkeypatch, step, {})
    checked = load_decisions(step, tmp_path)
    sql = generate(tmp_path, step)
    assert f"DEFAULT '{CODE}' WITH VALUES" in sql and "DROP CONSTRAINT DF_mig_" in sql
    assert sql.count("migration marker SYN-278") == 3
    assert sql.count(f"CONVERT(varbinary(max), '{CODE}')") == 2
    assert "multi-parent" not in sql and "multi-values" in sql and "reviewed synthetic" not in sql
    assert "UPDATE [dbo].[SYNTHETICP]" not in sql
    with pytest.raises(DecisionsError, match="approval"):
        load_decisions(step, tmp_path, phi_allowed=True)
    monkeypatch.delitem(decisions.MISSING_APPROVALS, key)
    with pytest.raises(MigrationScriptError, match="invalid required scalar"):
        migration_script(checked, "include_lookup", schemas_dir=tmp_path)
    for i in range(len(key)):
        wrong = (*key[:i], "wrong", *key[i + 1:])
        monkeypatch.setitem(decisions.MISSING_APPROVALS, wrong, "SYN-278")
        with pytest.raises(DecisionsError, match="approval"):
            load_decisions(step, tmp_path)


@pytest.mark.parametrize("name", [CODE, "not listed", "Yes", "Other", None, "", "TODO", LABEL])
def test_no_implicit_approval(tmp_path, name):
    step = scalar_case(tmp_path)
    entry = step["backfills"][0]
    del entry["require_empty"]
    entry.update(missing_value=name, reason="synthetic")
    with pytest.raises(DecisionsError, match="missing_value|missingness"):
        load_decisions(step, tmp_path)


@pytest.mark.parametrize("kind", ["ambiguous", "copy", "plain"])
def test_even_a_test_approval_cannot_override_storage_or_ambiguity(tmp_path, monkeypatch, kind):
    step = scalar_case(tmp_path, plain=kind == "plain", storage="copy" if kind == "copy" else "new_empty",
                       values=(*LIST, LABEL) if kind == "ambiguous" else LIST)
    approve_marker(monkeypatch, step, {})
    with pytest.raises(DecisionsError, match="exactly one|require_empty"):
        load_decisions(step, tmp_path)


def test_no_strategy_bypass_at_builder_or_in_chain(tmp_path, capsys):
    step = scalar_case(tmp_path)
    step["backfills"][0].update(require_empty=True, reason="verified")
    validated = load_decisions(step, tmp_path)
    with pytest.raises(MigrationScriptError, match="validated plan"):
        migration_script(replace(validated, required_scalars=()), "include_lookup", schemas_dir=tmp_path)
    step["backfills"].clear()
    with pytest.raises(MigrationScriptError, match="invalid required scalar"):
        migration_script(validated, "include_lookup", schemas_dir=tmp_path)
    before = tmp_path / "Start.json"
    before.write_bytes((tmp_path / "Old.json").read_bytes())
    write_decisions(draft_decisions(before, tmp_path / "Old.json"), tmp_path / "0001_start.json")
    write_decisions(step, tmp_path / "0002_missing.json")
    out = tmp_path / "scripts"
    assert main(["migrate", "--from", before.name, "--schemas-dir", str(tmp_path),
                 "--migrations-dir", str(tmp_path), "-o", str(out)]) == 1
    assert "missing decision" in capsys.readouterr().err and not list(out.glob("*.sql"))


def test_multiple_transitions_deduplicate_locks_and_preserve_target_default(tmp_path):
    before, after = [], []
    for index, parent in enumerate([P, R], 1):
        attrs = [("Plan", index * 10), ("Mode", index * 10 + 1)]
        before.append(_table(parent, index, *[_attribute(parent, k, n, LIST, multi=True) for k, n in attrs]))
        after.append(_table(parent, index, *[_attribute(parent, k, n, (*LIST, "="), allow="No, Default to EqualTo")
                                            for k, n in attrs]))
    step = draft_decisions(_write(tmp_path / "a.json", *before), _write(tmp_path / "b.json", *after))
    for flip in step["flips"]:
        flip.update(decision="new_empty", reason="retain")
    for entry in step["backfills"]:
        entry.update(require_empty=True, reason="prove empty")
    sql = generate(tmp_path, step)
    assert len(step["backfills"]) == 4
    pre = _batches(sql)[2]
    assert pre.count("HOLDLOCK") == 6
    assert pre.rindex("HOLDLOCK") < pre.index("pre-check")
    assert "WITH VALUES" not in sql
    for n in (10, 11, 20, 21):
        assert sql.count(f"DEFAULT 'O3_{n}_{n}_4' FOR") == 1
    step["backfills"].append(step["backfills"][0].copy())
    with pytest.raises(DecisionsError, match="duplicate backfills"):
        load_decisions(step, tmp_path)


def test_marker_default_restored_and_source_pin_rechecked(tmp_path, monkeypatch):
    step = scalar_case(tmp_path, allow="No, Default to EqualTo", values=(*LIST, "="))
    approve_marker(monkeypatch, step, {})
    sql = generate(tmp_path, step)
    assert f"DEFAULT '{CODE}' WITH VALUES" in sql
    assert "DEFAULT 'O3_1_1_4' FOR [PlanId]" in sql
    checked = load_decisions(step, tmp_path)
    old = tmp_path / "Old.json"
    old.write_bytes(old.read_bytes() + b" ")
    with pytest.raises(MigrationScriptError, match="invalid required scalar"):
        migration_script(checked, "include_lookup", schemas_dir=tmp_path)


def test_scalar_strategy_is_stale_on_other_targets(tmp_path):
    step = scalar_case(tmp_path, allow="Yes")
    step["backfills"] = [dict(table=P, column="PlanId", require_empty=True, reason="synthetic")]
    with pytest.raises(DecisionsError, match="stale decision"):
        load_decisions(step, tmp_path)
    a = _write(tmp_path / "A.json", _table(P, 1, _attribute(P, "Kind", 2, LIST)))
    b = _write(tmp_path / "B.json", _table(P, 1, _attribute(P, "Kind", 2, LIST),
                                           _attribute(P, "Plan", 1, LIST, allow="No")))
    ordinary = draft_decisions(a, b)
    ordinary["backfills"][0].update(value="Yes", require_empty=True, reason="test")
    with pytest.raises(DecisionsError, match="ordinary addition"):
        load_decisions(ordinary, tmp_path)
