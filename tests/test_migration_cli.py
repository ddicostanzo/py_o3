"""Tests for ``py-o3 migration-draft`` / ``migrate`` (src/migrations/cli.py), called through ``cli.main``."""
from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest

import cli
from api.workflow import canonical_build_flags
from migrations.decisions import sha256_of, write_decisions
from migrations.mssql_script import add_indexes_script, adopt_build_flags_script, lookup_refresh_script

ROOT = Path(__file__).resolve().parent
FIXTURES = ROOT / "fixtures" / "migrations"
REAL = FIXTURES / "real"
SYNTH = FIXTURES / "synthetic"
RESOURCES = ROOT.parent / "src" / "Resources"
REAL_STEM = "0001_O3_20250128_Fixed_to_O3_20261106_Fixed"
SYNTH_STEM = "0001_SYNTHETIC_O3_A_to_SYNTHETIC_O3_B"
SYNTH_FLAGS = ["--include-patient-hash", "--phi-allowed"]


def _synth(out: Path, *extra: str, migrations: Path = SYNTH, **kw) -> int:
    return cli.main(["migrate", "--from", kw.get("start", "SYNTHETIC_O3_A.json"), "-o", str(out),
                     "--migrations-dir", str(migrations), "--schemas-dir", str(migrations), *SYNTH_FLAGS, *extra])


@pytest.fixture
def chain(tmp_path):
    """A copy of the synthetic dir plus a valid empty step B -> C (C is a byte copy of B), and noise files."""
    d = tmp_path / "chain"
    shutil.copytree(SYNTH, d)
    shutil.copy(d / "SYNTHETIC_O3_B.json", d / "SYNTHETIC_O3_C.json")
    cli.main(["migration-draft", "--from", str(d / "SYNTHETIC_O3_B.json"), "--to", str(d / "SYNTHETIC_O3_C.json"),
              "-o", str(d / "0002_SYNTHETIC_O3_B_to_SYNTHETIC_O3_C.json")])
    (d / "README.md").write_text("ignored")
    (d / "0001.json").write_text("not a step")
    return d


def _sql(d: Path) -> list[str]:
    return sorted(p.name for p in d.glob("*.sql")) if d.is_dir() else []


class TestDraft:
    def test_real_pair_matches_expected_draft(self, tmp_path, capsys):
        out = tmp_path / "sub" / "draft.json"
        rc = cli.main(["migration-draft", "--from", str(RESOURCES / "O3_20250128_Fixed.json"),
                       "--to", str(RESOURCES / "O3_20261106_Fixed.json"), "-o", str(out), "--phi-allowed"])
        assert rc == 0
        assert out.read_bytes() == (FIXTURES / "expected_draft_20250128_to_20261106.json").read_bytes()
        d = json.loads(out.read_text(encoding="utf-8"))
        assert d["from"]["file"] == "O3_20250128_Fixed.json" and d["to"]["file"] == "O3_20261106_Fixed.json"

    def test_an_existing_file_is_kept(self, tmp_path, capsys):
        out = tmp_path / "0001_step.json"
        out.write_text("SYNTHETIC curated decisions", encoding="utf-8")
        rc = cli.main(["migration-draft", "--from", str(SYNTH / "SYNTHETIC_O3_A.json"),
                       "--to", str(SYNTH / "SYNTHETIC_O3_B.json"), "-o", str(out)])
        assert rc == 1 and "0001_step.json already exists" in capsys.readouterr().err
        assert out.read_text(encoding="utf-8") == "SYNTHETIC curated decisions"

    @pytest.mark.parametrize("text", ['{"a": 1}', "[null]"])
    def test_json_that_is_no_o3_schema_exits_1(self, tmp_path, capsys, text):
        schema, out = tmp_path / "s.json", tmp_path / "d.json"
        schema.write_text(text)
        assert cli.main(["migration-draft", "--from", str(SYNTH / "SYNTHETIC_O3_A.json"), "--to", str(schema),
                         "-o", str(out)]) == 1
        assert "cannot draft" in capsys.readouterr().err and not out.exists()

    def test_missing_schema(self, tmp_path, capsys):
        out = tmp_path / "d.json"
        rc = cli.main(["migration-draft", "--from", str(tmp_path / "nope.json"),
                       "--to", str(SYNTH / "SYNTHETIC_O3_B.json"), "-o", str(out)])
        assert rc == 1 and not out.exists()
        assert "nope.json" in capsys.readouterr().err


class TestMigrate:
    def test_real_chain_default_schemas_dir_ignores_cwd(self, tmp_path, monkeypatch, capsys):
        monkeypatch.chdir(tmp_path)  # the default --schemas-dir is package-relative, not the CWD
        out = tmp_path / "new" / "scripts"
        rc = cli.main(["migrate", "--from", "O3_20250128_Fixed.json", "-o", str(out), "--migrations-dir", str(REAL),
                       "--phi-allowed", "--include-patient-hash"])
        assert rc == 0, capsys.readouterr().err
        assert _sql(out) == [REAL_STEM + ".sql"]
        assert (out / (REAL_STEM + ".sql")).read_text(encoding="ascii").startswith(":on error exit")

    def test_synthetic_step(self, tmp_path):
        out = tmp_path / "o"
        assert _synth(out) == 0
        assert _sql(out) == [SYNTH_STEM + ".sql"]

    def test_build_flags_recorded_in_script(self, tmp_path):
        out = tmp_path / "o"
        assert _synth(out) == 0
        assert "-- build flags: include_lookup,include_patient_hash,phi_allowed\n" in (out / (SYNTH_STEM + ".sql")).read_text(encoding="utf-8")

    def test_non_step_files_ignored_and_chain_walk(self, chain, tmp_path):
        out = tmp_path / "o"
        assert _synth(out, migrations=chain) == 0
        assert _sql(out) == sorted([SYNTH_STEM + ".sql", "0002_SYNTHETIC_O3_B_to_SYNTHETIC_O3_C.sql"])

    def test_start_mid_chain(self, chain, tmp_path):
        out = tmp_path / "o"
        assert _synth(out, migrations=chain, start="SYNTHETIC_O3_B.json") == 0
        assert _sql(out) == ["0002_SYNTHETIC_O3_B_to_SYNTHETIC_O3_C.sql"]

    def test_psql_refused(self, tmp_path, capsys):
        out = tmp_path / "o"
        assert _synth(out, "-s", "psql") == 1
        assert "PostgreSQL migrations are not supported yet" in capsys.readouterr().err
        assert not out.exists()

    def test_todo_in_step_writes_nothing_for_any_step(self, chain, tmp_path, capsys):
        step = chain / (SYNTH_STEM + ".json")
        text = step.read_text(encoding="utf-8")
        assert text.count('"decision": "rename"') >= 1
        step.write_text(text.replace('"decision": "rename"', '"decision": "TODO"', 1), encoding="utf-8")
        out = tmp_path / "o"
        assert _synth(out, migrations=chain) == 1
        assert not out.exists()
        assert SYNTH_STEM in capsys.readouterr().err

    def test_invalid_later_step_writes_nothing_for_earlier_step(self, chain, tmp_path, capsys):
        step2 = chain / "0002_SYNTHETIC_O3_B_to_SYNTHETIC_O3_C.json"
        data = json.loads(step2.read_text(encoding="utf-8"))
        data["removals"].append({"table": "NoSuchTable", "column": None, "decision": "drop", "reason": "x"})
        write_decisions(data, step2)
        out = tmp_path / "o"
        assert _synth(out, migrations=chain) == 1
        assert not out.exists()
        assert "NoSuchTable" in capsys.readouterr().err

    def test_sha_mismatch_refused(self, chain, tmp_path, capsys):
        (chain / "SYNTHETIC_O3_B.json").write_text("[]")
        out = tmp_path / "o"
        assert _synth(out, migrations=chain) == 1
        assert not out.exists()
        assert "SHA-256" in capsys.readouterr().err

    def test_broken_chain(self, chain, tmp_path, capsys):
        step2 = chain / "0002_SYNTHETIC_O3_B_to_SYNTHETIC_O3_C.json"
        data = json.loads(step2.read_text(encoding="utf-8"))
        data["from"] = dict(data["from"], file="SYNTHETIC_O3_A.json")
        write_decisions(data, step2)
        out = tmp_path / "o"
        assert _synth(out, migrations=chain) == 1
        assert not out.exists()
        assert "broken chain" in capsys.readouterr().err

    def test_unreadable_step(self, chain, tmp_path, capsys):
        (chain / "0003_bad.json").write_text("{not json")
        out = tmp_path / "o"
        assert _synth(out, migrations=chain) == 1 and not out.exists()
        assert "0003_bad.json" in capsys.readouterr().err

    @pytest.mark.parametrize("change", [{"from": "SYNTHETIC_O3_A.json"}, {"to": ["x"]}])
    def test_a_step_whose_side_is_no_object_is_refused(self, chain, tmp_path, capsys, change):
        step = chain / f"{SYNTH_STEM}.json"
        step.write_text(json.dumps({**json.loads(step.read_text(encoding="utf-8")), **change}), encoding="utf-8")
        assert _synth(tmp_path / "out", migrations=chain) == 1
        assert "needs 'from' and 'to' schema file names" in capsys.readouterr().err

    @pytest.mark.parametrize("change", [{"renames": ["x"]}, {"removals": 5}, {"toggles": {"a": 1}}])
    def test_a_section_of_the_wrong_shape_is_refused_without_a_traceback(self, chain, tmp_path, capsys, change):
        step = chain / f"{SYNTH_STEM}.json"
        step.write_text(json.dumps({**json.loads(step.read_text(encoding="utf-8")), **change}), encoding="utf-8")
        assert _synth(tmp_path / "out", migrations=chain) == 1
        assert f"{SYNTH_STEM}.json: " in capsys.readouterr().err and _sql(tmp_path / "out") == []

    def test_unknown_from_refused(self, tmp_path, capsys):
        out = tmp_path / "o"
        assert _synth(out, start="SYNTHETIC_O3_Z.json") == 1
        assert not out.exists()
        assert "SYNTHETIC_O3_Z.json" in capsys.readouterr().err

    def test_from_must_be_basename(self, tmp_path):
        assert _synth(tmp_path / "o", start="../SYNTHETIC_O3_A.json") == 1

    def test_up_to_date_at_last_target(self, tmp_path, capsys):
        out = tmp_path / "o"
        assert _synth(out, start="SYNTHETIC_O3_B.json") == 0
        assert "up to date" in capsys.readouterr().out
        assert not out.exists()

    def test_empty_dir_from_known_schema_is_up_to_date(self, tmp_path, capsys):
        empty = tmp_path / "m"
        empty.mkdir()
        out = tmp_path / "o"
        rc = cli.main(["migrate", "--from", "SYNTHETIC_O3_B.json", "-o", str(out), "--migrations-dir", str(empty),
                       "--schemas-dir", str(SYNTH)])
        assert rc == 0 and not out.exists()
        assert "up to date" in capsys.readouterr().out

    def test_empty_dir_from_unknown_schema_refused(self, tmp_path):
        empty = tmp_path / "m"
        empty.mkdir()
        out = tmp_path / "o"
        rc = cli.main(["migrate", "--from", "NOPE.json", "-o", str(out), "--migrations-dir", str(empty),
                       "--schemas-dir", str(SYNTH)])
        assert rc == 1 and not out.exists()

    def test_shipped_defaults_hold_only_the_readme(self, tmp_path, capsys):
        out = tmp_path / "o"
        assert cli.main(["migrate", "--from", "O3_20261106_Fixed.json", "-o", str(out)]) == 0
        assert "up to date" in capsys.readouterr().out and not out.exists()
        assert [p.name for p in (RESOURCES / "migrations").iterdir()] == ["README.md"]

    def test_missing_migrations_dir_refused(self, tmp_path):
        rc = cli.main(["migrate", "--from", "SYNTHETIC_O3_A.json", "-o", str(tmp_path / "o"),
                       "--migrations-dir", str(tmp_path / "nope"), "--schemas-dir", str(SYNTH)])
        assert rc == 1


class TestIncludeLookupIsDeprecated:
    """--include-lookup is a no-op on every migrations subcommand: same output, one stderr warning."""

    def _run(self, argv, capsys):
        assert cli.main(argv) == 0
        return capsys.readouterr().err

    def test_migrate_output_is_identical_with_and_without_the_flag(self, tmp_path, capsys):
        base = ["migrate", "--from", "SYNTHETIC_O3_A.json", "--migrations-dir", str(SYNTH), "--schemas-dir", str(SYNTH),
                "--phi-allowed", "--include-patient-hash"]
        assert "deprecated" not in self._run([*base, "-o", str(tmp_path / "a")], capsys)
        err = self._run([*base, "-o", str(tmp_path / "b"), "--include-lookup"], capsys)
        assert err.count("--include-lookup is deprecated and ignored") == 1
        name = SYNTH_STEM + ".sql"
        assert (tmp_path / "a" / name).read_bytes() == (tmp_path / "b" / name).read_bytes()

    def test_draft_output_is_identical_with_and_without_the_flag(self, tmp_path, capsys):
        base = ["migration-draft", "--from", str(SYNTH / "SYNTHETIC_O3_A.json"),
                "--to", str(SYNTH / "SYNTHETIC_O3_B.json")]
        assert "deprecated" not in self._run([*base, "-o", str(tmp_path / "a.json")], capsys)
        err = self._run([*base, "-o", str(tmp_path / "b.json"), "--include-lookup"], capsys)
        assert err.count("--include-lookup is deprecated and ignored") == 1
        assert (tmp_path / "a.json").read_bytes() == (tmp_path / "b.json").read_bytes()

    def test_adopt_output_is_identical_with_and_without_the_flag(self, tmp_path, capsys):
        base = ["migrate", "--adopt-build-flags", "--phi-allowed"]
        assert "deprecated" not in self._run([*base, "-o", str(tmp_path / "a.sql")], capsys)
        err = self._run([*base, "-o", str(tmp_path / "b.sql"), "--include-lookup"], capsys)
        assert err.count("--include-lookup is deprecated and ignored") == 1
        assert (tmp_path / "a.sql").read_bytes() == (tmp_path / "b.sql").read_bytes()
        assert "'include_lookup,phi_allowed'" in (tmp_path / "a.sql").read_text(encoding="ascii")

    def test_refresh_lookup_prints_the_warning_once(self, tmp_path, capsys):
        err = self._run(["migrate", "--refresh-lookup", "--from", "O3_20261106_Fixed.json", "-o",
                         str(tmp_path / "r.sql"), "--include-lookup"], capsys)
        assert err.count("--include-lookup is deprecated and ignored") == 1


class TestAdopt:
    @pytest.mark.parametrize("flags", [[], ["--phi-allowed"], ["--clean", "--phi-allowed"]])
    def test_writes_adopt_script(self, tmp_path, flags):
        out = tmp_path / "x" / "adopt.sql"
        assert cli.main(["migrate", "--adopt-build-flags", "-o", str(out), *flags]) == 0
        expected = canonical_build_flags(clean="--clean" in flags, phi_allowed="--phi-allowed" in flags)
        assert out.read_text(encoding="ascii") == adopt_build_flags_script(expected)

    def test_psql_refused(self, tmp_path, capsys):
        out = tmp_path / "adopt.sql"
        assert cli.main(["migrate", "--adopt-build-flags", "-s", "psql", "-o", str(out)]) == 1
        assert not out.exists() and "not supported yet" in capsys.readouterr().err

    def test_from_conflicts(self, tmp_path):
        out = tmp_path / "adopt.sql"
        assert cli.main(["migrate", "--adopt-build-flags", "--from", "A.json", "-o", str(out)]) == 1
        assert not out.exists()


# ---------------------------------------------------------------- unrecognised AllowNullValues wording (#59, #60)

_WORDING = "Unrecognised AllowNullValues wording 'Sometimes, maybe'"


def _reworded_schema(dest: Path) -> Path:
    """Copy SYNTHETIC_O3_B.json into ``dest`` with the first attribute's AllowNullValues set to an unknown wording."""
    dest.mkdir(parents=True, exist_ok=True)
    schema = dest / "SYNTHETIC_O3_B.json"
    data = json.loads((SYNTH / "SYNTHETIC_O3_B.json").read_text(encoding="utf-8"))
    data[0]["list_attributes"][0]["AllowNullValues"] = "Sometimes, maybe"
    schema.write_text(json.dumps(data, indent=2), encoding="utf-8")
    return schema


class TestUnrecognisedWordingExitsCleanly:
    def test_ddl_unknown_allow_null_wording_exits_1(self, tmp_path, capsys):
        schema = _reworded_schema(tmp_path / "s")
        assert cli.main(["-i", str(schema), "-o", str(tmp_path / "o.sql")]) == 1
        assert f"{_WORDING} for attribute 'Patient_SYNTHETIC_Label'" in capsys.readouterr().err
        assert not (tmp_path / "o.sql").exists()

    def test_migration_draft_unknown_allow_null_wording_exits_1(self, tmp_path, capsys):
        schema = _reworded_schema(tmp_path / "s")
        out = tmp_path / "d.json"
        assert cli.main(["migration-draft", "--from", str(SYNTH / "SYNTHETIC_O3_A.json"), "--to", str(schema),
                         "-o", str(out)]) == 1
        assert _WORDING in capsys.readouterr().err
        assert not out.exists()

    def test_migrate_unknown_wording_in_pinned_schema_exits_1(self, tmp_path, capsys):
        d = tmp_path / "m"
        shutil.copytree(SYNTH, d)
        schema = _reworded_schema(d)
        step = d / f"{SYNTH_STEM}.json"
        dec = json.loads(step.read_text(encoding="utf-8"))
        dec["to"]["sha256"] = sha256_of(schema)  # the decisions file pins the reworded schema
        step.write_text(json.dumps(dec, indent=2), encoding="utf-8")
        out = tmp_path / "out"
        assert _synth(out, migrations=d) == 1
        err = capsys.readouterr().err
        assert "migration refused" in err and f"{SYNTH_STEM}.json" in err
        assert _WORDING in err
        assert "Traceback" not in err
        assert _sql(out) == []


class TestAddIndexes:
    def test_writes_one_script(self, tmp_path, capsys):
        out = tmp_path / "sub" / "indexes.sql"
        assert cli.main(["migrate", "--add-indexes", "--from", "O3_20261106_Fixed.json", "-o", str(out)]) == 0
        assert out.read_bytes() == add_indexes_script(RESOURCES / "O3_20261106_Fixed.json",
                                                      "include_lookup").encode("ascii")
        assert "Foreign key index script written to" in capsys.readouterr().out

    @pytest.mark.parametrize("extra, message", [
        (("--refresh-lookup",), "--refresh-lookup and --add-indexes are separate scripts; give one"),
        (("--adopt-build-flags",), "--add-indexes and --adopt-build-flags are separate scripts; give one"),
        (("-s", "psql"), "PostgreSQL migrations are not supported yet"),
        (("--from", "nope.json"), "nope.json is not a schema file")])
    def test_refusals_write_nothing(self, tmp_path, capsys, extra, message):
        out = tmp_path / "indexes.sql"
        assert cli.main(["migrate", "--add-indexes", "--from", "O3_20261106_Fixed.json", "-o", str(out), *extra]) == 1
        assert not out.exists() and message in capsys.readouterr().err


class TestRefreshLookup:
    def test_writes_one_script(self, tmp_path):
        out = tmp_path / "sub" / "refresh.sql"
        assert cli.main(["migrate", "--refresh-lookup", "--from", "O3_20261106_Fixed.json", "-o", str(out)]) == 0
        text = out.read_text(encoding="ascii")
        assert "MERGE [dbo].[StandardValuesLookup]" in text
        assert "INSERT INTO [dbo].[O3SchemaVersion]" not in text
        assert out.read_bytes() == lookup_refresh_script(RESOURCES / "O3_20261106_Fixed.json",
                                                         "include_lookup").encode("ascii")

    def test_refresh_needs_no_include_lookup_flag(self, tmp_path, capsys):
        out = tmp_path / "refresh.sql"
        assert cli.main(["migrate", "--refresh-lookup", "--from", "O3_20261106_Fixed.json", "-o", str(out)]) == 0
        assert out.read_bytes() == lookup_refresh_script(RESOURCES / "O3_20261106_Fixed.json",
                                                         "include_lookup").encode("ascii")
        assert "deprecated" not in capsys.readouterr().err

    @pytest.mark.parametrize("extra", [("--adopt-build-flags",), ("-s", "psql")],
                             ids=["with_adopt", "psql"])
    def test_refusals_write_nothing(self, tmp_path, capsys, extra):
        out = tmp_path / "refresh.sql"
        assert cli.main(["migrate", "--refresh-lookup", "--from", "O3_20261106_Fixed.json", "-o", str(out),
                         *extra]) == 1
        assert not out.exists() and "Error:" in capsys.readouterr().err

    @pytest.mark.parametrize("start", [None, "nope.json", "../O3_20261106_Fixed.json"],
                             ids=["missing", "not_in_schemas_dir", "not_a_basename"])
    def test_from_must_name_a_schema_file_in_the_schemas_dir(self, tmp_path, capsys, start):
        out = tmp_path / "refresh.sql"
        args = ["migrate", "--refresh-lookup", "-o", str(out)]
        if start is not None:
            args += ["--from", start]
        assert cli.main(args) == 1
        assert not out.exists() and "Error:" in capsys.readouterr().err

    def test_a_verbatim_repeated_value_is_merged_once(self, tmp_path):
        out = tmp_path / "refresh.sql"  # O3_20250128_Fixed lists O3_0030070_00015 twice, identically (#20)
        assert cli.main(["migrate", "--refresh-lookup", "--from", "O3_20250128_Fixed.json", "-o", str(out)]) == 0
        assert out.read_text(encoding="utf-8").count("'O3_0030070_00015'") == 1

    def test_a_code_reused_for_another_value_is_refused(self, tmp_path, capsys):
        text = (RESOURCES / "O3_20261106_Fixed.json").read_text(encoding="utf-8-sig")
        assert text.count("{O3_0010100_00002") == 1  # Patient_SexAtBirth Female
        (tmp_path / "O3_FAKE_reused_code.json").write_text(
            text.replace("{O3_0010100_00002", "{O3_0010100_00001"), encoding="utf-8")  # now shared with Male
        out = tmp_path / "refresh.sql"
        assert cli.main(["migrate", "--refresh-lookup", "--from", "O3_FAKE_reused_code.json", "-o", str(out),
                         "--schemas-dir", str(tmp_path)]) == 1
        assert not out.exists() and "O3_0010100_00001" in capsys.readouterr().err
