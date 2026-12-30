"""Tests for the CLI interface."""
import os
import tempfile
import warnings

import pytest

from api.workflow import o3_schema_version_table
from cli import _build_parser, main
from helpers.enums import SupportedSQLServers

SQL_SERVERS = {"mssql": SupportedSQLServers.MSSQL, "psql": SupportedSQLServers.PSQL}


class TestBuildParser:
    def test_required_input(self):
        parser = _build_parser()
        with pytest.raises(SystemExit):
            parser.parse_args(["--output", "out.sql"])

    def test_required_output(self):
        parser = _build_parser()
        with pytest.raises(SystemExit):
            parser.parse_args(["--input", "in.json"])

    def test_default_server_is_mssql(self):
        parser = _build_parser()
        args = parser.parse_args(["-i", "in.json", "-o", "out.sql"])
        assert args.server == "mssql"

    def test_server_choices(self):
        parser = _build_parser()
        args = parser.parse_args(["-i", "in.json", "-o", "out.sql", "-s", "psql"])
        assert args.server == "psql"

    def test_invalid_server_rejected(self):
        parser = _build_parser()
        with pytest.raises(SystemExit):
            parser.parse_args(["-i", "in.json", "-o", "out.sql", "-s", "mysql"])

    def test_phi_allowed_default_false(self):
        parser = _build_parser()
        args = parser.parse_args(["-i", "in.json", "-o", "out.sql"])
        assert args.phi_allowed is False

    def test_phi_allowed_flag(self):
        parser = _build_parser()
        args = parser.parse_args(["-i", "in.json", "-o", "out.sql", "--phi-allowed"])
        assert args.phi_allowed is True

    def test_clean_default_false(self):
        parser = _build_parser()
        args = parser.parse_args(["-i", "in.json", "-o", "out.sql"])
        assert args.clean is False

    def test_clean_flag(self):
        parser = _build_parser()
        args = parser.parse_args(["-i", "in.json", "-o", "out.sql", "--clean"])
        assert args.clean is True

    def test_include_lookup_default_false(self):
        # still parsed (deprecated no-op): the DDL always includes the lookup
        parser = _build_parser()
        args = parser.parse_args(["-i", "in.json", "-o", "out.sql"])
        assert args.include_lookup is False

    def test_include_patient_hash_default_false(self):
        parser = _build_parser()
        args = parser.parse_args(["-i", "in.json", "-o", "out.sql"])
        assert args.include_patient_hash is False


_SCHEMA_PATH = os.path.join(
    os.path.dirname(__file__), '..', 'src', 'Resources', 'O3_20250128.json'
)


class TestMainErrorHandling:
    def test_file_not_found_returns_1(self, capsys):
        result = main(["-i", "/nonexistent/schema.json", "-o", "/tmp/out.sql"])
        assert result == 1
        captured = capsys.readouterr()
        assert "Error:" in captured.err

    def test_invalid_json_returns_1(self, capsys):
        with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
            f.write("not valid json{{{")
            path = f.name

        try:
            result = main(["-i", path, "-o", "/tmp/out.sql"])
            assert result == 1
            captured = capsys.readouterr()
            assert "Error:" in captured.err
            assert "Failed to parse input schema" in captured.err
        finally:
            os.unlink(path)


    @pytest.mark.parametrize("text", ['{"a": 1}', "[1]", "[null]", "5", "null", '[{"KeyElementName": "x"}]'])
    def test_json_that_is_no_o3_schema_returns_1(self, tmp_path, capsys, text):
        schema, out = tmp_path / "s.json", tmp_path / "o.sql"
        schema.write_text(text)
        assert main(["-i", str(schema), "-o", str(out)]) == 1
        assert "Failed to parse input schema" in capsys.readouterr().err
        assert not out.exists()

    def test_a_schema_without_key_elements_returns_1(self, tmp_path, capsys):
        schema, out = tmp_path / "s.json", tmp_path / "o.sql"
        schema.write_text("[]")
        assert main(["-i", str(schema), "-o", str(out)]) == 1
        assert "holds no key elements" in capsys.readouterr().err
        assert not out.exists()

    def test_output_equal_to_input_is_refused_and_keeps_the_schema(self, tmp_path, capsys):
        schema = tmp_path / "s.json"
        with open(_SCHEMA_PATH, "rb") as f:
            schema.write_bytes(f.read())
        before = schema.read_bytes()
        assert main(["-i", str(schema), "-o", str(tmp_path / "." / "s.json")]) == 1
        assert "--output is the input schema file" in capsys.readouterr().err
        assert schema.read_bytes() == before

    def test_the_raw_2026_release_is_refused(self, tmp_path, capsys):
        out = tmp_path / "o.sql"
        raw = os.path.join(os.path.dirname(_SCHEMA_PATH), "O3_20261106.json")
        assert main(["-i", raw, "-o", str(out)]) == 1
        assert "DiagnosisAndStaging" in capsys.readouterr().err
        assert not out.exists()


class TestMainIntegration:
    @pytest.mark.skipif(
        not os.path.exists(_SCHEMA_PATH),
        reason="Schema file O3_20250128.json not available in Resources/"
    )
    def test_generates_sql_output(self, capsys):
        with tempfile.NamedTemporaryFile(suffix='.sql', delete=False) as f:
            output_path = f.name

        try:
            result = main(["-i", _SCHEMA_PATH, "-o", output_path, "-s", "psql", "--clean"])
            assert result == 0
            captured = capsys.readouterr()
            assert "SQL written to" in captured.out

            with open(output_path, encoding="utf-8") as f:
                content = f.read()
            assert "CREATE TABLE" in content
        finally:
            os.unlink(output_path)

    @pytest.mark.skipif(
        not os.path.exists(_SCHEMA_PATH),
        reason="Schema file O3_20250128.json not available in Resources/"
    )
    def test_creates_output_directory(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            nested = os.path.join(tmpdir, "subdir", "output.sql")
            result = main(["-i", _SCHEMA_PATH, "-o", nested, "--clean"])
            assert result == 0
            assert os.path.exists(nested)

    @pytest.mark.skipif(
        not os.path.exists(_SCHEMA_PATH),
        reason="Schema file O3_20250128.json not available in Resources/"
    )
    def test_lookup_insert_commands_are_emitted_by_default(self):
        with tempfile.NamedTemporaryFile(suffix='.sql', delete=False) as f:
            output_path = f.name

        try:
            result = main([
                "-i", _SCHEMA_PATH, "-o", output_path,
                "-s", "psql", "--clean",
            ])
            assert result == 0
            with open(output_path, encoding="utf-8") as f:
                content = f.read()
            assert "StandardValuesLookup" in content
            assert "INSERT INTO" in content
        finally:
            os.unlink(output_path)

    @pytest.mark.parametrize("server", ["mssql", "psql"])
    def test_include_lookup_is_a_deprecated_no_op(self, tmp_path, capsys, server):
        """The output is byte-identical with and without the flag; the flag only adds one stderr warning."""
        plain, flagged = tmp_path / "plain.sql", tmp_path / "flagged.sql"
        assert main(["-i", _FIXED_SCHEMA_PATH, "-o", str(plain), "-s", server]) == 0
        assert "deprecated" not in capsys.readouterr().err
        assert main(["-i", _FIXED_SCHEMA_PATH, "-o", str(flagged), "-s", server, "--include-lookup"]) == 0
        assert capsys.readouterr().err.count("--include-lookup is deprecated and ignored") == 1
        assert plain.read_bytes() == flagged.read_bytes()
        content = plain.read_text(encoding="utf-8")
        assert "CREATE TABLE StandardValuesLookup" in content and "REFERENCES StandardValuesLookup (NumericCode)" in content

    def test_include_lookup_raises_no_python_deprecation_warning(self, tmp_path):
        with warnings.catch_warnings():
            warnings.simplefilter("error", DeprecationWarning)
            assert main(["-i", _FIXED_SCHEMA_PATH, "-o", str(tmp_path / "o.sql"), "--include-lookup"]) == 0

    @pytest.mark.skipif(
        not os.path.exists(_SCHEMA_PATH),
        reason="Schema file O3_20250128.json not available in Resources/"
    )
    def test_include_patient_hash_generates_table(self):
        with tempfile.NamedTemporaryFile(suffix='.sql', delete=False) as f:
            output_path = f.name

        try:
            result = main([
                "-i", _SCHEMA_PATH, "-o", output_path,
                "-s", "psql", "--clean", "--include-patient-hash",
            ])
            assert result == 0
            with open(output_path, encoding="utf-8") as f:
                content = f.read()
            assert "PatientIdentifierHash" in content
            assert "MRNHash" in content
            assert "FOREIGN KEY" in content
        finally:
            os.unlink(output_path)


_FIXED_SCHEMA_PATH = os.path.join(
    os.path.dirname(__file__), '..', 'src', 'Resources', 'O3_20250128_Fixed.json'
)


class TestSchemaVersionLast:
    @pytest.mark.parametrize("server", ["mssql", "psql"])
    def test_schema_version_statements_are_last(self, tmp_path, server):
        out = tmp_path / "out.sql"
        assert main(["-i", _FIXED_SCHEMA_PATH, "-o", str(out), "-s", server]) == 0

        content = out.read_text(encoding="utf-8")
        create, insert = o3_schema_version_table(_FIXED_SCHEMA_PATH, SQL_SERVERS[server], "include_lookup")

        assert content.endswith(create + insert)
        assert insert.startswith(
            "INSERT INTO O3SchemaVersion (SchemaFile, SchemaSha256, BuildFlags) VALUES ('O3_20250128_Fixed.json'")
        assert insert.endswith(", 'include_lookup');\n")
        assert content.count("CREATE TABLE O3SchemaVersion") == 1  # emitted once, never as a CustomTable
        # after every other statement, including the DVHIngestSource FK
        assert content.rfind("fk_DVHIngestSource_DVHCurve") < content.rfind("CREATE TABLE O3SchemaVersion")


    def test_every_flag_is_recorded_in_the_version_row(self, tmp_path):
        out = tmp_path / "out.sql"
        args = ["-i", _FIXED_SCHEMA_PATH, "-o", str(out), "-s", "mssql", "--phi-allowed", "--include-patient-hash",
                "--clean"]
        with warnings.catch_warnings():  # --clean warns about an HPV status data type; expected
            warnings.simplefilter("ignore")
            assert main(args) == 0

        assert out.read_text(encoding="utf-8").endswith(", 'clean,include_lookup,include_patient_hash,phi_allowed');\n")


class TestLoadAriaDispatch:
    def test_load_aria_is_dispatched_to_the_loader_cli(self, monkeypatch):
        import aria_load.cli as load_cli

        seen = []
        monkeypatch.setattr(load_cli, "main", lambda argv: seen.append(argv) or 7)
        assert main(["load-aria", "--dry-run", "--limit", "2"]) == 7
        assert seen == [["--dry-run", "--limit", "2"]]

    def test_load_aria_help_names_the_subcommand(self, capsys):
        with pytest.raises(SystemExit) as info:
            main(["load-aria", "--help"])
        assert info.value.code == 0
        assert "usage: py-o3 load-aria" in capsys.readouterr().out

    def test_ddl_path_is_unchanged_by_the_dispatch(self):
        with pytest.raises(SystemExit):  # still requires -i/-o, so "load-aria" is only special as the first word
            _build_parser().parse_args(["--output", "out.sql"])
