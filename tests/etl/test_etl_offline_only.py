# tests/etl/test_etl_offline_only.py
"""src/etl is offline-only: it generates SQL text and never talks to a database (#43)."""
import ast
import dataclasses
import inspect
import os
import pathlib
import re

import pytest

from api.data_model import O3DataModel
from api.workflow import create_tables
from etl.manifest import load_semantic_manifest
from etl.mapping.crosswalk import Crosswalk
from etl.pipeline.extractor import Extractor
from etl.pipeline.loader import Loader
from etl.pipeline.runner import ETLRunner
from etl.registry import load_model_registry
from helpers.enums import SupportedSQLServers
from tests.etl.test_phi_guard import PATIENT_IDENTIFIERS

SRC_ETL = pathlib.Path(__file__).resolve().parents[2] / "src" / "etl"
RES = os.path.join(os.path.dirname(__file__), "..", "..", "src", "Resources")
DB_MODULES = ("pyodbc", "sql.connection", "sql.aria_integration")
DB_CALLS = {"cursor", "execute", "executemany", "commit", "rollback", "fetchone", "fetchall", "fetchmany"}
DML = re.compile(r"\b(INSERT|MERGE|UPDATE|DELETE)\b", re.IGNORECASE)
MAPPING_LINE = re.compile(r"^-- (\w+)\.\[(\w+)\] <- \[(\w+)\]$", re.MULTILINE)


def _code_lines(text: str) -> str:
    """The SQL text with every comment line removed."""
    return "\n".join(ln for ln in text.splitlines() if not ln.lstrip().startswith("--"))


class TestNoLiveExecution:
    def test_runner_has_no_live_entry_point(self):
        assert not hasattr(ETLRunner, "run")
        assert "connection" not in inspect.signature(ETLRunner).parameters

    def test_loader_generates_no_dml(self):
        assert not hasattr(Loader, "generate_insert")
        assert not hasattr(Loader, "generate_merge")

    @pytest.mark.parametrize("path", sorted(SRC_ETL.rglob("*.py")), ids=lambda p: p.relative_to(SRC_ETL).as_posix())
    def test_module_never_touches_a_database(self, path):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        imported = {a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names}
        imported |= {n.module or "" for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)}
        called = {
            n.func.attr for n in ast.walk(tree)
            if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
        }
        assert not {m for m in imported if m.startswith(DB_MODULES)}
        assert not called & DB_CALLS


def _curated(extractor: Extractor, entry_point: str) -> list:
    """A curator keeps the best suggestion per O3 attribute within one entry point."""
    best = {}
    for e in extractor.generate_query(entry_point).columns_mapped:
        key = (e.o3_key_element, e.o3_attribute)
        if key not in best or e.confidence > best[key].confidence:
            best[key] = e
    return list(best.values())


def _ddl_tables(ddl: dict[str, str]) -> dict[str, set[str]]:
    """Parse {table name: {column, ...}} out of the generated CREATE TABLE text."""
    tables = {}
    for text in ddl.values():
        lines = text.replace("[", "").replace("]", "").replace('"', "").splitlines()
        head = re.match(r"CREATE TABLE (\w+)", lines[0])
        assert head, lines[0]
        tables[head.group(1)] = {m.group(1) for m in (re.match(r"(\w+)\s+\w", ln) for ln in lines[1:]) if m}
    return tables


class TestRealArtifactExport:
    """Real O3 model, registry and manifests through export_sql, with every suggestion confirmed."""

    @pytest.fixture(scope="class")
    def artifacts(self):
        o3 = O3DataModel(os.path.join(RES, "O3_20261106_Fixed.json"), clean=True)
        registry = load_model_registry(os.path.join(RES, "model_registry.json"))
        manifest = load_semantic_manifest(
            os.path.join(RES, "semantic_manifest_from_variandw_schema.json"),
            os.path.join(RES, "semantic_manifest_with_models.json"),
        )
        # Scoring the whole manifest takes about 90 s. The extractor only reads entries whose model
        # is an entry point's model or whose table is an entry point's base table, so score just those.
        base_tables = {ep.base_table for ep in registry.entry_points.values()}
        models = {ep.preferred_conceptual_model for ep in registry.entry_points.values()}
        reachable = dataclasses.replace(
            manifest,
            tables={k: t for k, t in manifest.tables.items() if t.full_name in base_tables},
            models=[m for m in manifest.models if m.name in models or m.base_table in base_tables],
        )
        assert reachable.tables and reachable.models
        confirmed = [
            dataclasses.replace(e, status="confirmed")
            for e in Crosswalk(reachable, registry, o3).generate_suggestions()
        ]
        tables = _ddl_tables(create_tables(o3, SupportedSQLServers.MSSQL, True))
        return o3, registry, manifest, confirmed, tables

    def test_every_entry_point_exports_mapped_extract_sql(self, artifacts, tmp_path):
        o3, registry, manifest, confirmed, tables = artifacts
        everything = Extractor(confirmed, manifest, registry)
        assert len(registry.entry_points) == 4

        for ep in registry.entry_points:
            curated = _curated(everything, ep)
            ETLRunner(Extractor(curated, manifest, registry), Loader(o3)).export_sql(
                str(tmp_path), entry_points=[ep]
            )
            text = (tmp_path / f"{ep}_etl.sql").read_text(encoding="utf-8")

            assert _code_lines(text).lstrip().startswith("SELECT"), ep
            assert not DML.search(_code_lines(text)), ep
            assert not {n for n in PATIENT_IDENTIFIERS if re.search(rf"\b{n}\b", text)}, ep

            mapped = MAPPING_LINE.findall(text)
            assert mapped, ep
            for table, column, alias in mapped:
                assert table in tables, (ep, table)
                assert column in tables[table], (ep, table, column)
                assert re.search(rf"(AS |base\.)\[{alias}\],?$", text, re.MULTILINE), (ep, alias)

        assert sorted(p.name for p in tmp_path.iterdir()) == sorted(f"{ep}_etl.sql" for ep in registry.entry_points)

    def test_uncurated_suggestions_collide_and_are_reported(self, artifacts, tmp_path):
        o3, registry, manifest, confirmed, _ = artifacts
        runner = ETLRunner(Extractor(confirmed, manifest, registry), Loader(o3))
        with pytest.raises(RuntimeError, match="already mapped") as err:
            runner.export_sql(str(tmp_path))
        assert not {n for n in PATIENT_IDENTIFIERS if re.search(rf"\b{n}\b", str(err.value))}
