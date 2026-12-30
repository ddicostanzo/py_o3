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
from api.workflow import create_tables, value_table_creators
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
_BRACKETED = r"\[((?:[^\]]|\]\])+)\]"  # a bracket-quoted name, ]] inside it (#95)
MAPPING_LINE = re.compile(rf"^-- (\w+)\.{_BRACKETED} <- {_BRACKETED}$", re.MULTILINE)
ANY_MAPPING = re.compile(r"^-- .* <- .*$", re.MULTILINE)  # every mapping line, parsed or not


def _imported(tree: ast.AST) -> set[str]:
    """Every module an import statement names, with ``module.name`` for each ``from module import name``."""
    names = {a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names}
    for n in ast.walk(tree):
        if isinstance(n, ast.ImportFrom):
            names.add(n.module or "")
            names |= {f"{n.module}.{a.name}" for a in n.names}
    return names


def _is_db(module: str) -> bool:
    """A DB module or a submodule of one; ``sql.connectionpool`` is not ``sql.connection``."""
    return any(module == d or module.startswith(d + ".") for d in DB_MODULES)


def _violations(tree: ast.AST) -> set[str]:
    """DB imports, dynamic imports (``importlib``, ``__import__``) and DB-API calls in a module."""
    imported = _imported(tree)
    found = {m for m in imported if _is_db(m)}
    found |= {m for m in imported if m == "importlib" or m.startswith("importlib.")}
    for n in ast.walk(tree):
        if isinstance(n, ast.Call):
            if isinstance(n.func, ast.Name) and n.func.id == "__import__":
                found.add("__import__")
            elif isinstance(n.func, ast.Attribute) and n.func.attr in DB_CALLS:
                found.add(n.func.attr)
    return found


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
        assert not _violations(ast.parse(path.read_text(encoding="utf-8")))

    @pytest.mark.parametrize("src", [
        "import pyodbc", "import sql.connection.mssql", "from sql import connection", "from sql.connection import mssql",
        "from sql import aria_integration", "import importlib", "from importlib import import_module",
        "x = __import__('pyodbc')", "conn.cursor()",
    ])
    def test_guard_catches_every_way_in(self, src):
        # #95: the guard is tested by itself, so a blind spot cannot hide behind a clean src/etl
        assert _violations(ast.parse(src)), src

    @pytest.mark.parametrize("src", ["import sql.connectionpool", "from sql import dialects", "import re"])
    def test_guard_does_not_flag_lookalikes(self, src):
        assert not _violations(ast.parse(src)), src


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
        # Scoring the whole manifest takes about 90 s, so score only what the extractor reads. The trim uses the
        # extractor's own filter, Extractor.reads, with the (model_name, dwh_table) each crosswalk entry gets: a
        # table's columns have no model, a model's columns have its base table (#95).
        eps = registry.entry_points.values()
        reachable = dataclasses.replace(
            manifest,
            tables={k: t for k, t in manifest.tables.items()
                    if any(Extractor.reads(ep, None, t.full_name) for ep in eps)},
            models=[m for m in manifest.models
                    if any(Extractor.reads(ep, m.name, m.base_table or "") for ep in eps)],
        )
        assert reachable.tables and reachable.models
        confirmed = [
            dataclasses.replace(e, status="confirmed")
            for e in Crosswalk(reachable, registry, o3).generate_suggestions()
        ]
        # The tables a mapping line can name: the key element tables and the value tables of the multi-coded
        # attributes (#270), such as RTTreatedPlanDetailsXRT_Technique.
        tables = _ddl_tables(create_tables(o3, SupportedSQLServers.MSSQL, True)
                             | {c.table_name: c.sql_table()
                                for c in value_table_creators(o3, SupportedSQLServers.MSSQL, True)})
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
            # case-insensitive, as FieldPolicy.denies is (#95)
            assert not {n for n in PATIENT_IDENTIFIERS if re.search(rf"\b{n}\b", text, re.IGNORECASE)}, ep

            mapped = MAPPING_LINE.findall(text)
            assert mapped and len(mapped) == len(ANY_MAPPING.findall(text)), ep  # every mapping line parsed
            for table, column, alias in mapped:
                assert table in tables, (ep, table)
                assert column.replace("]]", "]") in tables[table], (ep, table, column)
                assert re.search(rf"(AS |base\.)\[{re.escape(alias)}\],?$", text, re.MULTILINE), (ep, alias)

        assert sorted(p.name for p in tmp_path.iterdir()) == sorted(f"{ep}_etl.sql" for ep in registry.entry_points)

    def test_uncurated_suggestions_collide_and_are_reported(self, artifacts, tmp_path):
        o3, registry, manifest, confirmed, _ = artifacts
        runner = ETLRunner(Extractor(confirmed, manifest, registry), Loader(o3))
        with pytest.raises(RuntimeError, match="already mapped") as err:
            runner.export_sql(str(tmp_path))
        assert not {n for n in PATIENT_IDENTIFIERS if re.search(rf"\b{n}\b", str(err.value), re.IGNORECASE)}
