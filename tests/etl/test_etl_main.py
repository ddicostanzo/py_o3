# tests/etl/test_etl_main.py
"""etl_main stops after writing fresh suggestions: uncurated suggestions collide in Loader.target_map (#43)."""
from unittest.mock import MagicMock

import etl_main


def _stub(monkeypatch, tmp_path, crosswalk_exists: bool):
    crosswalk_path = tmp_path / "crosswalk.json"
    if crosswalk_exists:
        crosswalk_path.write_text("[]", encoding="utf-8")
    for name in ("O3DataModel", "load_model_registry", "load_semantic_manifest", "Crosswalk",
                 "LineageBuilder", "LineageReport", "Extractor", "Loader", "ETLRunner"):
        monkeypatch.setattr(etl_main, name, MagicMock(name=name))
    etl_main.LineageReport.return_value.coverage_summary.return_value = {
        "mapped": 0, "total_o3_attributes": 0, "coverage_pct": 0,
    }
    monkeypatch.setattr(etl_main, "CROSSWALK_PATH", str(crosswalk_path))
    monkeypatch.setattr(etl_main, "OUTPUT", str(tmp_path / "out"))


def test_fresh_suggestions_are_saved_and_nothing_is_exported(monkeypatch, tmp_path):
    _stub(monkeypatch, tmp_path, crosswalk_exists=False)
    etl_main.main()
    etl_main.Crosswalk.return_value.save_curated.assert_called_once()
    etl_main.ETLRunner.assert_not_called()


def test_curated_crosswalk_is_exported(monkeypatch, tmp_path):
    _stub(monkeypatch, tmp_path, crosswalk_exists=True)
    etl_main.main()
    etl_main.ETLRunner.return_value.export_sql.assert_called_once()
