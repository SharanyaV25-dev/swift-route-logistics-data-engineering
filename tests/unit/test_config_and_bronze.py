import json

import pytest

from swiftroute.bronze import batch_id_of, land_batch, list_batches
from swiftroute.config import GOLD_GRAIN, SILVER_TABLES
from swiftroute.rules import VALIDITY_RULES


def test_parents_are_built_before_children():
    built = set()
    for spec in SILVER_TABLES:
        for fk in spec.foreign_keys:
            assert fk.parent in built, f"{spec.name} needs {fk.parent} built first"
        built.add(spec.name)


def test_every_validity_rule_exists():
    for spec in SILVER_TABLES:
        if spec.validity_rule:
            assert spec.validity_rule in VALIDITY_RULES and spec.invalid_reason


def test_every_table_versions_rows_by_updated_at():
    for spec in SILVER_TABLES:
        assert spec.recency_columns[0] == "updated_at" and "updated_at" in spec.timestamp_columns


def test_gold_marts_have_a_grain():
    assert len(GOLD_GRAIN) == 8


def _batch(tmp_path, batch_id, files):
    folder = tmp_path / "landing" / f"batch_id={batch_id}"
    folder.mkdir(parents=True)
    for name, text in files.items():
        (folder / name).write_text(text, encoding="utf-8")
    return folder


def test_batches_are_listed_in_order(tmp_path):
    for b in ("2026-10-02", "2026-10-01"):
        _batch(tmp_path, b, {})
    assert [batch_id_of(b) for b in list_batches(tmp_path / "landing")] == ["2026-10-01", "2026-10-02"]


def test_land_batch_copies_into_batch_folder_and_writes_manifest(tmp_path):
    batch = _batch(tmp_path, "2026-10-01", {"loads.csv": "load_id,revenue\nL1,10\nL2,20\n", "_notes.json": "{}"})
    bronze = tmp_path / "bronze"

    [manifest] = land_batch(batch, bronze, ["loads"])

    assert (bronze / "loads" / "batch_id=2026-10-01" / "loads.csv").exists()
    assert manifest["row_count"] == 2 and manifest["columns"] == ["load_id", "revenue"]
    saved = json.loads((bronze / "_manifests" / "batch_id=2026-10-01" / "loads.json").read_text())
    assert saved["batch_id"] == "2026-10-01"


def test_header_only_file_is_a_valid_empty_batch(tmp_path):
    batch = _batch(tmp_path, "2026-10-02", {"loads.csv": "load_id,revenue\n"})
    [manifest] = land_batch(batch, tmp_path / "bronze", ["loads"])
    assert manifest["row_count"] == 0


def test_missing_table_or_empty_file_stops_the_run(tmp_path):
    batch = _batch(tmp_path, "2026-10-01", {"loads.csv": "load_id\nL1\n"})
    with pytest.raises(FileNotFoundError, match="trips"):
        land_batch(batch, tmp_path / "bronze", ["loads", "trips"])
    broken = _batch(tmp_path, "2026-10-02", {"loads.csv": ""})
    with pytest.raises(ValueError, match="no header"):
        land_batch(broken, tmp_path / "bronze", ["loads"])


def test_settings_build_table_names_from_their_catalog():
    from swiftroute.config import Settings, databricks_settings

    local = Settings(bronze_root="b", warehouse="w", silver_db="silver", gold_db="gold", quarantine_db="q")
    assert local.silver_table("loads") == "lake.silver.loads"          # Iceberg default
    assert (local.table_format, local.use_cache) == ("iceberg", True)

    dbx = databricks_settings("/Volumes/workspace/default/swiftroute")
    assert dbx.silver_table("loads") == "workspace.swiftroute_silver.loads"
    assert dbx.bronze_path("loads", "2026-10-01") == \
        "/Volumes/workspace/default/swiftroute/bronze/loads/batch_id=2026-10-01/*.csv"
    assert (dbx.table_format, dbx.use_cache) == ("delta", False)
