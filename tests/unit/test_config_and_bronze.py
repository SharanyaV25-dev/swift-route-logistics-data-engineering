import json

import pytest

from swiftroute.bronze import land_source_files, table_name_for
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


def test_gold_marts_have_a_grain():
    assert len(GOLD_GRAIN) == 8


def test_table_name_for(tmp_path):
    assert table_name_for(tmp_path / "delivery_events_messy.csv") == "delivery_events"


def test_land_source_files_copies_and_writes_manifest(tmp_path):
    src, bronze = tmp_path / "src", tmp_path / "bronze"
    src.mkdir()
    (src / "loads_messy.csv").write_text("load_id,revenue\nL1,10\nL2,20\n", encoding="utf-8")

    [manifest] = land_source_files(src, bronze, ["loads"])

    assert (bronze / "loads" / "loads_messy.csv").exists()
    assert manifest["row_count"] == 2 and manifest["columns"] == ["load_id", "revenue"]
    assert json.loads((bronze / "_manifests" / "loads.json").read_text())["table_name"] == "loads"


def test_land_source_files_fails_when_a_table_is_missing(tmp_path):
    (tmp_path / "loads_messy.csv").write_text("load_id\nL1\n", encoding="utf-8")
    with pytest.raises(FileNotFoundError, match="trips"):
        land_source_files(tmp_path, tmp_path / "bronze", ["loads", "trips"])
