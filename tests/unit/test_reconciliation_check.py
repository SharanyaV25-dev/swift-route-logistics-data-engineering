"""The Airflow checks must pass good tables and stop bad ones."""
import ast
import sys
from pathlib import Path

import pytest

DAGS = Path(__file__).resolve().parents[2] / "dags"
sys.path.insert(0, str(DAGS))

import reconciliation_check as rc  # noqa: E402
from swiftroute.config import GLUE_SETTINGS, GOLD_GRAIN, SPECS  # noqa: E402

KEYS = {"loads": "load_id", "trips": "trip_id"}


def test_checks_cover_every_table_with_its_real_key():
    assert rc.SILVER_KEYS == {name: spec.primary_key for name, spec in SPECS.items()}
    assert rc.GOLD_KEYS == GOLD_GRAIN


def test_dag_queries_the_databases_glue_writes_to():
    # Read the constants without importing the DAG: Airflow is not a test dependency
    tree = ast.parse((DAGS / "swiftroute_pipeline.py").read_text(encoding="utf-8"))
    constants = {
        node.targets[0].id: node.value.value
        for node in tree.body
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant)
    }
    assert constants["SILVER_DB"] == GLUE_SETTINGS.silver_db
    assert constants["GOLD_DB"] == GLUE_SETTINGS.gold_db


def test_good_tables_pass_with_athena_string_values():
    assert rc.check_keys([["loads", "10", "10"], ["trips", "5", "5"]], KEYS) == {"loads": 10, "trips": 5}


@pytest.mark.parametrize("rows, message", [
    ([["loads", "0", "0"], ["trips", "5", "5"]], "loads: zero rows"),
    ([["loads", "10", "9"], ["trips", "5", "5"]], "10 rows but 9 distinct load_id"),
    ([["loads", "10", "10"]], "trips: no result"),
])
def test_bad_tables_fail(rows, message):
    with pytest.raises(rc.ReconciliationError, match=message):
        rc.check_keys(rows, KEYS)


def test_revenue_must_match_everywhere():
    assert rc.check_revenue(["100.50", "100.50", "100.50"]) == 100.50
    with pytest.raises(rc.ReconciliationError, match="mismatch"):
        rc.check_revenue(["100.50", "201.00", "100.50"])  # fan-out doubled it
    with pytest.raises(rc.ReconciliationError, match="missing"):
        rc.check_revenue(["100.50", None, "100.50"])
