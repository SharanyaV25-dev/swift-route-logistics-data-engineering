"""The Airflow check SQL, run on real Iceberg tables built by the real pipeline."""
import sys
from pathlib import Path

import pytest

from swiftroute import bronze, pipeline
from swiftroute.config import SILVER_TABLES, Settings

from .builders import row, write_batch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "dags"))

import reconciliation_check as rc  # noqa: E402


@pytest.fixture
def databases(spark, tmp_path, warehouse):
    """Silver and Gold for one clean batch; returns their names as Spark sees them."""
    settings = Settings(bronze_root=str(tmp_path / "bronze"), warehouse=warehouse.as_uri(),
                        silver_db="checks_silver", gold_db="checks_gold", quarantine_db="checks_quarantine")
    batch = write_batch(tmp_path / "landing", "2026-10-01", {
        "customers": [row("customers", customer_id="C1")],
        "facilities": [row("facilities", facility_id="F1")],
        "routes": [row("routes", route_id="R1")],
        "drivers": [row("drivers", driver_id="D1")],
        "trucks": [row("trucks", truck_id="K1")],
        "loads": [row("loads", load_id="L1", revenue="1000"), row("loads", load_id="L2", revenue="500")],
        "trips": [row("trips", trip_id="T1", load_id="L1"), row("trips", trip_id="T2", load_id="L2")],
        "delivery_events": [row("delivery_events", event_id="E1", load_id="L1", trip_id="T1")],
    })
    bronze.land_batch(batch, settings.bronze_root, [s.name for s in SILVER_TABLES])
    pipeline.run_silver_batch(spark, settings, "2026-10-01")
    pipeline.run_gold(spark, settings)
    return "lake.checks_silver", "lake.checks_gold"


def test_checks_pass_good_tables_and_catch_a_duplicated_load(spark, databases):
    silver_db, gold_db = databases

    def keys(database, expected):
        return rc.check_keys(spark.sql(rc.key_check_sql(database, expected)).collect(), expected)

    def revenue():
        return rc.check_revenue(spark.sql(rc.revenue_sql(silver_db, gold_db)).first())

    assert keys(silver_db, rc.SILVER_KEYS)["loads"] == 2
    assert keys(gold_db, rc.GOLD_KEYS)["gold_load_performance"] == 2
    assert revenue() == 1500.0

    # Break Silver on purpose: the same load twice
    spark.sql(f"INSERT INTO {silver_db}.loads SELECT * FROM {silver_db}.loads WHERE load_id = 'L1'")
    with pytest.raises(rc.ReconciliationError, match="3 rows but 2 distinct load_id"):
        keys(silver_db, rc.SILVER_KEYS)
    with pytest.raises(rc.ReconciliationError, match="revenue mismatch"):
        revenue()
