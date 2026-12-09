import pytest

from swiftroute import gold
from swiftroute.quality import (
    DataQualityError,
    check_grain,
    check_quarantine_rate,
    reconcile_batch,
    reconcile_revenue,
)


@pytest.fixture
def small_silver(spark):
    loads = spark.createDataFrame(
        [("L1", "C1", "R1", "2025-01-01", "FTL", 100.0, 1, 1000.0, "Completed", "Spot"),
         ("L2", "C1", "R1", "2025-01-02", "FTL", 100.0, 1, 500.0, "Completed", "Spot")],
        "load_id string, customer_id string, route_id string, load_date string, load_type string, "
        "weight_lbs double, pieces int, revenue double, load_status string, booking_type string",
    )
    customers = spark.createDataFrame([("C1", "Acme", "Retail", "Active")],
                                      "customer_id string, customer_name string, customer_type string, account_status string")
    routes = spark.createDataFrame([("R1", "Austin", "TX", "Dallas", "TX")],
                                   "route_id string, origin_city string, origin_state string, destination_city string, destination_state string")
    # Three events for L1: a naive join would count L1's revenue three times.
    events = spark.createDataFrame(
        [("E1", "L1", True, 10), ("E2", "L1", False, 20), ("E3", "L1", True, 0), ("E4", "L2", True, 5)],
        "event_id string, load_id string, on_time_flag boolean, detention_minutes int",
    )
    return loads, customers, routes, events


def test_load_performance_has_no_fan_out(small_silver):
    loads, customers, routes, events = small_silver
    mart = gold.load_performance(loads, customers, routes, events)
    assert mart.count() == 2
    assert mart.agg({"revenue": "sum"}).first()[0] == 1500.0
    l1 = mart.filter("load_id = 'L1'").first()
    assert (l1.total_delivery_events, l1.on_time_events) == (3, 2)


def test_delivery_mart_does_not_carry_revenue(spark, small_silver):
    loads, _, _, events = small_silver
    events = events.selectExpr("*", "'T1' as trip_id", "'F1' as facility_id", "'PICKUP' as event_type",
                               "'x' as location_city", "'TX' as location_state",
                               "current_timestamp() as scheduled_datetime", "current_timestamp() as actual_datetime")
    trips = spark.createDataFrame([("T1", "D1", "K1", "Done")], "trip_id string, driver_id string, truck_id string, trip_status string")
    facilities = spark.createDataFrame([("F1", "Hub", "DC")], "facility_id string, facility_name string, facility_type string")
    mart = gold.delivery_performance(events, loads, trips, facilities)
    assert "revenue" not in mart.columns
    assert mart.count() == 4


def test_check_grain_fails_on_duplicate_key(spark):
    df = spark.createDataFrame([("A",), ("A",)], "k string")
    with pytest.raises(DataQualityError, match="grain broken"):
        check_grain(df, "k", "t")


def test_check_grain_fails_on_empty_table(spark):
    with pytest.raises(DataQualityError, match="zero rows"):
        check_grain(spark.createDataFrame([], "k string"), "k", "t")


def test_reconcile_revenue_catches_fan_out(spark, small_silver):
    loads, customers, routes, events = small_silver
    good = {
        "gold_load_performance": gold.load_performance(loads, customers, routes, events),
        "gold_customer_performance": gold.customer_performance(loads, customers),
    }
    assert reconcile_revenue(loads, good) == 1500.0

    fanned_out = dict(good, gold_load_performance=loads.join(events.select("load_id"), "load_id"))
    with pytest.raises(DataQualityError, match="revenue mismatch"):
        reconcile_revenue(loads, fanned_out)


def test_daily_mart_groups_by_scheduled_day(spark):
    events = spark.createDataFrame(
        [("E1", "2026-01-01 22:00:00", "2026-01-02 03:00:00", False, 0),   # due Jan 1, delivered Jan 2 (late)
         ("E2", "2026-01-01 08:00:00", "2026-01-01 08:00:00", True, 0)],
        "event_id string, scheduled_datetime string, actual_datetime string, on_time_flag boolean, detention_minutes int",
    ).selectExpr("*", "to_timestamp(scheduled_datetime) as s").drop("scheduled_datetime").withColumnRenamed("s", "scheduled_datetime")
    [row] = gold.daily_operations(events).collect()
    assert (str(row.service_date), row.total_events, row.on_time_rate) == ("2026-01-01", 2, 50.0)


def _row(**overrides):
    row = {"batch_id": "b1", "table_name": "loads", "bronze_rows": 100, "quarantined": 3,
           "duplicates": 2, "inserted": 90, "updated": 4, "unchanged": 1}
    row.update(overrides)
    return row


def test_reconcile_batch_passes_when_every_row_is_accounted_for():
    reconcile_batch(_row())


def test_reconcile_batch_fails_when_a_row_goes_missing():
    with pytest.raises(DataQualityError, match="accounted=99"):
        reconcile_batch(_row(inserted=89))


def test_quarantine_rate_gate():
    check_quarantine_rate(_row(), max_rate=0.05)
    with pytest.raises(DataQualityError, match="Silver was NOT updated"):
        check_quarantine_rate(_row(quarantined=6, inserted=87), max_rate=0.05)
    check_quarantine_rate(_row(bronze_rows=0, quarantined=0, duplicates=0, inserted=0, updated=0, unchanged=0), 0.05)
