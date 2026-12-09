import pytest

from swiftroute import gold
from swiftroute.quality import DataQualityError, check_grain, reconcile_revenue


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
