"""Silver -> Gold: business marts, one function per mart.

Every function takes the Silver tables it needs and returns one DataFrame
at a stated grain (see config.GOLD_GRAIN). The grain is checked after the
build in quality.check_grain, so a bad join fails the run instead of being
hidden by a dropDuplicates.
"""
from typing import Dict

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def on_time_count_expr():
    """1 for an on-time event, else 0 (a NULL flag counts as not on time)."""
    return F.when(F.col("on_time_flag") == True, 1).otherwise(0)  # noqa: E712


def load_performance(loads: DataFrame, customers: DataFrame, routes: DataFrame, events: DataFrame) -> DataFrame:
    """Grain: one row per load_id.

    Events are aggregated to load_id BEFORE the join. Joining 5 events per
    load directly would repeat each load's revenue 5 times (fan-out).
    """
    events_by_load = events.groupBy("load_id").agg(
        F.count("*").alias("total_delivery_events"),
        F.sum(on_time_count_expr()).alias("on_time_events"),
        F.round(F.sum("detention_minutes"), 2).alias("total_detention_minutes"),
    )
    return (
        loads
        .join(customers.select("customer_id", "customer_name", "customer_type", "account_status"), "customer_id", "left")
        .join(routes.select("route_id", "origin_city", "origin_state", "destination_city", "destination_state"), "route_id", "left")
        .join(events_by_load, "load_id", "left")
        .withColumn("total_delivery_events", F.coalesce("total_delivery_events", F.lit(0)))
        .withColumn("on_time_events", F.coalesce("on_time_events", F.lit(0)))
        .withColumn("total_detention_minutes", F.coalesce("total_detention_minutes", F.lit(0.0)))
        .select(
            "load_id", "customer_id", "customer_name", "customer_type", "account_status",
            "route_id", "origin_city", "origin_state", "destination_city", "destination_state",
            "load_date", "load_type", "weight_lbs", "pieces", "revenue", "load_status", "booking_type",
            "total_delivery_events", "on_time_events", "total_detention_minutes",
        )
    )


def delivery_performance(events: DataFrame, loads: DataFrame, trips: DataFrame, facilities: DataFrame) -> DataFrame:
    """Grain: one row per event_id.

    Revenue is deliberately NOT carried down to event grain: it would repeat
    for every event of a load and inflate SUM(revenue) about 5x.
    """
    return (
        events
        .join(loads.select("load_id", "customer_id"), "load_id", "left")
        .join(trips.select("trip_id", "driver_id", "truck_id", "trip_status"), "trip_id", "left")
        .join(facilities.select("facility_id", "facility_name", "facility_type"), "facility_id", "left")
        .select(
            "event_id", "load_id", "trip_id", "customer_id", "driver_id", "truck_id", "event_type",
            "facility_id", "facility_name", "facility_type", "location_city", "location_state",
            "scheduled_datetime", "actual_datetime", "detention_minutes", "on_time_flag", "trip_status",
        )
    )


def driver_performance(trips: DataFrame, drivers: DataFrame) -> DataFrame:
    """Grain: one row per driver_id (drivers with at least one trip)."""
    return (
        trips.groupBy("driver_id").agg(
            F.count("*").alias("total_trips"),
            F.sum("actual_distance_miles").alias("total_distance_miles"),
            F.avg("actual_distance_miles").alias("avg_distance_miles"),
            F.avg("actual_duration_hours").alias("avg_duration_hours"),
            F.sum("fuel_gallons_used").alias("total_fuel_gallons"),
            F.avg("fuel_gallons_used").alias("avg_fuel_gallons"),
            F.sum("idle_time_hours").alias("total_idle_time_hours"),
            F.avg("idle_time_hours").alias("avg_idle_time_hours"),
        )
        .join(
            drivers.select(
                "driver_id",
                F.concat_ws(" ", "first_name", "last_name").alias("driver_name"),
                "employment_status", "years_experience",
            ),
            "driver_id", "left",
        )
        .withColumn("fuel_efficiency_miles_per_gallon", F.round(F.col("total_distance_miles") / F.col("total_fuel_gallons"), 2))
        .select(
            "driver_id", "driver_name", "employment_status", "years_experience", "total_trips",
            "total_distance_miles", "avg_distance_miles", "avg_duration_hours", "total_fuel_gallons",
            "avg_fuel_gallons", "fuel_efficiency_miles_per_gallon", "total_idle_time_hours", "avg_idle_time_hours",
        )
    )


def truck_performance(trips: DataFrame, trucks: DataFrame) -> DataFrame:
    """Grain: one row per truck_id (trucks with at least one trip)."""
    return (
        trips.groupBy("truck_id").agg(
            F.count("*").alias("total_trips"),
            F.sum("actual_distance_miles").alias("total_distance_miles"),
            F.avg("actual_distance_miles").alias("avg_distance_miles"),
            F.sum("fuel_gallons_used").alias("total_fuel_gallons"),
            F.avg("fuel_gallons_used").alias("avg_fuel_per_trip_gallons"),
            F.sum("idle_time_hours").alias("total_idle_time_hours"),
            F.avg("idle_time_hours").alias("avg_idle_time_hours"),
        )
        .join(
            trucks.select("truck_id", "unit_number", "make", "model_year", "fuel_type", "tank_capacity_gallons", "status"),
            "truck_id", "left",
        )
        .withColumn(
            "fuel_efficiency_miles_per_gallon",
            F.when(F.col("total_fuel_gallons") > 0, F.round(F.col("total_distance_miles") / F.col("total_fuel_gallons"), 2))
            .otherwise(F.lit(0)),
        )
        .select(
            "truck_id", "unit_number", "make", "model_year", "fuel_type", "tank_capacity_gallons", "status",
            "total_trips", "total_distance_miles", "avg_distance_miles", "total_fuel_gallons",
            "avg_fuel_per_trip_gallons", "fuel_efficiency_miles_per_gallon", "total_idle_time_hours", "avg_idle_time_hours",
        )
    )


def facility_performance(events: DataFrame, facilities: DataFrame) -> DataFrame:
    """Grain: one row per facility_id."""
    return (
        events.groupBy("facility_id").agg(
            F.count("*").alias("total_events"),
            F.sum(on_time_count_expr()).alias("on_time_events"),
            F.avg("detention_minutes").alias("avg_detention_minutes"),
        )
        .join(facilities.select("facility_id", "facility_name", "city", "state"), "facility_id", "left")
        .withColumn("on_time_rate", F.round(F.col("on_time_events") / F.col("total_events") * 100, 2))
        .select("facility_id", "facility_name", "city", "state", "total_events", "on_time_events", "on_time_rate", "avg_detention_minutes")
    )


def route_performance(trips: DataFrame, loads: DataFrame, routes: DataFrame) -> DataFrame:
    """Grain: one row per route_id (a trip gets its route through its load)."""
    return (
        trips.join(loads.select("load_id", "route_id"), "load_id", "left")
        .groupBy("route_id").agg(
            F.count("*").alias("total_trips"),
            F.avg("actual_duration_hours").alias("avg_trip_duration_hours"),
            F.avg("actual_distance_miles").alias("avg_actual_distance_miles"),
            F.avg("fuel_gallons_used").alias("avg_fuel_consumed_gallons"),
        )
        .join(
            routes.select(
                "route_id", "origin_city", "origin_state", "destination_city", "destination_state",
                "typical_distance_miles", "typical_transit_days",
            ),
            "route_id", "left",
        )
        .withColumn("fuel_efficiency_miles_per_gallon", F.round(F.col("avg_actual_distance_miles") / F.col("avg_fuel_consumed_gallons"), 2))
        .select(
            "route_id", "origin_city", "origin_state", "destination_city", "destination_state",
            "typical_distance_miles", "typical_transit_days", "total_trips", "avg_trip_duration_hours",
            "avg_actual_distance_miles", "avg_fuel_consumed_gallons", "fuel_efficiency_miles_per_gallon",
        )
    )


def customer_performance(loads: DataFrame, customers: DataFrame) -> DataFrame:
    """Grain: one row per customer_id (customers with at least one load)."""
    return (
        loads.groupBy("customer_id").agg(
            F.count("*").alias("total_loads"),
            F.sum("revenue").alias("total_revenue"),
            F.avg("weight_lbs").alias("avg_load_weight_lbs"),
            F.sum("pieces").alias("total_pieces"),
        )
        .join(customers.select("customer_id", "customer_name", "customer_type", "account_status"), "customer_id", "left")
        .withColumn("avg_revenue_per_load", F.round(F.col("total_revenue") / F.col("total_loads"), 2))
        .select(
            "customer_id", "customer_name", "customer_type", "account_status", "total_loads",
            "total_revenue", "avg_revenue_per_load", "avg_load_weight_lbs", "total_pieces",
        )
    )


def daily_operations(events: DataFrame) -> DataFrame:
    """Grain: one row per service_date (the day the stop was SCHEDULED).

    An SLA report asks "of the stops due on day X, how many were on time?".
    Grouping by actual arrival date would move a late delivery into the day
    it finally happened and make the late day look better than it was.
    Late-arriving events restate their original service_date, which is why
    Gold is rebuilt in full on every run.
    """
    return (
        events.groupBy(F.col("scheduled_datetime").cast("date").alias("service_date")).agg(
            F.count("*").alias("total_events"),
            F.sum(on_time_count_expr()).alias("on_time_events"),
            F.avg("detention_minutes").alias("avg_detention_minutes"),
        )
        .withColumn("on_time_rate", F.round(F.col("on_time_events") / F.col("total_events") * 100, 2))
        .select("service_date", "total_events", "on_time_events", "on_time_rate", "avg_detention_minutes")
    )


def build_gold(silver: Dict[str, DataFrame]) -> Dict[str, DataFrame]:
    """Build all marts from the Silver tables. Keys match config.GOLD_GRAIN."""
    s = silver
    return {
        "gold_load_performance": load_performance(s["loads"], s["customers"], s["routes"], s["delivery_events"]),
        "gold_delivery_performance": delivery_performance(s["delivery_events"], s["loads"], s["trips"], s["facilities"]),
        "gold_driver_performance": driver_performance(s["trips"], s["drivers"]),
        "gold_truck_performance": truck_performance(s["trips"], s["trucks"]),
        "gold_facility_performance": facility_performance(s["delivery_events"], s["facilities"]),
        "gold_route_performance": route_performance(s["trips"], s["loads"], s["routes"]),
        "gold_customer_performance": customer_performance(s["loads"], s["customers"]),
        "gold_daily_operations": daily_operations(s["delivery_events"]),
    }
