from swiftroute.config import SPECS
from swiftroute.silver import (
    build_silver_table,
    classify_changes,
    count_duplicates,
    deduplicate_latest,
    derive_on_time_flag,
    split_by_foreign_key,
    standardize,
    zero_revenue_for_cancelled,
)

LOAD_COLS = "load_id string, customer_id string, route_id string, load_date string, " \
            "weight_lbs string, pieces string, revenue string, load_status string, updated_at string"


def _parents(spark):
    return {
        "customers": spark.createDataFrame([("C1",)], "customer_id string"),
        "routes": spark.createDataFrame([("R1",)], "route_id string"),
    }


def test_standardize_casts_and_cleans(spark):
    df = spark.createDataFrame([(" L1 ", "C1", "R1", "2025-01-31", "100.5", "3", "250", "Completed", "2026-10-01 06:00:00")], LOAD_COLS)
    out = standardize(df, SPECS["loads"])
    row = out.first()
    assert row.load_id == "L1"
    assert row.weight_lbs == 100.5 and row.pieces == 3 and row.revenue == 250.0
    assert str(row.load_date) == "2025-01-31"
    # Compare inside Spark: collect() converts timestamps to the laptop's timezone.
    assert dict(out.dtypes)["updated_at"] == "timestamp"
    assert out.selectExpr("date_format(updated_at, 'yyyy-MM-dd HH:mm')").first()[0] == "2026-10-01 06:00"


def test_dedup_keeps_newest_version(spark):
    df = spark.createDataFrame(
        [("L1", "2025-01-01", 100.0), ("L1", "2025-01-03", 300.0), ("L1", "2025-01-02", 200.0), ("L2", "2025-01-01", 50.0)],
        "load_id string, updated_at string, revenue double",
    )
    out = {r.load_id: r.revenue for r in deduplicate_latest(df, "load_id", ["updated_at"]).collect()}
    assert out == {"L1": 300.0, "L2": 50.0}


def test_dedup_is_deterministic_without_recency_column(spark):
    df = spark.createDataFrame([("L1", 100.0), ("L1", 200.0)], "load_id string, revenue double")
    picks = {deduplicate_latest(df.repartition(4), "load_id").first().revenue for _ in range(3)}
    assert picks == {200.0}


def test_cancelled_load_earns_zero(spark):
    df = spark.createDataFrame([("L1", "CANCELLED", 500.0), ("L2", "Completed", 500.0)], "load_id string, load_status string, revenue double")
    assert {r.load_id: r.revenue for r in zero_revenue_for_cancelled(df).collect()} == {"L1": 0.0, "L2": 500.0}


def test_on_time_flag_is_derived_and_early_counts_as_on_time(spark):
    df = spark.createDataFrame(
        [("E1", "2026-01-01 10:00:00", "2026-01-01 09:15:00", False),   # early, source flag wrong
         ("E2", "2026-01-01 10:00:00", "2026-01-01 10:00:00", False),   # exactly on time
         ("E3", "2026-01-01 10:00:00", "2026-01-01 11:00:00", True)],   # late, source flag wrong
        "event_id string, scheduled_datetime string, actual_datetime string, on_time_flag boolean",
    ).selectExpr("event_id", "to_timestamp(scheduled_datetime) scheduled_datetime",
                 "to_timestamp(actual_datetime) actual_datetime", "on_time_flag")
    assert {r.event_id: r.on_time_flag for r in derive_on_time_flag(df).collect()} == {"E1": True, "E2": True, "E3": False}


def test_foreign_key_split_treats_null_as_orphan(spark):
    child = spark.createDataFrame([("L1", "C1"), ("L2", "C9"), ("L3", None)], "load_id string, customer_id string")
    parent = spark.createDataFrame([("C1",)], "customer_id string")
    kept, orphans = split_by_foreign_key(child, "customer_id", parent)
    assert {r.load_id for r in kept.collect()} == {"L1"}
    assert {r.load_id for r in orphans.collect()} == {"L2", "L3"}


def test_broken_newest_correction_is_quarantined_not_replaced_by_stale_row(spark):
    """D6: dedup BEFORE validation. The newest version wins the dedup, fails
    the rule, and goes to quarantine. The older valid version must NOT sneak
    back into Silver as if nothing happened."""
    bronze = spark.createDataFrame(
        [("L1", "C1", "R1", "2025-01-01", "100", "1", "500", "Completed", "2026-10-01 06:00:00"),
         ("L1", "C1", "R1", "2025-01-01", "-1", "1", "500", "Completed", "2026-10-02 06:00:00")],
        LOAD_COLS,
    )
    result = build_silver_table(bronze, SPECS["loads"], _parents(spark))
    assert result.candidates.count() == 0
    rejected = {reason: df.count() for reason, df in result.rejected}
    assert rejected["invalid_business_values"] == 1


def test_every_bronze_row_lands_in_exactly_one_bucket(spark):
    bronze = spark.createDataFrame(
        [
            ("L1", "C1", "R1", "2025-01-01", "100", "1", "500", "Completed", "2026-10-01 06:00:00"),
            ("L1", "C1", "R1", "2025-01-01", "100", "1", "600", "Completed", "2026-10-02 06:00:00"),  # newer version
            ("", "C1", "R1", "2025-01-01", "100", "1", "500", "Completed", "2026-10-01 06:00:00"),    # missing PK
            ("L2", "C1", "R1", "2025-01-01", "-5", "1", "500", "Completed", "2026-10-01 06:00:00"),   # invalid weight
            ("L3", "C9", "R1", "2025-01-01", "100", "1", "500", "Completed", "2026-10-01 06:00:00"),  # unknown customer
        ],
        LOAD_COLS,
    )
    result = build_silver_table(bronze, SPECS["loads"], _parents(spark))

    rejected = {reason: df.count() for reason, df in result.rejected}
    assert rejected == {"missing_primary_key": 1, "invalid_business_values": 1,
                        "invalid_customer_fk": 1, "invalid_route_fk": 0}
    assert [(r.load_id, r.revenue) for r in result.candidates.collect()] == [("L1", 600.0)]
    duplicates = count_duplicates(bronze, SPECS["loads"])
    assert duplicates == 1
    assert bronze.count() == result.candidates.count() + sum(rejected.values()) + duplicates


def test_classify_changes_uses_strictly_newer_rule(spark):
    stored = spark.createDataFrame([("L1", "2026-10-01"), ("L2", "2026-10-01")], "load_id string, updated_at string")
    incoming = spark.createDataFrame(
        [("L1", "2026-10-02"),   # newer -> update
         ("L2", "2026-10-01"),   # same version re-sent -> unchanged
         ("L3", "2026-10-02")],  # new key -> insert
        "load_id string, updated_at string",
    )
    out = {r.load_id: r._change for r in classify_changes(incoming, stored, "load_id", "updated_at").collect()}
    assert out == {"L1": "update", "L2": "unchanged", "L3": "insert"}
