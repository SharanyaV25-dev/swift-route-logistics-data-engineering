from swiftroute.config import SPECS
from swiftroute.silver import (
    build_silver_table,
    deduplicate_latest,
    split_by_foreign_key,
    standardize,
    zero_revenue_for_cancelled,
)

LOAD_COLS = "load_id string, customer_id string, route_id string, load_date string, " \
            "weight_lbs string, pieces string, revenue string, load_status string"


def test_standardize_casts_and_cleans(spark):
    df = spark.createDataFrame([(" L1 ", "C1", "R1", "2025-01-31", "100.5", "3", "250", "Completed")], LOAD_COLS)
    row = standardize(df, SPECS["loads"]).first()
    assert row.load_id == "L1"
    assert row.weight_lbs == 100.5 and row.pieces == 3 and row.revenue == 250.0
    assert str(row.load_date) == "2025-01-31"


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


def test_foreign_key_split_treats_null_as_orphan(spark):
    child = spark.createDataFrame([("L1", "C1"), ("L2", "C9"), ("L3", None)], "load_id string, customer_id string")
    parent = spark.createDataFrame([("C1",)], "customer_id string")
    kept, orphans = split_by_foreign_key(child, "customer_id", parent)
    assert {r.load_id for r in kept.collect()} == {"L1"}
    assert {r.load_id for r in orphans.collect()} == {"L2", "L3"}


def test_every_bronze_row_is_accounted_for(spark):
    """bronze = silver + quarantined + duplicates removed."""
    bronze = spark.createDataFrame(
        [
            ("L1", "C1", "R1", "2025-01-01", "100", "1", "500", "Completed"),
            ("L1", "C1", "R1", "2025-01-02", "100", "1", "600", "Completed"),  # newer duplicate
            ("", "C1", "R1", "2025-01-01", "100", "1", "500", "Completed"),    # missing PK
            ("L2", "C1", "R1", "2025-01-01", "-5", "1", "500", "Completed"),   # invalid weight
            ("L3", "C9", "R1", "2025-01-01", "100", "1", "500", "Completed"),  # unknown customer
        ],
        LOAD_COLS,
    )
    parents = {
        "customers": spark.createDataFrame([("C1",)], "customer_id string"),
        "routes": spark.createDataFrame([("R1",)], "route_id string"),
    }
    result = build_silver_table(bronze, SPECS["loads"], parents)

    rejected = {reason: df.count() for reason, df in result.rejected}
    assert rejected == {"missing_primary_key": 1, "invalid_business_values": 1,
                        "invalid_customer_fk": 1, "invalid_route_fk": 0}
    clean = result.clean.collect()
    assert [(r.load_id, r.revenue) for r in clean] == [("L1", 600.0)]
    assert bronze.count() == len(clean) + sum(rejected.values()) + 1  # 1 duplicate removed
