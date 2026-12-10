from swiftroute.rules import clean_id, event_is_valid, load_is_valid, split_by_rule, trip_is_valid


def test_clean_id_trims_and_nulls_blanks(spark):
    df = spark.createDataFrame([(" L1 ",), ("",), ("   ",), (None,)], "id string")
    assert [r.id for r in df.select(clean_id("id").alias("id")).collect()] == ["L1", None, None, None]


def test_invalid_loads_are_flagged(spark):
    df = spark.createDataFrame(
        [("L1", 5000.0, 1500.0), ("L2", -10.0, 1500.0), ("L3", 5000.0, -50.0), ("L4", None, 1500.0)],
        "load_id string, weight_lbs double, revenue double",
    )
    valid, invalid = split_by_rule(df, load_is_valid())
    assert {r.load_id for r in valid.collect()} == {"L1"}
    assert {r.load_id for r in invalid.collect()} == {"L2", "L3", "L4"}


def test_split_never_loses_rows_when_rule_is_null(spark):
    # idle > duration is NULL when duration is NULL; the row must land in
    # "invalid", not disappear from both sides.
    df = spark.createDataFrame(
        [("T1", 5.0, 1.0), ("T2", None, 1.0), ("T3", 2.0, 3.0)],
        "trip_id string, actual_duration_hours double, idle_time_hours double",
    )
    valid, invalid = split_by_rule(df, trip_is_valid())
    assert valid.count() + invalid.count() == df.count()
    assert {r.trip_id for r in invalid.collect()} == {"T2", "T3"}


def test_early_arrival_within_tolerance_is_valid_but_24h_early_is_not(spark):
    df = spark.createDataFrame(
        [("E1", "2026-01-02 10:00:00", "2026-01-02 09:15:00"),   # 45 min early: real
         ("E2", "2026-01-02 10:00:00", "2026-01-01 10:00:00"),   # 24 h early: clock error
         ("E3", "2026-01-02 10:00:00", None)],
        "event_id string, scheduled_datetime string, actual_datetime string",
    ).selectExpr("event_id", "to_timestamp(scheduled_datetime) scheduled_datetime", "to_timestamp(actual_datetime) actual_datetime")
    valid, invalid = split_by_rule(df, event_is_valid())
    assert {r.event_id for r in valid.collect()} == {"E1"}
    assert {r.event_id for r in invalid.collect()} == {"E2", "E3"}
