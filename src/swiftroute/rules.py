"""Business rules, each written ONCE as a boolean Column expression.

The old code had a get_valid_X and a get_invalid_X function per table. Two
hand-written filters can drift apart and silently drop rows that match
neither. Here each rule is a single predicate and `split_by_rule` derives both
sides from it, so valid + invalid always equals the input.
"""
from typing import Callable, Dict, Tuple

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from swiftroute.config import EARLY_ARRIVAL_TOLERANCE_HOURS


def clean_id(column: str) -> Column:
    """Trim an ID; empty or whitespace-only strings become NULL."""
    trimmed = F.trim(F.col(column))
    return F.when(trimmed == "", None).otherwise(trimmed)


def load_is_valid() -> Column:
    return F.col("weight_lbs").isNotNull() & (F.col("weight_lbs") > 0) & \
        F.col("revenue").isNotNull() & (F.col("revenue") >= 0)


def trip_is_valid() -> Column:
    duration, idle = F.col("actual_duration_hours"), F.col("idle_time_hours")
    return duration.isNotNull() & idle.isNotNull() & (duration >= 0) & (idle >= 0) & (idle <= duration)


def event_is_valid() -> Column:
    """Both timestamps present, and not absurdly early.

    Arriving before schedule is GOOD service, not bad data, so early arrivals
    are valid up to EARLY_ARRIVAL_TOLERANCE_HOURS. Beyond that the source
    clock is wrong (the injected defects are exactly 24 h early).
    """
    scheduled, actual = F.col("scheduled_datetime"), F.col("actual_datetime")
    earliest_plausible = scheduled - F.expr(f"INTERVAL {EARLY_ARRIVAL_TOLERANCE_HOURS} HOURS")
    return scheduled.isNotNull() & actual.isNotNull() & (actual >= earliest_plausible)


VALIDITY_RULES: Dict[str, Callable[[], Column]] = {
    "loads": load_is_valid,
    "trips": trip_is_valid,
    "delivery_events": event_is_valid,
}


def split_by_rule(df: DataFrame, rule: Column) -> Tuple[DataFrame, DataFrame]:
    """Return (rows where rule is true, every other row).

    coalesce(rule, false) turns a NULL result into "invalid", so a row can
    never fall through both filters.
    """
    passed = F.coalesce(rule, F.lit(False))
    return df.filter(passed), df.filter(~passed)
