"""Bronze batch -> Silver candidates: pure DataFrame logic, no I/O.

For ONE table and ONE batch, `build_silver_table` runs:

    standardize -> missing PK -> dedup (newest wins) -> business rule
                -> policy (cancel / on-time) -> FK checks  => candidates

Dedup runs BEFORE validation (decision D6). If a carrier sends a valid row
and then a broken correction of it, the correction is the truth the source
now claims. Validating first would throw the correction away and silently
keep the stale row; deduplicating first sends the broken correction to
quarantine, where someone can see it.

Candidates are then merged into the Silver table by pipeline.py, which
uses `classify_changes` to count inserts / updates / unchanged rows.
"""
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from swiftroute.config import TableSpec
from swiftroute.rules import VALIDITY_RULES, clean_id, split_by_rule


@dataclass
class SilverTableResult:
    candidates: DataFrame
    # (reason, rejected rows) in the order the checks ran
    rejected: List[Tuple[str, DataFrame]] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Individual steps (each one is unit-tested on its own)
# ---------------------------------------------------------------------------


def standardize(df: DataFrame, spec: TableSpec) -> DataFrame:
    """Apply type casts, clean ID columns, parse dates and timestamps."""
    for column, dtype in spec.casts.items():
        if column in df.columns:
            df = df.withColumn(column, F.col(column).cast(dtype))
    for column in spec.id_columns:
        df = df.withColumn(column, clean_id(column))
    for column in spec.date_columns:
        if column in df.columns:
            df = df.withColumn(column, F.to_date(column))
    for column in spec.timestamp_columns:
        if column in df.columns:
            df = df.withColumn(column, F.to_timestamp(column))
    return df


def deduplicate_latest(df: DataFrame, primary_key: str, recency_columns=()) -> DataFrame:
    """Keep one row per primary key: the one with the newest recency column.

    Remaining columns are added to the ORDER BY as tie-breakers so the result
    is deterministic: the same input always keeps the same row.
    """
    recency = [c for c in recency_columns if c in df.columns]
    tie_breakers = sorted(c for c in df.columns if c != primary_key and c not in recency)
    order = [F.col(c).desc_nulls_last() for c in recency + tie_breakers]
    window = Window.partitionBy(primary_key).orderBy(*order)
    return df.withColumn("_rn", F.row_number().over(window)).filter("_rn = 1").drop("_rn")


def zero_revenue_for_cancelled(loads: DataFrame) -> DataFrame:
    """A cancelled load earns nothing, whatever revenue the source sent."""
    return loads.withColumn(
        "revenue",
        F.when(F.upper(F.col("load_status")) == "CANCELLED", F.lit(0.0)).otherwise(F.col("revenue")),
    )


def derive_on_time_flag(events: DataFrame) -> DataFrame:
    """On time = arrived no later than scheduled (early counts as on time).

    The pipeline owns this definition instead of trusting each source
    system's flag. On the generated data it matches the source flag exactly.
    """
    return events.withColumn("on_time_flag", F.col("actual_datetime") <= F.col("scheduled_datetime"))


# Table-specific business policies, applied after validation.
POLICIES = {
    "loads": zero_revenue_for_cancelled,
    "delivery_events": derive_on_time_flag,
}


def split_by_foreign_key(child: DataFrame, column: str, parent: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Return (rows whose parent exists, orphan rows). NULL FKs are orphans."""
    keys = parent.select(F.col(column)).where(F.col(column).isNotNull()).distinct()
    return child.join(keys, on=column, how="left_semi"), child.join(keys, on=column, how="left_anti")


# ---------------------------------------------------------------------------
# One table, one batch
# ---------------------------------------------------------------------------


def build_silver_table(
    bronze: DataFrame, spec: TableSpec, parents: Optional[Dict[str, DataFrame]] = None
) -> SilverTableResult:
    parents = parents or {}
    result = SilverTableResult(candidates=None)

    df = standardize(bronze, spec)

    has_key = F.col(spec.primary_key).isNotNull()
    df, missing_key = df.filter(has_key), df.filter(~has_key)
    result.rejected.append(("missing_primary_key", missing_key))

    df = deduplicate_latest(df, spec.primary_key, spec.recency_columns)

    if spec.validity_rule:
        df, invalid = split_by_rule(df, VALIDITY_RULES[spec.validity_rule]())
        result.rejected.append((spec.invalid_reason, invalid))

    if spec.name in POLICIES:
        df = POLICIES[spec.name](df)

    for fk in spec.foreign_keys:
        df, orphans = split_by_foreign_key(df, fk.column, parents[fk.parent])
        result.rejected.append((fk.reason, orphans))

    result.candidates = df
    return result


def count_duplicates(bronze: DataFrame, spec: TableSpec) -> int:
    """Rows dedup will remove: keyed rows minus distinct keys.

    Computed independently of build_silver_table so the batch reconciliation
    is a real cross-check, not the same arithmetic done twice.
    """
    keyed = standardize(bronze, spec).filter(F.col(spec.primary_key).isNotNull())
    stats = keyed.agg(F.count("*").alias("rows"), F.countDistinct(spec.primary_key).alias("keys")).first()
    return stats["rows"] - stats["keys"]


def classify_changes(candidates: DataFrame, target: DataFrame, primary_key: str, version_column: str) -> DataFrame:
    """Tag each candidate as insert, update (newer version) or unchanged.

    Uses the same rule as the MERGE: a row only replaces the stored one when
    its version is strictly newer, so a re-sent old extract changes nothing.
    """
    stored = target.select(primary_key, F.col(version_column).alias("_stored_version"))
    return candidates.join(stored, primary_key, "left").withColumn(
        "_change",
        F.when(F.col("_stored_version").isNull(), "insert")
        .when(F.col(version_column) > F.col("_stored_version"), "update")
        .otherwise("unchanged"),
    )


def label_rejected(rejected: List[Tuple[str, DataFrame]], run_ts: str) -> DataFrame:
    """Union all rejected rows of one table with their reason and run time."""
    labelled = [
        df.withColumn("quarantine_reason", F.lit(reason)).withColumn("quarantined_at_utc", F.lit(run_ts))
        for reason, df in rejected
    ]
    out = labelled[0]
    for df in labelled[1:]:
        out = out.unionByName(df)
    return out
