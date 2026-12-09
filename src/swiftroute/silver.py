"""Bronze -> Silver: standardize, quarantine bad rows, deduplicate, check FKs.

One generic function, `build_silver_table`, handles every table using its
TableSpec. The steps run in this order (kept identical to the original
scripts so this refactor changes no numbers; Phase 2 moves dedup first):

    standardize -> missing PK -> business rule -> dedup -> policy -> FK checks
"""
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable, Dict, List, Optional, Tuple

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from swiftroute.config import SILVER_TABLES, TableSpec
from swiftroute.rules import VALIDITY_RULES, clean_id, split_by_rule


@dataclass
class SilverTableResult:
    clean: DataFrame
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
    if "load_status" not in loads.columns:
        return loads
    return loads.withColumn(
        "revenue",
        F.when(F.upper(F.col("load_status")) == "CANCELLED", F.lit(0.0)).otherwise(F.col("revenue")),
    )


def split_by_foreign_key(child: DataFrame, column: str, parent: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Return (rows whose parent exists, orphan rows). NULL FKs are orphans."""
    keys = parent.select(F.col(column)).where(F.col(column).isNotNull()).distinct()
    return child.join(keys, on=column, how="left_semi"), child.join(keys, on=column, how="left_anti")


# ---------------------------------------------------------------------------
# One table, then all tables
# ---------------------------------------------------------------------------


def build_silver_table(
    bronze: DataFrame, spec: TableSpec, parents: Optional[Dict[str, DataFrame]] = None
) -> SilverTableResult:
    parents = parents or {}
    result = SilverTableResult(clean=None)

    df = standardize(bronze, spec)

    has_key = F.col(spec.primary_key).isNotNull()
    df, missing_key = df.filter(has_key), df.filter(~has_key)
    result.rejected.append(("missing_primary_key", missing_key))

    if spec.validity_rule:
        df, invalid = split_by_rule(df, VALIDITY_RULES[spec.validity_rule]())
        result.rejected.append((spec.invalid_reason, invalid))

    df = deduplicate_latest(df, spec.primary_key, spec.recency_columns)

    if spec.name == "loads":
        df = zero_revenue_for_cancelled(df)

    for fk in spec.foreign_keys:
        df, orphans = split_by_foreign_key(df, fk.column, parents[fk.parent])
        result.rejected.append((fk.reason, orphans))

    result.clean = df
    return result


Materialize = Callable[[str, DataFrame, DataFrame], DataFrame]


def _keep_in_memory(name: str, clean: DataFrame, quarantine: DataFrame) -> DataFrame:
    return clean


def build_silver(
    bronze: Dict[str, DataFrame], specs=SILVER_TABLES, materialize: Materialize = _keep_in_memory
) -> Tuple[Dict[str, DataFrame], Dict[str, DataFrame]]:
    """Build every Silver table in dependency order.

    `materialize(name, clean, quarantine)` is called as soon as a table is
    built and returns the DataFrame children should use as their FK parent.
    Runners pass a function that writes the table and reads it back, so
    `trips` checks against the stored `loads` table instead of re-running the
    whole `loads` transformation. Tests use the in-memory default.

    Returns (clean tables, quarantine tables). Each quarantine table holds all
    rejected rows of one source table with a `quarantine_reason` column.
    """
    clean: Dict[str, DataFrame] = {}
    quarantine: Dict[str, DataFrame] = {}
    run_ts = datetime.now(timezone.utc).isoformat()

    for spec in specs:
        result = build_silver_table(bronze[spec.name], spec, parents=clean)
        quarantine[spec.name] = _label_rejected(result.rejected, run_ts)
        clean[spec.name] = materialize(spec.name, result.clean, quarantine[spec.name])

    return clean, quarantine


def _label_rejected(rejected: List[Tuple[str, DataFrame]], run_ts: str) -> DataFrame:
    labelled = [
        df.withColumn("quarantine_reason", F.lit(reason)).withColumn("quarantined_at_utc", F.lit(run_ts))
        for reason, df in rejected
    ]
    out = labelled[0]
    for df in labelled[1:]:
        out = out.unionByName(df)
    return out
