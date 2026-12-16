"""Orchestration shared by the local runner and the Glue jobs.

run_silver_batch: for each table, in dependency order
    1. read the batch from Bronze
    2. build candidates + rejected rows        (silver.build_silver_table)
    3. count where every row went, and check the counts add up  (reconcile_batch)
    4. write rejected rows to quarantine        (append-only, per batch)
    5. stop if too many rows were rejected       (check_quarantine_rate)
    6. MERGE candidates into Silver              (newest version wins)

run_gold: rebuild every mart from current Silver, then check grain and revenue.
"""
from datetime import datetime, timezone
from typing import Dict, List

from pyspark.sql import SparkSession

from swiftroute import gold, io, quality, silver
from swiftroute.config import (
    GOLD_GRAIN,
    MAX_QUARANTINE_RATE,
    SILVER_TABLES,
    VERSION_COLUMN,
    Settings,
)


def _maybe_cache(df, settings: Settings):
    """Cache reused DataFrames where allowed. Without the cache Spark simply
    recomputes them: slower, same result. (Databricks serverless forbids it.)"""
    return df.cache() if settings.use_cache else df


def run_silver_batch(
    spark: SparkSession, settings: Settings, batch_id: str, specs=SILVER_TABLES, max_quarantine_rate=MAX_QUARANTINE_RATE
) -> List[Dict]:
    io.ensure_namespaces(spark, settings)
    run_ts = datetime.now(timezone.utc).isoformat()
    report = []

    for spec in specs:
        target = settings.silver_table(spec.name)
        bronze = _maybe_cache(io.read_bronze(spark, settings, spec.name, batch_id), settings)
        # FK parents are the CURRENT Silver tables, already updated by this batch.
        parents = {fk.parent: spark.table(settings.silver_table(fk.parent)) for fk in spec.foreign_keys}

        result = silver.build_silver_table(bronze, spec, parents)
        candidates = _maybe_cache(result.candidates, settings)
        rejected = _maybe_cache(silver.label_rejected(result.rejected, run_ts), settings)

        io.create_if_missing(spark, candidates, target, settings=settings)
        classified = _maybe_cache(
            silver.classify_changes(candidates, spark.table(target), spec.primary_key, VERSION_COLUMN), settings
        )
        changes = {r["_change"]: r["count"] for r in classified.groupBy("_change").count().collect()}
        # Only real changes go to MERGE. Iceberg (copy-on-write) rewrites every
        # data file a matched row lives in, so merging 500 unchanged re-sent
        # rows would rewrite most of the table for nothing.
        changed = classified.filter("_change != 'unchanged'").drop("_change", "_stored_version")
        row = {
            "batch_id": batch_id,
            "table_name": spec.name,
            "bronze_rows": bronze.count(),
            "quarantined": rejected.count(),
            "duplicates": silver.count_duplicates(bronze, spec),
            "inserted": changes.get("insert", 0),
            "updated": changes.get("update", 0),
            "unchanged": changes.get("unchanged", 0),
        }
        quality.reconcile_batch(row)

        io.replace_batch_partition(spark, rejected, settings.quarantine_table(spec.name), batch_id, settings)
        quality.check_quarantine_rate(row, max_quarantine_rate)
        if row["inserted"] or row["updated"]:
            io.merge_by_key(spark, changed, target, spec.primary_key, VERSION_COLUMN)

        row["silver_rows_after"] = spark.table(target).count()
        report.append(row)
        if settings.use_cache:
            for df in (bronze, candidates, rejected, classified):
                df.unpersist()

    return report


def run_gold(spark: SparkSession, settings: Settings) -> Dict:
    """Full rebuild of every mart (decision D5), then the quality gates."""
    io.ensure_namespaces(spark, settings)
    silver_tables = {s.name: spark.table(settings.silver_table(s.name)) for s in SILVER_TABLES}
    for name, df in gold.build_gold(silver_tables).items():
        io.replace_table(df, settings.gold_table(name), settings)

    written = {name: spark.table(settings.gold_table(name)) for name in GOLD_GRAIN}
    return {
        "rows": quality.check_gold_grain(written, GOLD_GRAIN),
        "revenue": quality.reconcile_revenue(silver_tables["loads"], written),
    }
