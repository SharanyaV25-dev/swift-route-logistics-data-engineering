"""Data-quality gates. Each one raises DataQualityError so the run fails loudly."""
from typing import Dict

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class DataQualityError(Exception):
    pass


def check_grain(df: DataFrame, key: str, name: str) -> int:
    """Fail if the table is empty or if `key` is not unique. Returns the row count."""
    stats = df.agg(F.count("*").alias("rows"), F.countDistinct(key).alias("keys"), F.count(key).alias("non_null")).first()
    if stats["rows"] == 0:
        raise DataQualityError(f"{name}: zero rows")
    if stats["rows"] != stats["keys"] or stats["non_null"] != stats["rows"]:
        raise DataQualityError(
            f"{name}: grain broken on '{key}' (rows={stats['rows']}, distinct={stats['keys']}, non_null={stats['non_null']})"
        )
    return stats["rows"]


def check_gold_grain(gold: Dict[str, DataFrame], grain: Dict[str, str]) -> Dict[str, int]:
    return {name: check_grain(gold[name], key, name) for name, key in grain.items()}


def _total(df: DataFrame, column: str) -> float:
    return df.agg(F.round(F.sum(column), 2)).first()[0] or 0.0


def reconcile_revenue(silver_loads: DataFrame, gold: Dict[str, DataFrame], tolerance: float = 0.01) -> float:
    """Revenue must be identical in Silver and in every Gold mart that carries it.

    Catches join fan-out (revenue too high) and dropped rows (too low).
    """
    expected = _total(silver_loads, "revenue")
    actual = {
        "gold_load_performance": _total(gold["gold_load_performance"], "revenue"),
        "gold_customer_performance": _total(gold["gold_customer_performance"], "total_revenue"),
    }
    bad = {k: v for k, v in actual.items() if abs(v - expected) > tolerance}
    if bad:
        raise DataQualityError(f"revenue mismatch: silver={expected} gold={bad}")
    return expected


def reconcile_batch(row: Dict) -> None:
    """Every Bronze row of a batch must end up in exactly one bucket:

        bronze = quarantined + duplicates + inserted + updated + unchanged

    `duplicates` is counted independently of the transformation and the
    change buckets come from a join with the stored table, so a step that
    drops rows, or a join that fans out, makes this fail.
    """
    accounted = row["quarantined"] + row["duplicates"] + row["inserted"] + row["updated"] + row["unchanged"]
    if accounted != row["bronze_rows"]:
        raise DataQualityError(
            f"{row['table_name']} batch {row['batch_id']}: bronze={row['bronze_rows']} but accounted={accounted} {row}"
        )


def check_quarantine_rate(row: Dict, max_rate: float) -> None:
    """Fail when a feed is broken instead of quietly quarantining most of it."""
    if row["bronze_rows"] and row["quarantined"] / row["bronze_rows"] > max_rate:
        raise DataQualityError(
            f"{row['table_name']} batch {row['batch_id']}: quarantined {row['quarantined']}/{row['bronze_rows']} "
            f"rows (> {max_rate:.0%}). Silver was NOT updated; inspect the quarantine table."
        )
