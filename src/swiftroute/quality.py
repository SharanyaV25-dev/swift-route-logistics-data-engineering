"""Data-quality gates. Each one raises DataQualityError so the run fails loudly."""
from typing import Dict, List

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


def silver_report(bronze_counts: Dict[str, int], silver_counts: Dict[str, int], quarantine_counts: Dict[str, int]) -> List[dict]:
    """One row per table. `removed_as_duplicate` is whatever is left over."""
    rows = []
    for table, bronze_n in bronze_counts.items():
        silver_n, quarantined_n = silver_counts[table], quarantine_counts.get(table, 0)
        rows.append({
            "table_name": table,
            "bronze_rows": bronze_n,
            "silver_rows": silver_n,
            "quarantined_rows": quarantined_n,
            "removed_as_duplicate": bronze_n - silver_n - quarantined_n,
        })
    return rows
