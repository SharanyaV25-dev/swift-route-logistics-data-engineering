"""Checks the Airflow DAG runs through Athena, on the tables Glue just published.

This file only builds SQL and judges the result, so it has no Airflow or AWS
imports and the tests can run the same SQL on local Iceberg tables.

Glue already checks its own output. Asking again through Athena proves that a
different engine, reading the Glue Catalog like a real user, sees good tables.
"""
from typing import Dict, List, Sequence

# table -> the column that must be unique (one row per key)
SILVER_KEYS: Dict[str, str] = {
    "customers": "customer_id",
    "facilities": "facility_id",
    "routes": "route_id",
    "drivers": "driver_id",
    "trucks": "truck_id",
    "loads": "load_id",
    "trips": "trip_id",
    "delivery_events": "event_id",
}
GOLD_KEYS: Dict[str, str] = {
    "gold_load_performance": "load_id",
    "gold_delivery_performance": "event_id",
    "gold_driver_performance": "driver_id",
    "gold_truck_performance": "truck_id",
    "gold_facility_performance": "facility_id",
    "gold_route_performance": "route_id",
    "gold_customer_performance": "customer_id",
    "gold_daily_operations": "service_date",
}
REVENUE_TOLERANCE = 0.01


class ReconciliationError(Exception):
    pass


def key_check_sql(database: str, keys: Dict[str, str]) -> str:
    """One row per table: name, row count, distinct non-null keys."""
    return "\nUNION ALL\n".join(
        f"SELECT '{table}' AS table_name, COUNT(*) AS row_count, COUNT(DISTINCT {key}) AS key_count "
        f"FROM {database}.{table}"
        for table, key in keys.items()
    )


def revenue_sql(silver_db: str, gold_db: str) -> str:
    """One row: total revenue in Silver and in the two Gold marts that carry it."""
    return (
        f"SELECT (SELECT ROUND(SUM(revenue), 2) FROM {silver_db}.loads) AS silver_revenue, "
        f"(SELECT ROUND(SUM(revenue), 2) FROM {gold_db}.gold_load_performance) AS load_mart_revenue, "
        f"(SELECT ROUND(SUM(total_revenue), 2) FROM {gold_db}.gold_customer_performance) AS customer_mart_revenue"
    )


def check_keys(rows: Sequence[Sequence], keys: Dict[str, str]) -> Dict[str, int]:
    """Fail if a table is missing from the result, is empty, or has duplicate/null keys."""
    counts = {name: (int(row_count), int(key_count)) for name, row_count, key_count in rows}
    problems: List[str] = []
    for table in keys:
        if table not in counts:
            problems.append(f"{table}: no result")
            continue
        row_count, key_count = counts[table]
        if row_count == 0:
            problems.append(f"{table}: zero rows")
        elif row_count != key_count:
            problems.append(f"{table}: {row_count} rows but {key_count} distinct {keys[table]}")
    if problems:
        raise ReconciliationError("; ".join(problems))
    return {table: counts[table][0] for table in keys}


def check_revenue(row: Sequence) -> float:
    """Fail unless Silver, load mart and customer mart revenue are all the same."""
    if any(value is None for value in row):
        raise ReconciliationError(f"revenue missing (silver, load mart, customer mart): {list(row)}")
    silver, load_mart, customer_mart = (float(value) for value in row)
    if abs(load_mart - silver) > REVENUE_TOLERANCE or abs(customer_mart - silver) > REVENUE_TOLERANCE:
        raise ReconciliationError(
            f"revenue mismatch: silver={silver} load_mart={load_mart} customer_mart={customer_mart}"
        )
    return silver
