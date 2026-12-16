"""Table specifications and environment settings.

A TableSpec describes *what* a Silver table needs (key, types, rules, parents).
silver.py reads these specs and applies the same steps to every table, so
adding a table means adding a spec, not copying 30 lines of transformation code.
"""
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

# ---------------------------------------------------------------------------
# Silver table specs
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ForeignKey:
    column: str          # column in this (child) table
    parent: str          # parent table name; its primary key must have the same name
    reason: str          # quarantine reason when the parent row does not exist


@dataclass(frozen=True)
class TableSpec:
    name: str
    primary_key: str
    # Columns that hold IDs: trimmed, and empty strings become NULL.
    id_columns: Tuple[str, ...] = ()
    # Numeric/boolean casts, e.g. {"revenue": "double"}.
    casts: Dict[str, str] = field(default_factory=dict)
    date_columns: Tuple[str, ...] = ()
    timestamp_columns: Tuple[str, ...] = ()
    # Dedup within a batch: when a key repeats, the row with the newest value
    # in these columns wins (checked in order; updated_at first).
    recency_columns: Tuple[str, ...] = ()
    # Name of a validity rule in rules.VALIDITY_RULES, plus its quarantine reason.
    validity_rule: Optional[str] = None
    invalid_reason: Optional[str] = None
    foreign_keys: Tuple[ForeignKey, ...] = ()
    is_fact: bool = False


# ---------------------------------------------------------------------------
# Pipeline-wide constants
# ---------------------------------------------------------------------------

VERSION_COLUMN = "updated_at"   # source system's last-change time; newest wins
BATCH_COLUMN = "_batch_id"      # which landing batch a row came from (lineage)
MAX_QUARANTINE_RATE = 0.05      # fail the batch if >5% of a table's rows are rejected
# An event recorded up to 12 h before schedule is a real early arrival;
# earlier than that is a clock/timezone error in the source system.
EARLY_ARRIVAL_TOLERANCE_HOURS = 12

# Order matters: parents are built before the children that reference them.
SILVER_TABLES: List[TableSpec] = [
    TableSpec(
        name="customers",
        primary_key="customer_id",
        id_columns=("customer_id",),
        casts={"annual_revenue_potential": "double"},
        date_columns=("contract_start_date",),
        timestamp_columns=("updated_at",),
        recency_columns=("updated_at", "contract_start_date"),
    ),
    TableSpec(
        name="facilities",
        primary_key="facility_id",
        id_columns=("facility_id",),
        casts={"latitude": "double", "longitude": "double"},
        timestamp_columns=("updated_at",),
        recency_columns=("updated_at",),
    ),
    TableSpec(
        name="routes",
        primary_key="route_id",
        id_columns=("route_id",),
        casts={
            "typical_distance_miles": "double",
            "base_rate_per_mile": "double",
            "fuel_surcharge_rate": "double",
            "typical_transit_days": "double",
        },
        timestamp_columns=("updated_at",),
        recency_columns=("updated_at",),
    ),
    TableSpec(
        name="drivers",
        primary_key="driver_id",
        id_columns=("driver_id",),
        casts={"years_experience": "int"},
        date_columns=("hire_date", "termination_date"),
        timestamp_columns=("updated_at",),
        recency_columns=("updated_at", "termination_date", "hire_date"),
    ),
    TableSpec(
        name="trucks",
        primary_key="truck_id",
        id_columns=("truck_id",),
        casts={"model_year": "int", "acquisition_mileage": "bigint", "tank_capacity_gallons": "double"},
        date_columns=("acquisition_date",),
        timestamp_columns=("updated_at",),
        recency_columns=("updated_at", "acquisition_date"),
    ),
    TableSpec(
        name="loads",
        primary_key="load_id",
        id_columns=("load_id", "customer_id", "route_id"),
        casts={"weight_lbs": "double", "pieces": "int", "revenue": "double"},
        date_columns=("load_date",),
        timestamp_columns=("updated_at",),
        recency_columns=("updated_at", "load_date"),
        validity_rule="loads",
        invalid_reason="invalid_business_values",
        foreign_keys=(
            ForeignKey("customer_id", "customers", "invalid_customer_fk"),
            ForeignKey("route_id", "routes", "invalid_route_fk"),
        ),
        is_fact=True,
    ),
    TableSpec(
        name="trips",
        primary_key="trip_id",
        id_columns=("trip_id", "load_id", "driver_id", "truck_id"),
        casts={
            "actual_distance_miles": "double",
            "actual_duration_hours": "double",
            "fuel_gallons_used": "double",
            "idle_time_hours": "double",
        },
        date_columns=("dispatch_date",),
        timestamp_columns=("updated_at",),
        recency_columns=("updated_at", "dispatch_date"),
        validity_rule="trips",
        invalid_reason="invalid_duration_metrics",
        foreign_keys=(
            ForeignKey("load_id", "loads", "invalid_load_fk"),
            ForeignKey("driver_id", "drivers", "invalid_driver_fk"),
            ForeignKey("truck_id", "trucks", "invalid_truck_fk"),
        ),
        is_fact=True,
    ),
    TableSpec(
        name="delivery_events",
        primary_key="event_id",
        id_columns=("event_id", "load_id", "trip_id", "facility_id"),
        casts={"detention_minutes": "int", "on_time_flag": "boolean"},
        timestamp_columns=("scheduled_datetime", "actual_datetime", "updated_at"),
        recency_columns=("updated_at", "actual_datetime", "scheduled_datetime"),
        validity_rule="delivery_events",
        invalid_reason="invalid_event_timestamps",
        foreign_keys=(
            ForeignKey("load_id", "loads", "orphan_load_fk"),
            ForeignKey("trip_id", "trips", "orphan_trip_fk"),
            ForeignKey("facility_id", "facilities", "invalid_facility_fk"),
        ),
        is_fact=True,
    ),
]

SPECS: Dict[str, TableSpec] = {s.name: s for s in SILVER_TABLES}

# Gold marts and the column that defines one row (their grain).
GOLD_GRAIN: Dict[str, str] = {
    "gold_load_performance": "load_id",
    "gold_delivery_performance": "event_id",
    "gold_driver_performance": "driver_id",
    "gold_truck_performance": "truck_id",
    "gold_facility_performance": "facility_id",
    "gold_route_performance": "route_id",
    "gold_customer_performance": "customer_id",
    "gold_daily_operations": "service_date",
}

# ---------------------------------------------------------------------------
# Environment settings: the ONLY thing that differs between laptop, Glue
# and Databricks
# ---------------------------------------------------------------------------

CATALOG = "lake"  # Iceberg catalog name used on the laptop and on Glue


@dataclass(frozen=True)
class Settings:
    bronze_root: str        # folder/prefix holding bronze/<table>/batch_id=<id>/*.csv
    warehouse: str          # Iceberg warehouse root (unused on Databricks)
    silver_db: str
    gold_db: str
    quarantine_db: str
    catalog: str = CATALOG          # "lake" (Iceberg) or e.g. "workspace" (Databricks Unity Catalog)
    table_format: str = "iceberg"   # "iceberg" or "delta": only changes table properties
    use_cache: bool = True          # Databricks serverless does not allow DataFrame.cache()

    def bronze_path(self, table: str, batch_id: str) -> str:
        return f"{self.bronze_root}/{table}/batch_id={batch_id}/*.csv"

    def silver_table(self, name: str) -> str:
        return f"{self.catalog}.{self.silver_db}.{name}"

    def gold_table(self, name: str) -> str:
        return f"{self.catalog}.{self.gold_db}.{name}"

    def quarantine_table(self, name: str) -> str:
        return f"{self.catalog}.{self.quarantine_db}.{name}"


S3_BUCKET = "swiftroute-logistics-de-bucket"

GLUE_SETTINGS = Settings(
    bronze_root=f"s3://{S3_BUCKET}/bronze",
    warehouse=f"s3://{S3_BUCKET}/warehouse",
    # Separate from the older swiftroute_iceberg database: its tables have no
    # updated_at / _batch_id columns, so MERGE cannot run on them.
    silver_db="swiftroute_silver",
    gold_db="swiftroute_gold",
    quarantine_db="swiftroute_quarantine",
)


def local_settings(project_root) -> Settings:
    from pathlib import Path

    root = Path(project_root)
    return Settings(
        bronze_root=str(root / "data" / "bronze"),
        warehouse=(root / "data" / "warehouse").as_uri(),
        silver_db="silver",
        gold_db="gold",
        quarantine_db="quarantine",
    )


def databricks_settings(volume_root: str, catalog: str = "workspace") -> Settings:
    """Databricks (Free Edition, serverless): Unity Catalog + Delta Lake.

    `volume_root` is a Unity Catalog Volume, e.g. /Volumes/workspace/default/swiftroute.
    Volumes are mounted as a normal folder, so bronze.land_batch works unchanged.
    """
    return Settings(
        bronze_root=f"{volume_root}/bronze",
        warehouse="",
        silver_db="swiftroute_silver",
        gold_db="swiftroute_gold",
        quarantine_db="swiftroute_quarantine",
        catalog=catalog,
        table_format="delta",
        use_cache=False,
    )
