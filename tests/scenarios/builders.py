"""Tiny, readable landing batches for scenario tests.

Each row is written with sensible defaults; a test only spells out the
fields that matter to the scenario it proves.
"""
import csv
from pathlib import Path
from typing import Dict, List

T1, T2 = "2026-10-01 06:00:00", "2026-10-02 06:00:00"

COLUMNS = {
    "customers": ["customer_id", "customer_name", "customer_type", "account_status", "contract_start_date", "annual_revenue_potential"],
    "facilities": ["facility_id", "facility_name", "facility_type", "city", "state", "latitude", "longitude", "operating_hours"],
    "routes": ["route_id", "origin_city", "origin_state", "destination_city", "destination_state",
               "typical_distance_miles", "base_rate_per_mile", "fuel_surcharge_rate", "typical_transit_days"],
    "drivers": ["driver_id", "first_name", "last_name", "hire_date", "termination_date", "employment_status", "years_experience"],
    "trucks": ["truck_id", "unit_number", "make", "model_year", "acquisition_date", "acquisition_mileage",
               "fuel_type", "tank_capacity_gallons", "status"],
    "loads": ["load_id", "customer_id", "route_id", "load_date", "load_type", "weight_lbs", "pieces", "revenue",
              "load_status", "booking_type"],
    "trips": ["trip_id", "load_id", "driver_id", "truck_id", "dispatch_date", "actual_distance_miles",
              "actual_duration_hours", "fuel_gallons_used", "idle_time_hours", "trip_status"],
    "delivery_events": ["event_id", "load_id", "trip_id", "event_type", "facility_id", "scheduled_datetime",
                        "actual_datetime", "detention_minutes", "on_time_flag", "location_city", "location_state"],
}

DEFAULTS = {
    "customers": dict(customer_name="Acme", customer_type="Contract", account_status="Active",
                      contract_start_date="2020-01-01", annual_revenue_potential="100000"),
    "facilities": dict(facility_name="Hub", facility_type="DC", city="Dallas", state="TX", latitude="32.7",
                       longitude="-96.8", operating_hours="24x7"),
    "routes": dict(origin_city="Austin", origin_state="TX", destination_city="Dallas", destination_state="TX",
                   typical_distance_miles="200", base_rate_per_mile="2.5", fuel_surcharge_rate="0.3", typical_transit_days="1"),
    "drivers": dict(first_name="Asha", last_name="R", hire_date="2020-01-01", termination_date="",
                    employment_status="Active", years_experience="5"),
    "trucks": dict(unit_number="U1", make="Volvo", model_year="2020", acquisition_date="2020-01-01",
                   acquisition_mileage="1000", fuel_type="Diesel", tank_capacity_gallons="150", status="Active"),
    "loads": dict(customer_id="C1", route_id="R1", load_date="2026-09-01", load_type="Dry", weight_lbs="1000",
                  pieces="2", revenue="1000", load_status="Completed", booking_type="Spot"),
    "trips": dict(driver_id="D1", truck_id="K1", dispatch_date="2026-09-01", actual_distance_miles="200",
                  actual_duration_hours="5", fuel_gallons_used="25", idle_time_hours="1", trip_status="Completed"),
    "delivery_events": dict(event_type="Delivery", facility_id="F1", scheduled_datetime="2026-09-01 10:00:00",
                            actual_datetime="2026-09-01 10:00:00", detention_minutes="0", on_time_flag="True",
                            location_city="Dallas", location_state="TX"),
}


def row(table: str, updated_at: str = T1, **fields) -> Dict[str, str]:
    return {**DEFAULTS[table], **fields, "updated_at": updated_at}


def write_batch(landing: Path, batch_id: str, tables: Dict[str, List[Dict[str, str]]]) -> Path:
    """Write every table's CSV for one batch; tables not given are header-only."""
    folder = landing / f"batch_id={batch_id}"
    folder.mkdir(parents=True, exist_ok=True)
    for table, columns in COLUMNS.items():
        with (folder / f"{table}.csv").open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=columns + ["updated_at"])
            writer.writeheader()
            writer.writerows(tables.get(table, []))
    return folder
