"""Turn the generated data into two daily source batches (landing zone).

Real feeds arrive in batches, and the hard problems only exist BETWEEN
batches: a carrier corrects yesterday's revenue, a load is cancelled after
delivery, an event for last week arrives today, an extract is sent twice.
This script creates those situations on purpose, with known counts, so the
pipeline can be tested against real data instead of simulations.

    python data_generation/make_batches.py

Reads (from the two earlier generator steps):
    data/SourceTables/Synthetic_Messy_Table_Data/<table>_messy.csv      -> batch 1
    data/SourceTables/Synthetic_Generated_Table_Data/<table>_synthetic.csv (clean rows to derive batch 2)
Writes:
    data/landing/batch_id=2026-10-01/<table>.csv   initial load (messy)
    data/landing/batch_id=2026-10-02/<table>.csv   corrections + new + late data
    data/landing/batch_id=2026-10-02/_expected_changes.json

Every row gets `updated_at`: the time the source system last changed it.
Silver uses it to decide which version of a row is newest.
Plain pandas, fixed seed: the same input always gives the same batches.
"""
import json
import shutil
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
MESSY_DIR = ROOT / "data" / "SourceTables" / "Synthetic_Messy_Table_Data"
CLEAN_DIR = ROOT / "data" / "SourceTables" / "Synthetic_Generated_Table_Data"
LANDING_DIR = ROOT / "data" / "landing"

TABLES = ["customers", "facilities", "routes", "drivers", "trucks", "loads", "trips", "delivery_events"]
BATCH_1, BATCH_2 = "2026-10-01", "2026-10-02"
TS_1, TS_2 = "2026-10-01 06:00:00", "2026-10-02 06:00:00"
SEED = 7

# Batch-2 scenario sizes (written to _expected_changes.json for checking)
N_REVENUE_CORRECTIONS = 200   # carrier re-rates a load: revenue +10%
N_CANCELLATIONS = 150         # load cancelled after the fact
N_INVALID_CORRECTIONS = 20    # newest version is broken (weight -1): must be quarantined
N_REDELIVERED = 500           # yesterday's rows sent again, unchanged
N_NEW_LOADS = 300             # brand-new loads, each with its trip and events
N_LATE_EVENTS = 100           # events for OLD loads that only arrive today
N_EARLY_ARRIVALS = 50         # of those, arrived 45 min before schedule (valid, on time)
N_CUSTOMER_UPDATES = 10       # dimension change: account status flips


def write(df: pd.DataFrame, batch: str, table: str) -> None:
    out = LANDING_DIR / f"batch_id={batch}"
    out.mkdir(parents=True, exist_ok=True)
    df.to_csv(out / f"{table}.csv", index=False)


def make_batch_1() -> dict:
    """The messy initial extract, stamped with batch-1 time."""
    columns = {}
    for table in TABLES:
        df = pd.read_csv(MESSY_DIR / f"{table}_messy.csv", dtype=str, keep_default_na=False)
        df["updated_at"] = TS_1
        write(df, BATCH_1, table)
        columns[table] = list(df.columns)
        print(f"  batch 1  {table:<16} {len(df):>8,} rows")
    return columns


def make_batch_2(columns: dict) -> dict:
    clean = {t: pd.read_csv(CLEAN_DIR / f"{t}_synthetic.csv", dtype=str, keep_default_na=False) for t in TABLES}
    loads, trips, events = clean["loads"], clean["trips"], clean["delivery_events"]

    # Pick disjoint sets of existing loads for each scenario.
    picked = loads.sample(
        n=N_REVENUE_CORRECTIONS + N_CANCELLATIONS + N_INVALID_CORRECTIONS + N_REDELIVERED + N_NEW_LOADS,
        random_state=SEED,
    ).reset_index(drop=True)
    cuts = pd.Series([N_REVENUE_CORRECTIONS, N_CANCELLATIONS, N_INVALID_CORRECTIONS, N_REDELIVERED, N_NEW_LOADS]).cumsum()
    corrected, cancelled, invalid, redelivered, templates = (
        picked.iloc[a:b].copy() for a, b in zip([0, *cuts[:-1]], cuts)
    )

    corrected["revenue"] = (corrected["revenue"].astype(float) * 1.10).round(2).astype(str)
    cancelled["load_status"] = "Cancelled"
    invalid["weight_lbs"] = "-1"
    for df in (corrected, cancelled, invalid):
        df["updated_at"] = TS_2
    redelivered["updated_at"] = TS_1  # same version as yesterday: must change nothing

    new_loads = templates.copy()
    new_loads["load_id"] = new_loads["load_id"] + "_B2"
    new_loads["updated_at"] = TS_2

    new_trips = trips[trips["load_id"].isin(templates["load_id"])].copy()
    new_trips["trip_id"] = new_trips["trip_id"] + "_B2"
    new_trips["load_id"] = new_trips["load_id"] + "_B2"
    new_trips["updated_at"] = TS_2

    new_events = events[events["load_id"].isin(templates["load_id"])].copy()
    for col in ("event_id", "load_id", "trip_id"):
        new_events[col] = new_events[col] + "_B2"
    new_events["updated_at"] = TS_2

    # Late events: new event_ids for OLD loads, with their original (old) dates.
    late = events[~events["load_id"].isin(picked["load_id"])].sample(n=N_LATE_EVENTS, random_state=SEED).copy()
    late["event_id"] = late["event_id"] + "_LATE"
    early = late.index[:N_EARLY_ARRIVALS]
    scheduled = pd.to_datetime(late.loc[early, "scheduled_datetime"])
    late.loc[early, "actual_datetime"] = (scheduled - pd.Timedelta(minutes=45)).dt.strftime("%Y-%m-%d %H:%M:%S.%f")
    late.loc[early, "detention_minutes"] = "0"
    late["updated_at"] = TS_2

    customers = clean["customers"].sample(n=N_CUSTOMER_UPDATES, random_state=SEED).copy()
    customers["account_status"] = customers["account_status"].map({"Active": "Inactive", "Inactive": "Active"})
    customers["updated_at"] = TS_2

    batch = {
        "customers": customers,
        "loads": pd.concat([corrected, cancelled, invalid, redelivered, new_loads]),
        "trips": new_trips,
        "delivery_events": pd.concat([new_events, late]),
    }
    for table in TABLES:
        # Tables with no changes still get a header-only file: an empty
        # batch is valid and must not be mistaken for a missing extract.
        df = batch.get(table, pd.DataFrame(columns=columns[table]))[columns[table]]
        write(df, BATCH_2, table)
        print(f"  batch 2  {table:<16} {len(df):>8,} rows")

    expected = {
        "loads": {"revenue_corrections": N_REVENUE_CORRECTIONS, "cancellations": N_CANCELLATIONS,
                  "invalid_corrections": N_INVALID_CORRECTIONS, "redelivered_unchanged": N_REDELIVERED,
                  "new": N_NEW_LOADS},
        "trips": {"new": len(new_trips)},
        "delivery_events": {"new_for_new_loads": len(new_events), "late_for_old_loads": N_LATE_EVENTS,
                            "early_arrivals": N_EARLY_ARRIVALS},
        "customers": {"status_changes": N_CUSTOMER_UPDATES},
    }
    (LANDING_DIR / f"batch_id={BATCH_2}" / "_expected_changes.json").write_text(json.dumps(expected, indent=2))
    return expected


if __name__ == "__main__":
    if LANDING_DIR.exists():
        shutil.rmtree(LANDING_DIR)
    print("Writing landing batches to", LANDING_DIR)
    cols = make_batch_1()
    make_batch_2(cols)
