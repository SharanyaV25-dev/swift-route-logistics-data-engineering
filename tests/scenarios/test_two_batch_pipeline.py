"""End-to-end scenarios on REAL Iceberg tables.

The fixture runs the actual pipeline (land -> run_silver_batch -> run_gold)
over two small batches and then re-runs batch 2. Each test below proves one
production failure scenario against what was really written.

Batch 1 (2026-10-01)                     Batch 2 (2026-10-02)
  L1 1000  + exact duplicate               L1 revenue corrected to 1100   -> update
  L2  500                                  L2 cancelled                   -> update, revenue 0
  L3  300                                  L3 weight -1 (broken newest)   -> quarantine, keep old L3
  L4 weight -5      -> quarantine          L4 fixed                       -> insert (recovered)
  L5 customer C9    -> quarantine (FK)     L6 new load + trip + event     -> insert
  L7  200                                  L7 re-sent with batch-1 time   -> unchanged
  E5 trip TX        -> quarantine (FK)     E7 late event for L1, 45 min early -> insert, on time
                                           C2 account status change       -> update
                                           facilities/routes/drivers/trucks: header-only
"""
import pytest

from swiftroute import bronze, pipeline
from swiftroute.config import SILVER_TABLES, SPECS, Settings
from swiftroute.quality import DataQualityError

from .builders import T1, T2, row, write_batch

LENIENT = 0.5  # tiny batches: one bad row is already 10-30% of a table


def _settings(tmp_path, warehouse, name: str) -> Settings:
    return Settings(bronze_root=str(tmp_path / "bronze"), warehouse=warehouse.as_uri(),
                    silver_db=f"{name}_silver", gold_db=f"{name}_gold", quarantine_db=f"{name}_quarantine")


def _run(spark, settings, batch_dir, max_rate=LENIENT):
    bronze.land_batch(batch_dir, settings.bronze_root, [s.name for s in SILVER_TABLES])
    report = pipeline.run_silver_batch(spark, settings, bronze.batch_id_of(batch_dir), max_quarantine_rate=max_rate)
    return {r["table_name"]: r for r in report}, pipeline.run_gold(spark, settings)


def _dims():
    return {
        "customers": [row("customers", customer_id="C1"), row("customers", customer_id="C2")],
        "facilities": [row("facilities", facility_id="F1")],
        "routes": [row("routes", route_id="R1")],
        "drivers": [row("drivers", driver_id="D1")],
        "trucks": [row("trucks", truck_id="K1")],
    }


@pytest.fixture(scope="module")
def run(spark, tmp_path_factory, warehouse):
    tmp = tmp_path_factory.mktemp("two_batch")
    settings = _settings(tmp, warehouse, "two_batch")
    landing = tmp / "landing"

    batch1 = write_batch(landing, "2026-10-01", {
        **_dims(),
        "loads": [
            row("loads", load_id="L1", revenue="1000"),
            row("loads", load_id="L1", revenue="1000"),                      # exact duplicate
            row("loads", load_id="L2", revenue="500"),
            row("loads", load_id="L3", revenue="300"),
            row("loads", load_id="L4", weight_lbs="-5"),                     # invalid
            row("loads", load_id="L5", customer_id="C9"),                    # orphan customer
            row("loads", load_id="L7", revenue="200"),
        ],
        "trips": [row("trips", trip_id=f"T{i}", load_id=f"L{i}") for i in (1, 2, 3, 7)],
        "delivery_events": [
            row("delivery_events", event_id="E1", load_id="L1", trip_id="T1", event_type="Pickup"),
            row("delivery_events", event_id="E2", load_id="L1", trip_id="T1",
                actual_datetime="2026-09-01 12:00:00", on_time_flag="True"),  # late; source flag wrong
            row("delivery_events", event_id="E3", load_id="L2", trip_id="T2"),
            row("delivery_events", event_id="E4", load_id="L3", trip_id="T3"),
            row("delivery_events", event_id="E5", load_id="L3", trip_id="TX"),  # orphan trip
        ],
    })
    batch2 = write_batch(landing, "2026-10-02", {
        "customers": [row("customers", T2, customer_id="C2", account_status="Inactive")],
        "loads": [
            row("loads", T2, load_id="L1", revenue="1100"),
            row("loads", T2, load_id="L2", revenue="500", load_status="Cancelled"),
            row("loads", T2, load_id="L3", revenue="300", weight_lbs="-1"),
            row("loads", T2, load_id="L4", revenue="400"),
            row("loads", T2, load_id="L6", revenue="600"),
            row("loads", T1, load_id="L7", revenue="200"),                    # re-sent old version
        ],
        "trips": [row("trips", T2, trip_id="T6", load_id="L6")],
        "delivery_events": [
            row("delivery_events", T2, event_id="E6", load_id="L6", trip_id="T6"),
            row("delivery_events", T2, event_id="E7", load_id="L1", trip_id="T1",
                actual_datetime="2026-09-01 09:15:00", on_time_flag="False"),   # late arrival, early stop
        ],
    })

    out = {"settings": settings}
    out["b1"], out["gold1"] = _run(spark, settings, batch1)
    out["b2"], out["gold2"] = _run(spark, settings, batch2)
    out["loads_snapshots_before_rerun"] = spark.table(f"{settings.silver_table('loads')}.snapshots").count()
    out["b2_rerun"], out["gold2_rerun"] = _run(spark, settings, batch2)
    return out


def _silver(spark, run, table):
    key = SPECS[table].primary_key
    return {r[key]: r for r in spark.table(run["settings"].silver_table(table)).collect()}


# --- 1. Duplicates within a batch --------------------------------------------

def test_duplicate_rows_in_a_batch_are_removed(run):
    loads = run["b1"]["loads"]
    assert (loads["bronze_rows"], loads["duplicates"], loads["inserted"]) == (7, 1, 4)


# --- 2. Bad rows go to quarantine, with a reason ------------------------------

def test_invalid_and_orphan_rows_are_quarantined_with_reasons(spark, run):
    q = spark.table(run["settings"].quarantine_table("loads")).where("_batch_id = '2026-10-01'")
    assert sorted((r.load_id, r.quarantine_reason) for r in q.collect()) == [
        ("L4", "invalid_business_values"), ("L5", "invalid_customer_fk")]
    events = spark.table(run["settings"].quarantine_table("delivery_events")).collect()
    assert [(r.event_id, r.quarantine_reason) for r in events] == [("E5", "orphan_trip_fk")]


# --- 3/4/5. Corrections, cancellations, re-sent rows --------------------------

def test_batch_two_counts_every_kind_of_change(run):
    loads = run["b2"]["loads"]
    assert {k: loads[k] for k in ("bronze_rows", "quarantined", "inserted", "updated", "unchanged")} == \
        {"bronze_rows": 6, "quarantined": 1, "inserted": 2, "updated": 2, "unchanged": 1}


def test_correction_wins_and_cancellation_zeroes_revenue(spark, run):
    loads = _silver(spark, run, "loads")
    assert loads["L1"].revenue == 1100.0 and loads["L1"]._batch_id == "2026-10-02"
    assert (loads["L2"].load_status, loads["L2"].revenue) == ("Cancelled", 0.0)


def test_resent_old_version_changes_nothing(spark, run):
    assert _silver(spark, run, "loads")["L7"]._batch_id == "2026-10-01"


# --- 6. Broken newest correction (dedup before validate) ----------------------

def test_broken_correction_is_quarantined_and_last_good_version_kept(spark, run):
    l3 = _silver(spark, run, "loads")["L3"]
    assert (l3.weight_lbs, l3._batch_id) == (1000.0, "2026-10-01")
    q = spark.table(run["settings"].quarantine_table("loads")).where("_batch_id = '2026-10-02'").collect()
    assert [(r.load_id, r.weight_lbs) for r in q] == [("L3", -1.0)]


# --- 7. Rejected row recovered by a later clean version -----------------------

def test_previously_quarantined_load_is_recovered(spark, run):
    assert _silver(spark, run, "loads")["L4"].weight_lbs == 1000.0


# --- 8. Late-arriving event restates an old day; early arrival is on time -----

def test_late_event_restates_old_service_date(spark, run):
    day = lambda gold: gold["rows"]["gold_daily_operations"]  # noqa: E731
    assert day(run["gold1"]) == 1  # all events are scheduled on 2026-09-01
    daily = spark.table(run["settings"].gold_table("gold_daily_operations")).collect()
    [d] = [r for r in daily if str(r.service_date) == "2026-09-01"]
    # E1, E2, E3, E4 (batch 1) + E6, E7 (batch 2); E2 late, E7 early but on time
    assert (d.total_events, d.on_time_events) == (6, 5)


def test_on_time_flag_is_derived_not_trusted(spark, run):
    events = _silver(spark, run, "delivery_events")
    assert events["E2"].on_time_flag is False   # source said True, but it was 2 h late
    assert events["E7"].on_time_flag is True    # source said False, but it was 45 min early


# --- 9. Dimension change -------------------------------------------------------

def test_dimension_update_overwrites_status(spark, run):
    assert _silver(spark, run, "customers")["C2"].account_status == "Inactive"


# --- 10. Empty tables in a batch are fine -------------------------------------

def test_header_only_tables_are_valid_empty_batches(run):
    for table in ("facilities", "routes", "drivers", "trucks"):
        assert run["b2"][table]["bronze_rows"] == 0 and run["b2"][table]["silver_rows_after"] == 1


# --- 11. Revenue reconciles silver = gold after every batch -------------------

def test_revenue_reconciles_after_each_batch(run):
    assert run["gold1"]["revenue"] == 1000 + 500 + 300 + 200
    assert run["gold2"]["revenue"] == 1100 + 0 + 300 + 400 + 600 + 200


# --- 12. Re-running a batch is idempotent --------------------------------------

def test_rerunning_a_batch_changes_nothing(spark, run):
    rerun = run["b2_rerun"]
    assert sum(r["inserted"] + r["updated"] for r in rerun.values()) == 0
    assert rerun["loads"]["silver_rows_after"] == run["b2"]["loads"]["silver_rows_after"]
    assert run["gold2_rerun"]["revenue"] == run["gold2"]["revenue"]
    # no new Iceberg snapshot: nothing was rewritten
    assert spark.table(f"{run['settings'].silver_table('loads')}.snapshots").count() == run["loads_snapshots_before_rerun"]
    # quarantine for the re-run batch is replaced, not doubled
    q = spark.table(run["settings"].quarantine_table("loads")).where("_batch_id = '2026-10-02'")
    assert q.count() == 1


# --- 13. A broken feed stops the batch before Silver changes -------------------

def test_broken_feed_fails_before_silver_is_touched(spark, tmp_path, warehouse):
    settings = _settings(tmp_path, warehouse, "broken_feed")
    landing = tmp_path / "landing"
    good = write_batch(landing, "2026-10-01", {
        **_dims(),
        "loads": [row("loads", load_id=f"L{i}") for i in range(20)],
        # Gold refuses empty marts, so give the good batch one trip and one event.
        "trips": [row("trips", trip_id="T0", load_id="L0")],
        "delivery_events": [row("delivery_events", event_id="E0", load_id="L0", trip_id="T0")],
    })
    _run(spark, settings, good, max_rate=0.05)

    broken = write_batch(landing, "2026-10-02", {
        "loads": [row("loads", T2, load_id=f"L{i}", revenue="999", weight_lbs="-1") for i in range(20)]})
    with pytest.raises(DataQualityError, match="Silver was NOT updated"):
        _run(spark, settings, broken, max_rate=0.05)

    loads = spark.table(settings.silver_table("loads"))
    assert loads.where("revenue = 999").count() == 0 and loads.count() == 20
    # the rejected rows are kept for investigation
    assert spark.table(settings.quarantine_table("loads")).where("_batch_id = '2026-10-02'").count() == 20
