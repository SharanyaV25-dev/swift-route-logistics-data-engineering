"""Run the pipeline on a laptop, one landing batch at a time.

    python jobs/local/run_pipeline.py                      # every batch in data/landing, in order
    python jobs/local/run_pipeline.py --batch 2026-10-02   # one batch (re-running it is safe)
    python jobs/local/run_pipeline.py --reset              # wipe bronze + warehouse first
    python jobs/local/run_pipeline.py --stage gold         # just rebuild Gold from current Silver

For each batch: land in Bronze -> MERGE into Silver -> rebuild Gold.
Output: Iceberg tables under data/warehouse/ and one report per batch in
data/reports/silver_batch_<id>.csv.
"""
import argparse
import csv
import shutil
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from swiftroute import bronze, io, pipeline  # noqa: E402
from swiftroute.config import SILVER_TABLES, local_settings  # noqa: E402

LANDING_DIR = PROJECT_ROOT / "data" / "landing"
REPORT_DIR = PROJECT_ROOT / "data" / "reports"
COLUMNS = ["bronze_rows", "quarantined", "duplicates", "inserted", "updated", "unchanged", "silver_rows_after"]


def banner(text: str) -> None:
    print(f"\n{'=' * 78}\n{text}\n{'=' * 78}")


def land(batch_dir: Path, settings) -> None:
    manifests = bronze.land_batch(batch_dir, Path(settings.bronze_root), [s.name for s in SILVER_TABLES])
    print(f"  bronze: landed {len(manifests)} files, {sum(m['row_count'] for m in manifests):,} rows")


def silver_batch(spark, settings, batch_id: str) -> None:
    report = pipeline.run_silver_batch(spark, settings, batch_id)
    print(f"  {'silver table':<16}" + "".join(f"{c.replace('_rows', ''):>11}" for c in COLUMNS))
    for r in report:
        print(f"  {r['table_name']:<16}" + "".join(f"{r[c]:>11,}" for c in COLUMNS))
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    with (REPORT_DIR / f"silver_batch_{batch_id}.csv").open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(report[0]))
        writer.writeheader()
        writer.writerows(report)


def gold(spark, settings) -> None:
    result = pipeline.run_gold(spark, settings)
    for name, rows in result["rows"].items():
        print(f"  PASS grain  {name:<28} {rows:>9,} rows")
    print(f"  PASS revenue  silver = gold = ${result['revenue']:,.2f}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--batch", help="process only this batch id (default: all, in order)")
    parser.add_argument("--stage", choices=["all", "gold"], default="all")
    parser.add_argument("--reset", action="store_true", help="delete data/bronze and data/warehouse first")
    args = parser.parse_args()

    settings = local_settings(PROJECT_ROOT)
    if args.reset:
        for folder in (Path(settings.bronze_root), PROJECT_ROOT / "data" / "warehouse"):
            shutil.rmtree(folder, ignore_errors=True)

    batches = bronze.list_batches(LANDING_DIR)
    if args.batch:
        batches = [b for b in batches if bronze.batch_id_of(b) == args.batch]
    if args.stage == "all" and not batches:
        sys.exit(f"No batches found in {LANDING_DIR}. Run data_generation/make_batches.py first.")

    spark = io.local_spark(settings)
    try:
        if args.stage == "all":
            for batch_dir in batches:
                batch_id = bronze.batch_id_of(batch_dir)
                banner(f"BATCH {batch_id}")
                land(batch_dir, settings)
                silver_batch(spark, settings, batch_id)
                gold(spark, settings)
        else:
            banner("GOLD rebuild")
            gold(spark, settings)
        banner("PIPELINE PASSED")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
