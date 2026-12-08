"""Run the whole pipeline on a laptop: Bronze -> Silver -> Gold.

    python jobs/local/run_pipeline.py              # all stages
    python jobs/local/run_pipeline.py --stage gold # one stage

Output: Iceberg tables under data/warehouse/ (silver, gold, quarantine)
and a run report at data/reports/silver_quality_report.csv.
"""
import argparse
import csv
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from swiftroute import bronze, gold, io, quality, silver  # noqa: E402
from swiftroute.config import GOLD_GRAIN, SILVER_TABLES, local_settings  # noqa: E402

SOURCE_DIR = PROJECT_ROOT / "data" / "SourceTables" / "Synthetic_Messy_Table_Data"
REPORT_DIR = PROJECT_ROOT / "data" / "reports"


def banner(text: str) -> None:
    print(f"\n{'=' * 70}\n{text}\n{'=' * 70}")


def run_bronze(settings) -> None:
    banner("BRONZE: land source files")
    for m in bronze.land_source_files(SOURCE_DIR, Path(settings.bronze_root), [s.name for s in SILVER_TABLES]):
        print(f"  {m['table_name']:<16} {m['row_count']:>9,} rows  <- {m['source_file']}")


def run_silver(spark, settings) -> None:
    banner("SILVER: standardize, quarantine, deduplicate, FK checks")
    raw = {s.name: io.read_bronze(spark, settings, s.name) for s in SILVER_TABLES}
    silver.build_silver(raw, materialize=io.silver_writer(spark, settings))

    bronze_counts, silver_counts, quarantine_counts = {}, {}, {}
    for spec in SILVER_TABLES:
        bronze_counts[spec.name] = raw[spec.name].count()
        # Count from the written tables: that is what downstream actually sees.
        silver_counts[spec.name] = spark.table(settings.silver_table(spec.name)).count()
        quarantine_counts[spec.name] = spark.table(settings.quarantine_table(spec.name)).count()

    report = quality.silver_report(bronze_counts, silver_counts, quarantine_counts)
    print(f"  {'table':<16} {'bronze':>9} {'silver':>9} {'quarantined':>12} {'duplicates':>11}")
    for r in report:
        print(f"  {r['table_name']:<16} {r['bronze_rows']:>9,} {r['silver_rows']:>9,} "
              f"{r['quarantined_rows']:>12,} {r['removed_as_duplicate']:>11,}")

    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    with (REPORT_DIR / "silver_quality_report.csv").open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(report[0]))
        writer.writeheader()
        writer.writerows(report)


def run_gold(spark, settings) -> None:
    banner("GOLD: build marts, check grain, reconcile revenue")
    silver_tables = {s.name: spark.table(settings.silver_table(s.name)) for s in SILVER_TABLES}
    marts = gold.build_gold(silver_tables)
    for name, df in marts.items():
        io.replace_table(df, settings.gold_table(name))

    written = {name: spark.table(settings.gold_table(name)) for name in marts}
    for name, rows in quality.check_gold_grain(written, GOLD_GRAIN).items():
        print(f"  PASS grain  {name:<28} {rows:>9,} rows")
    revenue = quality.reconcile_revenue(silver_tables["loads"], written)
    print(f"  PASS revenue  silver = gold = ${revenue:,.2f}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--stage", choices=["all", "bronze", "silver", "gold"], default="all")
    stage = parser.parse_args().stage

    settings = local_settings(PROJECT_ROOT)
    if stage in ("all", "bronze"):
        run_bronze(settings)
    if stage == "bronze":
        return

    spark = io.local_spark(settings)
    try:
        io.ensure_namespaces(spark, settings)
        if stage in ("all", "silver"):
            run_silver(spark, settings)
        if stage in ("all", "gold"):
            run_gold(spark, settings)
        banner("PIPELINE PASSED")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
