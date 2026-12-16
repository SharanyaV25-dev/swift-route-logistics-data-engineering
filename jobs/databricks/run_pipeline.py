# Databricks notebook source
# MAGIC %md
# MAGIC # SwiftRoute on Databricks (Delta Lake + Unity Catalog)
# MAGIC
# MAGIC The **same** `swiftroute` package that runs locally (Iceberg) and on AWS Glue (Iceberg + Glue Catalog)
# MAGIC runs here on **Delta Lake**. Only `Settings` change: catalog `workspace`, Delta tables, no DataFrame cache
# MAGIC (serverless compute does not allow it).
# MAGIC
# MAGIC **One-time setup (Databricks Free Edition):**
# MAGIC 1. *Workspace → Create → Git folder*: add `https://github.com/SharanyaV25-dev/swift-route-logistics-data-engineering`.
# MAGIC 2. *Catalog → workspace → default → Create → Volume* named `swiftroute`.
# MAGIC 3. Upload the two landing folders from your laptop (`data/landing/batch_id=2026-10-01` and `batch_id=2026-10-02`)
# MAGIC    into `/Volumes/workspace/default/swiftroute/landing/`.
# MAGIC 4. Open this notebook from the Git folder, attach **Serverless** compute, *Run all*.

# COMMAND ----------

dbutils.widgets.text("volume_root", "/Volumes/workspace/default/swiftroute", "Volume root")
dbutils.widgets.text("catalog", "workspace", "Unity Catalog")
dbutils.widgets.dropdown("reset", "true", ["true", "false"], "Drop schemas + bronze first")

VOLUME_ROOT = dbutils.widgets.get("volume_root")
CATALOG = dbutils.widgets.get("catalog")
RESET = dbutils.widgets.get("reset") == "true"

# COMMAND ----------

# Make the repo's src/ importable. In a Git folder the notebook's working
# directory is its own folder: <repo>/jobs/databricks.
import os
import sys

REPO_ROOT = os.path.abspath(os.path.join(os.getcwd(), "..", ".."))
sys.path.insert(0, os.path.join(REPO_ROOT, "src"))

from swiftroute import bronze, pipeline  # noqa: E402
from swiftroute.config import SILVER_TABLES, databricks_settings  # noqa: E402

settings = databricks_settings(VOLUME_ROOT, catalog=CATALOG)
LANDING = f"{VOLUME_ROOT}/landing"
print(settings)

# COMMAND ----------

# MAGIC %md ## Reset (optional): start from an empty lakehouse

# COMMAND ----------

import shutil  # noqa: E402

if RESET:
    for schema in (settings.silver_db, settings.gold_db, settings.quarantine_db):
        spark.sql(f"DROP SCHEMA IF EXISTS {CATALOG}.{schema} CASCADE")
    shutil.rmtree(settings.bronze_root, ignore_errors=True)
    print("reset done")

# COMMAND ----------

# MAGIC %md ## Process every landing batch in order: Bronze → Silver (MERGE) → Gold (rebuild)

# COMMAND ----------

def run_batch(batch_dir):
    batch_id = bronze.batch_id_of(batch_dir)
    bronze.land_batch(batch_dir, settings.bronze_root, [s.name for s in SILVER_TABLES])
    report = pipeline.run_silver_batch(spark, settings, batch_id)
    gold = pipeline.run_gold(spark, settings)
    print(f"batch {batch_id}: revenue silver = gold = {gold['revenue']:,.2f}")
    display(spark.createDataFrame(report))
    return report, gold


batches = bronze.list_batches(LANDING)
assert batches, f"No batch_id=* folders found in {LANDING}"
results = {bronze.batch_id_of(b): run_batch(b) for b in batches}

# COMMAND ----------

# MAGIC %md ## Prove idempotency: re-run the last batch → 0 inserted, 0 updated, no new Delta version

# COMMAND ----------

loads_table = settings.silver_table("loads")
version_before = spark.sql(f"DESCRIBE HISTORY {loads_table}").selectExpr("max(version)").first()[0]

rerun_report, _ = run_batch(batches[-1])
changed = sum(r["inserted"] + r["updated"] for r in rerun_report)
version_after = spark.sql(f"DESCRIBE HISTORY {loads_table}").selectExpr("max(version)").first()[0]

print(f"rows changed by re-run: {changed}; loads Delta version {version_before} -> {version_after}")
assert changed == 0 and version_after == version_before

# COMMAND ----------

# MAGIC %md ## Delta history (Delta's equivalent of Iceberg snapshots)

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {loads_table}").select("version", "timestamp", "operation", "operationMetrics"))

# COMMAND ----------

# MAGIC %md ## Time travel: loads revenue before and after batch 2

# COMMAND ----------

display(spark.sql(f"""
    SELECT 'version 1 (after batch 1)' AS state, ROUND(SUM(revenue), 2) AS revenue FROM {loads_table} VERSION AS OF 1
    UNION ALL
    SELECT 'current', ROUND(SUM(revenue), 2) FROM {loads_table}
"""))

# COMMAND ----------

# MAGIC %md ## Gold: on-time rate by service date

# COMMAND ----------

display(spark.table(settings.gold_table("gold_daily_operations")).orderBy("service_date"))
