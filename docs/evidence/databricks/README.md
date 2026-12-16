# Databricks run evidence (16 December 2026)

The same `swiftroute` package that runs on AWS Glue with Iceberg ran on Databricks Free Edition with serverless compute, Delta Lake and Unity Catalog. Only `databricks_settings()` differs. The notebook is `jobs/databricks/run_pipeline.py`.

## Results: Databricks matches the local and AWS runs

| Check | Expected | Databricks |
|---|---|---|
| Batch 1 loads / trips / events | 49,463 / 49,365 / 246,183 | 49,463 / 49,365 / 246,183 |
| Batch 1 revenue | 152,261,512.13 | 152,261,512.13 |
| Batch 2 loads inserted | 308 | 308 |
| Batch 2 loads quarantined | 20 | 20 |
| Loads after batch 2 | 49,771 | 49,771 |
| Batch 2 revenue | 152,774,574.83 | 152,774,574.83 |
| Re-run of batch 2 | 0 rows changed, no new version | 0 rows changed, Delta version 2 -> 2 |

## Screenshots

**Batch 1**
![Batch 1 report](batch1_report.png)

**Batch 2**
![Batch 2 report](batch2_report.png)

**Batch 2 again: nothing changes**
![Batch 2 re-run](batch2_rerun_no_changes.png)

**Delta history: create, batch 1, batch 2**
![Delta history](delta_history.png)

**Time travel: revenue before and after batch 2**
![Time travel](time_travel_revenue.png)

**Gold: daily operations**
![Gold daily operations](gold_daily_operations.png)

The low on-time rates come from the synthetic source data.
