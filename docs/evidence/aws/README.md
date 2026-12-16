# AWS run evidence (15-16 December 2026)

Both landing batches ran end to end on AWS. Airflow (Docker Compose in GitHub Codespaces) started the Glue 5.1 jobs. The results below were then checked in Amazon Athena.

`silver_etl (Glue) -> validate_silver_gate (Athena) -> gold_etl (Glue) -> reconcile_gold_marts (Athena)`

![Both Airflow runs succeeded](airflow_both_runs_success.png)

## Results: AWS matches the local run

| Check | Expected (local run) | AWS (Athena) |
|---|---|---|
| Batch 1 loads | 49,463 | 49,463 |
| Batch 1 trips | 49,365 | 49,365 |
| Batch 1 delivery events | 246,183 | 246,183 |
| Batch 1 revenue: Silver, load mart, customer mart | 152,261,512.13 | 152,261,512.13 in all three |
| Batch 2 total loads | 49,771 | 49,771 |
| Batch 2 loads inserted or updated | 657 (308 + 349) | 657 |
| Batch 2 loads quarantined | 20 | 20 |
| Batch 2 Silver revenue | 152,774,574.83 | 152,774,574.83 |

Batch 2 landed 1,170 load rows: 20 quarantined + 308 inserted + 349 updated + 493 unchanged.

## Screenshots

**Batch 1 row counts**
![Batch 1 row counts](athena_batch1_row_counts.png)

**Batch 1 revenue**
![Batch 1 revenue](athena_batch1_revenue.png)

**Batch 2 loads and revenue**
![Batch 2 loads](athena_batch2_loads.png)

**Batch 2 quarantine**
![Batch 2 quarantine](athena_batch2_quarantine.png)

## Glue runs (2 DPU each)

| Job | Batch | Seconds | State |
|---|---|---|---|
| Silver | 2026-10-01 | 187 | SUCCEEDED |
| Gold | after batch 1 | 163 | SUCCEEDED |
| Gold | after batch 1 (second run) | 124 | SUCCEEDED |
| Silver | 2026-10-02 | 147 | SUCCEEDED |
| Gold | after batch 2 | 119 | SUCCEEDED |

Total: 740 seconds, about 0.41 DPU-hours. That is an estimated $0.18 at $0.44 per DPU-hour.

## Problem hit during the run

`validate_silver_gate` first failed with `AccessDenied` on `athena:StartQueryExecution`: the AWS user could run Glue jobs but not Athena queries. A least-privilege policy fixed it. Only the failed task and the tasks after it were rerun; the Silver job was not repeated.
