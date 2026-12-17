# SwiftRoute Logistics: Incremental Lakehouse Pipeline

[![CI/CD Pipeline](https://github.com/SharanyaV25-dev/swift-route-logistics-data-engineering/actions/workflows/ci_cd_pipeline.yml/badge.svg)](https://github.com/SharanyaV25-dev/swift-route-logistics-data-engineering/actions)
![PySpark](https://img.shields.io/badge/PySpark-3.5-orange.svg)
![AWS Glue](https://img.shields.io/badge/AWS-Glue%205.1-FF9900.svg)
![Apache Iceberg](https://img.shields.io/badge/Apache%20Iceberg-v2-teal.svg)
![Apache Airflow](https://img.shields.io/badge/Airflow-2.10-017CEE.svg)
![Databricks](https://img.shields.io/badge/Databricks-Delta%20Lake-FF3621.svg)

A PySpark batch pipeline for a trucking company. It loads daily extracts of 8 tables (about 353,000 rows in the first batch), keeps the newest valid version of every record, quarantines bad rows, and builds 8 reporting tables.

**The same PySpark package ran on a laptop, on AWS Glue and on Databricks, and gave the same row counts and revenue each time.** This is a personal project built on synthetic data.

| | Result | Proof |
|---|---|---|
| **AWS** | Both batches ran end to end with Airflow, Glue, Iceberg and Athena | [AWS evidence](docs/evidence/aws/README.md) |
| **Databricks** | Same package on Delta Lake and Unity Catalog; only the settings changed | [Databricks evidence](docs/evidence/databricks/README.md) |
| **Safe to re-run** | Running batch 2 again changed 0 rows and created no new table version | [Databricks evidence](docs/evidence/databricks/README.md) |
| **Tests** | 53 tests; 15 of them run against real Iceberg tables | [`tests/`](tests) |

---

## Architecture

```mermaid
flowchart TB
    SRC["Daily CSV extracts: 8 tables"]
    GH["GitHub Actions<br/>tests, then uploads code to S3"]
    AIR["Apache Airflow<br/>runs every step in order"]

    subgraph ONE["Step 1: build Silver"]
        direction LR
        BRONZE[("Bronze<br/>raw CSV on S3")] --> SILVER_JOB["Glue job<br/>clean, check, MERGE"]
        SILVER_JOB --> SILVER[("Silver<br/>8 Iceberg tables")]
        SILVER_JOB --> QUAR[("Quarantine<br/>bad rows + reason")]
        SILVER --> GATE["Athena check<br/>rows and unique keys"]
    end

    subgraph TWO["Step 2: build Gold (only if the check passes)"]
        direction LR
        GOLD_JOB["Glue job<br/>build 8 marts"] --> GOLD[("Gold<br/>8 Iceberg marts")]
        GOLD --> RECON["Athena check<br/>revenue equals Silver"]
    end

    SQL["SQL reports in Amazon Athena"]

    SRC --> ONE
    ONE --> TWO
    TWO --> SQL
    AIR -.-> ONE
    AIR -.-> TWO
    GH -.-> ONE

    classDef bronze fill:#f3d9c0,stroke:#a0622d,color:#3b2410
    classDef silver fill:#e3e7ec,stroke:#6b7785,color:#1f2933
    classDef gold fill:#fbe9a7,stroke:#b8860b,color:#3d2e00
    classDef bad fill:#f8d0d0,stroke:#b03030,color:#4a1010
    classDef check fill:#d3e8fb,stroke:#2b6cb0,color:#10304f
    class BRONZE bronze
    class SILVER silver
    class GOLD gold
    class QUAR bad
    class GATE,RECON check
```

**Airflow runs the two Glue jobs and the two checks in order.** The checks query the published tables through Athena. If the first check fails, Gold is not built.

On Databricks, a [notebook](jobs/databricks/run_pipeline.py) runs the same package. A Volume replaces S3, Delta Lake replaces Iceberg, and Unity Catalog replaces the Glue Data Catalog.

### What happens to each row in Silver

```mermaid
flowchart TD
    A["Bronze rows of one batch"] --> B["Set types, clean IDs, remove duplicates<br/>(newest updated_at wins)"]
    B --> D["Are the values valid, and do the parent records exist?"]
    D -->|No| Q[("Quarantine<br/>with a reason")]
    D -->|Yes| E["Compare with the Silver table"]
    E -->|New key: insert| M[("Silver table")]
    E -->|Newer version: update| M
    E -->|Not newer| S["Skip"]

    classDef bad fill:#f8d0d0,stroke:#b03030,color:#4a1010
    classDef silver fill:#e3e7ec,stroke:#6b7785,color:#1f2933
    class Q bad
    class M silver
```

Every batch must add up, or the run fails:

`bronze rows = quarantined + duplicates + inserted + updated + unchanged`

For the `loads` table in batch 2: `1,170 = 20 + 0 + 308 + 349 + 493`

### How Gold is built

```mermaid
flowchart LR
    subgraph SILVER["Silver"]
        direction TB
        L[("loads")]
        T[("trips")]
        E[("delivery_events")]
        D[("5 dimension tables<br/>customers, routes, drivers,<br/>trucks, facilities")]
    end

    AGG["Count events per load<br/>before joining"]

    subgraph GOLD["Gold: 8 marts, rebuilt every run"]
        direction TB
        G1["load_performance<br/>one row per load"]
        G2["customer_performance"]
        G3["route_performance"]
        G4["driver_performance"]
        G5["truck_performance"]
        G6["facility_performance"]
        G7["delivery_performance<br/>one row per event, no revenue"]
        G8["daily_operations<br/>by scheduled day"]
    end

    CHECK["Checks<br/>one row per key in every mart<br/>revenue equals Silver"]

    E --> AGG --> G1
    L --> G1
    L --> G2
    L --> G3
    T --> G3
    T --> G4
    T --> G5
    E --> G6
    E --> G7
    E --> G8
    D -. "adds names and details" .-> GOLD
    GOLD --> CHECK

    classDef silver fill:#e3e7ec,stroke:#6b7785,color:#1f2933
    classDef gold fill:#fbe9a7,stroke:#b8860b,color:#3d2e00
    classDef check fill:#d3e8fb,stroke:#2b6cb0,color:#10304f
    class L,T,E,D silver
    class G1,G2,G3,G4,G5,G6,G7,G8 gold
    class CHECK check
```

**Why events are counted first:** a load has about 5 delivery events. Joining them to loads directly would repeat each load's revenue about 5 times. The revenue check would catch that, because Gold revenue must equal Silver revenue.

---

## Results

| | Batch 1 (first load) | Batch 2 (next day) |
|---|---|---|
| Rows received in `loads` | 50,500 | 1,170 |
| Quarantined | 537 | 20 |
| Inserted / updated / unchanged | 49,463 / 0 / 0 | 308 / 349 / 493 |
| `loads` in Silver afterwards | 49,463 | 49,771 |
| Revenue, the same in Silver and Gold | 152,261,512.13 | 152,774,574.83 |

![Both Airflow runs succeeded](docs/evidence/aws/airflow_both_runs_success.png)

---

## Questions the Gold tables answer

| Table | One row per | Example question |
|---|---|---|
| `gold_load_performance` | load | What did each shipment earn, and how many of its stops were on time? |
| `gold_delivery_performance` | delivery event | Which stops were late? |
| `gold_customer_performance` | customer | Which customers bring in the most revenue? |
| `gold_route_performance` | route | Which routes use the most fuel per mile? |
| `gold_facility_performance` | facility | Where do trucks wait the longest? |
| `gold_driver_performance` | driver | How do drivers compare across their trips? |
| `gold_truck_performance` | truck | How do trucks compare across their trips? |
| `gold_daily_operations` | scheduled day | What share of each day's stops was on time? |

<details>
<summary>Example Athena query: facilities with the longest waiting time</summary>

```sql
SELECT facility_name, city, state, total_events,
       ROUND(avg_detention_minutes, 2) AS avg_detention_minutes
FROM swiftroute_gold.gold_facility_performance
ORDER BY avg_detention_minutes DESC
LIMIT 10;
```

</details>

---

## Failure scenarios covered by tests

These run the real pipeline on real Iceberg tables for every pull request. See [`test_two_batch_pipeline.py`](tests/scenarios/test_two_batch_pipeline.py).

| Scenario | What the pipeline does |
|---|---|
| Duplicate rows in a batch | Keeps the newest version |
| Invalid values or missing parent records | Quarantines the row with a reason |
| Revenue corrected in a later batch | Updates the row |
| Load cancelled later | Sets its revenue to 0 |
| Yesterday's rows sent again | Changes nothing |
| Newest correction is broken | Quarantines it and keeps the last good version |
| Bad row fixed in a later batch | Inserts the clean version |
| Event arrives days late | Corrects the figures for its original day |
| Customer status changes | Updates the customer row |
| File with a header but no rows | Accepts it as an empty batch |
| Same batch processed twice | Changes 0 rows and creates no new snapshot |
| More than 5% of a table's rows are bad | Stops before that Silver table is updated |

[`test_airflow_checks.py`](tests/scenarios/test_airflow_checks.py) runs the SQL used by the Airflow checks, then duplicates a load and proves that the check catches it.

---

## Design decisions

- **Iceberg instead of plain Parquet.** Loads get corrected and cancelled after they arrive. Iceberg supports `MERGE`, so the pipeline can update single records safely and query older versions.
- **Remove duplicates before validating.** If the newest version of a record is broken, it goes to quarantine and Silver keeps the last good one. Validating first would let an older version in the same batch win without anyone noticing.
- **Merge only real changes.** Unchanged rows are filtered out before the `MERGE`, so data files aren't rewritten for nothing.
- **Rebuild Gold in full.** Late events change old days. At this size a full rebuild takes about 2 minutes on Glue and is simpler than tracking affected days.
- **Aggregate before joining.** Delivery events are summed per load first. Joining them directly would repeat each load's revenue.
- **Check in a second engine.** Spark writes the tables and Athena checks them, the way a report user would read them.
- **Batch instead of streaming.** The source sends daily files, so a streaming system would add cost without giving fresher data.

### Known limits

- Dimension tables keep only the latest version (SCD Type 1), so a customer's earlier status isn't kept.
- Silver tables are merged one at a time. If a later table fails, earlier ones are already updated. Re-running the batch is safe.
- Airflow runs in Docker Compose and is started by hand. It isn't a scheduled production deployment.
- Compaction and snapshot clean-up aren't automated yet.

---

## Tech stack

| Purpose | Tools |
|---|---|
| Processing | PySpark on AWS Glue 5.1 and Databricks serverless |
| Storage | Amazon S3 with Apache Iceberg; Delta Lake on Databricks |
| Catalog and SQL | AWS Glue Data Catalog, Amazon Athena, Unity Catalog |
| Orchestration | Apache Airflow 2.10 with Docker Compose |
| Testing and deployment | pytest, GitHub Actions |

---

## Repository guide

```text
src/swiftroute/         All pipeline logic, written once
  config.py               Table rules and settings for each platform
  bronze.py               Lands each batch unchanged
  rules.py, silver.py     Cleaning, validation and change detection
  gold.py                 One function per Gold table
  quality.py              Checks that stop the run
  pipeline.py, io.py      Runs the steps; reads and writes tables
jobs/                   Thin runners: local, glue, databricks
dags/                   Airflow DAG and its Athena checks
tests/unit              38 unit tests
tests/scenarios         15 tests on real Iceberg tables
data_generation/        Creates the synthetic data and the two batches
docs/evidence/          Screenshots and results from AWS and Databricks
```

---

## Run it yourself

**You need:** Python 3.10 and Java 11 or 17. The first run downloads the Iceberg library.

```bash
git clone https://github.com/SharanyaV25-dev/swift-route-logistics-data-engineering.git
cd swift-route-logistics-data-engineering
python -m venv venv
source venv/bin/activate        # Windows PowerShell: .\venv\Scripts\activate
pip install -r requirements.txt
python -m pytest tests/ -v
```

The tests create their own small data, so they work straight after cloning.

**Full local run.** Data files aren't stored in this repository. The generator needs 8 source CSV files in `data/SourceTables/`, and its libraries are listed in [`requirements-datagen.txt`](requirements-datagen.txt). Once `data/landing/` exists:

```bash
python jobs/local/run_pipeline.py --reset               # both batches, from scratch
python jobs/local/run_pipeline.py --batch 2026-10-02    # run batch 2 again: nothing changes
python jobs/local/run_pipeline.py --stage gold          # rebuild only the Gold tables
```

**Deployment.** Pull requests run the tests. A merge to `main` runs them again, then uploads the package, Glue scripts and DAGs to S3.
