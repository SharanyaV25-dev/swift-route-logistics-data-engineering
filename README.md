# SwiftRoute Logistics: Cloud Lakehouse & Automated Data Pipeline

[![CI/CD Pipeline](https://github.com/SharanyaV25-dev/swift-route-logistics-data-engineering/actions/workflows/ci_cd_pipeline.yml/badge.svg)](https://github.com/SharanyaV25-dev/swift-route-logistics-data-engineering/actions)
![Python](https://img.shields.io/badge/Python-3.10+-blue.svg)
![PySpark](https://img.shields.io/badge/PySpark-AWS%20Glue-orange.svg)
![Apache Iceberg](https://img.shields.io/badge/Lakehouse-Apache%20Iceberg%20v2-teal.svg)
![Apache Airflow](https://img.shields.io/badge/Orchestration-Apache%20Airflow%202.10-017CEE.svg)

An enterprise-grade cloud data engineering pipeline simulating a high-throughput logistics and fleet management platform (**350,000+ records across 8 operational tables**). The lakehouse implements a **Medallion Architecture** using **AWS Glue (PySpark)** and **Apache Iceberg**, orchestrated via **Dockerized Apache Airflow**, protected by **6 automated defensive engineering & financial reconciliation tests**, and continuously deployed through **GitHub Actions**.

---

## Business Problem & Key Analytical Questions Answered

In logistics and supply chain networks, shipment and tracking telemetry arrives fragmented across multiple disparate sources with frequent network retries, out-of-order delivery scans, late status corrections, and schema inconsistencies. 

SwiftRoute ingests, validates, and models raw logistics feeds into ACID-compliant **Apache Iceberg Gold Marts** queried via **Amazon Athena** to answer critical operational KPIs:
1. **Revenue & Financial Integrity:** What is the exact recognized freight revenue per customer and load after accounting for late order cancellations and multi-leg transit fan-outs?
2. **Carrier & Route SLA Performance:** Which origin-to-destination routes fall below on-time delivery SLAs or exhibit degraded fuel efficiency (MPG)?
3. **Facility Detention Bottlenecks:** Which warehouse facilities generate the highest truck detention times (in minutes), including late-arriving facility scan telemetry?

---

## Architecture Overview

![SwiftRoute System Architecture](assets/pipeline_architecture.png)

```text
                      ┌────────────────────────┐
                      │  Raw Logistics Data    │
                      │  (Batch CSV Streams)   │
                      └───────────┬────────────┘
                                  │
                                  ▼
┌────────────────────────────────────────────────────────────────────────┐
│ BRONZE ZONE (Amazon S3)                                                │
│ • Immutable, raw source landed as ingested                             │
│ • Isolated ingestion paths per operational domain entity               │
│ • Empty-batch vs. schema-corruption detection at ingestion boundary    │
└───────────────────────────────┬────────────────────────────────────────┘
                                  │
                                  ▼  [AWS Glue: PySpark Data Quality Engine]
┌────────────────────────────────────────────────────────────────────────┐
│ SILVER ZONE (Amazon S3 / Apache Iceberg)                               │
│ • Recency window deduplication (ROW_NUMBER() OVER updated_at DESC)     │
│ • Cancelled-load revenue restatement policy ($0.00 recognized revenue) │
│ • Strict foreign key referential integrity checks (left anti-joins)    │
│ • Corrupted & orphan records partitioned into S3 Quarantine prefixes   │
└───────────────────────────────┬────────────────────────────────────────┘
                                  │
                                  ▼  [Airflow Quality Gate & Glue Gold ETL]
┌────────────────────────────────────────────────────────────────────────┐
│ GOLD ZONE (Amazon S3 / Apache Iceberg v2 Tables)                       │
│ • Child-table pre-aggregation by load_id preventing 1:N join fan-out   │
│ • Idempotent ACID MERGE INTO upserts protecting against duplicate runs │
│ • Post-publish control total & primary-key grain reconciliation checks │
└───────────────────────────────┬────────────────────────────────────────┘
                                  │
                                  ▼
┌────────────────────────────────────────────────────────────────────────┐
│ SERVING & ANALYTICS                                                    │
│ • Amazon Athena serverless SQL via AWS Glue Data Catalog               │
│ • Operational BI KPIs, carrier SLAs, and facility detention analytics  │
└────────────────────────────────────────────────────────────────────────┘
```

---

## Engineering Reliability: Failure Scenarios Proven by Tests

Every scenario runs the **real pipeline on real Iceberg tables** in
[`tests/scenarios/test_two_batch_pipeline.py`](tests/scenarios/test_two_batch_pipeline.py),
in CI on every push:

| # | Scenario | Expected behaviour (asserted) |
|---|----------|-------------------------------|
| 1 | Duplicate rows in a batch | Deterministic dedup, newest `updated_at` wins |
| 2 | Invalid values / orphan foreign keys | Rows quarantined with a reason, per batch |
| 3 | Revenue correction in a later batch | MERGE updates the row |
| 4 | Load cancelled after the fact | Status updated, revenue restated to 0 |
| 5 | Yesterday's rows re-sent | Not newer, so unchanged |
| 6 | Newest correction is broken | Quarantined; last good version kept (dedup before validate) |
| 7 | Bad row fixed in a later batch | Recovered as an insert |
| 8 | Late-arriving event, early arrival | Old service date restated; early arrival counted on time |
| 9 | Dimension change | Customer status updated |
| 10 | Table with no changes (header-only file) | Valid empty batch |
| 11 | Revenue control total | Silver = Gold after every batch |
| 12 | Same batch processed twice | 0 rows changed, no new Iceberg snapshot, quarantine not doubled |
| 13 | Broken feed (>5% rejected) | Batch fails **before** Silver is touched; rejects kept for inspection |

## Table Grain & Data Quality Specification

| Table | Layer | Exact Grain (One Row Represents) | Primary Key | Defensive Quality & Quarantine Rules |
| :--- | :--- | :--- | :--- | :--- |
| `loads` | Silver | One unique freight shipment | `load_id` | Quarantines null/negative `weight_lbs`/`revenue`, missing FKs (`customer_id`, `route_id`); zeroes `CANCELLED` load revenue |
| `trips` | Silver | One physical truck dispatch leg | `trip_id` | Quarantines `idle_time_hours > actual_duration_hours` and orphan `load_id`/`driver_id`/`truck_id` via left anti-join |
| `delivery_events` | Silver | One facility scan / milestone | `event_id` | Quarantines `actual_datetime < scheduled_datetime` and orphan `load_id`/`trip_id`/`facility_id` |
| `gold_load_performance` | Gold | One shipment with pre-aggregated SLA metrics | `load_id` | Enforces 1:1 `load_id` uniqueness and 100% revenue control-total parity with Silver `loads` |
| `gold_customer_performance` | Gold | One customer account summary | `customer_id` | Reconciled against Silver `loads` total revenue (`abs(diff) < $0.01`) |
| `gold_daily_operations` | Gold | One calendar business date (`event_date`) | `event_date` | Restated by event time when late telemetry arrives |

---

## Key Architectural Decisions & Trade-Offs

* **Why Apache Iceberg v2 over Standard Hive-Style Parquet?** Logistics shipment statuses frequently mutate (`IN_TRANSIT` → `COMPLETED` or `CANCELLED`) and late facility scans arrive days after initial ingestion. Standard S3 Parquet requires expensive full-partition overwrites to update existing records. Apache Iceberg v2 provides row-level ACID `MERGE INTO` upserts, snapshot isolation, schema evolution, and time-travel auditability without partition write amplification.
* **Why Scheduled Micro-Batch PySpark over Real-Time Streaming (Kafka/Flink)?** At a daily volume of ~350K records across operational tables, scheduled AWS Glue PySpark batch jobs orchestrated by Airflow satisfy operational SLA reporting windows at a fraction of the infrastructure cost and operational overhead of a 24/7 streaming cluster.
* **Quarantine Pattern vs. Hard Fail on Row Corruption:** Rather than failing an entire batch when 1% of carrier records contain negative weights or orphaned foreign keys, the Silver quality engine routes malformed rows to partitioned S3 Quarantine prefixes (`s3://.../quarantine/`) for audit inspection while allowing valid records to proceed to Gold marts with 100% control-total reconciliation.

---

## Tech Stack

| Domain | Technology | Implementation Details |
| :--- | :--- | :--- |
| **Compute & Processing** | PySpark, AWS Glue (Serverless) | Distributed data transformations, recency window deduplication, and pre-aggregations |
| **Storage & Lakehouse** | Amazon S3, Apache Iceberg v2 | Object storage with ACID `MERGE INTO` upserts, time travel, and schema evolution |
| **Catalog & Serving** | AWS Glue Data Catalog, Amazon Athena | Centralized metadata schema repository and serverless Presto/Trino SQL engine |
| **Orchestration** | Apache Airflow 2.10, Docker | DAG with bounded exponential-backoff retries, validation gates, and reconciliation tasks |
| **DevOps & CI/CD** | GitHub Actions, Git | Automated Pytest gating blocking S3 script/DAG deployment on test failure |
| **Testing** | Pytest, GitHub Actions | Unit tests (`tests/unit`) plus end-to-end failure scenarios on real Iceberg tables (`tests/scenarios`) |

---

## Repository Structure

```text
swift-route-logistics-data-engineering/
├── .github/
│   └── workflows/
│       └── ci_cd_pipeline.yml                            # Gated CI/CD workflow (Pytest -> AWS S3 sync)
├── assets/
│   └── pipeline_architecture.png                         # System architecture diagram
├── dags/
│   └── swiftroute_pipeline.py                            # Airflow DAG (Silver -> Validate -> Gold -> Reconcile)
├── docs/
│   ├── messiness_audit.csv                               # Audit log of injected synthetic defects
│   └── silver_quality_report.csv                         # Row-count & timestamp audit report
├── src/swiftroute/                                     # ALL pipeline logic, written once (local + Glue)
│   ├── config.py                                         # Table specs (PK, casts, rules, FKs) + env settings
│   ├── rules.py                                          # Business-rule predicates (valid/invalid split)
│   ├── bronze.py                                         # Land each batch unchanged + manifest
│   ├── silver.py                                         # Standardize -> dedup -> validate -> FK checks
│   ├── pipeline.py                                       # Per-batch MERGE into Silver, Gold rebuild
│   ├── gold.py                                           # One function per Gold mart (fan-out safe)
│   ├── quality.py                                        # Grain checks + revenue reconciliation gates
│   └── io.py                                             # Spark/Iceberg setup, read Bronze, write tables
├── jobs/
│   ├── local/run_pipeline.py                             # Runs Bronze -> Silver -> Gold on a laptop (local Iceberg)
│   └── glue/silver_etl.py, gold_etl.py                   # Thin AWS Glue wrappers around src/swiftroute
├── tests/
│   ├── conftest.py                                       # Session-scoped local PySpark fixture
│   ├── unit/                                             # Unit tests for rules, silver, gold, quality, bronze
│   └── scenarios/                                        # Two-batch pipeline on real Iceberg: 13 failure scenarios
├── docker-compose.yaml                                   # Local Airflow deployment configuration
├── requirements.txt                                      # Python dependencies
└── README.md
```

---

## Analytical Serving Layer (Sample Amazon Athena Queries)

### 1. Route SLA & Fuel Efficiency Analysis

```sql
SELECT 
    route_id,
    origin_city,
    destination_city,
    total_trips,
    ROUND(avg_trip_duration_hours, 2) AS avg_duration_hrs,
    fuel_efficiency_miles_per_gallon
FROM 
    "swiftroute_iceberg"."gold_route_performance"
WHERE 
    total_trips >= 25
ORDER BY 
    fuel_efficiency_miles_per_gallon ASC;
```

### 2. Facility Congestion & Detention Bottlenecks

```sql
SELECT 
    facility_id,
    facility_name,
    city,
    state,
    total_events,
    on_time_rate,
    ROUND(avg_detention_minutes, 2) AS avg_detention_minutes
FROM 
    "swiftroute_iceberg"."gold_facility_performance"
ORDER BY 
    avg_detention_minutes DESC
LIMIT 10;
```

---

## Local Setup & Reproducing All Engineering Proofs

### 1. Clone & Configure Environment

```bash
git clone [https://github.com/SharanyaV25-dev/swift-route-logistics-data-engineering.git](https://github.com/SharanyaV25-dev/swift-route-logistics-data-engineering.git)
cd swift-route-logistics-data-engineering

python -m venv venv
# Windows PowerShell:
.\venv\Scripts\activate
# Linux/macOS:
source venv/bin/activate

pip install -r requirements.txt
```

### 2. Run Medallion Pipeline & Control-Total Reconciliation

```bash
# one-time: build the two landing batches (needs the generated data, see data_generation/)
python data_generation/make_batches.py

python jobs/local/run_pipeline.py --reset             # batch 1 then batch 2, from scratch
python jobs/local/run_pipeline.py --batch 2026-10-02  # re-run one batch: changes nothing (idempotent)
python jobs/local/run_pipeline.py --stage gold        # rebuild Gold from current Silver
```

### 3. Run Unit Tests & All 6 Production Failure Simulations

```bash
python -m pytest tests/ -v
```
