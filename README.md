# Cloud Data Lakehouse on AWS — Medallion & Lambda Architecture

[![Tests](https://github.com/maxifalco18/PI_M4/actions/workflows/tests.yml/badge.svg)](https://github.com/maxifalco18/PI_M4/actions/workflows/tests.yml)
![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-3.5-E25A1C?logo=apachespark&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-2.7-017CEE?logo=apacheairflow&logoColor=white)
![AWS](https://img.shields.io/badge/AWS-Glue%20%7C%20S3%20%7C%20Athena-FF9900?logo=amazonwebservices&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-SCD2-00ADD4)

End-to-end data lakehouse on AWS. It ingests e-commerce orders (Olist), a public weather API and order events, and turns the order data into analytics-ready tables. Batch and streaming paths meet in the Gold layer, with Airflow orchestration, data quality gates, SCD Type 2 history and CI.

> Portfolio project (Henry Data Engineering Bootcamp, Module 4). It was deployed on AWS; the transformation logic runs and is tested locally without AWS.

---

## 1. System Overview

### Purpose
Order data lives in PostgreSQL, weather data comes from an external API (OpenWeatherMap) and new orders arrive as events. This project brings the three into one data lake, so that sales, payments and customers can be queried from a single place.

### Scope
- **Ingestion**: Multi-source extraction (Batch & Streaming).
- **Storage**: Multi-layered S3 Data Lake (Raw, Silver, Gold).
- **Transformation**: Distributed processing via PySpark on AWS Glue.
- **Governance**: Automated Data Quality (DQ) checks and security via KMS/Lake Formation.
- **Consumption**: Serverless analytics via Amazon Athena and visualization.

### Key Functionalities
- **Medallion Lifecycle**: Seamless progression from immutable Raw data to curated Business Gold layers.
- **Lambda Fusion**: Unified analytical views that merge historical batch data with real-time speed layer events.
- **SCD Management**: Slowly Changing Dimension (Type 2) on customers. A new version is created only when a tracked attribute changes.
- **Automated DQ**: Uniqueness and completeness checks. Silver logs failures, Gold stops the run.

---

## 2. Architecture

```mermaid
flowchart LR
    subgraph SRC["Sources"]
        PG[("PostgreSQL<br/>(Olist)")]
        API["Public REST API<br/>(OpenWeatherMap)"]
        APP(("App events"))
    end

    subgraph ING["Ingestion"]
        AIR["Airbyte Cloud<br/>(batch)"]
        KAFKA{{"Apache Kafka<br/>on EC2"}}
        SSC["Spark Structured<br/>Streaming consumer"]
    end

    subgraph LAKE["Amazon S3 Data Lake — Medallion"]
        RAW_B["Raw / Bronze<br/>batch"]
        RAW_S["Raw / Bronze<br/>streaming"]
        SIL_B["Silver batch<br/>Parquet · Delta Lake (SCD2)"]
        SIL_S["Silver streaming<br/>Parquet"]
        GOLD["Gold<br/>Parquet · OBT"]
    end

    subgraph PROC["Processing — AWS Glue (PySpark)"]
        J1["raw_to_silver<br/>deduplication · SCD Type 2"]
        J2["processed_streaming<br/>enrichment"]
        J3["silver_to_gold<br/>Lambda unification"]
        J4["dq_audit<br/>data quality"]
    end

    subgraph SERVE["Governance & Serving"]
        CAT[("Glue Data Catalog")]
        LF["Lake Formation · KMS"]
        ATH["Amazon Athena"]
        QS["Amazon QuickSight"]
    end

    ORCH[["Apache Airflow on EC2 (Docker)<br/>+ Slack alerts"]]
    CICD[["GitHub Actions<br/>CI/CD"]]

    PG --> AIR
    API --> AIR
    AIR --> RAW_B
    APP --> KAFKA --> SSC --> RAW_S

    RAW_B --> J1 --> SIL_B
    RAW_S --> J2
    SIL_B -->|"dimension join"| J2
    J2 --> SIL_S
    SIL_B --> J3
    SIL_S --> J3
    J3 --> GOLD
    J1 -.-> J4

    GOLD --> CAT --> ATH --> QS
    LF -.->|"permissions"| CAT

    ORCH -.->|"triggers & monitors"| AIR
    ORCH -.-> J1
    ORCH -.-> J2
    ORCH -.-> J3
    CICD -.->|"deploys DAGs"| ORCH
    CICD -.->|"deploys jobs"| PROC
```

> Batch (slow lane) and streaming (speed layer) paths converge in the Gold layer, where `silver_to_gold.py` deduplicates by `order_id` to serve a single analytical view. A more detailed design write-up is available in [`docs/Arquitectura_PIM4.md`](docs/Arquitectura_PIM4.md).

### Tech Stack

| Layer | Technology |
|---|---|
| Ingestion | Airbyte Cloud, Apache Kafka |
| Storage | Amazon S3, Delta Lake, Parquet |
| Processing | AWS Glue, PySpark, Spark Structured Streaming |
| Orchestration | Apache Airflow (Docker on EC2) |
| Governance | Glue Data Catalog, Lake Formation, KMS |
| Serving | Amazon Athena, Amazon QuickSight |
| Quality & CI/CD | Custom DQ framework, pytest, GitHub Actions |

### Components
- **Orchestration**: **Apache Airflow** (deployed in Docker on AWS EC2) coordinates the entire lifecycle.
- **Ingestion**: **Airbyte Cloud** for relational and API sources; **Apache Kafka** for streaming events.
- **Storage Layer**: **Amazon S3** organized in the Medallion pattern: Parquet tables, plus Delta Lake for the customer dimension.
- **Processing Engine**: **AWS Glue (PySpark)** for distributed transformations.
- **Data Quality**: Custom Python DQ Framework for standardized assertions.
- **Serving Layer**: **Amazon Athena** (SQL) and **Amazon QuickSight** (Visualizations).

### Data Flow
1.  **Ingestion Phase**: Airbyte syncs data from Postgres and APIs to S3 `raw/batch/`. Kafka producers send telemetry to S3 `raw-streaming/`.
2.  **Silver Transition (Cleanse)**: Glue jobs deduplicate by business key, derive partition columns and run data quality checks. The customer dimension keeps its history with SCD Type 2 (Delta Lake `MERGE`).
3.  **Gold Transition (Curate)**: Batch and streaming orders are unified and deduplicated by `order_id`, joined with small dimensions using broadcast joins, and aggregated into "One Big Table" (OBT) Parquet tables that are rewritten on each run.
4.  **Consumption**: Analytical queries run on Athena, which reads the optimized Gold layer.

### Integrations
- **Airbyte Cloud API**: Programmatically triggered via Airflow PythonOperators.
- **AWS Glue API**: Orchestrated via GlueJobOperators with localized parameter passing.
- **Slack Alerting**: Automated notifications on pipeline failures via Webhooks.
- **CI/CD**: GitHub Actions for automated deployment of DAGs and Spark scripts.

---

## 3. Key Concepts

- **Medallion Architecture**: The division of data into Raw (Bronze/as-is), Silver (Cleaned/Enforced), and Gold (Business Aggregated) zones.
- **Lambda Architecture**: A hybrid design that processes batch data for high accuracy and streaming data for low latency, unifiying them in the serving layer.
- **SCD Type 2**: A data engineering pattern where history is preserved by adding versions (effective/end dates) to records instead of overwriting them.
- **One Big Table (OBT)**: A denormalization strategy used to minimize expensive JOIN operations in serverless query engines like Athena.
- **Schema Enforcement**: Streaming events are validated against AWS Glue Schema Registry before they reach the Raw layer. The contract is read once at startup, and events that break it go to a quarantine path with the reason and their Kafka offset, so they can be reviewed and replayed.

---

## 4. Assumptions

- **Cloud Native**: The system assumes an AWS environment with S3, Glue, Athena, and EC2 available.
- **Data Immutability**: The Raw layer is strictly read-only; any correction must occur in the Silver layer or via re-processing.
- **Daily Freshness**: Batch processes are designed for a 24-hour delivery cycle, while the Speed Layer provides near real-time updates (minutes).
- **Idempotency**: Batch tables are fully rewritten on each run, and the SCD Type 2 merge ignores unchanged customers, so re-running a job does not create duplicates.
- **Security**: Access is controlled via IAM roles; sensitive data is encrypted at rest using AWS KMS.

---

## 5. Repository Structure

```
├── .github/workflows/     # CI/CD: deploy Airflow DAGs and Glue jobs
├── orchestration/dags/    # Airflow DAGs (master pipeline + backfill)
├── spark/                 # Glue/Spark jobs: raw→silver, silver→gold, streaming, DQ audit, Delta maintenance
├── src/                   # Shared library: transformations, raw validator, DQ framework
├── tests/                 # pytest unit tests for Silver, Gold and streaming logic
├── infrastructure/        # AWS setup scripts: KMS, Lake Formation, Athena views, crawlers, lifecycle
├── docs/                  # Architecture design, technical specs, runbook, implementation guides
└── docker-compose.yaml    # Local / EC2 Airflow stack
```

---

## 6. How to Run

### Unit tests (local, no AWS needed)

Requires Python 3.11 and Java 17 (for the local SparkSession).

```bash
pip install pyspark==3.5.1 pytest
python -m pytest -v
```

The same tests run on every push and pull request via [GitHub Actions](.github/workflows/tests.yml).

### Airflow (local or EC2)

```bash
docker compose up -d
# Airflow UI: http://localhost:8080
```

DAGs live in `orchestration/dags/` (`master_pipeline_dag.py` for the daily run, `backfill_pipeline_dag.py` for a full rebuild of Silver and Gold from Raw).

### AWS deployment

1. Provision the base resources with the scripts in `infrastructure/` (S3 buckets, KMS, Lake Formation, crawlers, Athena views).
2. Push to the `dev` branch: the workflows in `.github/workflows/` deploy the DAGs to EC2 and the Glue jobs to AWS. They need the repository secrets used in those workflows (EC2 host, user and SSH key, AWS credentials).
3. Day-to-day operation and troubleshooting: see the [operational runbook](docs/operational_runbook.md).

---

## License

[MIT](LICENSE)

*Author: [Maximiliano Falco](https://www.linkedin.com/in/maximilianofalco/) — Henry Data Engineering Bootcamp, Module 4 integration project.*
