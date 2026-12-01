# 🏎️ Formula 1 Data Engineering Platform — Complete Documentation

> **Course / Context:** Data Engineering Lab (Semester 9 — CAT 1 / Final Project)  
> **Author / Repository:** `jaydheshiv/DE-F1-CAT-1`  
> **Architecture Paradigm:** Hybrid Real-Time Streaming Lakehouse + Dimensional Data Warehouse  
> **Status:** Production-Ready & Fully Containerized  

---

## Table of Contents
1. [Executive Summary & Title](#1-executive-summary--title)
2. [Project Abstract](#2-project-abstract)
3. [System Architecture & Data Flow](#3-system-architecture--data-flow)
4. [Technology Stack](#4-technology-stack)
5. [Real-Time Streaming Pipeline (Kafka & PySpark)](#5-real-time-streaming-pipeline-kafka--pyspark)
6. [Batch ETL & Workflow Orchestration (Airflow)](#6-batch-etl--workflow-orchestration-airflow)
7. [Storage & Modeling Layer](#7-storage--modeling-layer)
   - [PostgreSQL Dimensional Star Schema (OLAP)](#71-postgresql-dimensional-star-schema-olap)
   - [Apache Iceberg & MinIO S3 Lakehouse](#72-apache-iceberg--minio-s3-lakehouse)
8. [Distributed Query Engine (Trino Federation)](#8-distributed-query-engine-trino-federation)
9. [Application & Serving Layer (FastAPI & React)](#9-application--serving-layer-fastapi--react)
10. [Observability, Alerting & Lineage](#10-observability-alerting--lineage)
11. [Production Resiliency & Quality Safeguards](#11-production-resiliency--quality-safeguards)
12. [CI/CD Pipelines & DevOps](#12-cicd-pipelines--devops)
13. [Deployment, Quick Start & Service Matrix](#13-deployment-quick-start--service-matrix)

---

## 1. Executive Summary & Title

### Formal Project Title
**An End-to-End Hybrid Data Engineering Platform: Real-Time Event Streaming, Distributed Lakehouse Architecture, and Automated Orchestration for Formula 1 Telemetry and Historical Analytics**

### Project Overview
The **Formula 1 Data Engineering Platform** represents an enterprise-scale data infrastructure designed to address the dual challenges of high-throughput real-time streaming and massive historical analytics in professional motorsport. 

Motorsport data presents unique engineering constraints:
1. **Sub-second race telemetry:** Millisecond-precision lap times, driver positions, and split sectors arriving continuously.
2. **Decades of historical records:** 70+ years of race results, driver profiles, constructor standings, and circuit specifications requiring complex analytical aggregation.
3. **Data Quality & Fault Tolerance:** Inevitable telemetry anomalies (dropped packets, null IDs, negative times) that must not break downstream analytical consumers.

To solve this, the platform implements a **Hybrid Architecture** combining:
- A **Real-Time Lakehouse** (Kafka $\rightarrow$ PySpark $\rightarrow$ Apache Iceberg on MinIO S3 $\rightarrow$ Trino distributed SQL).
- A **Dimensional Data Warehouse** (Historical CSVs / Live Ergast API $\rightarrow$ Apache Airflow $\rightarrow$ PostgreSQL Star Schema).
- A **Unified Serving & Presentation Layer** (FastAPI backend + React/Vite live dashboard).

---

## 2. Project Abstract

### Comprehensive Abstract
The **Formula 1 Data Engineering Platform** is an enterprise-grade, end-to-end data platform engineered to process, store, and analyze high-velocity real-time race telemetry alongside decades of historical motorsport datasets through a hybrid Lakehouse and Star Schema architecture. Real-time lap events and sensor telemetries are ingested at sub-second intervals via **Apache Kafka** with automated JSON schema validation and Dead Letter Queue (DLQ) anomaly routing, while **PySpark Structured Streaming** persists these streams directly into **Apache Iceberg** open table formats atop **MinIO S3 object storage** to guarantee ACID transactions, snapshot isolation, and time-travel analytics. Simultaneously, historical race datasets are cleansed, denormalized, and structured into an optimized dimensional data warehouse on **PostgreSQL 15**, orchestrated by **Apache Airflow** DAGs featuring atomic staging transactions, idempotent UPSERT logic, and automated compaction routines. High-performance federated queries across both object storage and relational catalogs are executed via **Trino 443** in sub-100ms response times, and the entire platform is served through an asynchronous **FastAPI** backend with Prometheus observability and an interactive, dark-themed **React/Vite dashboard**, delivering a production-ready, containerized telemetry monitoring and analytics solution.

### Short / Elevator Pitch Abstract
The **Formula 1 Data Engineering Platform** is a hybrid streaming lakehouse that ingests real-time race telemetry via **Apache Kafka**, stores ACID-compliant open tables in **Apache Iceberg (MinIO)** using **PySpark**, and models historical analytics in a **PostgreSQL** Star Schema. Orchestrated with resilient **Apache Airflow** DAGs, the platform powers sub-100ms federated queries using **Trino distributed SQL**, exposing insights through a **FastAPI** backend to a real-time **React/Vite dashboard**.

---

## 3. System Architecture & Data Flow

```mermaid
flowchart TD
    subgraph INGESTION ["1. Ingestion Layer"]
        A1["Raw F1 CSVs (70+ Years)"]
        A2["Live Ergast/Jolpi REST APIs"]
        A3["F1 Telemetry Simulator"]
    end

    subgraph STREAMING ["2. Real-Time Streaming Layer"]
        B1["Python Kafka Producer"]
        B2{{"Kafka Broker (9092)<br/>Topic: f1-lap-events"}}
        B3["Python Consumer<br/>Validation Engine"]
        B4["Dead Letter Queue<br/>pipeline_errors"]
        B5["PySpark 3.5<br/>Structured Streaming"]
    end

    subgraph ORCHESTRATION ["3. Batch Orchestration Layer"]
        C1["Apache Airflow 2.9<br/>DAG: f1_etl_pipeline"]
        C2["Data Cleansing & Staging"]
        C3["Idempotent UPSERT Logic"]
    end

    subgraph STORAGE ["4. Hybrid Storage & Lakehouse Layer"]
        D1[("PostgreSQL 15<br/>Star Schema Warehouse")]
        D2[("MinIO S3 Object Store<br/>s3://warehouse/")]
        D3["Apache Iceberg REST Catalog<br/>ACID / Time-Travel / Parquet"]
    end

    subgraph QUERY ["5. Federated Query Engine"]
        E1["Trino 443 (Port 8090)<br/>Distributed SQL Federation"]
    end

    subgraph SERVING ["6. Serving & Presentation Layer"]
        F1["FastAPI REST Backend (Port 8000)<br/>Swagger / Prometheus Metrics"]
        F2["React + Vite Dashboard (Port 5173)<br/>Telemetry / EDA / Standings"]
    end

    %% Flow connections
    A3 -->|1 event/sec| B1
    B1 --> B2
    B2 --> B3
    B3 -->|Invalid Records| B4
    B3 -->|Valid Records| D1
    B2 --> B5
    B5 --> D3
    D3 --> D2

    A1 --> C1
    A2 --> C1
    C1 --> C2
    C2 --> C3
    C3 --> D1

    D1 --> E1
    D3 --> E1
    E1 --> F1
    D1 --> F1
    F1 --> F2
```

---

## 4. Technology Stack

| Layer | Component | Version / Tech | Port | Role & Purpose |
| :--- | :--- | :--- | :--- | :--- |
| **Streaming** | Apache Kafka | Confluent 7.6.0 | `9092` | Real-time event broker buffering lap telemetry |
| **Streaming** | ZooKeeper | Confluent 7.6.0 | `2181` | Kafka cluster coordination & broker leader election |
| **Streaming** | Kafka Producer | Python 3.12 | — | Emits simulated race events every 1s with deliberate error injection |
| **Streaming** | Kafka Consumer | Python 3.12 | — | Validates payloads, handles DLQ routing, writes to PostgreSQL |
| **Processing** | PySpark | 3.5.1 / Java 11 | `4040` | Structured Streaming from Kafka into Iceberg tables |
| **Object Store**| MinIO | Latest | `9000` / `9001` | High-performance S3-compatible storage for lakehouse Parquet files |
| **Lakehouse** | Apache Iceberg | REST Catalog 1.5 | `8181` | Open table format supporting ACID, metadata snapshotting, time travel |
| **Query Engine**| Trino | 443 | `8090` | Distributed MPP SQL engine executing federated cross-catalog queries |
| **Relational DB**| PostgreSQL | 15 Alpine | `5432` | OLAP Star Schema warehouse (`fact_race_results`, dimension tables) |
| **Orchestrator**| Apache Airflow | 2.9.1 | `8080` | DAG scheduling, data validation, maintenance jobs, alerting |
| **Backend API** | FastAPI | 0.111.0 / Uvicorn | `8000` | Asynchronous REST service connecting to PostgreSQL and Trino |
| **Frontend** | React + Vite | React 18 / Vite 8 | `5173` | Real-time telemetry dashboard, Recharts analytics, Airflow triggers |
| **DevOps** | Docker Compose | Compose v2 / v5 | — | Multi-container orchestration (Core + Phase II override) |
| **CI/CD** | GitHub Actions | Workflows v4 | — | Automated linting (`flake8`, `black`), syntax testing, container builds |

---

## 5. Real-Time Streaming Pipeline (Kafka & PySpark)

### 5.1 Event Generation & Simulation (`streaming/producer.py`)
- Emits real-time lap telemetry at a configurable delay (default `1.0s` per lap).
- Simulates an actual Grand Prix race (e.g., Race ID `1144`, Abu Dhabi GP).
- **Chaos / Quality Testing:** Every 10th record, the producer intentionally emits an invalid event (e.g. `driver_id = NULL`, negative lap times, or out-of-range positions) to verify system resilience.

### 5.2 Schema Enforcement & Dead Letter Queue (`streaming/consumer.py`)
Each event consumed from `f1-lap-events` is validated against `streaming/schema.json`:
- **Validation Rules:**
  - `driver_id`: Non-empty string.
  - `position`: Integer between 1 and 20.
  - `lap_time`: Formatted mm:ss.sss or valid non-negative milliseconds.
- **Routing:**
  - **Valid Records:** Committed directly to `postgresql.core.streaming_lap_events`.
  - **Invalid Records:** Routed immediately to `pipeline_errors` (Dead Letter Queue) with an explicit `error_type` and error description without crashing the consumer.

### 5.3 PySpark Structured Streaming (`lakehouse/spark/streaming_to_iceberg.py`)
- Consumes micro-batches from Kafka (`kafka:29092`).
- Deserializes JSON payloads using Spark SQL schema definitions.
- Appends clean partitions into the Iceberg table `iceberg.lakehouse.raw_lap_events` partitioned by `race_id`.

---

## 6. Batch ETL & Workflow Orchestration (Airflow)

### 6.1 DAG Architecture (`airflow/dags/f1_etl_pipeline.py`)
Airflow runs on a `LocalExecutor` using PostgreSQL for state storage. The primary pipeline executes a directed acyclic graph:

```
[extract_raw_csv] ➔ [clean_and_type_coerce] ➔ [stage_to_temp_tables] ➔ [atomic_upsert_dimensions] ➔ [atomic_upsert_fact] ➔ [run_data_quality_checks]
```

### 6.2 Key DAGs
1. **`f1_etl_pipeline`:** Full batch ETL extracting from raw CSVs/APIs and upserting into the PostgreSQL warehouse.
2. **`iceberg_maintenance`:** Runs every 6 hours to compact small Parquet files, expire snapshots older than 7 days, and delete orphan files.
3. **`pipeline_alerting`:** Evaluates stream latency, consumer lag, and DLQ anomaly thresholds every 30 minutes, triggering notifications on anomalies.
4. **`data_lineage`:** Seeds column-level transformations and produces dependency graphs.

---

## 7. Storage & Modeling Layer

### 7.1 PostgreSQL Dimensional Star Schema (OLAP)
To optimize complex analytical queries, raw relational tables are denormalized into a classic **Star Schema**:

```
                       ┌──────────────────────┐
                       │     dim_driver       │
                       ├──────────────────────┤
                       │ driver_id (PK)       │
                       │ driver_ref           │
                       │ code, forename       │
                       │ surname, nationality │
                       └──────────┬───────────┘
                                  │
┌──────────────────────┐          │          ┌──────────────────────┐
│   dim_constructor    │          │          │     dim_circuit      │
├──────────────────────┤          │          ├──────────────────────┤
│ constructor_id (PK)  │          │          │ circuit_id (PK)      │
│ constructor_ref      │          │          │ circuit_ref, name    │
│ name, nationality    │          │          │ location, country    │
└──────────┬───────────┘          │          └──────────┬───────────┘
           │                      │                     │
           │           ┌──────────┴───────────┐         │
           └──────────▶│  fact_race_results   │◀────────┘
                       ├──────────────────────┤
                       │ result_id (PK)       │
                       │ race_id (FK) ────────┼─────────┐
                       │ driver_id (FK)       │         │
                       │ constructor_id (FK)  │         │
                       │ circuit_id (FK)      │         │
                       │ grid, position       │         │
                       │ points, laps         │         ▼
                       │ fastest_lap_time     │┌──────────────────────┐
                       │ status               ││       dim_race       │
                       └──────────────────────┘├──────────────────────┤
                                               │ race_id (PK)         │
                                               │ year, round          │
                                               │ name, date           │
                                               └──────────────────────┘
```

### 7.2 Apache Iceberg & MinIO S3 Lakehouse
- **Storage:** MinIO bucket `s3://warehouse/` storing immutable columnar Apache Parquet files with Snappy compression.
- **Catalog:** Apache Iceberg REST Catalog (`http://localhost:8181`).
- **Tables:**
  - `lakehouse.raw_lap_events`: Raw telemetry ingested directly from Kafka.
  - `lakehouse.cleaned_laps`: Enriched and validated lap records.
  - `lakehouse.agg_driver_race_stats`: Pre-computed driver averages and pace metrics.
  - `lakehouse.dead_letter_queue`: Historical quarantine of malformed events.

---

## 8. Distributed Query Engine (Trino Federation)

Trino 443 acts as the federated query layer, enabling analytical queries across disparate storage engines through unified ANSI SQL:

```
                          ┌──────────────┐
                          │  Trino 443   │
                          │ (Port 8090)  │
                          └──────┬───────┘
           ┌─────────────────────┼─────────────────────┐
           ▼                     ▼                     ▼
┌─────────────────────┐┌─────────────────────┐┌─────────────────────┐
│   iceberg catalog   ││ postgresql catalog  ││   memory catalog    │
│  (MinIO S3 Parquet) ││ (PostgreSQL labdb)  ││ (Fast intermediate) │
└─────────────────────┘└─────────────────────┘└─────────────────────┘
```

### Live Query Capabilities
- **Cross-Storage Joins:** Query live streaming events from Iceberg and join them against driver dimensions in PostgreSQL in a single SQL statement:
  ```sql
  SELECT 
      d.surname, 
      l.lap, 
      l.position, 
      l.lap_time
  FROM iceberg.lakehouse.cleaned_laps l
  JOIN postgresql.core.dim_driver d 
    ON l.driver_id = d.driver_ref
  WHERE l.race_id = 1144
  ORDER BY l.lap DESC, l.position ASC
  LIMIT 20;
  ```
- **Performance:** Native partition pruning, predicate pushdown, and vectorized Parquet reading provide sub-100ms response times.

---

## 9. Application & Serving Layer (FastAPI & React)

### 9.1 FastAPI REST Backend (`api/main.py`)
Exposes comprehensive RESTful endpoints organized by lifecycle stage:

- **System Health:**
  - `GET /api/health`: Core API & PostgreSQL connectivity check.
  - `GET /api/v2/lakehouse/health`: Real-time status of Trino, MinIO, and table record counts.
- **Data Engineering Lab Modules:**
  - `GET /api/week1/eda/f1/{table_name}`: Dynamic EDA statistics, quartile calculations, and histograms.
  - `POST /api/week2/etl/full-load`: Triggers full data warehouse ingestion.
  - `GET /api/week2/kafka/events`: Retrieves the latest consumed real-time lap events.
  - `GET /api/week3/fact/results`: Paginated dimensional warehouse query.
  - `POST /api/week4/airflow/trigger`: Remote trigger for Airflow DAGs via Basic Auth API.
  - `POST /api/week5/idempotency/run`: Demonstrates duplicate-safe UPSERT execution.
- **Trino & Lakehouse Federation:**
  - `POST /api/v2/trino/query`: Safely executes read-only SQL queries (`SELECT`, `SHOW`, `DESCRIBE`, `EXPLAIN`) on Trino.
  - `GET /api/v2/lineage`: Returns source-to-destination graph and Mermaid diagram strings.
  - `GET /metrics`: Prometheus metric scrape endpoint.

### 9.2 React + Vite Frontend Dashboard (`frontend/`)
A responsive, dark-themed control center featuring:
- **Telemetry Live Feed:** Real-time updating table and position delta tracker.
- **Interactive EDA Explorer:** Dynamic distributions and statistical outliers.
- **Standings & Analytics:** Recharts visualizations of historical driver and constructor points.
- **Lakehouse Command Center:** Real-time Trino query executor, DLQ error quarantine monitor, and lineage visualization.

---

## 10. Observability, Alerting & Lineage

1. **Prometheus Metrics (`monitoring/metrics.py`):**
   - Ingestion throughput: `f1_kafka_events_produced_total`, `f1_kafka_events_consumed_total`.
   - Pipeline error tracking: `f1_pipeline_errors_total{error_type="..."}`.
   - Trino query execution duration histograms.
2. **Structured JSON Logging (`monitoring/logging_config.py`):**
   - High-cardinality structured logging with timestamp, correlation ID, component name, and log levels.
3. **Automated Alerting (`monitoring/alerting.py`):**
   - Multi-channel notification engine supporting **SMTP Email** and **Slack Webhooks** when error thresholds are exceeded.
4. **Data Lineage Tracking (`monitoring/lineage.py`):**
   - Tracks data transformations from `CSV / Ergast API` $\rightarrow$ `etl_staging` $\rightarrow$ `Star Schema / Iceberg Tables`.

---

## 11. Production Resiliency & Quality Safeguards

| Failure Scenario | Safeguard Mechanism | Implementation Details |
| :--- | :--- | :--- |
| **Pipeline Interruption / Rerun** | Idempotent UPSERT | `INSERT ... ON CONFLICT (id) DO UPDATE SET ...` prevents duplicates. |
| **Malformed Telemetry Ingestion** | Dead Letter Queue (DLQ) | Bad records caught via JSON schema are redirected to `pipeline_errors`. |
| **Partial Batch Failure** | Atomic Transactions | Staging transactions use rollback triggers; partial data is never committed. |
| **Lakehouse File Proliferation** | Automated Compaction | Airflow job compacts small Parquet files into optimal sizes every 6 hours. |
| **Metadata Bloat** | Snapshot Expiration | Iceberg table snapshots older than 7 days are automatically pruned. |

---

## 12. CI/CD Pipelines & DevOps

The project includes dual automated GitHub Actions workflows:

### Workflow 1: `.github/workflows/ci-cd.yml` (Main Branch Push)
1. **🔍 Lint & Static Analysis:** Checks Python code using `flake8`, `black`, and `isort`.
2. **🧪 Test API:** Boots Postgres service container, verifies environment configurations, and executes smoke tests.
3. **⚡ Kafka & Lakehouse Validation:** Validates `schema.json`, compiles PySpark scripts, and verifies Docker Compose YAML files.
4. **🖥️ Test Frontend:** Runs `npm ci` and builds production bundle (`npm run build`).
5. **🐳 Build Docker Images:** Builds and pushes images for `api`, `frontend`, `producer`, `consumer`, and `spark-iceberg` to GHCR.
6. **🔗 Integration Test:** Runs end-to-end service checks in an ephemeral Docker Compose environment.

### Workflow 2: `.github/workflows/pr-check.yml` (Pull Request Gate)
- Enforces strict PR validation, YAML syntax checks, and automated scans for hardcoded secrets.

---

## 13. Deployment, Quick Start & Service Matrix

### 13.1 Prerequisites
- **Docker Desktop ≥ 24.x** with Docker Compose v2.
- Minimum 8 GB RAM allocated to Docker.

### 13.2 Startup Commands

```bash
# 1. Clone repository
git clone https://github.com/jaydheshiv/DE-F1-CAT-1.git
cd DE-F1-CAT-1

# 2. Start Core Stack (PostgreSQL, Kafka, Airflow, API, Frontend)
docker compose up -d

# 3. Start Complete Stack with Phase II Lakehouse (MinIO, Iceberg, Trino)
docker compose -f docker-compose.yml -f docker-compose.phase2.yml up -d

# 4. Verify status of all running containers
docker compose -f docker-compose.yml -f docker-compose.phase2.yml ps
```

### 13.3 Service Matrix & Access Points

| Service | Address | Default Credentials | Description |
| :--- | :--- | :--- | :--- |
| **Frontend UI** | [http://localhost:5173](http://localhost:5173) | — | React + Vite F1 Dashboard |
| **FastAPI REST API** | [http://localhost:8000](http://localhost:8000) | — | Application REST Backend |
| **FastAPI Docs** | [http://localhost:8000/docs](http://localhost:8000/docs) | — | Swagger / OpenAPI Explorer |
| **Airflow UI** | [http://localhost:8080](http://localhost:8080) | `admin` / `admin` | Workflow Orchestration |
| **Trino Coordinator** | [http://localhost:8090/ui/](http://localhost:8090/ui/) | `admin` (no password) | Distributed SQL Monitor |
| **MinIO Console** | [http://localhost:9001](http://localhost:9001) | `minioadmin` / `minioadmin` | S3 Bucket Browser |
| **MinIO S3 API** | `http://localhost:9000` | `minioadmin` / `minioadmin` | S3 API Endpoint |
| **Iceberg REST** | `http://localhost:8181` | — | Table Catalog Endpoint |
| **PostgreSQL DB** | `localhost:5432` | `labadmin` / `labpassword` | Database: `labdb` |
| **Kafka Broker** | `localhost:9092` | — | Kafka Event Bus |
