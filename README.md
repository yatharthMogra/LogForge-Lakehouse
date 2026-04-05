# SecurityLog Lakehouse

## TL;DR
- Builds a security-data pipeline from raw logs to analytics-ready tables.
- Uses Airflow + Spark + Iceberg to support scale, reliability, and schema evolution.
- Enables fast incident triage with clean datasets, quarantine handling, and anomaly flags.

## 1) Project Overview
SecurityLog Lakehouse is a scalable platform for ingesting and processing high-volume security logs into a structured lakehouse.  
It converts noisy, raw events into clean, queryable datasets so teams can detect suspicious behavior quickly and investigate incidents without digging through unstructured logs.  
The project is designed as a practical foundation for security analytics, compliance workflows, and future ML-based detection.

## 2) Why This Matters
Modern distributed systems (including automotive and IoT-heavy environments) produce huge volumes of authentication, API, and edge logs. Without a robust data pipeline:
- Threat detection is slow.
- Incident triage is manual and expensive.
- Compliance reporting becomes painful.

This platform addresses that gap by making security data reliable, auditable, and fast to query in one consistent model.

## 3) Architecture Overview
```mermaid
flowchart LR
  sources[SecurityLogSources] --> ingestDag[ingest_raw_logs_DAG]
  ingestDag --> bronzeZone[BronzeRawStorage]
  bronzeZone --> transformDag[spark_transform_logs_DAG]
  transformDag --> rawTable[security_logs_raw]
  transformDag --> cleanTable[security_logs_clean]
  transformDag --> quarantineTable[security_logs_quarantine]
  cleanTable --> aggJob[gold_aggregations]
  aggJob --> aggTable[security_logs_agg]
  cleanTable --> anomalyJob[anomaly_rules]
  anomalyJob --> anomalyTable[security_log_anomalies]
```

Plain-English flow:
- **Ingestion** collects and validates files.
- **Processing** cleans, normalizes, and enriches records.
- **Storage** organizes outputs into bronze/silver/gold tables optimized for analytics.

## 4) Tech Stack (and Why)
- **Airflow**: orchestration, scheduling, retries, and alert callbacks.
- **PySpark**: scalable parsing, transformations, enrichment, and rule evaluation.
- **Apache Iceberg**: ACID table semantics, schema evolution, and efficient table operations.
- **MinIO (S3-compatible)**: object storage for raw and curated layers.
- **Docker Compose**: reproducible local environment for development and demos.

## 5) Data Pipeline Walkthrough
### Stage 1: Ingestion
- Input files are detected from `data/sample_logs/`.
- File naming and record-level validation are applied.
- Valid files move to bronze; invalid payloads go to quarantine.

### Stage 2: Transformation (Spark)
- Enforces canonical schema and normalizes fields (timestamps, IP/user/source/action/status).
- Enriches records with derived fields:
  - `country` from IP prefix rules
  - `event_hour`, `event_day`
  - `event_category`, `risk_signal`
- Writes malformed records with explicit `quarantine_reason`.

### Stage 3: Lakehouse Modeling
- **Bronze**: `local.security.security_logs_raw`
- **Silver**: `local.security.security_logs_clean`
- **Gold**: `local.security.security_logs_agg`
- **Anomalies**: `local.security.security_log_anomalies`
- **Quarantine**: `local.security.security_logs_quarantine`

## 6) Data Model
### Core Silver Schema
| Field | Description |
| --- | --- |
| event_time | Event timestamp |
| source | Source system/service |
| ip | Source IP address |
| user_id | User/service identifier |
| action | Event action (`login`, `api_request`, etc.) |
| status | `success` or `failure` |
| country | Derived location proxy from IP |
| ingest_ts | Pipeline ingestion timestamp |

### Schema Evolution
- v1 contract: `contracts/security_log_schema_v1.json`
- v2 contract: `contracts/security_log_schema_v2.json` (adds `risk_score`)

Why it matters: new fields can be introduced without breaking existing consumers that still project legacy columns.

## 7) Performance and Optimization
- Partitioning on `event_date` improves common time-window investigations.
- Benchmark scripts compare partition-pruned queries vs broader scans.
- Synthetic data tooling supports 10M+ row scale tests.
- Benchmarks:
  - Generate data: `scripts/generate_synthetic_logs.py`
  - Measure queries: `scripts/benchmark_queries.py`

## 8) Security Considerations
- Sensitive attributes include identifiers and source IP fields.
- Raw and curated layers are intentionally separated.
- Quarantine preserves invalid records for audit/debug workflows.
- Encryption and access controls are modeled via environment and deployment assumptions (local demo is S3-compatible with MinIO).

## 9) Reliability and Orchestration
- DAGs:
  - `airflow/dags/ingest_raw_logs.py`
  - `airflow/dags/spark_transform_logs.py`
- Reliability controls:
  - retries and retry delays
  - SLA miss callback
  - failure callbacks (email/webhook-capable hooks in `airflow/plugins/callbacks.py`)

## 10) Anomaly Detection
Rule-based anomaly detection is implemented as a first step:
- Detect failed login bursts from a single IP over a configurable window.
- Persist anomaly results to `security_log_anomalies`.

This is intentionally a baseline that can evolve into ML-driven detection.

## 11) How to Run
### Prerequisites
- Docker Desktop (or Docker Engine) running.

### Setup
1. Start the stack:
   - `docker compose --env-file .env.example up -d`
2. Airflow UI:
   - `http://localhost:8080` (`admin` / `admin`)
3. MinIO Console:
   - `http://localhost:9001`

### Execute Pipeline
1. Trigger ingestion:
   - `docker compose --env-file .env.example exec airflow-webserver airflow dags trigger ingest_raw_logs`
2. Trigger transform:
   - `docker compose --env-file .env.example exec airflow-webserver airflow dags trigger spark_transform_logs`
3. Check run state:
   - `docker compose --env-file .env.example exec airflow-webserver airflow dags list-runs -d ingest_raw_logs --no-backfill`
   - `docker compose --env-file .env.example exec airflow-webserver airflow dags list-runs -d spark_transform_logs --no-backfill`

### Optional Validation
- Unit tests:
  - `pytest tests/test_transformations.py tests/test_anomaly_rules.py`
- Schema evolution check:
  - `docker compose --env-file .env.example exec airflow-webserver python /opt/spark-apps/../scripts/schema_evolution_check.py`

### Quick Recruiter Demo Path (2-3 minutes)
1. Start stack (`docker compose ... up -d`)
2. Trigger both DAGs
3. Show successful runs in Airflow
4. Point to outputs:
   - `security_logs_clean`
   - `security_logs_agg`
   - `security_log_anomalies`

## 12) Future Improvements
- Move from batch to streaming ingestion (Kafka + Structured Streaming).
- Add dashboards (Superset/Grafana) for analyst workflows.
- Add model-based anomaly scoring and alert routing.
- Harden deployment for cloud environments and role-based policies.

## 13) Resume Summary
Built a scalable security log lakehouse using Airflow and Spark, enabling structured analysis of high-volume events with schema evolution and optimized querying via Iceberg, including bronze/silver/gold modeling, quarantine handling, and rule-based anomaly detection.
