# SecurityLog Lakehouse

Airflow-orchestrated Spark ETL pipeline that ingests security logs and publishes Iceberg bronze/silver/gold datasets with quarantine and anomaly detection.

## Architecture
- **Ingestion DAG**: `airflow/dags/ingest_raw_logs.py`
- **Transform DAG**: `airflow/dags/spark_transform_logs.py`
- **Bronze table**: `local.security.security_logs_raw`
- **Silver table**: `local.security.security_logs_clean`
- **Gold table**: `local.security.security_logs_agg`
- **Anomaly table**: `local.security.security_log_anomalies`
- **Quarantine table**: `local.security.security_logs_quarantine`

## Local Setup
1. Copy env file:
   - `cp .env.example .env`
2. Start services:
   - `docker compose --env-file .env.example up -d`
3. Airflow UI:
   - `http://localhost:8080` (`admin` / `admin`)
4. MinIO UI:
   - `http://localhost:9001`

## Pipeline Execution
- Load sample logs from `data/sample_logs/`.
- Trigger DAG `ingest_raw_logs`.
- Trigger DAG `spark_transform_logs`.

## Schema Evolution Demo (`risk_score`)
- Contract v1: `contracts/security_log_schema_v1.json`
- Contract v2: `contracts/security_log_schema_v2.json`
- Run compatibility check:
  - `spark-submit scripts/schema_evolution_check.py`

## Performance Demo (10M+)
1. Generate synthetic data:
   - `python scripts/generate_synthetic_logs.py --rows 10000000 --output data/sample_logs/security_logs_batch_synth.json`
2. Ingest and transform with Airflow DAGs.
3. Benchmark:
   - `spark-submit scripts/benchmark_queries.py --output benchmarks/results/query_timings.json`

## Tests
- `pytest tests/test_transformations.py tests/test_anomaly_rules.py`

## Acceptance Checklist
- [ ] Both DAGs execute successfully and retry/failure callbacks are visible.
- [ ] Bronze/silver/gold/quarantine datasets are all populated.
- [ ] Failed login anomaly rule emits records for threshold breaches.
- [ ] Schema evolution with `risk_score` preserves old projections.
- [ ] Benchmark output captured at `benchmarks/results/query_timings.json`.
