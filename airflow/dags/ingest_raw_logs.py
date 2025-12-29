from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator

from plugins.callbacks import notify_failure


with DAG(
    dag_id="ingest_raw_logs",
    description="Ingest raw security logs into bronze zone",
    start_date=datetime(2026, 1, 1),
    schedule="0 * * * *",
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=30),
    default_args={
        "owner": "security-platform",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
        "on_failure_callback": notify_failure,
    },
    tags=["security", "ingestion", "bronze"],
) as dag:
    start = EmptyOperator(task_id="start")
    scaffold_ready = EmptyOperator(task_id="scaffold_ready")
    end = EmptyOperator(task_id="end")

    start >> scaffold_ready >> end
