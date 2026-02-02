from __future__ import annotations

import json
import re
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator

from plugins.callbacks import notify_failure, notify_sla_miss

RAW_INPUT_DIR = Path("/opt/airflow/data/sample_logs")
BRONZE_DIR = Path("/opt/airflow/data/bronze")
QUARANTINE_DIR = Path("/opt/airflow/data/quarantine")
FILE_NAME_PATTERN = re.compile(r"^security_logs_(batch|invalid)_\d+\.json$")


def _load_json_lines(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            payload = line.strip()
            if not payload:
                continue
            rows.append(json.loads(payload))
    return rows


def _is_valid_record(record: dict[str, Any]) -> bool:
    required = {"event_time", "source", "ip", "user_id", "action", "status"}
    if not required.issubset(record.keys()):
        return False
    if not isinstance(record["source"], str) or not record["source"].strip():
        return False
    if not isinstance(record["user_id"], str) or not record["user_id"].strip():
        return False
    return True


def _classify_and_land_files(**context: dict) -> None:
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)
    QUARANTINE_DIR.mkdir(parents=True, exist_ok=True)

    moved_bronze = 0
    moved_quarantine = 0

    for source_file in sorted(RAW_INPUT_DIR.glob("*.json")):
        destination_root = BRONZE_DIR
        if not FILE_NAME_PATTERN.match(source_file.name):
            destination_root = QUARANTINE_DIR
        else:
            try:
                records = _load_json_lines(source_file)
                if not records or any(not _is_valid_record(row) for row in records):
                    destination_root = QUARANTINE_DIR
            except json.JSONDecodeError:
                destination_root = QUARANTINE_DIR

        destination = destination_root / source_file.name
        shutil.copy2(source_file, destination)
        if destination_root == BRONZE_DIR:
            moved_bronze += 1
        else:
            moved_quarantine += 1

    context["ti"].xcom_push(
        key="ingest_stats",
        value={
            "bronze_files": moved_bronze,
            "quarantine_files": moved_quarantine,
            "ingested_at_utc": datetime.now(timezone.utc).isoformat(),
        },
    )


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
        "retries": 3,
        "retry_delay": timedelta(minutes=3),
        "on_failure_callback": notify_failure,
    },
    sla_miss_callback=notify_sla_miss,
    tags=["security", "ingestion", "bronze"],
) as dag:
    classify_and_land = PythonOperator(
        task_id="classify_and_land_files",
        python_callable=_classify_and_land_files,
        sla=timedelta(minutes=10),
    )

    classify_and_land
