from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

from callbacks import notify_failure


with DAG(
    dag_id="spark_transform_logs",
    description="Transform security logs into Iceberg bronze/silver/gold",
    start_date=datetime(2026, 1, 1),
    schedule="15 * * * *",
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    default_args={
        "owner": "security-platform",
        "retries": 2,
        "retry_delay": timedelta(minutes=10),
        "on_failure_callback": notify_failure,
    },
    tags=["security", "spark", "silver", "gold"],
) as dag:
    spark_submit_prefix = os.getenv("SPARK_SUBMIT_BIN", "python")

    transform_security_logs = BashOperator(
        task_id="transform_security_logs",
        bash_command=(
            "JAVA_HOME=$(dirname $(dirname $(readlink -f $(which java)))) PYTHONPATH=/opt/spark-apps "
            f"{spark_submit_prefix} /opt/spark-apps/jobs/transform_security_logs.py --input /opt/airflow/data/bronze"
        ),
    )

    gold_aggregations = BashOperator(
        task_id="gold_aggregations",
        bash_command=(
            "JAVA_HOME=$(dirname $(dirname $(readlink -f $(which java)))) "
            f"PYTHONPATH=/opt/spark-apps {spark_submit_prefix} /opt/spark-apps/jobs/gold_aggregations.py"
        ),
    )

    anomaly_rules = BashOperator(
        task_id="anomaly_rules",
        bash_command=(
            "JAVA_HOME=$(dirname $(dirname $(readlink -f $(which java)))) PYTHONPATH=/opt/spark-apps "
            f"{spark_submit_prefix} /opt/spark-apps/jobs/anomaly_rules.py "
            "--failed-threshold ${FAILED_LOGIN_THRESHOLD:-5} "
            "--window-minutes ${FAILED_LOGIN_WINDOW_MINUTES:-10}"
        ),
    )

    transform_security_logs >> [gold_aggregations, anomaly_rules]
