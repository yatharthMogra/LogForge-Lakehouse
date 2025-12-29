from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from urllib import request


LOGGER = logging.getLogger(__name__)


def _post_webhook(payload: dict) -> None:
    webhook = os.getenv("ALERT_WEBHOOK_URL", "").strip()
    if not webhook:
        return

    data = json.dumps(payload).encode("utf-8")
    req = request.Request(
        webhook,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with request.urlopen(req, timeout=10):
        LOGGER.info("Alert webhook delivered")


def notify_failure(context: dict) -> None:
    task_instance = context.get("task_instance")
    dag_id = task_instance.dag_id if task_instance else "unknown_dag"
    task_id = task_instance.task_id if task_instance else "unknown_task"
    run_id = context.get("run_id", "unknown_run")

    payload = {
        "event": "airflow_task_failure",
        "dag_id": dag_id,
        "task_id": task_id,
        "run_id": run_id,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
    }
    LOGGER.error("Airflow task failed: %s", payload)
    _post_webhook(payload)
