from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from email.message import EmailMessage
import smtplib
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


def _send_email(payload: dict) -> None:
    recipient = os.getenv("ALERT_EMAIL", "").strip()
    if not recipient:
        return

    smtp_host = os.getenv("SMTP_HOST", "").strip()
    smtp_port = int(os.getenv("SMTP_PORT", "25"))
    sender = os.getenv("ALERT_SENDER", "airflow@localhost")
    if not smtp_host:
        LOGGER.warning("SMTP_HOST is not configured, skipping email alert")
        return

    message = EmailMessage()
    message["Subject"] = f"[SecurityLog Lakehouse] Airflow Alert: {payload['event']}"
    message["From"] = sender
    message["To"] = recipient
    message.set_content(json.dumps(payload, indent=2))

    with smtplib.SMTP(smtp_host, smtp_port, timeout=10) as smtp:
        smtp.send_message(message)
    LOGGER.info("Alert email sent")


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
    _send_email(payload)
    _post_webhook(payload)


def notify_sla_miss(dag, task_list, blocking_task_list, slas, blocking_tis) -> None:
    payload = {
        "event": "airflow_sla_miss",
        "dag_id": dag.dag_id if dag else "unknown_dag",
        "tasks": [task.task_id for task in task_list] if task_list else [],
        "blocking_tasks": [task.task_id for task in blocking_task_list] if blocking_task_list else [],
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
    }
    LOGGER.error("Airflow SLA miss detected: %s", payload)
    _send_email(payload)
    _post_webhook(payload)
