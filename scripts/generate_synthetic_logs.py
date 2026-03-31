from __future__ import annotations

import argparse
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path


ACTIONS = ["login", "logout", "api_request", "password_reset", "token_refresh"]
SOURCES = ["auth-service", "api-gateway", "edge-gateway", "mobile-app"]
STATUS = ["success", "failure"]


def make_record(start: datetime, idx: int) -> dict:
    action = random.choice(ACTIONS)
    status = random.choice(STATUS) if action == "login" else "success"
    return {
        "event_time": (start + timedelta(seconds=idx)).isoformat().replace("+00:00", "Z"),
        "source": random.choice(SOURCES),
        "ip": f"{random.choice([18, 34, 52, 91])}.{random.randint(0,255)}.{random.randint(0,255)}.{random.randint(1,254)}",
        "user_id": f"user_{random.randint(1, 250000)}",
        "action": action,
        "status": status,
        "metadata": {"trace_id": f"t_{idx}", "region": random.choice(["us-west", "us-east", "eu-central"])},
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=1000000)
    parser.add_argument("--output", default="/opt/airflow/data/sample_logs/security_logs_batch_synth.json")
    args = parser.parse_args()

    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    start = datetime.now(timezone.utc) - timedelta(days=1)

    with output_path.open("w", encoding="utf-8") as handle:
        for i in range(args.rows):
            handle.write(json.dumps(make_record(start, i)))
            handle.write("\n")

    print(f"Wrote {args.rows} rows to {output_path}")


if __name__ == "__main__":
    main()
