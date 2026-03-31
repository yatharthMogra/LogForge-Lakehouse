from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from pyspark.sql import SparkSession


def build_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("benchmark_queries")
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", "/opt/spark-apps/warehouse")
        .getOrCreate()
    )


def timed_query(spark: SparkSession, sql: str) -> float:
    start = time.perf_counter()
    spark.sql(sql).collect()
    return round(time.perf_counter() - start, 3)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", default="benchmarks/results/query_timings.json")
    args = parser.parse_args()

    spark = build_spark_session()
    Path(args.output).parent.mkdir(parents=True, exist_ok=True)

    results = {
        "partition_pruned_query_s": timed_query(
            spark,
            "SELECT source, COUNT(*) FROM local.security.security_logs_clean WHERE event_date >= current_date() - 1 GROUP BY source",
        ),
        "full_scan_query_s": timed_query(
            spark,
            "SELECT user_id, COUNT(*) AS c FROM local.security.security_logs_clean GROUP BY user_id ORDER BY c DESC LIMIT 100",
        ),
        "agg_table_query_s": timed_query(
            spark,
            "SELECT event_date, SUM(event_count) FROM local.security.security_logs_agg GROUP BY event_date ORDER BY event_date DESC LIMIT 7",
        ),
    }

    Path(args.output).write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(json.dumps(results, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
