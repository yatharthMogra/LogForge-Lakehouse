from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def build_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("anomaly_rules")
        .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2")
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", "/opt/spark-apps/warehouse")
        .getOrCreate()
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--failed-threshold", type=int, default=5)
    parser.add_argument("--window-minutes", type=int, default=10)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = build_spark_session()
    clean_df = spark.read.table("local.security.security_logs_clean")

    failed_df = clean_df.filter((F.col("action") == "login") & (F.col("status") == "failure"))

    # Use minute buckets to keep rule evaluation deterministic in batch runs.
    bucketed = failed_df.withColumn(
        "window_bucket",
        F.date_trunc("minute", (F.unix_timestamp("event_time") / (args.window_minutes * 60)).cast("timestamp")),
    )

    aggregated = (
        bucketed.groupBy("window_bucket", "ip")
        .agg(F.count("*").alias("failed_attempts"), F.collect_set("user_id").alias("impacted_users"))
        .filter(F.col("failed_attempts") >= F.lit(args.failed_threshold))
        .withColumn("rule_name", F.lit("failed_logins_per_ip"))
        .withColumn("severity", F.lit("high"))
        .withColumn("detected_at", F.current_timestamp())
    )

    (
        aggregated.writeTo("local.security.security_log_anomalies")
        .using("iceberg")
        .tableProperty("write.format.default", "parquet")
        .partitionedBy(F.days("window_bucket"))
        .createOrReplace()
    )
    spark.stop()


if __name__ == "__main__":
    main()
