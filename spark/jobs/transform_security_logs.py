from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def build_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("transform_security_logs")
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", "/opt/spark-apps/warehouse")
        .getOrCreate()
    )


def normalize_base(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("ip", F.trim(F.col("ip")))
        .withColumn("source", F.trim(F.col("source")))
        .withColumn("user_id", F.trim(F.col("user_id")))
        .withColumn("action", F.lower(F.trim(F.col("action"))))
        .withColumn("status", F.lower(F.trim(F.col("status"))))
        .withColumn("ingest_ts", F.current_timestamp())
        .withColumn("event_date", F.to_date("event_time"))
    )


def write_iceberg_table(df: DataFrame, table_name: str, mode: str = "append") -> None:
    (
        df.writeTo(f"local.security.{table_name}")
        .using("iceberg")
        .tableProperty("write.format.default", "parquet")
        .partitionedBy(F.col("event_date"))
        .createOrReplace()
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="/opt/spark-apps/../data/bronze")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = build_spark_session()

    raw_df = spark.read.json(args.input)
    base_df = normalize_base(raw_df)

    bronze_df = base_df
    silver_df = base_df.filter(
        F.col("event_time").isNotNull()
        & F.col("source").isNotNull()
        & F.col("user_id").isNotNull()
        & F.col("action").isin("login", "logout", "api_request", "password_reset", "token_refresh")
        & F.col("status").isin("success", "failure")
    )

    write_iceberg_table(bronze_df, "security_logs_raw")
    write_iceberg_table(silver_df, "security_logs_clean")
    spark.stop()


if __name__ == "__main__":
    main()
