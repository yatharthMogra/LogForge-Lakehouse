from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def build_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("schema_evolution_check")
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", "/opt/spark-apps/warehouse")
        .getOrCreate()
    )


def main() -> None:
    spark = build_spark_session()
    table = "local.security.security_logs_clean"

    # Forward compatibility: append data with new nullable risk_score.
    base_df = spark.read.table(table)
    evolved_df = base_df.withColumn(
        "risk_score",
        F.when((F.col("action") == "login") & (F.col("status") == "failure"), F.lit(0.9)).otherwise(F.lit(0.1)),
    )
    (
        evolved_df.writeTo(table)
        .using("iceberg")
        .option("merge-schema", "true")
        .append()
    )

    # Backward compatibility: consumers can still project old columns.
    projected_df = spark.read.table(table).select(
        "event_time",
        "source",
        "ip",
        "user_id",
        "action",
        "status",
        "country",
        "ingest_ts",
    )
    projected_df.limit(5).show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
