from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def build_spark_session() -> SparkSession:
    return (
        SparkSession.builder.appName("gold_aggregations")
        .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2")
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", "/opt/spark-apps/warehouse")
        .getOrCreate()
    )


def main() -> None:
    spark = build_spark_session()
    clean_df = spark.read.table("local.security.security_logs_clean")

    agg_df = (
        clean_df.groupBy("event_date", "source", "user_id")
        .agg(
            F.count("*").alias("event_count"),
            F.sum(F.when(F.col("status") == "failure", F.lit(1)).otherwise(F.lit(0))).alias("failed_count"),
            F.max("ingest_ts").alias("last_ingest_ts"),
        )
        .withColumn("created_at", F.current_timestamp())
    )

    (
        agg_df.writeTo("local.security.security_logs_agg")
        .using("iceberg")
        .tableProperty("write.format.default", "parquet")
        .partitionedBy(F.col("event_date"))
        .createOrReplace()
    )
    spark.stop()


if __name__ == "__main__":
    main()
