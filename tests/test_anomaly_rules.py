from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def test_failed_login_threshold_detection():
    spark = SparkSession.builder.master("local[1]").appName("test_anomaly").getOrCreate()
    df = spark.createDataFrame(
        [
            ("2026-04-10T00:00:01Z", "1.1.1.1", "u1"),
            ("2026-04-10T00:00:15Z", "1.1.1.1", "u2"),
            ("2026-04-10T00:00:35Z", "1.1.1.1", "u3"),
            ("2026-04-10T00:01:05Z", "1.1.1.1", "u4"),
            ("2026-04-10T00:01:25Z", "1.1.1.1", "u5"),
        ],
        ["event_time", "ip", "user_id"],
    ).withColumn("event_time", F.to_timestamp("event_time"))

    grouped = df.groupBy("ip").agg(F.count("*").alias("failed_attempts"))
    flagged = grouped.filter(F.col("failed_attempts") >= F.lit(5)).collect()
    assert len(flagged) == 1
    assert flagged[0]["ip"] == "1.1.1.1"
    spark.stop()
