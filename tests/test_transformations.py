from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.jobs.transform_security_logs import normalize_base, quarantine_with_reasons


def test_normalize_base_adds_expected_columns():
    spark = SparkSession.builder.master("local[1]").appName("test_normalize_base").getOrCreate()
    df = spark.createDataFrame(
        [
            ("2026-04-10T00:01:12Z", "auth-service", "34.1.1.1", "u1", "LOGIN", "FAILURE"),
        ],
        ["event_time", "source", "ip", "user_id", "action", "status"],
    )
    out = normalize_base(df)
    expected = {"country", "event_hour", "event_day", "event_category", "risk_signal", "risk_score"}
    assert expected.issubset(set(out.columns))
    spark.stop()


def test_quarantine_with_reasons_flags_invalid_rows():
    spark = SparkSession.builder.master("local[1]").appName("test_quarantine").getOrCreate()
    df = spark.createDataFrame(
        [
            (None, "auth-service", "34.1.1.1", "u1", "login", "success"),
            ("2026-04-10T00:01:12Z", "", "34.1.1.1", "u2", "login", "success"),
        ],
        ["event_time", "source", "ip", "user_id", "action", "status"],
    ).withColumn("event_time", F.to_timestamp("event_time"))

    quarantined = quarantine_with_reasons(df).collect()
    assert len(quarantined) == 2
    spark.stop()
