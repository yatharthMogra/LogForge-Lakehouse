from pyspark.sql.types import StringType, StructField, StructType


SECURITY_LOG_SCHEMA_V1 = StructType(
    [
        StructField("event_time", StringType(), False),
        StructField("source", StringType(), False),
        StructField("ip", StringType(), False),
        StructField("user_id", StringType(), False),
        StructField("action", StringType(), False),
        StructField("status", StringType(), False),
        StructField("metadata", StringType(), True),
    ]
)
