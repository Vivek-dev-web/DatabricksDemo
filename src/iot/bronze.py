"""Bronze layer for IoT: device dimension (batch) + sensor readings (streaming).

Readings are ingested incrementally with Structured Streaming +
trigger(availableNow=True), mirroring how a Databricks Auto Loader job would
pick up new sensor files landing in cloud storage every few minutes.
"""
from pyspark.sql.functions import current_timestamp, input_file_name
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from src.common.paths import BRONZE_DIR, CHECKPOINT_DIR, RAW_IOT_DIR

READING_SCHEMA = StructType(
    [
        StructField("device_id", StringType()),
        StructField("event_ts", StringType()),
        StructField("temperature_c", DoubleType()),
        StructField("humidity_pct", DoubleType()),
        StructField("battery_pct", DoubleType()),
    ]
)


def ingest_devices(spark):
    devices = spark.read.json(str(RAW_IOT_DIR / "devices"))
    devices = devices.withColumn("_ingest_ts", current_timestamp())
    devices.write.format("delta").mode("overwrite").save(str(BRONZE_DIR / "iot" / "devices"))


def ingest_readings(spark):
    readings_stream = (
        spark.readStream.format("json")
        .schema(READING_SCHEMA)
        .load(str(RAW_IOT_DIR / "readings"))
        .withColumn("_ingest_ts", current_timestamp())
        .withColumn("_source_file", input_file_name())
    )
    query = (
        readings_stream.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", str(CHECKPOINT_DIR / "iot_readings_bronze"))
        .trigger(availableNow=True)
        .start(str(BRONZE_DIR / "iot" / "readings"))
    )
    query.awaitTermination()


def run(spark):
    ingest_devices(spark)
    ingest_readings(spark)
