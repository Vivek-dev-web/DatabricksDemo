# Databricks notebook source
# MAGIC %md
# MAGIC ### Bronze: IoT
# MAGIC Device dimension (batch) + sensor readings ingested incrementally via Auto Loader
# MAGIC with `trigger(availableNow=True)`, mirroring how new sensor files landing every
# MAGIC few minutes would be picked up in production.

# COMMAND ----------
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "medallion_demo")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

RAW_ROOT = f"/Volumes/{catalog}/{schema}/raw_landing"
CHECKPOINT_ROOT = f"/Volumes/{catalog}/{schema}/checkpoints"

spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {schema}")

# COMMAND ----------
from pyspark.sql.functions import col, current_timestamp
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

devices = (
    spark.read.json(f"{RAW_ROOT}/iot/devices")
    .withColumn("_ingest_ts", current_timestamp())
)
devices.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    "bronze_iot_devices"
)

# COMMAND ----------
READING_SCHEMA = StructType(
    [
        StructField("device_id", StringType()),
        StructField("event_ts", StringType()),
        StructField("temperature_c", DoubleType()),
        StructField("humidity_pct", DoubleType()),
        StructField("battery_pct", DoubleType()),
    ]
)

readings_stream = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .schema(READING_SCHEMA)
    .load(f"{RAW_ROOT}/iot/readings")
    .withColumn("_ingest_ts", current_timestamp())
    .withColumn("_source_file", col("_metadata.file_path"))
)

query = (
    readings_stream.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{CHECKPOINT_ROOT}/iot_readings_bronze")
    .trigger(availableNow=True)
    .toTable("bronze_iot_readings")
)
query.awaitTermination()

print("Bronze iot tables ready.")
