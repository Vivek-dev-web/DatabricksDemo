# Databricks notebook source
# MAGIC %md
# MAGIC ### Silver: IoT
# MAGIC Dedupe, cast, flag out-of-range readings, enrich with device metadata. Anomalous
# MAGIC readings are flagged (`is_anomaly`) rather than dropped, so Gold can still report
# MAGIC on sensor fault rates. Readings are upserted (`MERGE INTO`) keyed by
# MAGIC `(device_id, event_ts)`.

# COMMAND ----------
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "medallion_demo")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {schema}")

VALID_TEMP_RANGE = (-40.0, 85.0)
VALID_HUMIDITY_RANGE = (0.0, 100.0)

# COMMAND ----------
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

devices = (
    spark.table("bronze_iot_devices")
    .dropDuplicates(["device_id"])
    .filter(F.col("device_id").isNotNull())
)
devices.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    "silver_iot_devices"
)

# COMMAND ----------
bronze_readings = spark.table("bronze_iot_readings")

dedupe_window = Window.partitionBy("device_id", "event_ts").orderBy(F.col("_ingest_ts").desc())
cleaned = (
    bronze_readings.withColumn("_rn", F.row_number().over(dedupe_window))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
    .filter(F.col("device_id").isNotNull())
    .withColumn("event_ts", F.to_timestamp("event_ts"))
    .withColumn(
        "is_anomaly",
        (F.col("temperature_c") < VALID_TEMP_RANGE[0])
        | (F.col("temperature_c") > VALID_TEMP_RANGE[1])
        | (F.col("humidity_pct") < VALID_HUMIDITY_RANGE[0])
        | (F.col("humidity_pct") > VALID_HUMIDITY_RANGE[1]),
    )
)

devices_dim = spark.table("silver_iot_devices").select("device_id", "device_type", "location")

enriched = cleaned.join(F.broadcast(devices_dim), "device_id", "left").select(
    "device_id",
    "device_type",
    "location",
    "event_ts",
    "temperature_c",
    "humidity_pct",
    "battery_pct",
    "is_anomaly",
)

target_table = f"{catalog}.{schema}.silver_iot_readings_enriched"
if spark.catalog.tableExists(target_table):
    target = DeltaTable.forName(spark, target_table)
    (
        target.alias("t")
        .merge(enriched.alias("s"), "t.device_id = s.device_id AND t.event_ts = s.event_ts")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
else:
    enriched.write.format("delta").saveAsTable(target_table)

print("Silver iot tables ready.")
