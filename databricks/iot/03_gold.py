# Databricks notebook source
# MAGIC %md
# MAGIC ### Gold: IoT
# MAGIC Hourly device health metrics served to dashboards/alerts.

# COMMAND ----------
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "medallion_demo")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {schema}")

# COMMAND ----------
from pyspark.sql import functions as F

readings = spark.table("silver_iot_readings_enriched")

hourly_metrics = (
    readings.withColumn("event_hour", F.date_trunc("hour", F.col("event_ts")))
    .groupBy("device_id", "device_type", "location", "event_hour")
    .agg(
        F.round(F.avg(F.when(~F.col("is_anomaly"), F.col("temperature_c"))), 2).alias("avg_temperature_c"),
        F.round(F.avg(F.when(~F.col("is_anomaly"), F.col("humidity_pct"))), 2).alias("avg_humidity_pct"),
        F.round(F.min("battery_pct"), 1).alias("min_battery_pct"),
        F.sum(F.col("is_anomaly").cast("int")).alias("anomaly_count"),
        F.count("*").alias("reading_count"),
    )
    .orderBy("device_id", "event_hour")
)
hourly_metrics.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    "gold_iot_hourly_device_metrics"
)

print("Gold iot tables ready.")
display(spark.table("gold_iot_hourly_device_metrics"))
