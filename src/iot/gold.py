"""Gold layer for IoT: hourly device health metrics served to dashboards/alerts."""
from pyspark.sql import functions as F

from src.common.paths import GOLD_DIR, SILVER_DIR


def run(spark):
    readings = spark.read.format("delta").load(str(SILVER_DIR / "iot" / "readings_enriched"))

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
    hourly_metrics.write.format("delta").mode("overwrite").save(str(GOLD_DIR / "iot" / "hourly_device_metrics"))
