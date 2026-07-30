"""Silver layer for IoT: dedupe, cast, flag out-of-range readings, enrich with device metadata.

Anomalous readings are flagged (is_anomaly) rather than dropped, so Gold can
still report on sensor fault rates -- dropping them would hide the signal.
"""
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.common.paths import BRONZE_DIR, SILVER_DIR

VALID_TEMP_RANGE = (-40.0, 85.0)
VALID_HUMIDITY_RANGE = (0.0, 100.0)


def build_devices(spark):
    devices = spark.read.format("delta").load(str(BRONZE_DIR / "iot" / "devices"))
    devices = devices.dropDuplicates(["device_id"]).filter(F.col("device_id").isNotNull())
    devices.write.format("delta").mode("overwrite").save(str(SILVER_DIR / "iot" / "devices"))


def build_readings(spark):
    bronze_readings = spark.read.format("delta").load(str(BRONZE_DIR / "iot" / "readings"))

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

    devices = spark.read.format("delta").load(str(SILVER_DIR / "iot" / "devices")).select(
        "device_id", "device_type", "location"
    )

    enriched = cleaned.join(F.broadcast(devices), "device_id", "left").select(
        "device_id",
        "device_type",
        "location",
        "event_ts",
        "temperature_c",
        "humidity_pct",
        "battery_pct",
        "is_anomaly",
    )

    target_path = str(SILVER_DIR / "iot" / "readings_enriched")
    if DeltaTable.isDeltaTable(spark, target_path):
        target = DeltaTable.forPath(spark, target_path)
        (
            target.alias("t")
            .merge(enriched.alias("s"), "t.device_id = s.device_id AND t.event_ts = s.event_ts")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        enriched.write.format("delta").mode("overwrite").save(target_path)


def run(spark):
    build_devices(spark)
    build_readings(spark)
