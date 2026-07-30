"""Bronze layer: land raw source data into Delta with minimal transformation.

Dimensions (customers/products) are small reference dumps -> straight batch
overwrite. Orders arrive as incremental file batches -> ingested with
Structured Streaming + trigger(availableNow=True) and a checkpoint, the same
pattern Databricks Auto Loader (`cloudFiles`) uses in production incremental
ingestion jobs, just backed by the plain file source instead of cloudFiles.
"""
from pyspark.sql.functions import current_timestamp, input_file_name
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from src.common.paths import BRONZE_DIR, CHECKPOINT_DIR, RAW_ECOMMERCE_DIR

ORDER_SCHEMA = StructType(
    [
        StructField("order_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("product_id", StringType()),
        StructField("quantity", IntegerType()),
        StructField("channel", StringType()),
        StructField("order_ts", StringType()),
    ]
)


def ingest_dimensions(spark):
    customers = spark.read.json(str(RAW_ECOMMERCE_DIR / "customers"))
    customers = customers.withColumn("_ingest_ts", current_timestamp())
    customers.write.format("delta").mode("overwrite").save(str(BRONZE_DIR / "ecommerce" / "customers"))

    products = spark.read.json(str(RAW_ECOMMERCE_DIR / "products"))
    products = products.withColumn("_ingest_ts", current_timestamp())
    products.write.format("delta").mode("overwrite").save(str(BRONZE_DIR / "ecommerce" / "products"))


def ingest_orders(spark):
    orders_stream = (
        spark.readStream.format("json")
        .schema(ORDER_SCHEMA)
        .load(str(RAW_ECOMMERCE_DIR / "orders"))
        .withColumn("_ingest_ts", current_timestamp())
        .withColumn("_source_file", input_file_name())
    )
    query = (
        orders_stream.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", str(CHECKPOINT_DIR / "ecommerce_orders_bronze"))
        .trigger(availableNow=True)
        .start(str(BRONZE_DIR / "ecommerce" / "orders"))
    )
    query.awaitTermination()


def run(spark):
    ingest_dimensions(spark)
    ingest_orders(spark)
