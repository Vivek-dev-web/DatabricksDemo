# Databricks notebook source
# MAGIC %md
# MAGIC ### Bronze: e-commerce
# MAGIC Dimensions (customers/products) are small reference dumps -> batch overwrite into
# MAGIC managed Unity Catalog tables. Orders arrive as incremental file batches -> ingested
# MAGIC with Auto Loader (`cloudFiles`) using `trigger(availableNow=True)`, so re-running
# MAGIC this job only ever picks up new/unseen files.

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
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

customers = (
    spark.read.json(f"{RAW_ROOT}/ecommerce/customers")
    .withColumn("_ingest_ts", current_timestamp())
)
customers.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    "bronze_ecommerce_customers"
)

products = (
    spark.read.json(f"{RAW_ROOT}/ecommerce/products")
    .withColumn("_ingest_ts", current_timestamp())
)
products.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    "bronze_ecommerce_products"
)

# COMMAND ----------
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

orders_stream = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .schema(ORDER_SCHEMA)
    .load(f"{RAW_ROOT}/ecommerce/orders")
    .withColumn("_ingest_ts", current_timestamp())
    .withColumn("_source_file", col("_metadata.file_path"))
)

query = (
    orders_stream.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{CHECKPOINT_ROOT}/ecommerce_orders_bronze")
    .trigger(availableNow=True)
    .toTable("bronze_ecommerce_orders")
)
query.awaitTermination()

print("Bronze ecommerce tables ready.")
