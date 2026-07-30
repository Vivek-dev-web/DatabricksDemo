# Databricks notebook source
# MAGIC %md
# MAGIC ### Silver: e-commerce
# MAGIC Clean, dedupe, validate and conform Bronze data. Orders are upserted
# MAGIC (`MERGE INTO`) keyed by `order_id` so re-running this job over the same
# MAGIC Bronze data is idempotent.

# COMMAND ----------
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "medallion_demo")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {schema}")

# COMMAND ----------
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

customers = (
    spark.table("bronze_ecommerce_customers")
    .dropDuplicates(["customer_id"])
    .filter(F.col("customer_id").isNotNull())
)
customers.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    "silver_ecommerce_customers"
)

products = (
    spark.table("bronze_ecommerce_products")
    .dropDuplicates(["product_id"])
    .filter(F.col("product_id").isNotNull())
)
products.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    "silver_ecommerce_products"
)

# COMMAND ----------
bronze_orders = spark.table("bronze_ecommerce_orders")

dedupe_window = Window.partitionBy("order_id").orderBy(F.col("_ingest_ts").desc())
cleaned = (
    bronze_orders.withColumn("_rn", F.row_number().over(dedupe_window))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
    .filter(F.col("order_id").isNotNull())
    .filter(F.col("customer_id").isNotNull())
    .filter(F.col("product_id").isNotNull())
    .filter(F.col("quantity") > 0)
    .withColumn("order_ts", F.to_timestamp("order_ts"))
    .withColumn("order_date", F.to_date("order_ts"))
)

customers_dim = spark.table("silver_ecommerce_customers").select(
    "customer_id", F.col("name").alias("customer_name"), "region"
)
products_dim = spark.table("silver_ecommerce_products").select(
    "product_id", F.col("name").alias("product_name"), "category", "unit_price"
)

enriched = (
    cleaned.join(F.broadcast(customers_dim), "customer_id", "left")
    .join(F.broadcast(products_dim), "product_id", "left")
    .withColumn("order_total", F.round(F.col("quantity") * F.col("unit_price"), 2))
    .select(
        "order_id",
        "customer_id",
        "customer_name",
        "region",
        "product_id",
        "product_name",
        "category",
        "quantity",
        "unit_price",
        "order_total",
        "channel",
        "order_ts",
        "order_date",
    )
)

target_table = f"{catalog}.{schema}.silver_ecommerce_orders_enriched"
if spark.catalog.tableExists(target_table):
    target = DeltaTable.forName(spark, target_table)
    (
        target.alias("t")
        .merge(enriched.alias("s"), "t.order_id = s.order_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
else:
    enriched.write.format("delta").saveAsTable(target_table)

print("Silver ecommerce tables ready.")
