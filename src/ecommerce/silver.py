"""Silver layer: clean, dedupe, validate and conform Bronze data.

Orders are upserted (MERGE) into the Silver table keyed by order_id so
re-running the pipeline over the same Bronze data is idempotent -- the same
pattern used for Databricks Silver MERGE INTO jobs.
"""
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.common.paths import BRONZE_DIR, SILVER_DIR


def build_dimensions(spark):
    customers = spark.read.format("delta").load(str(BRONZE_DIR / "ecommerce" / "customers"))
    customers = customers.dropDuplicates(["customer_id"]).filter(F.col("customer_id").isNotNull())
    customers.write.format("delta").mode("overwrite").save(str(SILVER_DIR / "ecommerce" / "customers"))

    products = spark.read.format("delta").load(str(BRONZE_DIR / "ecommerce" / "products"))
    products = products.dropDuplicates(["product_id"]).filter(F.col("product_id").isNotNull())
    products.write.format("delta").mode("overwrite").save(str(SILVER_DIR / "ecommerce" / "products"))


def build_orders(spark):
    bronze_orders = spark.read.format("delta").load(str(BRONZE_DIR / "ecommerce" / "orders"))

    # keep the most recently ingested copy of each order_id (handles upstream retries/duplicates)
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

    customers = spark.read.format("delta").load(str(SILVER_DIR / "ecommerce" / "customers")).select(
        "customer_id", F.col("name").alias("customer_name"), "region"
    )
    products = spark.read.format("delta").load(str(SILVER_DIR / "ecommerce" / "products")).select(
        "product_id", F.col("name").alias("product_name"), "category", "unit_price"
    )

    enriched = (
        cleaned.join(F.broadcast(customers), "customer_id", "left")
        .join(F.broadcast(products), "product_id", "left")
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

    target_path = str(SILVER_DIR / "ecommerce" / "orders_enriched")
    if DeltaTable.isDeltaTable(spark, target_path):
        target = DeltaTable.forPath(spark, target_path)
        (
            target.alias("t")
            .merge(enriched.alias("s"), "t.order_id = s.order_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        enriched.write.format("delta").mode("overwrite").save(target_path)


def run(spark):
    build_dimensions(spark)
    build_orders(spark)
