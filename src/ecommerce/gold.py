"""Gold layer: business-level aggregates served to BI/analytics consumers."""
from pyspark.sql import functions as F

from src.common.paths import GOLD_DIR, SILVER_DIR


def run(spark):
    orders = spark.read.format("delta").load(str(SILVER_DIR / "ecommerce" / "orders_enriched"))

    daily_revenue = orders.groupBy("order_date", "category", "region").agg(
        F.round(F.sum("order_total"), 2).alias("total_revenue"),
        F.count("order_id").alias("order_count"),
    )
    daily_revenue.write.format("delta").mode("overwrite").save(
        str(GOLD_DIR / "ecommerce" / "daily_revenue_by_category")
    )

    top_customers = (
        orders.groupBy("customer_id", "customer_name", "region")
        .agg(
            F.round(F.sum("order_total"), 2).alias("lifetime_spend"),
            F.count("order_id").alias("order_count"),
        )
        .orderBy(F.col("lifetime_spend").desc())
    )
    top_customers.write.format("delta").mode("overwrite").save(str(GOLD_DIR / "ecommerce" / "top_customers"))
