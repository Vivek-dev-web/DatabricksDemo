# Databricks notebook source
# MAGIC %md
# MAGIC ### Gold: e-commerce
# MAGIC Business-level aggregates served to BI/analytics consumers.

# COMMAND ----------
dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "medallion_demo")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

spark.sql(f"USE CATALOG {catalog}")
spark.sql(f"USE SCHEMA {schema}")

# COMMAND ----------
from pyspark.sql import functions as F

orders = spark.table("silver_ecommerce_orders_enriched")

daily_revenue = orders.groupBy("order_date", "category", "region").agg(
    F.round(F.sum("order_total"), 2).alias("total_revenue"),
    F.count("order_id").alias("order_count"),
)
daily_revenue.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    "gold_ecommerce_daily_revenue_by_category"
)

top_customers = (
    orders.groupBy("customer_id", "customer_name", "region")
    .agg(
        F.round(F.sum("order_total"), 2).alias("lifetime_spend"),
        F.count("order_id").alias("order_count"),
    )
    .orderBy(F.col("lifetime_spend").desc())
)
top_customers.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    "gold_ecommerce_top_customers"
)

print("Gold ecommerce tables ready.")
display(spark.table("gold_ecommerce_daily_revenue_by_category").orderBy("order_date", "category"))
