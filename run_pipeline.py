"""Runs the full Bronze -> Silver -> Gold medallion pipeline for both domains.

Equivalent to what a Databricks Workflow (multi-task job) would orchestrate:
one task per layer/domain, each a separate notebook or wheel task in
production, run here in-process for a local demo.
"""
from src.common.paths import GOLD_DIR, RAW_ECOMMERCE_DIR, RAW_IOT_DIR
from src.common.spark_utils import get_spark_session
from src.data_generator import generate_all
from src.ecommerce import bronze as ecommerce_bronze
from src.ecommerce import gold as ecommerce_gold
from src.ecommerce import silver as ecommerce_silver
from src.iot import bronze as iot_bronze
from src.iot import gold as iot_gold
from src.iot import silver as iot_silver


def main():
    if not RAW_ECOMMERCE_DIR.exists() or not RAW_IOT_DIR.exists():
        print("No raw sample data found -- generating it now...")
        generate_all()

    spark = get_spark_session()

    print("\n=== ECOMMERCE: Bronze ===")
    ecommerce_bronze.run(spark)
    print("=== ECOMMERCE: Silver ===")
    ecommerce_silver.run(spark)
    print("=== ECOMMERCE: Gold ===")
    ecommerce_gold.run(spark)

    print("\n=== IOT: Bronze ===")
    iot_bronze.run(spark)
    print("=== IOT: Silver ===")
    iot_silver.run(spark)
    print("=== IOT: Gold ===")
    iot_gold.run(spark)

    print("\n=== Sample Gold output: ecommerce daily_revenue_by_category ===")
    spark.read.format("delta").load(str(GOLD_DIR / "ecommerce" / "daily_revenue_by_category")).orderBy(
        "order_date", "category"
    ).show(10, truncate=False)

    print("=== Sample Gold output: ecommerce top_customers ===")
    spark.read.format("delta").load(str(GOLD_DIR / "ecommerce" / "top_customers")).show(10, truncate=False)

    print("=== Sample Gold output: iot hourly_device_metrics ===")
    spark.read.format("delta").load(str(GOLD_DIR / "iot" / "hourly_device_metrics")).show(10, truncate=False)

    spark.stop()
    print("\nPipeline complete. Delta tables written under ./lakehouse/{bronze,silver,gold}/")


if __name__ == "__main__":
    main()
