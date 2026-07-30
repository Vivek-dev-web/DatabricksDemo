from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from src.common.paths import ROOT_DIR


def get_spark_session(app_name: str = "medallion-lakehouse") -> SparkSession:
    """Local Spark session wired up with Delta Lake, standing in for a Databricks cluster.

    On a real Databricks workspace this whole function goes away -- notebooks/jobs
    are handed an already-configured `spark` session with Delta as the default format.
    """
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", str(ROOT_DIR / "spark-warehouse"))
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "2g")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
