"""Getting a SparkSession that works both on Databricks and on a laptop."""

from __future__ import annotations

import os

from pyspark.sql import SparkSession


def on_databricks() -> bool:
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


def get_spark(table_format: str = "delta", app_name: str = "taxi-lakehouse") -> SparkSession:
    """On Databricks, return the existing session (Delta is built in).

    Locally, start a small session. With ``table_format="delta"`` this adds the Delta
    Lake extensions; ``delta-spark`` then downloads Delta's jars from Maven Central the
    first time. ``"parquet"`` needs nothing extra and is what the tests use.
    """
    if on_databricks():
        return SparkSession.builder.getOrCreate()

    builder = (
        SparkSession.builder.master(os.environ.get("SPARK_MASTER", "local[*]"))
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "4g"))
    )
    if table_format == "delta":
        from delta import configure_spark_with_delta_pip

        builder = builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension").config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        builder = configure_spark_with_delta_pip(builder)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
