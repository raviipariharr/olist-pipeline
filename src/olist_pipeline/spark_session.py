"""SparkSession factory. Reuses the active session on Databricks; builds a local one elsewhere."""

from __future__ import annotations

from pyspark.sql import SparkSession


def get_spark(
    app_name: str = "olist-pipeline", table_format: str = "delta", shuffle_partitions: int = 8
) -> SparkSession:
    active = SparkSession.getActiveSession()
    if active is not None:  # Databricks notebooks/jobs already provide a configured session
        return active

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
    )
    if table_format == "delta":
        from delta import configure_spark_with_delta_pip

        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        return configure_spark_with_delta_pip(builder).getOrCreate()
    return builder.getOrCreate()
