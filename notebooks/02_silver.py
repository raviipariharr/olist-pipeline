# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: clean, validate, join
# MAGIC Thin wrapper: all logic lives in the tested `olist_pipeline` package.

# COMMAND ----------
dbutils.widgets.text("raw_dir", "/Volumes/main/olist/raw")
dbutils.widgets.text("base_dir", "/Volumes/main/olist/lake")

# COMMAND ----------
from pathlib import Path

from olist_pipeline.config import Settings
from olist_pipeline.silver import run_silver

settings = Settings(
    raw_dir=Path(dbutils.widgets.get("raw_dir")),
    base_dir=Path(dbutils.widgets.get("base_dir")),
    table_format="delta",
)

# COMMAND ----------
stats = run_silver(spark, settings)
display(spark.createDataFrame([(k, *v.values()) for k, v in stats.items()], ["table", "bronze_rows", "silver_rows", "quarantined_rows"]))
