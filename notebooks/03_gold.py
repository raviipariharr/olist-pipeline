# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: business marts
# MAGIC Thin wrapper: all logic lives in the tested `olist_pipeline` package.

# COMMAND ----------
dbutils.widgets.text("raw_dir", "/Volumes/main/olist/raw")
dbutils.widgets.text("base_dir", "/Volumes/main/olist/lake")

# COMMAND ----------
from pathlib import Path

from olist_pipeline.config import Settings
from olist_pipeline.gold import run_gold

settings = Settings(
    raw_dir=Path(dbutils.widgets.get("raw_dir")),
    base_dir=Path(dbutils.widgets.get("base_dir")),
    table_format="delta",
)

# COMMAND ----------
counts = run_gold(spark, settings)
print(counts)
display(spark.read.format("delta").load(settings.table_path("gold", "monthly_sales")))
