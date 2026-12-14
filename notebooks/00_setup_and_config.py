# Databricks notebook source
# MAGIC %md
# MAGIC # Olist pipeline: setup
# MAGIC Run once per workspace. Put the 9 Olist CSVs in a Unity Catalog **Volume**
# MAGIC (e.g. `/Volumes/main/olist/raw`) and install the package from the repo (Repos / Git folder).

# COMMAND ----------
# MAGIC %pip install -e /Workspace/Repos/<your-user>/olist-pipeline --quiet

# COMMAND ----------
dbutils.library.restartPython()

# COMMAND ----------
# Widgets make every notebook parameterisable from a Workflow job.
dbutils.widgets.text("raw_dir", "/Volumes/main/olist/raw")
dbutils.widgets.text("base_dir", "/Volumes/main/olist/lake")
print(dbutils.widgets.get("raw_dir"), dbutils.widgets.get("base_dir"))
