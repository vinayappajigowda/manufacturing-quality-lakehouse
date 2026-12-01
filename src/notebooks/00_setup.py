# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup
# MAGIC Creates the schema and the volume that holds raw files. Run once.
# MAGIC
# MAGIC **Before running:** download the UCI SECOM dataset on your laptop
# MAGIC (https://archive.ics.uci.edu/dataset/179/secom), unzip it, and after this notebook finishes
# MAGIC upload `secom.data` and `secom_labels.data` to the volume folder `raw/source/`
# MAGIC (Catalog → your catalog → quality → Volumes → raw → Upload). Free Edition blocks most
# MAGIC outbound internet, so downloading from inside the workspace usually fails.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "quality")
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} COMMENT 'Manufacturing quality lakehouse (SECOM)'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{schema}.raw COMMENT 'Raw source files, staging and landing zones'")

base = f"/Volumes/{catalog}/{schema}/raw"
for folder in ("source", "staging", "landing"):
    dbutils.fs.mkdirs(f"{base}/{folder}")
display(dbutils.fs.ls(base))
