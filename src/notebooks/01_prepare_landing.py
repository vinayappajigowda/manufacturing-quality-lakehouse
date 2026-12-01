# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Prepare landing batches
# MAGIC Converts the raw SECOM files into weekly CSV batches in `raw/staging/`.
# MAGIC Notebook 02 releases them into `raw/landing/` a few at a time to simulate data arriving from the plant.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath(".."))  # bundle layout: src/notebooks -> src
from mql.landing import read_secom, write_batches

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "quality")
base = f"/Volumes/{dbutils.widgets.get('catalog')}/{dbutils.widgets.get('schema')}/raw"

with open(f"{base}/source/secom.data") as f:
    data_text = f.read()
with open(f"{base}/source/secom_labels.data") as f:
    labels_text = f.read()

df = read_secom(data_text, labels_text)
print(f"{len(df):,} runs, {df['pass_fail'].eq(1).sum()} failed, {df.shape[1] - 3} sensors")

# COMMAND ----------

names = write_batches(df, f"{base}/staging")
print(f"Wrote {len(names)} weekly batch files to staging: {names[0]} ... {names[-1]}")
