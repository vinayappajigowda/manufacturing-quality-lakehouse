# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Release batches (arrival simulator)
# MAGIC Moves the oldest N files from `staging/` to `landing/`. Auto Loader in the pipeline picks up only the new files,
# MAGIC so each job run processes an incremental batch. Set `batches` to 0 to skip, or a large number to load everything.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "quality")
dbutils.widgets.text("batches", "4")
base = f"/Volumes/{dbutils.widgets.get('catalog')}/{dbutils.widgets.get('schema')}/raw"
n = int(dbutils.widgets.get("batches"))

pending = sorted(f.name for f in dbutils.fs.ls(f"{base}/staging") if f.name.endswith(".csv"))
released = pending[:n]
for name in released:
    dbutils.fs.mv(f"{base}/staging/{name}", f"{base}/landing/{name}")
print(f"Released {len(released)} batch(es): {released}. Remaining in staging: {len(pending) - len(released)}")
