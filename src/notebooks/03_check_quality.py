# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Data quality monitor and alert
# MAGIC Runs after each pipeline update. Reads quarantine and the pipeline's expectation results, writes a row to
# MAGIC `dq_monitor_log`, and **fails the task** if thresholds are breached, which triggers the job's failure email.

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "quality")
dbutils.widgets.text("max_quarantine_pct", "5")
dbutils.widgets.text("max_hours_since_ingest", "26")
c, s = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
max_q = float(dbutils.widgets.get("max_quarantine_pct"))
max_age = float(dbutils.widgets.get("max_hours_since_ingest"))

bronze = spark.table(f"{c}.{s}.bronze_runs")
total = bronze.count()
quarantined = spark.table(f"{c}.{s}.silver_quarantine").count()
q_pct = round(100 * quarantined / total, 2) if total else 0.0
hours = bronze.select(
    ((F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp(F.max("_ingested_at"))) / 3600).alias("h")
).first().h
by_rule = (spark.table(f"{c}.{s}.silver_quarantine")
           .select(F.explode("failed_rules").alias("rule")).groupBy("rule").count().toPandas())

checks = {
    "quarantine_pct_ok": q_pct <= max_q,
    "freshness_ok": hours is not None and hours <= max_age,
    "gold_not_empty": spark.table(f"{c}.{s}.gold_fact_production_run").limit(1).count() == 1,
}
print(f"bronze rows={total}, quarantined={quarantined} ({q_pct}%), hours since last ingest={hours:.1f}")
display(by_rule)

# COMMAND ----------

log = spark.createDataFrame([{
    "bronze_rows": total, "quarantined_rows": quarantined, "quarantine_pct": q_pct,
    "hours_since_ingest": float(hours or -1), **checks,
}]).withColumn("checked_at", F.current_timestamp())
log.write.mode("append").option("mergeSchema", "true").saveAsTable(f"{c}.{s}.dq_monitor_log")

failed = [k for k, ok in checks.items() if not ok]
if failed:
    raise RuntimeError(f"Data quality alert: {failed}. Quarantine {q_pct}% (limit {max_q}%), last ingest {hours:.1f} h ago.")
print("All data quality checks passed.")
