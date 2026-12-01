# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Delta performance tuning: partitioning, OPTIMIZE and Z-ORDER
# MAGIC Pipeline tables are managed by the pipeline (the fact table uses liquid clustering). To show the classic
# MAGIC techniques and measure their effect, this notebook builds a tuning copy of the sensor fact table:
# MAGIC
# MAGIC 1. write it partitioned by month, as many small files (the "before" state)
# MAGIC 2. measure files and time for a typical query (one sensor over a date range)
# MAGIC 3. `OPTIMIZE ... ZORDER BY (sensor_id)` and measure again
# MAGIC
# MAGIC Copy the before/after numbers into the README.

# COMMAND ----------

import time

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "quality")
c, s = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
src, tgt = f"{c}.{s}.gold_fact_sensor_reading", f"{c}.{s}.tuning_sensor_reading"

(spark.table(src)
 .withColumn("year_month", (F.col("date_key") / 100).cast("int"))
 .repartition(200)  # deliberately many small files
 .write.mode("overwrite").partitionBy("year_month").saveAsTable(tgt))

QUERY = f"""SELECT date_key, AVG(value) AS avg_value, SUM(CAST(is_out_of_control AS INT)) AS ooc
            FROM {tgt} WHERE sensor_id = 'sensor_059' AND year_month = 200808 GROUP BY date_key"""


def measure(label, runs=3):
    files = spark.sql(f"DESCRIBE DETAIL {tgt}").first().numFiles
    times = []
    for _ in range(runs):
        t0 = time.perf_counter()
        spark.sql(QUERY).collect()
        times.append(time.perf_counter() - t0)
    print(f"{label}: {files} files, median query {sorted(times)[len(times) // 2]:.2f}s")
    return files, sorted(times)[len(times) // 2]


before = measure("Before OPTIMIZE")

# COMMAND ----------

display(spark.sql(f"OPTIMIZE {tgt} ZORDER BY (sensor_id)"))
after = measure("After OPTIMIZE + ZORDER")
print(f"Files: {before[0]} -> {after[0]}; query time: {before[1]:.2f}s -> {after[1]:.2f}s")

# COMMAND ----------

# MAGIC %md Delta keeps every version: this history is part of the audit trail (ALCOA+ "enduring", "available").

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {tgt}").select("version", "timestamp", "operation", "operationMetrics"))
