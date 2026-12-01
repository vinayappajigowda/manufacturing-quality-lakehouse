# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Root-cause analysis: which sensors are linked to failures?
# MAGIC Exploratory and statistical analysis on the gold layer. Output: `gold_sensor_failure_ranking`
# MAGIC (used by the Power BI report and the AI agent).

# COMMAND ----------

# MAGIC %pip install -q scikit-learn scipy

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath(".."))
from mql.analysis import rank_sensors

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "quality")
c, s = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")

readings = spark.table(f"{c}.{s}.gold_fact_sensor_reading").select("run_id", "sensor_id", "value").toPandas()
runs = spark.table(f"{c}.{s}.gold_fact_production_run").select("run_id", "is_fail").toPandas()
wide = readings.pivot(index="run_id", columns="sensor_id", values="value")
runs = runs.set_index("run_id").loc[wide.index]
print(f"{wide.shape[0]} runs x {wide.shape[1]} sensors, failure rate {runs.is_fail.mean():.1%}")

# COMMAND ----------

# MAGIC %md ## Exploratory checks

# COMMAND ----------

import matplotlib.pyplot as plt

missing = wide.isna().mean()
constant = (wide.std() == 0).sum()
print(f"Constant sensors: {constant}; sensors >50% missing: {(missing > 0.5).sum()}")
fig, ax = plt.subplots(1, 2, figsize=(12, 3.5))
missing.sort_values(ascending=False).reset_index(drop=True).plot(ax=ax[0], title="Missing rate per sensor (sorted)")
runs.join(spark.table(f"{c}.{s}.gold_fact_production_run").select("run_id", "n_out_of_control").toPandas().set_index("run_id")) \
    .boxplot(column="n_out_of_control", by="is_fail", ax=ax[1])
ax[1].set_title("Out-of-control sensors per run: pass vs fail")
plt.suptitle("")
plt.tight_layout()
display(fig)

# COMMAND ----------

# MAGIC %md ## Ranking (effect size + Mann-Whitney with BH correction + random-forest permutation importance)

# COMMAND ----------

ranking, summary = rank_sensors(wide, runs["is_fail"], top_n=25)
print(summary)  # put these numbers in the README and on your CV
display(ranking)

# COMMAND ----------

(spark.createDataFrame(ranking.drop(columns=["rank_effect", "rank_signif", "rank_model"]))
 .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{c}.{s}.gold_sensor_failure_ranking"))
spark.sql(f"COMMENT ON TABLE {c}.{s}.gold_sensor_failure_ranking IS "
          f"'Top sensors linked to failure. Summary: {summary}'")
