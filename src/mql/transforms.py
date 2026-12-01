"""Pure PySpark transformations for the manufacturing quality lakehouse.

Every function here takes and returns DataFrames and has no Databricks-only
dependencies, so the same logic runs inside the Lakeflow Declarative Pipeline
(DLT) and in local pytest with a plain SparkSession.

Data: UCI SECOM semiconductor manufacturing dataset
  - 1,567 production runs, 590 anonymised process sensors
  - label: -1 = pass, 1 = fail; timestamp format dd/MM/yyyy HH:mm:ss
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

N_SENSORS = 590
SENSOR_COLS = [f"sensor_{i:03d}" for i in range(N_SENSORS)]

# A run is rejected from silver if more than this share of sensors is missing.
MAX_MISSING_RATIO = 0.5

# Data quality rules, used as DLT expectations (expect_all_or_drop) and to build
# the quarantine table. Keys are the rule names shown in the pipeline event log.
QUALITY_RULES: dict[str, str] = {
    "valid_run_id": "run_id IS NOT NULL",
    "valid_timestamp": "run_ts IS NOT NULL",
    "valid_label": "pass_fail IN (-1, 1)",
    "enough_sensor_data": f"n_missing_sensors <= {int(N_SENSORS * MAX_MISSING_RATIO)}",
}


def landing_schema() -> T.StructType:
    """Explicit schema for landing CSV files (no inference = reproducible ingestion)."""
    fields = [
        T.StructField("run_id", T.IntegerType()),
        T.StructField("timestamp", T.StringType()),
        T.StructField("pass_fail", T.IntegerType()),
    ]
    fields += [T.StructField(c, T.DoubleType()) for c in SENSOR_COLS]
    return T.StructType(fields)


def all_rules_expr() -> str:
    return " AND ".join(f"({r})" for r in QUALITY_RULES.values())


def clean_runs(bronze: DataFrame) -> DataFrame:
    """Bronze -> silver run header: typed timestamp, failure flag, missing-sensor count.

    Sensors stay wide here; `unpivot_readings` produces the long table.
    """
    # One flat array expression; a Python sum() over 590 columns builds a deeply nested plan.
    n_missing = F.size(F.filter(F.array(*[F.col(c) for c in SENSOR_COLS]), lambda x: x.isNull() | F.isnan(x)))
    return (
        bronze
        # try_to_timestamp: a malformed value becomes NULL (-> quarantined) instead of failing the
        # whole pipeline, which is what to_timestamp does under ANSI mode (default on Spark 4 / serverless).
        .withColumn("run_ts", F.try_to_timestamp("timestamp", F.lit("dd/MM/yyyy HH:mm:ss")))
        .withColumn("is_fail", F.col("pass_fail") == 1)
        .withColumn("n_missing_sensors", n_missing)
        .drop("timestamp")
    )


def quarantine(silver_candidates: DataFrame) -> DataFrame:
    """Rows that break at least one rule, with the names of the rules they broke."""
    failed = F.array_compact(F.array(*[
        F.when(~F.coalesce(F.expr(rule), F.lit(False)), F.lit(name)) for name, rule in QUALITY_RULES.items()
    ]))
    return (
        silver_candidates
        .withColumn("failed_rules", failed)
        .where(F.size("failed_rules") > 0)
        .select("run_id", "run_ts", "pass_fail", "n_missing_sensors", "failed_rules", *[
            c for c in ("_source_file", "_ingested_at") if c in silver_candidates.columns
        ])
    )


def unpivot_readings(silver_runs: DataFrame) -> DataFrame:
    """Wide run x 590 sensors -> long (run_id, sensor_id, value). Missing values are dropped."""
    long = silver_runs.unpivot(
        ids=["run_id", "run_ts"], values=SENSOR_COLS, variableColumnName="sensor_id", valueColumnName="value"
    )
    return long.where(F.col("value").isNotNull() & ~F.isnan("value"))


def date_key(col: str = "run_ts"):
    return F.date_format(F.col(col), "yyyyMMdd").cast("int")


# ---------------------------------------------------------------- gold layer

def dim_date(silver_runs: DataFrame) -> DataFrame:
    days = silver_runs.select(F.to_date("run_ts").alias("date")).distinct()
    return days.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.month("date").alias("month"),
        F.weekofyear("date").alias("iso_week"),
        F.date_format("date", "E").alias("day_of_week"),
    )


def dim_sensor(readings: DataFrame, silver_runs: DataFrame) -> DataFrame:
    """Per-sensor statistics and Shewhart control limits (mean +/- 3 sigma).

    Limits are estimated from *passing* runs only, so a failing process does not
    widen its own limits. Constant sensors (std = 0) are flagged; they carry no
    information and are excluded from SPC and the agent's analyses.
    """
    # No .count() action: keeps this a pure transformation that DLT can plan as a materialized view.
    total_runs = silver_runs.agg(F.count("*").alias("total_runs"))
    passing = silver_runs.where(~F.col("is_fail")).select("run_id")
    baseline = readings.join(passing, "run_id").groupBy("sensor_id").agg(
        F.avg("value").alias("mean"),
        F.stddev_samp("value").alias("std"),
    )
    coverage = readings.groupBy("sensor_id").agg(F.count("*").alias("n_readings"))
    return (
        coverage.join(baseline, "sensor_id", "left")
        .crossJoin(total_runs)
        .withColumn("missing_rate", F.round(1 - F.col("n_readings") / F.col("total_runs"), 4))
        .drop("total_runs")
        .withColumn("is_constant", F.coalesce(F.col("std"), F.lit(0.0)) == 0)
        .withColumn("ucl", F.when(~F.col("is_constant"), F.col("mean") + 3 * F.col("std")))
        .withColumn("lcl", F.when(~F.col("is_constant"), F.col("mean") - 3 * F.col("std")))
    )


def fact_sensor_reading(readings: DataFrame, sensors: DataFrame) -> DataFrame:
    limits = sensors.select("sensor_id", "ucl", "lcl")
    return (
        readings.join(limits, "sensor_id", "left")
        .select(
            "run_id",
            "sensor_id",
            date_key().alias("date_key"),
            "value",
            ((F.col("value") > F.col("ucl")) | (F.col("value") < F.col("lcl"))).alias("is_out_of_control"),
        )
        .fillna({"is_out_of_control": False})
    )


def fact_production_run(silver_runs: DataFrame, facts: DataFrame) -> DataFrame:
    ooc = facts.groupBy("run_id").agg(F.sum(F.col("is_out_of_control").cast("int")).alias("n_out_of_control"))
    return (
        silver_runs.select("run_id", "run_ts", date_key().alias("date_key"), "is_fail", "n_missing_sensors")
        .join(ooc, "run_id", "left")
        .fillna({"n_out_of_control": 0})
    )


def daily_quality(runs: DataFrame) -> DataFrame:
    """Daily KPIs: runs, failures, yield %, average out-of-control sensors per run."""
    return (
        runs.groupBy("date_key")
        .agg(
            F.count("*").alias("runs"),
            F.sum(F.col("is_fail").cast("int")).alias("failed_runs"),
            F.round(F.avg("n_out_of_control"), 2).alias("avg_out_of_control_sensors"),
        )
        .withColumn("yield_pct", F.round(100 * (1 - F.col("failed_runs") / F.col("runs")), 2))
    )


def dedupe_latest(df: DataFrame, key: str = "run_id", order_col: str = "_ingested_at") -> DataFrame:
    """Keep one row per key (the latest ingested) - protects gold from re-delivered files."""
    if order_col not in df.columns:
        return df.dropDuplicates([key])
    w = Window.partitionBy(key).orderBy(F.col(order_col).desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
