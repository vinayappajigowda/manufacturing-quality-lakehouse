# Lakeflow Declarative Pipeline (formerly Delta Live Tables) for the manufacturing quality lakehouse.
#
#   landing CSVs --Auto Loader--> bronze_runs (streaming, raw + lineage columns)
#                                  |-> silver_runs          (streaming, typed, DQ expectations: bad rows dropped)
#                                  |-> silver_quarantine    (streaming, the dropped rows + which rules they broke)
#                                  |-> silver_sensor_readings (streaming, long format)
#                                  `-> gold_* materialized views (star schema + daily KPIs)
#
# `import dlt` is still supported; on newer runtimes `from pyspark import pipelines as dp` is the equivalent API.
import sys

import dlt
from pyspark.sql import functions as F

# The bundle passes its synced source folder so the shared `mql` package can be imported.
sys.path.append(spark.conf.get("bundle.sourcePath", "."))  # noqa: F821  (spark is injected by the runtime)

from mql import transforms as T  # noqa: E402

LANDING_PATH = spark.conf.get("mql.landing_path")  # noqa: F821


# ------------------------------------------------------------------ bronze
@dlt.table(
    name="bronze_runs",
    comment="Raw SECOM production runs as delivered, plus source file and ingest time for traceability (ALCOA+: attributable, original).",
    table_properties={"quality": "bronze", "delta.enableChangeDataFeed": "true"},
)
def bronze_runs():
    return (
        spark.readStream.format("cloudFiles")  # noqa: F821
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .schema(T.landing_schema())
        .load(LANDING_PATH)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


# ------------------------------------------------------------------ silver
@dlt.table(
    name="silver_runs",
    comment="Validated production runs. Rows failing any data quality rule are dropped here and kept in silver_quarantine.",
    table_properties={"quality": "silver"},
)
@dlt.expect_all_or_drop(T.QUALITY_RULES)
def silver_runs():
    return T.clean_runs(dlt.read_stream("bronze_runs"))


@dlt.table(
    name="silver_quarantine",
    comment="Runs rejected by data quality rules, with the failed rule names. Reviewed before any reprocessing (no silent data loss).",
    table_properties={"quality": "silver"},
)
def silver_quarantine():
    return T.quarantine(T.clean_runs(dlt.read_stream("bronze_runs")))


@dlt.table(
    name="silver_sensor_readings",
    comment="One row per run and sensor (long format). Missing readings removed.",
    table_properties={"quality": "silver"},
)
def silver_sensor_readings():
    return T.unpivot_readings(dlt.read_stream("silver_runs"))


# ------------------------------------------------------------------ gold (materialized views)
def _runs():
    return T.dedupe_latest(dlt.read("silver_runs"))


@dlt.table(name="gold_dim_date", comment="Calendar dimension.", table_properties={"quality": "gold"})
def gold_dim_date():
    return T.dim_date(_runs())


@dlt.table(
    name="gold_dim_sensor",
    comment="Sensor dimension with missing rate and SPC control limits (mean +/- 3 sigma from passing runs).",
    table_properties={"quality": "gold"},
)
@dlt.expect("limits_ordered", "is_constant OR lcl < ucl")
def gold_dim_sensor():
    return T.dim_sensor(dlt.read("silver_sensor_readings"), _runs())


@dlt.table(
    name="gold_fact_sensor_reading",
    comment="Sensor readings with out-of-control flag against SPC limits. Liquid-clustered for sensor/date filtering.",
    table_properties={"quality": "gold"},
    cluster_by=["sensor_id", "date_key"],
)
def gold_fact_sensor_reading():
    return T.fact_sensor_reading(dlt.read("silver_sensor_readings"), dlt.read("gold_dim_sensor"))


@dlt.table(
    name="gold_fact_production_run",
    comment="One row per production run: outcome, missing sensors, number of out-of-control sensors.",
    table_properties={"quality": "gold"},
)
def gold_fact_production_run():
    return T.fact_production_run(_runs(), dlt.read("gold_fact_sensor_reading"))


@dlt.table(
    name="gold_daily_quality",
    comment="Daily KPIs: runs, failed runs, yield %, average out-of-control sensors per run.",
    table_properties={"quality": "gold"},
)
def gold_daily_quality():
    return T.daily_quality(dlt.read("gold_fact_production_run"))
