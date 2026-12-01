from pyspark.sql import functions as F

from mql import transforms as T
from mql.sample_data import CONSTANT_SENSOR


def silver(bronze):
    cleaned = T.clean_runs(bronze)
    return cleaned.where(T.all_rules_expr())


def test_clean_runs_types_and_flags(bronze):
    df = T.clean_runs(bronze)
    row = df.where("run_id = 2").first()
    assert row.run_ts is not None and row.run_ts.year == 2008
    assert row.is_fail is True  # sample data forces run 2 to fail
    assert 0 <= row.n_missing_sensors <= 590


def test_quality_rules_split_good_and_bad(spark, bronze):
    bad = bronze.limit(3).withColumn("run_id", F.lit(None).cast("int")) \
        .unionByName(bronze.limit(1).withColumn("timestamp", F.lit("not a date"))) \
        .unionByName(bronze.limit(1).withColumn("pass_fail", F.lit(0)))
    allrows = bronze.unionByName(bad)
    cleaned = T.clean_runs(allrows)
    good = cleaned.where(T.all_rules_expr())
    q = T.quarantine(cleaned)
    assert good.count() == bronze.count()
    assert q.count() == 5
    rules = {r for row in q.select("failed_rules").collect() for r in row.failed_rules}
    assert rules == {"valid_run_id", "valid_timestamp", "valid_label"}


def test_too_many_missing_sensors_rejected(bronze):
    nulls = {c: F.lit(None).cast("double") for c in T.SENSOR_COLS[:400]}
    sparse = bronze.limit(1).withColumns(nulls)
    q = T.quarantine(T.clean_runs(sparse)).first()
    assert q.failed_rules == ["enough_sensor_data"]


def test_unpivot_drops_missing(bronze):
    runs = silver(bronze)
    long = T.unpivot_readings(runs)
    expected = runs.select(F.lit(590 * runs.count()) - F.sum("n_missing_sensors")).first()[0]
    assert long.count() == expected
    assert long.where(F.isnan("value") | F.col("value").isNull()).count() == 0


def test_gold_star_schema(bronze):
    runs = T.dedupe_latest(silver(bronze))
    readings = T.unpivot_readings(runs)
    sensors = T.dim_sensor(readings, runs)
    const = sensors.where(F.col("sensor_id") == f"sensor_{CONSTANT_SENSOR:03d}").first()
    assert const.is_constant and const.ucl is None
    normal = sensors.where("NOT is_constant").first()
    assert normal.lcl < normal.mean < normal.ucl
    facts = T.fact_sensor_reading(readings, sensors)
    assert facts.count() == readings.count()
    assert facts.where("is_out_of_control").count() > 0
    prod = T.fact_production_run(runs, facts)
    assert prod.count() == runs.count()
    daily = T.daily_quality(prod).collect()
    assert sum(r.runs for r in daily) == runs.count()
    assert all(0 <= r.yield_pct <= 100 for r in daily)
    dates = T.dim_date(runs)
    assert prod.join(dates, "date_key", "left_anti").count() == 0  # every fact row has a date


def test_dedupe_keeps_latest(spark):
    df = spark.createDataFrame([(1, 1), (1, 2), (2, 1)], "run_id int, _ingested_at int")
    out = {(r.run_id, r._ingested_at) for r in T.dedupe_latest(df).collect()}
    assert out == {(1, 2), (2, 1)}
