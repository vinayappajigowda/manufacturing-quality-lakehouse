import pytest

from mql.agent.sql_guard import SqlGuardError, guard_sql

ALLOWED = {"gold_daily_quality", "gold_fact_production_run"}


def g(sql, **kw):
    return guard_sql(sql, ALLOWED, "workspace", "quality", **kw)


def test_select_is_qualified_and_limited():
    out = g("SELECT date_key, yield_pct FROM gold_daily_quality ORDER BY yield_pct")
    assert "workspace.quality.gold_daily_quality" in out
    assert out.rstrip().endswith("LIMIT 200")


def test_large_limit_is_capped():
    assert "LIMIT 50" in g("SELECT * FROM gold_daily_quality LIMIT 100000", max_rows=50)


def test_cte_and_join_allowed():
    out = g("WITH f AS (SELECT * FROM gold_fact_production_run WHERE is_fail) "
            "SELECT d.date_key, COUNT(*) FROM f JOIN gold_daily_quality d USING (date_key) GROUP BY d.date_key")
    assert out.count("workspace.quality.") == 2


@pytest.mark.parametrize("sql", [
    "DROP TABLE gold_daily_quality",
    "DELETE FROM gold_daily_quality",
    "INSERT INTO gold_daily_quality VALUES (1)",
    "UPDATE gold_daily_quality SET runs = 0",
    "SELECT 1; DROP TABLE gold_daily_quality",
    "SELECT * FROM bronze_runs",
    "SELECT * FROM other.secret_table",
    "SELECT * FROM samples.quality.gold_daily_quality",
    "SELECT * FROM read_files('/Volumes/x')",
    "CREATE TABLE x AS SELECT * FROM gold_daily_quality",
    "SELECT ai_query('m', 'hi')",
    "this is not sql",
])
def test_rejected(sql):
    with pytest.raises(SqlGuardError):
        g(sql)
