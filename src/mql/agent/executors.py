"""Query executors. The agent only depends on `.query(sql) -> dict`, so it runs the same
way on Databricks (Spark SQL) and in local tests (DuckDB)."""
from __future__ import annotations

import math
from decimal import Decimal
from typing import Any

import sqlglot


def _clean(v: Any) -> Any:
    if isinstance(v, Decimal):
        v = float(v)
    if isinstance(v, float):
        return None if math.isnan(v) else round(v, 4)
    if hasattr(v, "isoformat"):
        return v.isoformat()
    if hasattr(v, "item"):  # numpy scalar
        return _clean(v.item())
    return v


def _result(columns: list[str], rows: list[tuple]) -> dict:
    return {"columns": columns, "rows": [[_clean(v) for v in r] for r in rows], "row_count": len(rows)}


class SparkExecutor:
    def __init__(self, spark):
        self.spark = spark

    def query(self, sql: str) -> dict:
        df = self.spark.sql(sql)
        return _result(df.columns, [tuple(r) for r in df.collect()])


class DuckDBExecutor:
    """Runs Databricks-dialect SQL on DuckDB by transpiling it (used in tests and offline demos)."""

    def __init__(self, con):
        self.con = con

    def query(self, sql: str) -> dict:
        duck_sql = sqlglot.transpile(sql, read="databricks", write="duckdb")[0]
        cur = self.con.execute(duck_sql)
        return _result([d[0] for d in cur.description], cur.fetchall())
