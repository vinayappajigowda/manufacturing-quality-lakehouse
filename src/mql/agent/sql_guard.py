"""Guardrail for agent-generated SQL.

The LLM never touches the database directly. Every query it writes is parsed
(not regex-matched) and must be:
  * exactly one statement, and a read-only query (SELECT / WITH / UNION ...)
  * free of DDL/DML nodes and of file/network/model functions
  * limited to an allow-list of gold tables in one catalog.schema
  * row-capped (a LIMIT is added or lowered)
Table references are rewritten to fully qualified names, so the query cannot be
redirected to another schema by changing the session's default catalog.
"""
from __future__ import annotations

import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError

FORBIDDEN_NODES = (
    exp.Insert, exp.Update, exp.Delete, exp.Merge, exp.Drop, exp.Create, exp.Alter,
    exp.Command, exp.TruncateTable, exp.Grant, exp.Use, exp.Set, exp.Copy,
)
FORBIDDEN_FUNCTIONS = {
    "read_files", "read_kafka", "read_pubsub", "read_kinesis", "http_request", "ai_query",
    "java_method", "reflect", "secret", "current_user", "session_user",
}


class SqlGuardError(ValueError):
    """Raised when a query is rejected. The message is returned to the LLM so it can correct itself."""


def guard_sql(sql: str, allowed_tables: set[str], catalog: str, schema: str, max_rows: int = 200) -> str:
    allowed = {t.lower() for t in allowed_tables}
    try:
        statements = [s for s in sqlglot.parse(sql, read="databricks") if s is not None]
    except ParseError as e:
        raise SqlGuardError(f"Could not parse SQL: {e}") from None
    if len(statements) != 1:
        raise SqlGuardError("Exactly one SQL statement is allowed.")
    stmt = statements[0]
    if not isinstance(stmt, exp.Query):
        raise SqlGuardError("Only read-only SELECT queries are allowed.")

    for node in stmt.walk():
        if isinstance(node, FORBIDDEN_NODES):
            raise SqlGuardError(f"Statement type {type(node).__name__} is not allowed (read-only access).")
        if isinstance(node, exp.Func):
            fname = (node.name if isinstance(node, exp.Anonymous) else node.sql_name()).lower()
            if fname in FORBIDDEN_FUNCTIONS:
                raise SqlGuardError(f"Function {fname}() is not allowed.")

    cte_names = {c.alias_or_name.lower() for c in stmt.find_all(exp.CTE)}
    for table in stmt.find_all(exp.Table):
        if not isinstance(table.this, exp.Identifier):
            raise SqlGuardError("Table-valued functions are not allowed; query the gold tables directly.")
        name = table.name.lower()
        if name in cte_names and not table.db:
            continue
        if (table.db and table.db.lower() != schema.lower()) or (table.catalog and table.catalog.lower() != catalog.lower()):
            raise SqlGuardError(f"Only tables in {catalog}.{schema} may be queried.")
        if name not in allowed:
            raise SqlGuardError(f"Table '{name}' is not available. Allowed tables: {', '.join(sorted(allowed))}.")
        table.set("db", exp.to_identifier(schema))
        table.set("catalog", exp.to_identifier(catalog))

    limit = stmt.args.get("limit")
    if limit is None:
        stmt = stmt.limit(max_rows)
    else:
        value = limit.expression
        if not (isinstance(value, exp.Literal) and value.is_int and int(value.this) <= max_rows):
            limit.set("expression", exp.Literal.number(max_rows))
    return stmt.sql(dialect="databricks")
