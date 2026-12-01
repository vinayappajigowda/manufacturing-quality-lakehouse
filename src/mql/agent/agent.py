"""Quality investigation agent: plans multi-step analyses and acts through tools.

Loop: the LLM (any OpenAI-compatible chat endpoint with tool calling, e.g. a
Databricks Foundation Model endpoint) decides which tool to call next:

  describe_tables  -> what gold data exists
  run_sql          -> read-only SQL on gold tables (through sql_guard)
  search_sops      -> RAG over SOPs (vector search)

until it writes a final answer. Guardrails:
  * SQL is parsed and restricted (see sql_guard.py); errors go back to the model
  * step limit, temperature 0, row caps on tool results
  * citation check: every [SOP-..] must have been retrieved and every [gold_..]
    table must have been queried in this run; one repair attempt, else flagged
  * out-of-scope questions are refused
Every run returns tokens, latency and the full tool trace for the audit log.
"""
from __future__ import annotations

import json
import re
import time
from dataclasses import dataclass, field

from mql.agent.sql_guard import SqlGuardError, guard_sql

try:  # MLflow tracing is optional: on Databricks it records every LLM and tool span.
    import mlflow

    _trace = mlflow.trace
except ImportError:  # pragma: no cover
    def _trace(func=None, **_kw):
        return func if func is not None else (lambda f: f)


TABLE_DOCS = {
    "gold_fact_production_run": "One row per production run. run_id INT, run_ts TIMESTAMP, date_key INT (yyyyMMdd), "
    "is_fail BOOLEAN, n_missing_sensors INT, n_out_of_control INT (sensors outside SPC limits in that run).",
    "gold_fact_sensor_reading": "One row per run and sensor. run_id INT, sensor_id STRING (e.g. 'sensor_059'), "
    "date_key INT, value DOUBLE, is_out_of_control BOOLEAN.",
    "gold_dim_sensor": "One row per sensor. sensor_id STRING, n_readings BIGINT, mean DOUBLE, std DOUBLE, "
    "missing_rate DOUBLE, is_constant BOOLEAN, ucl DOUBLE, lcl DOUBLE (SPC limits from passing runs).",
    "gold_dim_date": "Calendar. date_key INT, date DATE, year INT, month INT, iso_week INT, day_of_week STRING.",
    "gold_daily_quality": "One row per day. date_key INT, runs BIGINT, failed_runs BIGINT, yield_pct DOUBLE, "
    "avg_out_of_control_sensors DOUBLE.",
    "gold_sensor_failure_ranking": "Sensors most linked to failure. position INT, sensor_id STRING, cohens_d DOUBLE, "
    "p_value DOUBLE, q_value DOUBLE, perm_importance DOUBLE, combined_rank DOUBLE.",
}

SYSTEM_PROMPT = """You are a quality investigation assistant for a semiconductor manufacturing line (SECOM data).
You help quality and engineering staff investigate failures, yield drops and out-of-control sensors, and you draft
deviation summaries that follow the site SOPs.

How to work:
1. Plan briefly: what data and which SOP guidance you need.
2. Use describe_tables if unsure of columns, then run_sql (read-only Databricks SQL) to get facts. Keep queries small and aggregated.
3. Use search_sops to find the procedure that applies, and follow it.
4. Answer. Every number must come from a query result in this conversation; never estimate or invent figures.

Citations (required): cite data as [table_name] and procedures as [SOP-ID] (for example [gold_daily_quality], [SOP-QA-002]).
Only cite SOPs returned by search_sops and tables you actually queried.
If the request is not about this line's production, quality data or SOPs, reply exactly: OUT_OF_SCOPE
If the data cannot answer the question, say so plainly. You draft documents for human review; you do not approve, close or
release anything."""

TOOLS = [
    {"type": "function", "function": {
        "name": "describe_tables", "description": "List the gold tables you can query, with their columns.",
        "parameters": {"type": "object", "properties": {}}}},
    {"type": "function", "function": {
        "name": "run_sql",
        "description": "Run ONE read-only Databricks SQL SELECT on the gold tables. Use unqualified table names. Results are capped.",
        "parameters": {"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"]}}},
    {"type": "function", "function": {
        "name": "search_sops",
        "description": "Search standard operating procedures (deviation handling, SPC response, calibration, data integrity, CAPA).",
        "parameters": {"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"]}}},
]

CITATION_RE = re.compile(r"\[(SOP-[A-Z]+-\d{3}|gold_[a-z_]+)[^\]]*\]")


@dataclass
class AgentResult:
    question: str
    answer: str
    status: str  # ok | needs_review | out_of_scope | step_limit
    steps: list[dict] = field(default_factory=list)
    invalid_citations: list[str] = field(default_factory=list)
    prompt_tokens: int = 0
    completion_tokens: int = 0
    latency_s: float = 0.0
    model: str = ""

    def to_record(self) -> dict:
        d = self.__dict__.copy()
        d["steps"] = json.dumps(self.steps, default=str)
        return d


class QualityAgent:
    def __init__(self, client, model: str, executor, sop_store, catalog: str, schema: str,
                 tables: dict[str, str] | None = None, max_steps: int = 8, max_rows: int = 50):
        self.client, self.model, self.executor, self.sops = client, model, executor, sop_store
        self.catalog, self.schema = catalog, schema
        self.tables = tables or TABLE_DOCS
        self.max_steps, self.max_rows = max_steps, max_rows

    # ---------------------------------------------------------------- tools
    @_trace(span_type="TOOL")
    def describe_tables(self) -> dict:
        return {"catalog": self.catalog, "schema": self.schema, "tables": self.tables}

    @_trace(span_type="TOOL")
    def run_sql(self, query: str) -> dict:
        try:
            safe = guard_sql(query, set(self.tables), self.catalog, self.schema, self.max_rows)
        except SqlGuardError as e:
            return {"error": f"Query rejected by guardrail: {e}"}
        try:
            return {"sql": safe, **self.executor.query(safe)}
        except Exception as e:  # surface SQL errors to the model so it can fix the query
            return {"sql": safe, "error": f"{type(e).__name__}: {str(e)[:300]}"}

    @_trace(span_type="RETRIEVER")
    def search_sops(self, query: str) -> dict:
        return {"results": self.sops.search(query, k=4)}

    def _call_tool(self, name: str, args: dict, ctx: dict) -> dict:
        if name == "describe_tables":
            return self.describe_tables()
        if name == "run_sql":
            out = self.run_sql(args.get("query", ""))
            if "error" not in out:
                ctx["tables"].update(t for t in self.tables if re.search(rf"\b{t}\b", out["sql"]))
            return out
        if name == "search_sops":
            out = self.search_sops(args.get("query", ""))
            ctx["sops"].update(r["sop_id"] for r in out["results"])
            return out
        return {"error": f"Unknown tool {name}"}

    # ---------------------------------------------------------------- loop
    def _chat(self, messages, result: AgentResult, tools=True):
        kwargs = {"model": self.model, "messages": messages, "temperature": 0}
        if tools:
            kwargs["tools"] = TOOLS
        resp = self.client.chat.completions.create(**kwargs)
        if getattr(resp, "usage", None):
            result.prompt_tokens += resp.usage.prompt_tokens or 0
            result.completion_tokens += resp.usage.completion_tokens or 0
        return resp.choices[0].message

    def invalid_citations(self, answer: str, ctx: dict) -> list[str]:
        bad = []
        for ref in CITATION_RE.findall(answer):
            ok = ref in ctx["sops"] if ref.startswith("SOP-") else ref in ctx["tables"]
            if not ok:
                bad.append(ref)
        return sorted(set(bad))

    @_trace(span_type="AGENT")
    def run(self, question: str) -> AgentResult:
        start = time.perf_counter()
        result = AgentResult(question=question, answer="", status="ok", model=self.model)
        ctx = {"tables": set(), "sops": set()}
        messages = [{"role": "system", "content": SYSTEM_PROMPT}, {"role": "user", "content": question}]

        for _ in range(self.max_steps):
            msg = self._chat(messages, result)
            calls = getattr(msg, "tool_calls", None) or []
            if not calls:
                result.answer = (msg.content or "").strip()
                break
            messages.append({"role": "assistant", "content": msg.content or "", "tool_calls": [
                {"id": c.id, "type": "function", "function": {"name": c.function.name, "arguments": c.function.arguments}}
                for c in calls]})
            for c in calls:
                try:
                    args = json.loads(c.function.arguments or "{}")
                except json.JSONDecodeError:
                    args = {}
                out = self._call_tool(c.function.name, args, ctx)
                result.steps.append({"tool": c.function.name, "args": args,
                                     "error": out.get("error"), "sql": out.get("sql")})
                messages.append({"role": "tool", "tool_call_id": c.id, "content": json.dumps(out, default=str)[:12000]})
        else:
            result.status = "step_limit"
            result.answer = "Stopped: step limit reached before an answer was produced."

        if result.answer == "OUT_OF_SCOPE":
            result.status = "out_of_scope"
        elif result.status == "ok":
            bad = self.invalid_citations(result.answer, ctx)
            if bad:  # one repair attempt
                messages.append({"role": "assistant", "content": result.answer})
                messages.append({"role": "user", "content": (
                    f"These citations were not retrieved or queried in this session: {', '.join(bad)}. "
                    "Rewrite the answer using only sources you actually retrieved or queried. Do not call tools.")})
                result.answer = (self._chat(messages, result, tools=False).content or "").strip()
                bad = self.invalid_citations(result.answer, ctx)
            if bad:
                result.status, result.invalid_citations = "needs_review", bad

        result.latency_s = round(time.perf_counter() - start, 2)
        return result
