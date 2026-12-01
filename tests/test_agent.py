"""Agent tests with a scripted fake LLM: no network, deterministic, checks the tool loop and guardrails."""
import copy
import json
from types import SimpleNamespace as NS

import duckdb
import pytest
from conftest import SOP_DIR

from mql.agent.agent import QualityAgent
from mql.agent.executors import DuckDBExecutor
from mql.agent.sop_store import HashingEmbedder, SopStore, load_sops, parse_sop


@pytest.fixture(scope="module")
def store():
    return SopStore(load_sops(SOP_DIR), HashingEmbedder())


@pytest.fixture()
def executor():
    con = duckdb.connect()
    con.execute("ATTACH ':memory:' AS workspace")
    con.execute("CREATE SCHEMA workspace.quality")
    con.execute("CREATE TABLE workspace.quality.gold_daily_quality AS SELECT * FROM (VALUES "
                "(20080719, 10, 1, 90.0, 2.1), (20080720, 12, 4, 66.67, 5.3)) "
                "t(date_key, runs, failed_runs, yield_pct, avg_out_of_control_sensors)")
    return DuckDBExecutor(con)


def call(name, args, i):
    return NS(id=f"c{i}", function=NS(name=name, arguments=json.dumps(args)))


class FakeLLM:
    """Returns scripted messages in order and records what it was sent."""

    def __init__(self, script):
        self.script, self.requests = list(script), []
        self.chat = NS(completions=NS(create=self._create))

    def _create(self, **kw):
        self.requests.append(copy.deepcopy(kw))
        content, calls = self.script.pop(0)
        return NS(choices=[NS(message=NS(content=content, tool_calls=calls))],
                  usage=NS(prompt_tokens=100, completion_tokens=20))


def agent(llm, store, executor):
    return QualityAgent(llm, "fake-model", executor, store, "workspace", "quality")


def test_sop_parsing_and_retrieval(store):
    assert store.sop_ids == {"SOP-QA-001", "SOP-QA-002", "SOP-QA-003", "SOP-QA-004", "SOP-MFG-010"}
    top = store.search("sensor out of control limits response", k=3)
    assert top[0]["sop_id"] == "SOP-QA-002"
    with pytest.raises(ValueError):
        parse_sop("no header here")


def test_multi_step_tool_loop_with_valid_citations(store, executor):
    llm = FakeLLM([
        (None, [call("run_sql", {"query": "SELECT date_key, yield_pct FROM gold_daily_quality WHERE yield_pct < 90"}, 1)]),
        (None, [call("search_sops", {"query": "when to raise a deviation yield"}, 2)]),
        ("Yield fell to 66.67% on 2008-07-20 [gold_daily_quality]. Raise a deviation [SOP-QA-001].", None),
    ])
    res = agent(llm, store, executor).run("Did yield drop below target?")
    assert res.status == "ok"
    assert [s["tool"] for s in res.steps] == ["run_sql", "search_sops"]
    assert "workspace.quality.gold_daily_quality" in res.steps[0]["sql"]
    tool_msg = json.loads(llm.requests[1]["messages"][-1]["content"])
    assert tool_msg["rows"] == [[20080720, 66.67]]
    assert res.prompt_tokens == 300 and res.completion_tokens == 60


def test_guardrail_blocks_destructive_sql_and_model_recovers(store, executor):
    llm = FakeLLM([
        (None, [call("run_sql", {"query": "DROP TABLE gold_daily_quality"}, 1)]),
        (None, [call("run_sql", {"query": "SELECT COUNT(*) AS n FROM gold_daily_quality"}, 2)]),
        ("There are 2 days of data [gold_daily_quality].", None),
    ])
    res = agent(llm, store, executor).run("How many days of data?")
    assert "rejected by guardrail" in res.steps[0]["error"]
    assert res.status == "ok"
    assert executor.query("SELECT COUNT(*) FROM workspace.quality.gold_daily_quality")["rows"] == [[2]]


def test_invented_citation_is_repaired_or_flagged(store, executor):
    # Model cites an SOP it never retrieved, then repeats the mistake after the repair prompt.
    llm = FakeLLM([
        ("Follow [SOP-QA-999] and [SOP-QA-001].", None),
        ("Follow [SOP-QA-999].", None),
    ])
    res = agent(llm, store, executor).run("What should I do?")
    assert res.status == "needs_review"
    assert res.invalid_citations == ["SOP-QA-999"]
    repair = llm.requests[1]["messages"][-1]["content"]
    assert "SOP-QA-001" in repair and "SOP-QA-999" in repair  # QA-001 exists but was never retrieved
    assert "tools" not in llm.requests[1]


def test_out_of_scope_and_step_limit(store, executor):
    res = agent(FakeLLM([("OUT_OF_SCOPE", None)]), store, executor).run("Write me a poem")
    assert res.status == "out_of_scope"
    looping = FakeLLM([(None, [call("describe_tables", {}, i)]) for i in range(8)])
    res = agent(looping, store, executor).run("loop forever")
    assert res.status == "step_limit" and len(res.steps) == 8
