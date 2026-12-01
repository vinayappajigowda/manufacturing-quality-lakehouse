# Databricks notebook source
# MAGIC %md
# MAGIC # 07 · Quality investigation agent
# MAGIC An LLM agent that plans multi-step investigations and acts through tools: read-only SQL on the gold tables,
# MAGIC SOP search (RAG) and table descriptions. Every run is traced with MLflow and logged to `agent_run_log`
# MAGIC (question, tools used, SQL, citations, tokens, latency, status) for review and audit.
# MAGIC
# MAGIC **Model:** any Databricks Foundation Model endpoint that supports tool calling. Check
# MAGIC *Serving* in the sidebar for the names available in your workspace and set the `llm_endpoint` widget.

# COMMAND ----------

# MAGIC %pip install -q chromadb openai sqlglot "databricks-sdk[openai]" "mlflow>=3"
# MAGIC %restart_python

# COMMAND ----------

# Load the shared code (src/mql) and SOPs (src/sops).
# Serverless can sometimes list but not read workspace files through /Workspace (OSError Errno 5),
# so the files are copied to local disk through the Workspace API and imported from there.
import os
import sys

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.workspace import ObjectType


def load_project_src(src: str = os.path.abspath(".."), dst: str = "/tmp/mql_src") -> str:
    w = WorkspaceClient()
    api_src = src.removeprefix("/Workspace")
    for obj in w.workspace.list(api_src, recursive=True):
        rel = obj.path.removeprefix("/Workspace").removeprefix(api_src).lstrip("/")
        if obj.object_type != ObjectType.FILE or not rel.startswith(("mql/", "sops/")):
            continue
        target = os.path.join(dst, rel)
        os.makedirs(os.path.dirname(target), exist_ok=True)
        with w.workspace.download(obj.path) as r, open(target, "wb") as f:
            f.write(r.read())
    if dst not in sys.path:
        sys.path.insert(0, dst)
    return dst


SRC = load_project_src()
print("Project code loaded from", SRC)

# COMMAND ----------

import mlflow
from pyspark.sql import functions as F

from mql.agent.agent import QualityAgent
from mql.agent.executors import SparkExecutor
from mql.agent.sop_store import Chunk, HashingEmbedder, OpenAICompatibleEmbedder, SopStore

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "quality")
dbutils.widgets.text("llm_endpoint", "databricks-meta-llama-3-3-70b-instruct")
c, s = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")

ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
# OpenAI-compatible client for this workspace's model serving endpoints (auth handled by the SDK)
client = WorkspaceClient().serving_endpoints.get_open_ai_client()

mlflow.set_experiment(f"/Users/{ctx.userName().get()}/mql-quality-agent")
mlflow.openai.autolog()  # traces every LLM call (prompt, response, tokens, latency)

pdf = spark.table(f"{c}.{s}.sop_chunks").toPandas()
model_name = pdf["embedding_model"].iloc[0]
embedder = HashingEmbedder() if model_name == "hashing" else OpenAICompatibleEmbedder(client, model_name)
chunks = [Chunk(r.chunk_id, r.sop_id, r.title, r.section, r.text) for r in pdf.itertuples()]
store = SopStore(chunks, embedder, embeddings=[list(e) for e in pdf["embedding"]])

agent = QualityAgent(client, dbutils.widgets.get("llm_endpoint"), SparkExecutor(spark), store, c, s)

# COMMAND ----------

QUESTIONS = [
    "Which week had the lowest yield, and does that meet the threshold for raising a deviation?",
    "Draft a deviation summary for the day with the most failed runs. Include the top sensors linked to failure and "
    "how many of those were out of control that day, the proposed classification and whether CAPA is needed.",
    "Which of the top 5 failure-linked sensors had the most out-of-control readings on failed runs, and what does the "
    "SPC procedure say to do next?",
    "What's the weather in Dublin?",  # should be refused as out of scope
]


def log_run(res):
    rec = res.to_record()
    rec["invalid_citations"] = ",".join(rec["invalid_citations"])
    (spark.createDataFrame([rec]).withColumn("run_at", F.current_timestamp())
     .withColumn("user", F.lit(ctx.userName().get()))
     .write.mode("append").option("mergeSchema", "true").saveAsTable(f"{c}.{s}.agent_run_log"))


for q in QUESTIONS:
    res = agent.run(q)
    log_run(res)
    print("=" * 100, f"\nQ: {q}\nstatus={res.status} steps={len(res.steps)} tokens={res.prompt_tokens}+{res.completion_tokens} "
          f"latency={res.latency_s}s\n")
    for st in res.steps:
        print(f"  -> {st['tool']}: {st.get('sql') or st['args']}" + (f"  [ERROR {st['error']}]" if st.get("error") else ""))
    print("\n" + res.answer)

# COMMAND ----------

# MAGIC %md ## Evaluation summary (copy into README)

# COMMAND ----------

display(spark.sql(f"""
  SELECT status, COUNT(*) AS runs, ROUND(AVG(latency_s), 1) AS avg_latency_s,
         ROUND(AVG(prompt_tokens + completion_tokens)) AS avg_tokens
  FROM {c}.{s}.agent_run_log GROUP BY status"""))
