# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Build the SOP index (RAG)
# MAGIC Splits the SOPs into section chunks, embeds them and stores chunks + embeddings in a Delta table
# MAGIC (`sop_chunks`), so the knowledge base is versioned and auditable. The agent loads it into Chroma at start-up.

# COMMAND ----------

# MAGIC %pip install -q chromadb openai sqlglot "databricks-sdk[openai]"
# MAGIC %restart_python

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath(".."))
from databricks.sdk import WorkspaceClient

from mql.agent.sop_store import HashingEmbedder, OpenAICompatibleEmbedder, load_sops

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "quality")
dbutils.widgets.text("embedding_endpoint", "databricks-gte-large-en")  # empty = offline hashing embedder
c, s = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
endpoint = dbutils.widgets.get("embedding_endpoint").strip()

# OpenAI-compatible client for this workspace's model serving endpoints (auth handled by the SDK)
client = WorkspaceClient().serving_endpoints.get_open_ai_client()
embedder = OpenAICompatibleEmbedder(client, endpoint) if endpoint else HashingEmbedder()

chunks = load_sops(os.path.abspath("../sops"))
vectors = embedder([f"{ch.sop_id} {ch.title}. {ch.section}. {ch.text}" for ch in chunks])
print(f"{len(chunks)} chunks from {len({ch.sop_id for ch in chunks})} SOPs, embedding size {len(vectors[0])}")

rows = [{**ch.__dict__, "embedding": v, "embedding_model": endpoint or "hashing"} for ch, v in zip(chunks, vectors, strict=True)]
spark.createDataFrame(rows).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{c}.{s}.sop_chunks")
display(spark.table(f"{c}.{s}.sop_chunks").drop("embedding"))
