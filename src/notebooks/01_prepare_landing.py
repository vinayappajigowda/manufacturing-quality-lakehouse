# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Prepare landing batches
# MAGIC Converts the raw SECOM files into weekly CSV batches in `raw/staging/`.
# MAGIC Notebook 02 releases them into `raw/landing/` a few at a time to simulate data arriving from the plant.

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

from mql.landing import read_secom, write_batches

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "quality")
base = f"/Volumes/{dbutils.widgets.get('catalog')}/{dbutils.widgets.get('schema')}/raw"

with open(f"{base}/source/secom.data") as f:
    data_text = f.read()
with open(f"{base}/source/secom_labels.data") as f:
    labels_text = f.read()

df = read_secom(data_text, labels_text)
print(f"{len(df):,} runs, {df['pass_fail'].eq(1).sum()} failed, {df.shape[1] - 3} sensors")

# COMMAND ----------

names = write_batches(df, f"{base}/staging")
print(f"Wrote {len(names)} weekly batch files to staging: {names[0]} ... {names[-1]}")
