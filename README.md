# Manufacturing Quality Lakehouse and AI Agent

An end-to-end data and AI solution for a semiconductor production line, built on **Databricks**:
batch and streaming ingestion into a **medallion lakehouse on Delta Lake** with **Lakeflow Declarative Pipelines (Delta Live Tables)**,
data quality expectations with quarantine and alerting, a gold **star schema** for **Power BI**, statistical root-cause analysis,
and an **LLM agent with tool calling** that investigates quality problems and drafts deviation summaries grounded in SOPs.
Deployed with **Databricks Asset Bundles** and **GitHub Actions CI/CD**, with GMP-style data integrity controls (ALCOA+).

> Data: [UCI SECOM](https://archive.ics.uci.edu/dataset/179/secom) – 1,567 production runs, 590 anonymised process sensors,
> pass/fail outcome from final test. SOPs in `src/sops/` are fictional, written for this project.

## Architecture

```mermaid
flowchart LR
    A[SECOM files] -->|01 prepare| B[staging/ weekly CSV batches]
    B -->|02 release, simulates plant feed| C[landing/ volume]
    C -->|Auto Loader| D[(bronze_runs)]
    D --> E{DLT expectations}
    E -->|pass| F[(silver_runs)]
    E -->|fail| Q[(silver_quarantine)]
    F --> G[(silver_sensor_readings)]
    G --> H[(gold star schema<br/>fact_production_run · fact_sensor_reading<br/>dim_sensor · dim_date · daily_quality)]
    H --> I[05 root-cause analysis<br/>gold_sensor_failure_ranking]
    H --> P[Power BI semantic model<br/>and dashboards]
    I --> P
    H --> AG[LLM agent<br/>tool calling]
    S[SOPs] -->|06 embed| V[(sop_chunks + Chroma)]
    V --> AG
    Q --> M[03 DQ monitor<br/>alert on breach]
    AG --> L[(agent_run_log<br/>+ MLflow traces)]
```

| Layer | Tables | What happens |
|---|---|---|
| Bronze | `bronze_runs` | Raw rows as delivered + `_source_file`, `_ingested_at` (lineage). Auto Loader, explicit schema, exactly-once per file. |
| Silver | `silver_runs`, `silver_quarantine`, `silver_sensor_readings` | Typed timestamps, failure flag, missing-sensor counts. Four expectations; failing rows are **kept in quarantine with the rule names**, never silently lost. Unpivot to long format. |
| Gold | `gold_fact_production_run`, `gold_fact_sensor_reading`, `gold_dim_sensor`, `gold_dim_date`, `gold_daily_quality`, `gold_sensor_failure_ranking` | Star schema and KPIs. SPC limits (mean ± 3σ from passing runs) per sensor; out-of-control flag per reading. Fact table liquid-clustered by `sensor_id, date_key`. |

## Data quality, monitoring and alerting

* **Expectations** (`src/mql/transforms.py: QUALITY_RULES`): valid run id, parseable timestamp, valid label, ≤ 50% missing sensors. Results appear in the pipeline UI and event log.
* **Quarantine** table records which rules each rejected row broke.
* **Monitor** (`03_check_quality`): quarantine %, data freshness and non-empty gold, logged to `dq_monitor_log`. A breach fails the job task, which sends the failure email configured in the bundle.
* A real bug found by the tests: on Spark 4 / serverless (ANSI mode) `to_timestamp` throws on a malformed value and would stop the whole pipeline. The code uses `try_to_timestamp`, so the row is quarantined instead.

## Analysis

`05_sensor_analysis` ranks sensors by their link to failure using three views: effect size (Cohen's d), Mann-Whitney U with Benjamini-Hochberg correction across ~590 tests, and permutation importance from a class-balanced random forest validated with 5-fold stratified cross-validation.

**Results:** _fill in after running: sensors tested, sensors significant at q < 0.05, cross-validated ROC AUC, top 5 sensors._

## AI agent

`src/mql/agent/` + `07_run_agent`. The agent plans a multi-step investigation and acts through three tools:

| Tool | Purpose | Guardrail |
|---|---|---|
| `describe_tables` | what gold data exists | allow-list of gold tables only |
| `run_sql` | read-only Databricks SQL | parsed with sqlglot: one statement, SELECT only, no DDL/DML or file/network/model functions, allow-listed tables rewritten to fully qualified names, row cap |
| `search_sops` | RAG over SOP sections (embeddings in Delta, Chroma search) | top-k chunks with scores |

Further guardrails: temperature 0, step limit, out-of-scope refusal, and **citation validation**: every `[SOP-…]` must have been retrieved and every `[gold_…]` table queried in that run; one automatic repair attempt, otherwise the answer is flagged `needs_review`. Every run is traced in MLflow and logged to `agent_run_log` (question, tool calls, SQL, tokens, latency, status, user) as an audit trail. Answers are drafts for human review; the agent cannot approve or close anything.

**Results:** _fill in after running: questions asked, % answered with valid citations, average latency and tokens, one example deviation summary._

## Performance tuning

`04_performance_tuning` writes a month-partitioned copy of the fact table as many small files, measures a typical query, then runs `OPTIMIZE … ZORDER BY (sensor_id)` and measures again.

**Results:** _fill in: files before → after, median query time before → after._

## CI/CD and change control

* All changes go through pull requests; GitHub Actions runs **ruff** and **30 pytest tests** (local Spark for transformations, DuckDB + a scripted fake LLM for the agent, SQL guardrail attack cases).
* Merges to `main` run `databricks bundle validate` and `databricks bundle deploy -t prod` (pipeline, job and notebooks are all code in `databricks.yml` and `resources/`).
* See [docs/gmp_data_integrity.md](docs/gmp_data_integrity.md) for how the design maps to ALCOA+.

## Power BI

Star-schema semantic model, DAX measures and four report pages (overview, SPC control chart, root cause, data quality). See [powerbi/README.md](powerbi/README.md). _Add screenshots to `docs/img/`._

## Repository layout

```
databricks.yml, resources/       Asset Bundle: pipeline + daily job (release → pipeline → DQ check → analysis)
src/mql/transforms.py            pure PySpark logic shared by the pipeline and tests
src/mql/landing.py               SECOM parsing and weekly batch files
src/mql/analysis.py              statistical root-cause analysis
src/mql/agent/                   agent loop, SQL guardrail, SOP vector store, executors
src/pipelines/quality_pipeline.py  Lakeflow Declarative Pipeline (bronze/silver/gold)
src/notebooks/00–07              setup, ingestion, monitoring, tuning, analysis, RAG index, agent
src/sops/                        fictional SOPs used for RAG
tests/                           pytest suite
powerbi/                         report build guide and .pbix
docs/                            setup guide, GMP/ALCOA+ mapping
```

## Run it

See [docs/SETUP.md](docs/SETUP.md). Locally: `pip install -r requirements-dev.txt && pytest` (needs Java 17).
