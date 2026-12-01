# Setup guide (do these in order)

Time: about 1–2 days of hands-on work spread over a week. Tick each box as you go.

## 0. Before you start: read the code

You must be able to explain every part in an interview. Read in this order and make sure you can answer the question next to each:

- [ ] `src/mql/transforms.py`: why are quality rules a dict? Why `try_to_timestamp`? How are SPC limits calculated, and why from passing runs only?
- [ ] `src/pipelines/quality_pipeline.py`: what is the difference between a streaming table and a materialized view? What does `expect_all_or_drop` do?
- [ ] `src/mql/agent/agent.py`: walk through one loop iteration. What happens when the model cites an SOP it never retrieved?
- [ ] `src/mql/agent/sql_guard.py`: why parse SQL instead of checking it with a regex or the prompt?
- [ ] `tests/`: run `pytest -q` locally and read one test file of each kind.

## 1. Accounts and tools

- [ ] **Databricks Free Edition**: sign up at databricks.com (search "Databricks Free Edition"). The default catalog is `workspace`.
- [ ] **GitHub** repo named exactly `manufacturing-quality-lakehouse` (public).
- [ ] On your laptop: Python 3.11+, Java 17 (for local tests), Git, and the **Databricks CLI** (`brew install databricks/tap/databricks` on Mac, or `winget install Databricks.DatabricksCLI` on Windows).
- [ ] **Power BI Desktop** (Windows; free from the Microsoft Store).
- [ ] Download **SECOM** from https://archive.ics.uci.edu/dataset/179/secom and unzip it. You need `secom.data` and `secom_labels.data`.

> **About "Azure Databricks" on your CV:** Free Edition is not Azure-hosted. Either create an Azure free account and use an Azure Databricks 14-day trial workspace for this project (everything here works the same), or change the CV wording to "Databricks".

## 2. Push the code

```bash
cd manufacturing-quality-lakehouse
git init && git add . && git commit -m "Initial commit: lakehouse pipeline, agent, tests, CI"
git branch -M main
git remote add origin https://github.com/vinayappajigowda/manufacturing-quality-lakehouse.git
git push -u origin main
```

The **test** job in GitHub Actions should go green. Deploy jobs are skipped until step 7.

## 3. Deploy to Databricks

```bash
databricks auth login --host https://<your-workspace-url>
databricks bundle validate
databricks bundle deploy -t dev
```

In the workspace you will now see the pipeline `[dev …] mql_quality_pipeline`, the job `[dev …] mql_daily_job`, and the notebooks under *Workspace → Users → you → .bundle*.

## 4. Load data and run the pipeline

1. [ ] Open `00_setup` and **Run all**.
2. [ ] Upload `secom.data` and `secom_labels.data` to *Catalog → workspace → quality → Volumes → raw → source*.
3. [ ] Run `01_prepare_landing`. It should report 1,567 runs, 104 failed, 590 sensors, and about 14 weekly files (July–October 2008).
4. [ ] Run `02_release_batches` with `batches = 4`.
5. [ ] Open the pipeline and click **Start**. Look at the graph and the **Data quality** tab for each table.
6. [ ] Run `02` again with `batches = 100`, start the pipeline again, and see that only new files are processed (incremental).
7. [ ] Run `03_check_quality`. Then test the alert: set `max_quarantine_pct` to `0` and run it again. It should fail. Set it back to `5`.
8. [ ] Run `04_performance_tuning` and write down files and query times before and after.
9. [ ] Run `05_sensor_analysis` and write down the summary (sensors tested, significant, ROC AUC, top 5 sensors).

## 5. AI agent

1. [ ] In the sidebar, open **Serving** and note which pay-per-token endpoints exist (e.g. a Llama 3.3 70B or Claude endpoint, and `databricks-gte-large-en` for embeddings). Free Edition limits how many you can use at once.
2. [ ] Run `06_build_sop_index`. If the embedding endpoint is unavailable, clear the widget to use the offline embedder and note that in the README.
3. [ ] Run `07_run_agent` with the chat endpoint name in `llm_endpoint`. Read every answer critically: are the numbers right? Check one against your own SQL.
4. [ ] Open *Experiments → mql-quality-agent → Traces* to see each LLM and tool step.
5. [ ] Add 5–10 of your own questions, then use the evaluation summary cell for the README numbers.

## 6. Power BI

Follow `powerbi/README.md`. Save the `.pbix` to `powerbi/` and screenshots to `docs/img/`.

## 7. CI/CD deploy

1. [ ] Databricks: *Settings → Developer → Access tokens → Generate* (90 days).
2. [ ] GitHub repo → *Settings → Secrets and variables → Actions*: add secrets `DATABRICKS_HOST` (workspace URL) and `DATABRICKS_TOKEN`, and a variable `DATABRICKS_ENABLED` = `true`.
3. [ ] *Settings → Branches*: protect `main` (require a pull request and passing checks).
4. [ ] Make a small change on a branch, such as a comment, open a PR, merge it, and watch it deploy `-t prod`.
5. [ ] In the workspace, open the prod job, unpause the schedule if you want it to run daily, and confirm the alert email address.

## 8. Finish

- [ ] Fill every "_fill in_" in `README.md` with your real numbers and add the Power BI screenshots.
- [ ] Pin the repo on GitHub and add it to LinkedIn and your portfolio.
- [ ] Take the free **Databricks Lakehouse Fundamentals** accreditation.
- [ ] Update the CV project bullets with your real numbers.

## Interview talking points

* **Why medallion?** Bronze keeps the original (audit, reprocessing), silver is the validated single source of truth, gold is shaped for its consumers (BI, the agent).
* **Why quarantine instead of drop?** In GMP, data cannot silently disappear. Every rejected row is kept with its reason and can be reviewed.
* **Why a SQL parser guardrail?** A prompt is a request; a parser is a control. The LLM physically cannot run DDL or reach other tables.
* **What broke?** ANSI-mode `to_timestamp` failing the whole pipeline on one bad row, found by a unit test and fixed with `try_to_timestamp` plus quarantine. Add your own examples from the Databricks run.
* **What would you do next?** Databricks Vector Search instead of in-memory Chroma, a labelled evaluation set for the agent, Lakehouse Monitoring for drift, and serving the agent as a Databricks App for engineers.
