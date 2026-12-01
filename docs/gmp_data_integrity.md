# GMP data integrity: how this project applies ALCOA+

This is a portfolio project, not a validated GxP system. It is designed so that the controls a regulated manufacturer expects are visible in the architecture.

| ALCOA+ principle | Meaning | How it is implemented here |
|---|---|---|
| **Attributable** | who/what created or changed the data | `_source_file` and `_ingested_at` on every bronze row; Unity Catalog lineage from file to gold table; `agent_run_log.user`; Git author on every code change |
| **Legible** | readable and understandable for its whole life | typed, documented tables (table comments); data dictionary in `TABLE_DOCS`; plain-language SOP-based summaries |
| **Contemporaneous** | recorded when it happened | ingestion timestamp captured at load; `dq_monitor_log.checked_at`; agent runs logged at execution time |
| **Original** | the first record is preserved | bronze keeps the raw delivered rows unchanged; source files stay in the volume |
| **Accurate** | correct and validated | four DLT expectations; quarantine instead of silent fixes; SPC limits from passing runs only; 30 automated tests; agent numbers must come from executed queries and citations are validated |
| **Complete** | nothing lost | rejected rows kept in `silver_quarantine` with reasons; Auto Loader exactly-once file tracking; missing sensor values counted, not imputed in records |
| **Consistent** | same result every time, in order | one shared transformation module used by pipeline and tests; deterministic pipeline; dedupe on `run_id` |
| **Enduring** | lasts for the retention period | Delta Lake tables in Unity Catalog; `DESCRIBE HISTORY` keeps every version |
| **Available** | can be retrieved for review or audit | Delta time travel (`SELECT … VERSION AS OF n`); MLflow traces; logs queryable in SQL and Power BI |

## Change control

1. Change made on a branch → pull request with description.
2. CI runs lint and tests; a reviewer approves (enable branch protection on `main` to require this).
3. Merge triggers `databricks bundle deploy -t prod`. The deployed state always matches a reviewed commit.
4. Changes to control limits, quality rules or SOPs follow the same route, so every change has an owner, a reason and a record.

## AI-specific controls

* The agent has read-only access to a fixed list of gold tables, enforced by a SQL parser, not by the prompt.
* Every answer is logged with the question, SQL run, sources retrieved, model, tokens and timestamp.
* Citations are checked against what was actually retrieved in that run; failures are flagged `needs_review`.
* Output is a draft. SOP-QA-001 §6 (fictional) states that no deviation may be closed by an automated system.
