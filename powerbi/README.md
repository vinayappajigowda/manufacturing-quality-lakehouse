# Power BI report: Manufacturing Quality

Power BI Desktop is free but **Windows only**. On a Mac, use a Windows VM, or build the same pages as a Databricks AI/BI dashboard and say so in the README.

## 1. Connect

1. In Databricks: **SQL Warehouses → your warehouse → Connection details**. Copy **Server hostname** and **HTTP path**.
2. In Databricks: **Settings → Developer → Access tokens → Generate** (expiry 30 days). Keep it out of the repo.
3. Power BI Desktop → **Get data → Azure Databricks** (this connector works with any Databricks cloud) → paste hostname and HTTP path → **Import** mode → sign in with *Personal Access Token*.
4. Select from `workspace.quality`:
   `gold_fact_production_run`, `gold_fact_sensor_reading`, `gold_dim_sensor`, `gold_dim_date`, `gold_daily_quality`, `gold_sensor_failure_ranking`, `dq_monitor_log`.

## 2. Model (star schema)

In **Model view**, create these relationships (single direction, many-to-one):

| From (many) | To (one) |
|---|---|
| gold_fact_production_run[date_key] | gold_dim_date[date_key] |
| gold_fact_sensor_reading[date_key] | gold_dim_date[date_key] |
| gold_fact_sensor_reading[sensor_id] | gold_dim_sensor[sensor_id] |
| gold_fact_sensor_reading[run_id] | gold_fact_production_run[run_id] |
| gold_sensor_failure_ranking[sensor_id] | gold_dim_sensor[sensor_id] (one-to-one) |
| gold_daily_quality[date_key] | gold_dim_date[date_key] (one-to-one) |

Mark `gold_dim_date` as the date table (Table tools → Mark as date table → `date`). Hide `date_key` and `run_id` columns in the report view. This is the reusable **semantic model**: publish it once and build other reports on it.

## 3. Measures (create a `_Measures` table: Home → Enter data → empty table)

```DAX
Runs = COUNTROWS ( gold_fact_production_run )
Failed Runs = CALCULATE ( [Runs], gold_fact_production_run[is_fail] = TRUE () )
Yield % = DIVIDE ( [Runs] - [Failed Runs], [Runs] )
Failure Rate % = DIVIDE ( [Failed Runs], [Runs] )
Yield Target = 0.90
Below Target = IF ( [Yield %] < [Yield Target], 1, 0 )

Readings = COUNTROWS ( gold_fact_sensor_reading )
OOC Readings = CALCULATE ( [Readings], gold_fact_sensor_reading[is_out_of_control] = TRUE () )
OOC Rate % = DIVIDE ( [OOC Readings], [Readings] )
OOC on Failed Runs = CALCULATE ( [OOC Readings], gold_fact_production_run[is_fail] = TRUE () )

Avg Value = AVERAGE ( gold_fact_sensor_reading[value] )
UCL = MAX ( gold_dim_sensor[ucl] )
LCL = MAX ( gold_dim_sensor[lcl] )
Center Line = MAX ( gold_dim_sensor[mean] )

Yield % 7-day = 
VAR d = MAX ( gold_dim_date[date] )
RETURN CALCULATE ( [Yield %], DATESINPERIOD ( gold_dim_date[date], d, -7, DAY ) )

Quarantine % (latest) = 
VAR t = MAX ( dq_monitor_log[checked_at] )
RETURN CALCULATE ( MAX ( dq_monitor_log[quarantine_pct] ), dq_monitor_log[checked_at] = t )
```

Format the `%` measures as percentage with 1 decimal.

## 4. Pages

1. **Overview**: cards for Runs, Failed Runs, Yield %, OOC Rate %. Line chart: x = `gold_dim_date[date]`, y = Yield % and Yield % 7-day, plus a constant line at 90% (Analytics pane). Slicer on year/month.
2. **SPC control chart**: slicer on `gold_dim_sensor[sensor_id]` (single select, default `sensor_059` or your top-ranked sensor). Line chart: x = `gold_fact_production_run[run_ts]`, y = Avg Value, UCL, LCL, Center Line. Conditional formatting: markers red when the reading is out of control.
3. **Root cause**: bar chart of `gold_sensor_failure_ranking` (sensor_id by perm_importance, sorted by position), table with cohens_d, q_value. Scatter: OOC on Failed Runs vs OOC Readings by sensor.
4. **Data quality**: line of `dq_monitor_log[quarantine_pct]` over `checked_at`, card for Quarantine % (latest), table of checks.

Save as `powerbi/manufacturing_quality.pbix`, export each page as PNG into `docs/img/`, and reference them in the main README.
