---
tags: [databricks, notes, troubleshooting]
---

# Monitoring jobs and pipelines

## Monitoring jobs and pipelines

### Jobs UI: run history and pipeline health

- **Job runs** page / a job's **Runs** tab = run history: start time, **duration**, **status** per run and per task. Compare a run's duration with earlier runs (the historical baseline) to spot a job that is getting slower.
- **Matrix view** (UI, UNVERIFIED name): one column per run, one row per task, coloured by status → shows which task fails or slows down, and how often (**failure rate**).
- Click a run → the **DAG** of its tasks with each task's status and duration; click a task → its output, logs and error.
- Common run statuses: **Pending/Queued, Running, Succeeded, Failed, Timed out, Canceled, Skipped**; a task whose upstream failed is not run (**Upstream failed**, UNVERIFIED label).
- **Timed out** = the run exceeded the task's **run-duration threshold (timeout)**. If the task legitimately needs longer, raise that threshold with headroom. Not cluster auto-termination (that only stops an idle cluster), not max concurrent runs, not the dependency condition.
- A failed run is fixed with **Repair run** (reruns the failed task and its downstream tasks): see [[04-lakeflow-jobs/04-control-flow-retries-repair#Repair and rerun|Repair and rerun]].

### System tables (`system.lakeflow`)

Built-in, **read-only** catalog that logs all job activity in the region. Query it for trends across many jobs.

| Table | Description |
|-------|-------------|
| `jobs` | job basic info |
| `job_tasks` | task definitions |
| `job_run_timeline` | each job run over time |
| `job_task_run_timeline` | each task run over time |
| `pipelines` | pipelines basic info |

- Timeline tables slice long runs **hourly** via `period_start_time` / `period_end_time` → duration, concurrency, SLA analytics.

### Pipeline event log

Captures:
- **Audit logs**: who did what, when.
- **Data quality checks**: expectation pass/fail counts.
- **Pipeline progress**: status, row counts, stages, start/end.
- **Data lineage**: source → bronze → silver → gold.

Where it lives:
- **Default:** a **hidden UC table** in the pipeline's **default catalog and schema**.
- **Recommended:** **Publish to metastore** (pipeline advanced settings) → choose catalog, schema, table name → query it like any UC table:

```sql
SELECT * FROM <catalog>.<schema>.<event_log_table_name>
```
