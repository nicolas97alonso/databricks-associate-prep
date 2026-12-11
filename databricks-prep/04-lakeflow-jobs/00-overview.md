---
tags: [databricks, overview, lakeflow-jobs]
---

# §4 Lakeflow Jobs

> [!summary] TL;DR
> **16% of the exam (≈ 7 of 45 questions).** Building and running jobs: task types and dependencies (the DAG), which trigger to use, passing values between tasks, and control flow (run-if, if/else, for each, retries, repair).

## [[04-lakeflow-jobs/01-jobs-tasks-dag|Jobs, tasks and the DAG]]
- **Job** = the container. **Task** = one unit of work. A job has one or more tasks, and their dependencies form the **DAG**.
- Workload patterns: **sequence**, **funnel**, **fan-out (star)**. Not batch / streaming / hybrid.
- A dashboard task needs a **published** dashboard on a **SQL warehouse**. A SQL file task needs the file saved in the workspace.
- Production: job or serverless compute, modular **Run Job** tasks, a **service principal** as owner, code from Git, at most 1000 tasks per job.

## [[04-lakeflow-jobs/02-triggers|Triggers]]
- Trigger types: scheduled (cron), file arrival, table update, continuous, manual.
- Fixed cadence → **time-based** (scheduled). React to new data → **data-driven** (file arrival, table update).
- Table update trigger: up to **10** UC tables, fires when **any** or **all** are updated. Advanced: min time between triggers, wait after last change.

## [[04-lakeflow-jobs/03-parameters-task-values|Parameters, task values and dynamic references]]
- Same key in a job parameter and a task parameter → **the job parameter wins**.
- Task values: `dbutils.jobs.taskValues.set(key, value)` in one task, `.get(taskKey, key)` in a later one. Reference: `{{tasks.<task_key>.values.<key>}}`.
- Other references: `{{job.run_id}}`, `{{job.start_time.day}}`, `{{job.parameters.<name>}}`, `{{task.name}}`.

## [[04-lakeflow-jobs/04-control-flow-retries-repair|Control flow, retries and repair]]
- Run-if conditions: all succeeded (default) · at least one succeeded · none failed · all done · at least one failed · all failed.
- **If/else** = boolean branch with `== != > >= < <=`, e.g. `{{tasks.check_rows.values.row_count}} > 0`.
- **For each** = runs a nested task once per array item (`{{input}}`). Downstream tasks depend on the **For each container**.
- **Repair run** reruns the failed task and its downstream tasks. A fix made in a repair run doesn't change the job definition.
- Retries per task or job. Notifications on start, success, failure to email, Slack, Teams, PagerDuty, webhook.
