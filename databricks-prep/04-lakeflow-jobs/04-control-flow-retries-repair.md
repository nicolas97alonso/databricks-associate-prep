---
tags: [databricks, notes, lakeflow-jobs]
---

# Control flow, retries and repair

## Conditional and iterative tasks

Three patterns make workflows dynamic: **Run-if dependencies**, **If/Else**, **For Each**.

### Run-if Conditional Task Dependencies

Control execution by **upstream outcomes**. Conditions: **All succeeded** (default), **At least one succeeded**, **None failed**, **All done** (runs once every upstream task has finished, whatever the outcome), **At least one failed**, **All failed**.
- *At least one succeeded* example: Task-4 depends on Task-2 & Task-3 → runs even if Task-3 fails (as long as Task-2 succeeds). Prevents cascade failures.
- Visualized in the DAG with different line styles/colors.

### If/Else Task

Adds **boolean conditional logic** → branch on data quality checks, record counts, env params.
- Operators: `== != > >= < <=`.
- Runs only when **"none of dependency failed and at least one task executed."**
- Each branch (true / false) can hold multiple tasks.
- Typical condition on an upstream task value:

```text
{{tasks.check_rows.values.row_count}}  >  0
```

### For Each Task

Loops over an **input array**, running the same **nested task** per item, passed as `{{input}}`.
- Two components: **For Each container** (manages loop/concurrency) + **nested task** (the actual work, any task type).
- **Configurable parallel concurrency.**
- **Downstream dependencies attach to the For Each container**, not the nested task.
- Use cases: per-region, per-date-range, per-segment, multi-file processing.

---

## Retries and notifications

### Retry policy

Determines **when and how many times** failed runs retry. Configure at job/task level; consider failure type (transient vs data), resource impact, downstream deps, SLA.

### Notifications

- **Job-level** (Job Details pane) + **Task-level**; fire on **begin / complete / fail**.
- Destinations: **Email, Teams, PagerDuty, Slack, Webhook** (webhook = custom 3rd-party integration).
- Advanced: **late jobs** (duration threshold/timeout), **streaming backlog** alerts.

---

## Repair and rerun

- Re-run failed work (and **override parameters**) instead of the whole job → cuts recovery time/cost (can be 80–90% faster in big pipelines).
- **Scope:** repairing a failed task automatically selects **the failed task AND all its dependent downstream tasks** (not the whole DAG, not just the single task).
- Flow: open failed run → click failed task → **Repair run** → fix/override → rerun.
- Provides audit trail, success validation, learning data.

> [!warning] **Fixing a task ≠ fixing the job.** A repair-run param fix is for that run; you must still **edit the job definition** to make it permanent.
