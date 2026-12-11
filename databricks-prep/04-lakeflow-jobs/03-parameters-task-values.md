---
tags: [databricks, notes, lakeflow-jobs]
---

# Parameters, task values and dynamic references

## Parameters, task values and dynamic references

Three config categories, all configurable at **job and task** level: **Parameters & Dynamic Value References**, **Notification Alerts**, **Retries**.

### Parameters

| Type | Scope | Behavior |
|------|-------|----------|
| **Task parameters** | per task | key-value; enable conditional execution, looping, context passing |
| **Job parameters** | whole job | push down to **all tasks**; **override task params with same key**; overridable at runtime |

> [!warning] Precedence
> Same key in a job parameter and a task parameter → **the job parameter wins**.

- Set in UI: job **Parameters** section / task config.
- Access in notebook: `dbutils.widgets.get("name")` (retrieval varies by task type).

### Task Values (runtime communication between tasks)

```python
# producer task
dbutils.jobs.taskValues.set(key="catalog_name", value="dbacademy")
# consumer (downstream) task
dbutils.jobs.taskValues.get(taskKey="task-name", key="catalog_name")
```
Computed **during execution** → share record counts, paths, status, decision criteria.

### Dynamic Value References — `{{ }}`

Reference runtime context in task settings and conditions:

| Reference | Value |
|-----------|-------|
| `{{job.start_time.day}}` | day of the run start |
| `{{job.run_id}}` | run ID |
| `{{job.parameters.environment}}` | job parameter `environment` |
| `{{task.name}}` | current task name |
| `{{task.retry_count}}` | retry count of current task |
| `{{tasks.<task_key>.values.<key>}}` | task value set by an upstream task |
| `{{input}}` | current item inside a For Each nested task |

**Task value reference** = `tasks` (plural) + task key + `values` + key, e.g. `{{tasks.check_rows.values.row_count}}`.
