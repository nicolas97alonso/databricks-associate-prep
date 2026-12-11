---
tags: [databricks, notes, troubleshooting]
---

# Cluster startup, library and memory failures

## Cluster startup, library and memory failures

### Cluster startup failures

- Look at the compute's **Event log** tab (start, termination events and the **termination reason**) and the **driver logs** (stdout, stderr, log4j).
- Typical causes:
  - **Cloud provider**: instance type unavailable or **quota/capacity** limits.
  - **Init script** fails (non-zero exit) → the cluster does not start. Check the init script logs.
  - **Permissions / network**: missing instance profile or storage access, wrong network (VNet/VPC) setup.
  - **Cluster policy** does not allow the chosen configuration.
- Slow start (not failure) of classic job compute is cloud start-up latency; **serverless** or **pools** start faster.

### Library conflicts

- **Compute-scoped libraries** install when the cluster starts; a failed install shows as **Failed** in the compute's **Libraries** tab.
- **Notebook-scoped** `%pip install` affects only that notebook session. Run it at the top of the notebook; restart Python after it if needed:

```python
%pip install requests==2.31.0
dbutils.library.restartPython()
```
- A conflict usually means a library needs a different version of a package already in the **Databricks Runtime** (or another library). Fix: **pin versions** (e.g. a `requirements.txt`), pick a Runtime that ships compatible versions, avoid installing the same package at two scopes with different versions.
- Serverless: dependencies go in the notebook/job **environment** (UNVERIFIED for exam wording).

### Out of memory (OOM)

| Where | Sign | Typical cause | Fix |
|---|---|---|---|
| **Driver** | "The spark driver has stopped unexpectedly and is restarting", notebook state lost | `collect()`, `toPandas()`, broadcasting a table that is too big, large results to the driver | avoid pulling data to the driver, write results to a table, bigger driver |
| **Executor** | tasks fail / executors lost, heavy **spill** first | **skew**, too few shuffle partitions, too-large partitions | fix skew, more shuffle partitions, workers with **more memory per core** |
