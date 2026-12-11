---
tags: [databricks, overview, troubleshooting]
---

# §6 Troubleshooting, Monitoring, Optimization

> [!summary] TL;DR
> **10% of the exam (≈ 4 of 45 questions).** Reading the symptoms of a slow or failing job and picking the fix: run history and system tables, Spark UI stage metrics (skew, shuffle, spill), cluster, library and memory failures, and Delta file layout.

## [[06-troubleshooting/01-monitoring-jobs-pipelines|Monitoring jobs and pipelines]]
- Jobs UI run history: compare a run's duration with earlier runs (the baseline). Per-task status shows which task fails and how often.
- `system.lakeflow` tables: `jobs`, `job_tasks`, `job_run_timeline`, `job_task_run_timeline`, `pipelines`. The timeline tables are sliced **hourly**.
- Pipeline **event log** = audit, data quality, progress, lineage. A hidden UC table by default; **publish to metastore** to query it.

## [[06-troubleshooting/02-spark-ui-bottlenecks|Spark UI and bottlenecks]]
- A new **stage** starts at every shuffle. One **task** per partition.
- High planning time → improve pruning or partitioning. High execution time → look at joins and aggregations.
- **Many tiny tasks** = small files → `OPTIMIZE`. **High shuffle** = joins or aggregations → broadcast the small side. **Large input** = reading too much.
- **One long task and Max ≫ Median shuffle read** = skew. Skewed join → AQE skew join handling. Skewed **groupBy** → **salt the key** (AQE doesn't split aggregations). More executors or fewer shuffle partitions don't fix skew.
- **Spill without skew** → more shuffle partitions or more memory per core. Salting only helps skew.

## [[06-troubleshooting/03-cluster-library-oom|Cluster startup, library and memory failures]]
- Cluster won't start → compute **Event log** (termination reason), init script logs, cloud quota or capacity, permissions or network, cluster policy.
- Library conflict → the Libraries tab shows **Failed**. Pin versions. `%pip` installs for that notebook only.
- **Driver OOM** = `collect()`, `toPandas()`, broadcasting a table that is too big. **Executor OOM** = skew or too few shuffle partitions.

## [[06-troubleshooting/04-delta-optimization|Delta table maintenance and optimization]]
- `OPTIMIZE` compacts small files. `ZORDER BY` co-locates values for data skipping.
- `VACUUM` deletes files no longer referenced and older than the retention (default **7 days**). Time travel past the retention stops working.
- **Liquid Clustering** = `CLUSTER BY`, replaces partitioning + Z-order. Changing the keys doesn't rewrite existing data. `DESCRIBE DETAIL` shows the keys.
- **Predictive Optimization** = OPTIMIZE + VACUUM + ANALYZE run automatically from query history, **UC managed tables only**. Enabled at account, catalog or schema level, inherited below.
