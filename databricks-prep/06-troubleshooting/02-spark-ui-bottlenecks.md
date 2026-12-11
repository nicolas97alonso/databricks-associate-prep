---
tags: [databricks, notes, troubleshooting]
---

# Spark UI and bottlenecks

## Spark UI and bottlenecks

### How Spark runs work

- **Driver** coordinates; **executors** process **partitions** in parallel.
- **Job** = work triggered by an **action** (e.g. `df.count()`).
- **Stage** = phase of a job; **a new stage starts at every shuffle boundary**.
- **Task** = smallest unit; **one task per partition**.

### Reading the Spark UI

- **Timeline**: task start/end, duration, overlap.
- Click a task → status, timestamps, cluster/runtime, logs, I/O.
- Query/code details → wall-clock split (**optimizing/pruning vs executing**), files read/written, spill.
  - **High planning time** → improve **pruning/partitioning**.
  - **High execution time** → optimize **joins/aggregations** (broadcast, skew fixes).
- Stage page **summary metrics** show **Min / 25th / Median / 75th / Max** per task for duration, shuffle read, spill. Compare **Max with Median**: a big gap means some tasks do far more work than others.

### Five bottlenecks: sign and fix

| Problem | Spark UI sign | Fix |
|---|---|---|
| **Excessive data scanning** | **large input size** | filter early, read only needed columns, partition/cluster well, **data skipping** |
| **Small files** | **very many (tiny) tasks** | **`OPTIMIZE`** (compaction), fewer partitions, bigger write batches, **Predictive Optimization** |
| **Shuffle** (joins, aggregations) | **high shuffle read/write** | filter early, drop needless transforms, **broadcast join** for the small table |
| **Data skew** | **a few long-running tasks**; **Max shuffle read ≫ Median** (e.g. one executor gets 1.4 GB, others 100 MB) | skewed **join** → **AQE skew join handling**; skewed **groupBy aggregation** (or AQE on and skew persists) → **salt the key**; avoid hot keys |
| **Spill** (not enough memory) | **spill metrics** (memory/disk) | smaller shuffles, even workload, fix skew if there is any; **no skew → more shuffle partitions or workers with more memory per core** |

> [!warning] Exam trap: skew vs spill
> - **One task far longer than the rest and Max shuffle read ≫ Median** = **skew** (one hot key).
>   - In a **join** → **AQE skew join handling** (on by default) splits the oversized partition at runtime.
>   - In a **groupBy aggregation** → AQE does **not** help (its skew handling is for joins only). **Salt the key**: add a random salt so the hot key spreads over many tasks, aggregate, then aggregate again without the salt to combine the partial results.
>   - Wrong fixes: **more executors** (the one giant task still runs alone), **fewer shuffle partitions** (bigger partitions, worse skew).
> - **Spill with no skew** (tasks even, but spill > 0) → **more shuffle partitions** or workers with **more memory per core**. **Salting is only for skew**; it does not help even spill.

### AQE and broadcast joins

- **Adaptive Query Execution (AQE)** re-plans a query at runtime from real shuffle statistics. On by default in Databricks. It:
  - **splits skewed partitions** in joins only (skew join handling), not in aggregations,
  - **coalesces** small shuffle partitions,
  - **switches** a sort-merge join to a **broadcast join** when one side turns out small.
- Shuffle partition count: `spark.sql.shuffle.partitions` (Spark default **200**).
- **Broadcast join** = copy the small table to every executor, so the big table is not shuffled:

```python
from pyspark.sql.functions import broadcast
big_df.join(broadcast(small_df), "key")
```
```sql
SELECT /*+ BROADCAST(s) */ * FROM big b JOIN small s ON b.key = s.key
```
