---
tags: [databricks, notes, troubleshooting]
---

# Delta table maintenance and optimization

## Delta table maintenance

### OPTIMIZE, ZORDER BY, VACUUM

| Command | Does |
|---|---|
| **`OPTIMIZE t`** | **compacts** many small files into fewer large ones |
| **`OPTIMIZE t ZORDER BY (col)`** | compaction + co-locates values → better **data skipping** on filters |
| **`VACUUM t`** | **permanently deletes** files no longer in the log **and** older than the retention (**default 7 days**). Cuts storage cost, helps privacy compliance. **Time travel to versions older than the retention stops working.** |

```sql
VACUUM t DRY RUN;               -- list files that would be deleted
VACUUM t RETAIN 168 HOURS;      -- 168 h = the 7-day default

SET spark.databricks.delta.retentionDurationCheck.enabled = false;  -- needed for a retention below 7 days
VACUUM t RETAIN 0 HOURS;        -- afterwards, VERSION AS OF an old version fails
```
- `DESCRIBE DETAIL t` → `numFiles`: how many files the current version reads. Many small files → run `OPTIMIZE`.

### Liquid Clustering

- **Replaces partitioning + Z-order** with an adaptive layout.
- Why: partitioning + Z-order are hard to design, cause **skew and concurrency conflicts**, and changing them means **rewriting all data**.
- How: data is grouped by **clustering keys**; Databricks **rebalances** as data arrives. **Changing keys doesn't rewrite existing data.**
- Goal: group similar data so the engine **skips irrelevant files** at scan time.
- **GA** (it was in preview earlier). See [[07-governance/01-table-types#What managed tables give you|What managed tables give you]].

```sql
CREATE TABLE table1 (col1 INT, col2 STRING) CLUSTER BY (col1);
ALTER TABLE table1 CLUSTER BY (col1);        -- add or change keys on an existing table
ALTER TABLE table1 CLUSTER BY NONE;          -- remove clustering
CREATE TABLE table2 (...) CLUSTER BY AUTO;   -- Databricks picks the keys (needs Predictive Optimization)
OPTIMIZE table1;                             -- clusters new data incrementally
OPTIMIZE table1 FULL;                        -- reclusters all data (e.g. after changing keys)
DESCRIBE DETAIL table1;                      -- shows clustering columns and file layout
```

- Not combinable with `PARTITIONED BY` or `ZORDER BY` on the same table.
- **`DESCRIBE DETAIL <table>`** shows the clustering configuration, not `SHOW TBLPROPERTIES`, not `EXPLAIN`.

### Predictive Optimization

- Databricks runs **`OPTIMIZE`**, **`VACUUM`** and **`ANALYZE`** (statistics for the optimizer) automatically, driven by **query history and statistics**.
- **Only for Unity Catalog managed tables.**
- Enable at **account** (account console → feature enablement), **catalog** or **schema**; lower levels **inherit**:

```sql
ALTER CATALOG my_catalog ENABLE PREDICTIVE OPTIMIZATION;
ALTER SCHEMA my_schema ENABLE PREDICTIVE OPTIMIZATION;
ALTER SCHEMA my_schema DISABLE PREDICTIVE OPTIMIZATION;   -- or INHERIT
```

- Operations it ran: `system.storage.predictive_optimization_operations_history`.

> [!warning] Exam trap
> Compaction + statistics + cleanup **running automatically** on UC managed tables → **Predictive Optimization**. `OPTIMIZE`, `VACUUM` and `ANALYZE` on their own are commands you run or schedule yourself.
