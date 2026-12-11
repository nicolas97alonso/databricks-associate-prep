---
tags: [databricks, overview, platform]
---

# §1 Databricks Intelligence Platform

> [!summary] TL;DR
> **6% of the exam (≈ 3 of 45 questions).** Where each part of Databricks runs, what Delta Lake and Unity Catalog add on top of plain cloud storage, and which compute fits a workload and how it is billed.

## [[01-platform/01-architecture-delta-uc|Architecture, Delta Lake, Unity Catalog]]
- **Lakehouse** = data lake (cheap storage, any data type) + data warehouse (ACID, governance, BI).
- **Control plane** = web UI, compute orchestration, Unity Catalog. Runs in the Databricks account.
- **Compute plane** (older name: data plane, UNVERIFIED) = where the data is processed. **Classic** compute runs in the customer's cloud account, **serverless** in the Databricks account.
- **Delta table** = Parquet data files + `_delta_log/` with one JSON commit per version → ACID, time travel, `MERGE`, schema enforcement and evolution.
- The writer adds the log entry **last**, the reader reads the **log first**, so uncommitted files are never read. Per-file stats in the log → **data skipping**.
- Time travel: `VERSION AS OF n` / `TIMESTAMP AS OF '...'`, `DESCRIBE HISTORY t`, `RESTORE TABLE t VERSION AS OF n`.
- Same schema → `INSERT OVERWRITE`. New schema → `CREATE OR REPLACE TABLE` (history kept). `DROP` + `CREATE` loses the history.
- **Medallion**: Bronze = raw, **Silver = cleaned and filtered**, Gold = business aggregations.
- **Unity Catalog**: one **metastore per region** → catalog → schema → tables, views, volumes, functions. Names are `catalog.schema.table`.

## [[01-platform/02-compute|Compute and notebooks]]
- **All-purpose cluster** = interactive development, can be shared, most expensive, not for production.
- **Job cluster** = created for one job run and terminated at the end, ~50% cheaper, you pick the runtime. Has cloud start-up latency.
- **Serverless** = fastest start, no idle cost, Photon on, one DBU bill (lower TCO). **No VM or runtime choice.**
- **SQL warehouse** = SQL, dashboards, BI. An idle warehouse uses **Auto Stop**, an idle cluster **auto-termination** (default 120 min).
- Cost: classic = DBUs + cloud infrastructure + operational overhead. Serverless = one DBU bill.
- Serverless performance mode: **Standard** = cheaper, 4–6 min start. **Performance optimized** = faster, for time-sensitive work.
- Access modes: **Dedicated** (one user, all languages) · **Standard** (many isolated users, Python + SQL) · **No Isolation Shared**.
- **Spot instances** for workers only: losing the driver kills the cluster. **Cluster policy** = admin limits on what users can configure.
- `%sh` runs on the **driver only**. `%run` runs another notebook inline, so its variables and functions become available.
