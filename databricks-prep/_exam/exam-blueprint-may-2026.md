---
tags: [databricks, certification, blueprint, reference]
source: Official Databricks Exam Guide PDF
exam_version: May 4, 2026
guide_updated: August 6, 2026
retrieved: 2026-12-10
pdf_url: https://www.databricks.com/sites/default/files/2026-05/databricks-certified-data-engineer-associate-exam-guide-may-2026-000.pdf
---

# 📋 Exam Blueprint — Data Engineer Associate (May 2026)

> [!info] Cached reference
> Transcribed from the **official exam guide PDF** (exam published May 4, 2026; guide updated **August 6, 2026**: same outline and weights, new sample questions) so we don't re-fetch it. This is the single source of truth for scope. If I re-download later, update `retrieved`.

## About the exam
| Item | Detail |
|------|--------|
| Scored questions | **45** multiple-choice |
| Time limit | **90 minutes** |
| Fee | USD 200 (+ local tax) |
| Delivery | Online **or** test center |
| Test aides | None allowed |
| Prerequisite | None required; course attendance + **~6 months hands-on** recommended |
| Validity | **2 years** (recert required) |
| Unscored items | Exams may include unscored items (not identified; extra time factored in) |

## Audience description
Assesses ability to use the **Databricks Data Intelligence Platform** for foundational data engineering: the platform/workspace/architecture & capabilities, **Data Ingestion**, **Data Loading**, **Data Transformation & Modeling** (ETL with PySpark), **Lakeflow Jobs**, **CI/CD**, plus **troubleshooting, monitoring, optimization**, and **governance & security**.

## Recommended training
- **Instructor-led:** Data Engineering with Databricks
- **Self-paced (Databricks Academy):**
  - Data Ingestion with Lakeflow Connect ← *Course 01 in this vault*
  - Deploy Workloads with Lakeflow Jobs
  - DevOps Essentials for Data Engineering
  - Build Data Pipelines with Apache Spark Declarative Pipelines
  - Getting started with Governance

---

## Exam outline (sections + weights)

### §1 — Databricks Intelligence Platform · **6%**
- Core components: architecture, **Delta Lake**, **Unity Catalog**.
- Compute services: characteristics, limitations, **cost models**; select the best option per workload.

### §2 — Data Ingestion and Loading · **21%**  → *covered by Course 01*
- Ingestion patterns: **batch, streaming, incremental**; import from local files, **Lakeflow Connect standard** & **managed** connectors.
- **COPY INTO** to incrementally load files from cloud object storage (ADLS/S3/GCS) into UC-governed tables.
- **Auto Loader** with schema enforcement + schema evolution (directory listing or file notification) into UC tables.
- Configure **Lakeflow Connect** to reliably ingest from diverse enterprise sources into UC tables.
- Use **JDBC/ODBC or REST** clients in notebooks to land data, orchestrated with Lakeflow Jobs.
- **Prioritize** between Auto Loader, Lakeflow Connect (standard/managed), partner connectors, etc. based on volume, frequency, data types, governance.
- Ingest **semi-structured / unstructured** data (JSON, nested) into UC-governed Delta tables.

### §3 — Data Transformation and Modeling · **22%** (biggest)
- Data cleaning: read bronze with PySpark/SQL, clean nulls, standardize types, write silver.
- Combine DataFrames: inner/left/broadcast join, multiple keys, cross join, union/union all.
- Manipulate columns/rows/structure: add, drop, split, rename, filter, **explode arrays**.
- Deduplication + aggregations: count, **approx count distinct**, mean, summary.
- Basic tuning params: `spark.sql.shuffle.partitions`, `spark.default.parallelism`, `spark.executor/driver.memory`, `spark.sql.autoBroadcastJoinThreshold`; re-measure.
- **Gold layer** objects: materialized views, views, streaming tables, tables for BI/analytics in UC.
- Apply **data quality checks** / validation rules for Silver & Gold.

### §4 — Working with Lakeflow Jobs · **16%**
- Control flows: retries, conditional tasks (branching, looping).
- Configure tasks (notebook, SQL query, dashboard, pipeline) + dependencies via DAG.
- Job schedules + trigger types: **scheduled, file arrival, table update**.
- Choose **time-based vs data-driven** triggers.

### §5 — Implementing CI/CD · **10%**
- Code workflow in workspace UI: branches in **Git Folders** (formerly Repos), commit/push, PRs.
- Environment config via **Automation Bundles** (formerly Asset Bundles) variables & overrides across dev/test/prod.
- Deploy **Declarative Automation Bundles** to package/promote Jobs, Declarative Pipelines, assets.
- Use the **Databricks CLI** to validate/deploy/manage bundles in CI/CD.

### §6 — Troubleshooting, Monitoring, Optimization · **10%**
- Job performance trends via **Lakeflow Jobs run history** vs historical baselines.
- Monitor pipeline health via Jobs UI; interpret statuses, DAG, run times, failure rates.
- Identify bottlenecks: **data skew, shuffling, disk spilling** via **Spark UI** stage metrics.
- **Liquid Clustering** + **predictive optimization**.
- Diagnose **cluster startup failures, library conflicts, OOM**.

### §7 — Governance and Security · **15%**
- **Managed vs external tables** in UC; create/modify/delete/convert.
- Access control via UI + SQL: **GRANT / REVOKE / DENY** to principals (users, groups, service principals) across the security hierarchy.
- **Column-level masking** + **row-level security**.
- **Unity Catalog ABAC policies** for row filtering + column masking.

---

## Official sample questions (exam guide, August 6, 2026)

> [!question] Q1 — §6 bottlenecks (Spark UI)
> Wide groupBy on customer_id; one task > 10 min, Min/Median shuffle read ~400 MB vs Max > 5 GB; AQE already on, skew persists. Which reduces runtime?
> **Answer: D** — **Salt the aggregation key.** AQE skew handling only splits skewed joins, not groupBy aggregations; more executors or fewer shuffle partitions don't fix one hot key.

> [!question] Q2 — §1 core components
> Rapid iteration, reliable rollbacks after bad ingests, audit trails, single source of truth for AI + BI. Strategy?
> **Answer: B** — **Delta Lake ACID + time travel, governed by Unity Catalog** for consistent access + lineage.

> [!question] Q3 — §2 ingestion patterns
> Databricks audit logs in a customer-owned S3 bucket: format / latency / overwrite?
> **Answer: A** — **JSON**, typically **< 15 min** once delivery begins, and **later deliveries can overwrite** existing files.

> [!question] Q4 — §1 compute
> Many analysts, ad hoc SQL all day on curated Delta tables; fast startup, concurrency, no oversized clusters. Config?
> **Answer: C** — **Serverless SQL warehouse with autoscaling.**

> [!question] Q5 — §5 deploy bundles
> Modular way to deploy, version and orchestrate ETL with CI/CD + repeatability?
> **Answer: D** — **DABs** define resources + code, versioned in Git, promoted across environments via automated CI/CD.

> [!question] Q6 — §5 Databricks CLI / bundles
> DB password must not be in `databricks.yml` or the notebook during automated deployment. How?
> **Answer: A** — A variable in the `variables` block, value from the env var **`BUNDLE_VAR_<name>`**.

> [!question] Q7 — §7 column masking
> Only `finance_team` sees full `credit_card_number`; everyone else sees it masked.
> **Answer: C** — Column mask function using **`is_account_group_member('finance_team')`**.

> [!question] Q8 — §7 managed vs external
> Undo an external → managed conversion in newer runtimes?
> **Answer: A** — **`ALTER TABLE ... UNSET MANAGED`** (within 14 days). Not `SET EXTERNAL`.

> [!question] Q9 — §6 Jobs UI statuses
> Task 'Timed Out' after 45 min, needs up to 60 min. What to change?
> **Answer: B** — The task's **run-duration threshold** (timeout).

> [!question] Q10 — §4 triggers
> Vendor drops files at unpredictable times; process soon after landing, no idle compute, no empty runs.
> **Answer: B** — **File arrival trigger** on the external location.

**Answer key:** 1-D · 2-B · 3-A · 4-C · 5-D · 6-A · 7-C · 8-A · 9-B · 10-B
