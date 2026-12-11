---
tags: [databricks, notes, lakeflow-jobs]
---

# Jobs, tasks and the DAG

## Where Jobs fit

### Lakeflow & where Jobs fit

Databricks data engineering stack (bottom → top):
- **Optimized storage** — Delta Lake / Parquet / Iceberg
- **Unified governance** — Unity Catalog (access control, auditing, lineage, quality, discovery)
- **Lakeflow** — end-to-end engineering: **Connect** (ingestion) + **Spark Declarative Pipelines / SDP** (ETL) + **Jobs** (orchestration)

**Lakeflow Jobs** = workflow automation that orchestrates notebooks, SQL, dashboards, pipelines, ML — all **natively** on the platform.

**Architecture**: central **workflow engine** + compute (ETL/ML/BI) + **triggers** (scheduled, continuous, file arrival, table update) + **observability** + **control flow**.

### Why not external orchestrators?

External tools (Airflow, Prefect, Dagster, dbt, cloud-native, in-house) create: lower productivity, quality/reliability issues, higher TCO, hard root-cause analysis, **not unified with the Lakehouse**. Lakeflow Jobs' key benefits: **simple authoring, actionable insights, proven reliability**.

---

## Jobs, tasks and the DAG

### Jobs, Tasks & the DAG

> [!tip] Core definitions
> - **Job** = primary resource for **scheduling, coordinating, running** operations. The container for a workflow.
> - **Task** = a single unit of work executing a specific workload (notebook, script, query…).
> - **A job consists of one or more tasks** (hierarchical).

- **DAG** = **D**irected (clear edge direction) **A**cyclic (no cycles) **G**raph (vertices + edges).
- Define execution order via **task dependencies** → creates the DAG.
- Orchestrate via **UI, API, SDK, or Declarative Automation Bundles**.
- **Control flow** between tasks: sequential, parallel, conditional (if/else), Run Job (modular), For Each (loop). See [[04-lakeflow-jobs/04-control-flow-retries-repair#Conditional and iterative tasks|Conditional and iterative tasks]].

### Common workload patterns

| Pattern | Shape | Example |
|---------|-------|---------|
| **Sequence** | A → B → C | transform/clean, Bronze → Silver → Gold (Medallion) |
| **Funnel** | many sources → one task | multiple sources → consolidation |
| **Fan-out / star** | one task → many | single source → many downstream |

> [!warning] Exam trap
> The workload patterns are **sequence, funnel, fan-out (star)**. "Batch / streaming / hybrid" is not the answer to a question about job workload patterns.

Worked example (retail data pipeline): Cloud Storage → Ingest → Join → **If/Else** → **For Each** → Transform → Dashboard.

### Task types

| Group | Task types |
|-------|-----------|
| Code | **Notebook** (any language), **Python script**, **Python wheel**, **Java JAR**, **Spark Submit** |
| SQL | **SQL** task: query, alert, dashboard, file |
| Pipelines / tools | **Pipeline** (Spark Declarative Pipelines), **dbt**, clean room notebook |
| BI | **AI/BI Dashboards**, Power BI |
| Control flow | **If/Else**, **For Each**, **Run Job** |

Languages: **Python, SQL, Scala, R, Java**.

> [!warning] Task-type gotchas
> - **Dashboard task** → the dashboard must be **published and connected to a SQL warehouse** to function.
> - **SQL query file task** → the **query file must be saved in the workspace** first.

### Task and job settings

Task options depend on the task type. E.g. **Notebook task** → source path + compute; **SQL task** → query + **SQL warehouse**.

| Level | Settings |
|-------|----------|
| **Task** | path/source, compute (**serverless, all-purpose, job compute, SQL warehouse**), libraries, parameters, **retries**, **metric thresholds**, notifications, dependencies |
| **Job** | parameters, notifications, Git integration, access control, repair/rerun, monitoring |

---

## Production best practices

### Modular design

Break monolithic DAGs into **parent jobs orchestrating child jobs** via the **Run Job** task → maintainability, reusability, team ownership, independent testing.

### Jobs + Git

Run notebooks **from Git** → prevents unintentional prod changes, **single source of truth**, enables CI/CD. Supports **GitHub, GitLab, AWS CodeCommit**, others.
1. Task with Git provider as source (repo, branch/tag, creds).
2. Path to main notebook under repo root.

Use specific branches/tags for prod.

### Best practices checklist

- **Compute/cost**: job or serverless clusters in prod; avoid interactive; **enable Photon**; reuse clusters.
- **Orchestration**: modular jobs/Run Job; multi-task parallelism; Run-If / If-Else / For Each; **≤ 1000 tasks per job**.
- **Monitoring/governance**: **service principals** for ownership; alerts for failure/delay/completion; **Repair & Run** for recovery; parameterize tasks for reuse.
