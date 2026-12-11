---
tags: [databricks, notes, ingestion]
---

# Lakeflow Connect and ingestion patterns

## Lakeflow Connect

### Lakeflow & Lakeflow Connect

**Lakeflow** = Databricks' end-to-end data engineering solution. Three pillars:
- **Lakeflow Connect**: efficient ingestion connectors (files, cloud storage, DBs, enterprise apps, message buses).
- **Apache Spark Declarative Pipelines (SDP)**: build batch & streaming pipelines in SQL/Python (accelerated ETL).
- **Lakeflow Jobs**: reliable orchestration of workloads (multi-task workflows).

Underneath: **Apache Spark + Structured Streaming** (engine), **Unity Catalog** (governance), **Delta Lake / Parquet / Iceberg** (storage).

### Why Lakeflow Connect

Traditional ingestion = a **patchwork** of tools per source → operational overhead, inconsistent governance, fragmented observability. Lakeflow Connect unifies ingestion **inside Databricks** with simple setup, unified orchestration, observability, and governance.

> [!tip] Key benefits (exam phrasing)
> - Managed & efficient → lower cost, faster time to value
> - Self-serve interfaces for every practitioner → democratized data
> - Unified observability & governance → secure, healthy pipelines & tables
> - Scalable & **simplified ingestion from various sources**

### The 3 connector categories

| Connector | Sources | Methods |
|-----------|---------|---------|
| **Upload Files** | Local files → volume or table | Manual upload |
| **Standard Connectors** | Files already in **cloud object storage**, **Kafka**, other | Batch, Incremental Batch, Streaming |
| **Managed Connectors** | **SaaS apps + external databases** (Salesforce, Workday, PostgreSQL, SQL Server…) | Incremental reads/writes; fully managed |

> [!warning] Exam trap
> - Data **already in cloud storage** → **Standard connectors**. Data in an **external DB / SaaS app**, not yet landed → **Managed connectors**.
> - Managed connectors are **fully managed by Databricks**: not the cloud provider, not the source owner, not Partner Connect.

---

## Ingestion patterns

### The 3 ingestion methods

| Method | What it does | Keyword |
|--------|--------------|---------|
| **Batch** | Processes a bounded dataset; can be **full refresh or incremental** | Simple, historical loads |
| **Incremental Batch** | Processes **new or changed** records since the previous successful load; tracking and idempotency depend on implementation | Idempotent |
| **Streaming** | Continuously loads rows as generated, near real-time | Kafka, Kinesis, Pub/Sub, Pulsar |

- **Micro-batch** = processes small batches at short, frequent intervals (balance of latency vs efficiency).
- Streaming techniques: `spark.readStream` (Auto Loader, micro-batch or AvailableNow trigger) or Declarative Pipelines (continuous mode).
- Ways to read into Bronze: `spark.read` (batch), `spark.readStream` (streaming), `COPY INTO`, **Auto Loader**, **Kafka**.

**Recommended destination for ingested data = a Unity Catalog catalog + schema** (UC-governed tables/volumes), **not the DBFS root**. See [[01-platform/01-architecture-delta-uc#UC tables & Delta Lake|UC tables & Delta Lake]].

### Ingestion options, from most control to most automation

| Option | Who manages what | Examples |
|---|---|---|
| **Spark Structured Streaming** | **You** manage execution, checkpoints, custom logic | Kafka, Auto Loader |
| **Lakeflow Spark Declarative Pipelines** | Databricks manages orchestration, monitoring, retries, data quality | Kafka, Auto Loader, SFTP |
| **Lakeflow Connect managed connectors** | Databricks manages **the whole ingestion** (auth, errors, schema evolution, incremental load) | SaaS (Salesforce, Workday), databases (SQL Server, Oracle, MySQL) |

---

## Enterprise sources

### Managed connectors

Cloud storage methods (CTAS / COPY INTO / Auto Loader) don't cover **databases & enterprise apps** → use **Lakeflow Connect Managed Connectors**.

- Low-code, **fully managed by Databricks**, set up in the UI **or** API.
- Sources: Salesforce, Workday, PostgreSQL, SQL Server, etc. (various release states: preview/GA).

### SaaS ingestion architecture

A **serverless Declarative Pipelines** ingestion pipeline (API-based, **no gateway**):
1. Collects **credentials from Unity Catalog**.
2. Reaches out to the **public** SaaS source (API/OLAP endpoint).
3. Transforms + writes to a **Streaming Delta Table** (Bronze).

Data movement happens in the **compute plane**; the control plane is only for setup/monitoring/management.

### Database ingestion architecture

Adds two elements for **private / on-prem** databases:

| Component | Compute | Role |
|---|---|---|
| **Ingestion Gateway** | **classic compute, runs continuously** | **connects to the source database**, extracts **metadata, snapshots, change logs**, stages them in a UC volume |
| **Unity Catalog Volume** | n/a | intermediate **staging layer**, secured by UC |
| **Ingestion pipeline** | **serverless** Declarative Pipelines | processes staged data → **Streaming Delta Tables** |
| **Connection** | n/a | a **UC object** holding the source connection |

- The gateway helps with **networking (firewalls, no public access)** and **limits DB load** (one gateway fans out to N pipelines).

> [!warning] Exam trap
> **Ingestion Gateway purpose = connect to the source database** and extract its data (not BI reports, not storing tables, not permissions).

**Change Tracking vs CDC — Microsoft SQL Server connector specifically** (not a universal rule for other databases):

| Source table | Uses |
|---|---|
| **has a primary key** | **Change Tracking (CT) recommended** |
| **no primary key** | **CDC** |
| both CT and CDC enabled | **Change Tracking** |

CT returns the latest changed row per key between reads; CDC is preferable when every intermediate change must be retained. [SQL Server connector concepts](https://learn.microsoft.com/en-us/azure/databricks/ingestion/lakeflow-connect/sql-server-concepts).

> [!warning] Exam trap: database → Lakeflow Connect, files → Auto Loader
> Continuous inserts/updates/deletes from an operational database (SQL Server, PostgreSQL…) with little custom code → **Lakeflow Connect database connector** (managed). **Auto Loader reads files** in cloud storage only; it has no JDBC source.

### Partner Connect

Use when **no native managed connector** exists. Create trial accounts with Databricks tech partners, connect the workspace from the UI, test partner solutions on your lakehouse data, then adopt. Ecosystem: Fivetran, Informatica, Qlik, Rivery, Alteryx, Prophecy…

---

## Other integration features

| Feature | Purpose |
|---------|---------|
| **Lakehouse Federation** | Query **external sources without moving data** (ad-hoc, PoC, exploratory, incremental migration) |
| **Zerobus** | Lakeflow Connect API to **write event data directly** at high throughput (100 MB/s, <5s): IoT, clickstream, telemetry. Was "coming soon" (UNVERIFIED: may be in preview now) |
| **Delta Sharing** | Securely **share data** across platforms/clouds/regions |
| **Databricks Marketplace** | Open exchange for datasets, notebooks, dashboards, ML models, accelerators; **powered by Delta Sharing**; assets land in UC instantly |
