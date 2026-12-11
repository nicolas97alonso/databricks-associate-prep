---
tags: [databricks, notes, platform]
---

# Architecture, Delta Lake, Unity Catalog

## Lakehouse architecture

### Lakehouse in one line

**Lakehouse = data lake + data warehouse.**
- Lake side: cheap object storage, all data types (structured, semi-structured, unstructured).
- Warehouse side: ACID transactions, governance, BI.
- Data is organized in Bronze/Silver/Gold layers: see [[#Medallion architecture|Medallion architecture]].

### Control plane vs compute plane

|               | **Control plane**                                                  | **Compute plane**                                                          |
| ------------- | ------------------------------------------------------------------ | -------------------------------------------------------------------------- |
| What's in it  | Web UI, compute orchestration, **Unity Catalog**, queries and code | The machines that run the work                                             |
| Where it runs | Databricks account                                                 | **Classic**: customer's cloud account · **Serverless**: Databricks account |

- **Databricks account** = control plane + serverless compute.
- **Customer account** = classic compute + the **workspace storage**: a default cloud storage, created with and tied to the workspace, that holds system data.
- Classic compute VMs and customer-managed cloud storage reside in the customer account; serverless compute runs in the Databricks-managed compute plane.
- Older material says **data plane** for the compute plane. (UNVERIFIED: current docs say only "compute plane" and don't mention a rename.)

> [!info] Azure resource groups (not on the exam)
> Both resource groups (the workspace one, and the managed one Databricks creates for its assets) sit in the **customer** subscription and are on your bill. They belong to the customer side (classic compute plane + workspace storage), **not** the control plane.

---

## Delta Lake

> [!warning] Exam trap: Delta Lake vs DLT
> **Delta Lake** = the **storage format** on object storage: ACID transactions, schema enforcement, batch + streaming, time travel. **Delta Live Tables (DLT)** = old name of the **pipeline framework** (now Spark Declarative Pipelines). "Which technology gives ACID + schema enforcement + history on object storage" → Delta Lake.

### UC tables & Delta Lake

**Delta Lake** = open-source protocol for reading/writing files to cloud storage. UC tables use it as the open table format for the Lakehouse (AWS/Azure/GCP).

**Storage internals:** UC table → folder of **Parquet files** + **JSON-based Delta transaction log** (tracks transactions + versions).

| Feature | What it gives |
|---|---|
| **ACID transactions** | Concurrent safe reads/writes |
| **DML** | `INSERT`, `UPDATE`, `DELETE`, **`MERGE`** |
| **Time travel** | Query/revert previous versions (audit and recovery) |
| **Schema enforcement and evolution** | Data integrity + controlled structural change |
| **Unified batch + streaming** | One copy of the data for both |
| Also | Scalable metadata, optimization, scalability, open source |

**Destination best practice:** write ingested data into **Unity Catalog (catalog + schema)**, not DBFS, local disk, or raw external storage.

### Anatomy of a Delta table and the transaction log

```
my_delta_table/
├── _delta_log/                       ← transaction log = source of truth
│   ├── 00000000000000000000.json     ← version 0 (CREATE TABLE)
│   ├── 00000000000000000001.json     ← version 1 (e.g. INSERT)
│   └── 00000000000000000002.json     ← version 2 (e.g. UPDATE)
├── part-00000-....snappy.parquet     ← immutable data files
└── part-00001-....snappy.parquet
```

- **One JSON file per commit** in `_delta_log/`; each commit = an **atomic version** with snapshot isolation → **time travel** and safe concurrent writes.
- **Writer**: writes the data files first, then the log entry **at the end** of the transaction.
- **Reader**: **reads the log first** to know which files to read, then **replays the JSON commits** to rebuild the current snapshot.
- So a reader never sees half-written files: **files without a committed log entry are ignored**. Two writers can't both commit the same version number.
- Data files are **immutable**; the log only references them.
- **Per-file statistics** are stored in the log → **data skipping** without scanning data.

### History, time travel, restore

```sql
DESCRIBE HISTORY t;                                               -- one row per version: operation, user, timestamp
SELECT * FROM t VERSION AS OF 1;                                  -- shorthand: SELECT * FROM t@v1
SELECT * FROM t TIMESTAMP AS OF '2025-01-07T11:45:12.000+00:00';
RESTORE TABLE t VERSION AS OF 1;                                  -- or TIMESTAMP AS OF; the restore is itself a new version
```

### Overwrite vs replace

| Statement | Rows | Schema | History |
|---|---|---|---|
| `INSERT INTO t ...` | **appends** | must match | new version |
| `INSERT OVERWRITE TABLE t SELECT ...` | **replaces all** rows | must match | new version |
| `INSERT OVERWRITE TABLE t PARTITION (country = 'USA') SELECT ...` | replaces **only that partition** (the SELECT leaves out the partition column) | must match | new version |
| `CREATE OR REPLACE TABLE t ...` | replaces | **can change** | **kept** (new version) |
| `DROP TABLE t` + `CREATE TABLE t` | replaces | can change | **lost** (new table, starts at version 0) |

Rule: no schema change → `INSERT OVERWRITE`. Schema change → `CREATE OR REPLACE TABLE`.

---

## Medallion architecture

| Layer | Content | Consumers |
|-------|---------|-----------|
| **Bronze** | **Raw** ingested data, "as is" | — |
| **Silver** | **Cleaned, filtered, transformed/enriched** | Analysis |
| **Gold** | **Business-level aggregations**, curated | BI/reporting, ML/AI, streaming analytics |

> [!warning] Exam trap
> "Cleaned and filtered" = **Silver** (not Bronze, not "data lake"). "Business aggregations" = **Gold**.

---

## Unity Catalog object model

- **Metastore**: top-level container, **one per region**, with optional metastore-level managed storage. Workspaces are **assigned** to it (set up in the account console by an admin; Azure subscriptions from Nov 2023 get one by default).
- **Catalog** → **schema** (same thing as database; say schema) → **tables, views, volumes, functions**. Tables and volumes are **managed** or **external**.
- Also at metastore level: **storage credential**, **external location**, **service credential**, **connection**, and the Delta Sharing objects **share, recipient, provider**.
- Legacy workspaces also show a catalog called **`hive_metastore`** (old per-workspace metastore). Recommended: **Unity Catalog**; DBFS + Hive metastore is legacy.
- Access to your own cloud storage: **storage credential** (on Azure: an Access Connector managed identity with *Storage Blob Data Contributor*) + **external location** (credential + path). Managed vs external tables: [[07-governance/01-table-types#Table types|Table types]].

### Set-up in SQL

```sql
CREATE EXTERNAL LOCATION IF NOT EXISTS el_gizmobox
  URL 'abfss://gizmobox@account.dfs.core.windows.net/'
  WITH (STORAGE CREDENTIAL sc_ext);

CREATE CATALOG IF NOT EXISTS gizmobox
  MANAGED LOCATION 'abfss://gizmobox@account.dfs.core.windows.net/';
CREATE SCHEMA IF NOT EXISTS gizmobox.bronze
  MANAGED LOCATION 'abfss://gizmobox@account.dfs.core.windows.net/bronze';
CREATE EXTERNAL VOLUME IF NOT EXISTS gizmobox.landing.operational_data
  LOCATION 'abfss://gizmobox@account.dfs.core.windows.net/landing/operational_data/';

SELECT current_metastore(), current_catalog();   -- is the workspace on UC? which catalog is in use?
```
- **`MANAGED LOCATION`** on a catalog or schema = where its managed tables and volumes are stored. Without it, the schema inherits the catalog's location, and the catalog inherits the metastore's if configured. If no metastore-level managed storage exists, specify a managed location when creating a standard catalog. [Docs](https://learn.microsoft.com/en-us/azure/databricks/catalogs/create-catalog).
- Managed table files go under `<managed location>/__unitystorage/...` in folders named by **IDs**, not by table name. `DESCRIBE EXTENDED t` shows the real path.
- An external volume's files are read as `/Volumes/<catalog>/<schema>/<volume>/...`.

### Three-level namespace

`catalog.schema.table` → e.g. `finance_prod.accounting.transactions`.

Benefits: organization + discoverability, simpler access control with clear ownership, clean multi-team separation.

---

## Names the exam uses

- "Workflows" = old name of **Lakeflow Jobs** ([[04-lakeflow-jobs/00-overview|Lakeflow Jobs]]).
- "Delta Live Tables (DLT)" = old name of **Lakeflow Spark Declarative Pipelines** ([[03-transformation/00-overview|Transformation]]).

> [!note] Not on the exam
> General Apache Spark intro, notebook IDE features, MLflow, Databricks IQ, Azure resource group details.
