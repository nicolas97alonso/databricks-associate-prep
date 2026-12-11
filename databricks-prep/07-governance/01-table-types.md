---
tags: [databricks, notes, governance]
---

# Table types: managed, external, foreign

## Unity Catalog governance

Four pillars: **access control**, **lineage**, **audit**, **discoverability**. Before UC every workspace had its own users and Hive metastore. With UC, **user management and the metastore sit at the account level** and are shared by workspaces. Governance in Databricks also includes Delta Lake, Delta Sharing and cluster/workspace logs.

| Feature | Detail |
|---|---|
| **Fine-grained access control** | **row-level security** filters rows; **column-level security** masks fields |
| **Centralized permissions** | grant/revoke at **catalog, schema or table** level |
| **RBAC and ABAC** | role-based and attribute-based access control |
| Data quality | automated enforcement and monitoring |
| **Data lineage** | automated, across all assets |
| **Audit logging** | for compliance |
| Identity federation | with cloud IdPs (AWS IAM, Azure AD, GCP IAM) |

---

## Managed, external and foreign tables

### Table types

| Type | What UC manages | Formats | Best for |
|---|---|---|---|
| **Managed** | **data + metadata**; UC storage; automatic optimizations | **DELTA, ICEBERG** | **most use cases (default)** |
| **External** | **metadata only**; data stays at an external path | DELTA, ICEBERG, AVRO, CSV, JSON, ORC, PARQUET, TEXT | data that **can't be moved** |
| **Foreign** | federated from another metastore (HMS, Glue) | varies by source | legacy integration, migration |

- Managed: **Databricks controls metadata and data files**. External: **only metadata**.
- **Recommended default = managed**, because of full governance + automatic optimizations.

```sql
CREATE TABLE main.sales.orders (id INT, amount DOUBLE);                 -- managed
CREATE TABLE main.sales.orders_ext (id INT, amount DOUBLE)
  LOCATION 's3://bucket/path/orders';                                   -- external
```

| `DROP TABLE` on | Effect |
|---|---|
| **Managed** | metadata **and data files** deleted (UC deletes the files) |
| **External** | **metadata only**; files at the path stay |

`UNDROP TABLE <name>` recovers a dropped UC table within **7 days**. External tables need an **external location** (storage credential + path) that you have privileges on.

### What managed tables give you

- **Lifecycle**: UC controls data and metadata, automatic optimization and maintenance, versioning + time travel.
- **Format flexibility**: Delta or Iceberg, same governance either way.
- **Performance**:
  - **Liquid Clustering**: groups similar data based on query patterns → **skip irrelevant files** at scan time.
  - **Statistics-based planning + data skipping**: min/max/null-count per column → predicate pushdown to files.
  - **Auto Optimize**: compacts small files at write time.
  - **Predictive Optimization**: **AI-driven**, tunes layout from **query history and statistics**. Databricks reports up to **50% cost savings, 20x faster queries**.
  - **Automatic VACUUM**: removes data no longer referenced by any retained version.
  - **Metadata caching**: fewer cloud-storage calls during planning.
- **`DESCRIBE DETAIL <table>`** shows the Liquid Clustering configuration and file layout details. Not `SHOW TBLPROPERTIES`, not `EXPLAIN`.
- Liquid Clustering and UniForm **work together**: clustering still speeds up queries whether the table is read by **Delta or Iceberg** clients.

### In-place conversion: foreign → external → managed

```sql
ALTER TABLE <table> SET EXTERNAL;             -- foreign  → external
ALTER TABLE <table> SET MANAGED;              -- external → managed (data is moved)
ALTER TABLE <table> SET MANAGED DRY RUN;      -- validate only, change nothing
ALTER TABLE <table> UNSET MANAGED;            -- roll back managed → external
```

> [!warning] Exam trap
> **`SET MANAGED` moves the data** into UC managed storage. It is not just a metadata flag.

- **In-place** keeps **table names, ACLs, downstream queries** unchanged; zero downtime; can roll back.
- **Dry run** checks format compatibility, storage permissions, schema compatibility, performance.
- **Rollback**: **`UNSET MANAGED`** within **14 days** of the conversion. It points the metadata back to the original external location; writes made after the conversion are kept. Databricks deletes the managed-location copy **7 days** after the rollback; **restart streaming jobs**. Commits between conversion and rollback support time travel **by version, not by timestamp**. **`RESTORE`** only returns to a previous version, it doesn't change the table type.

> [!warning] Exam trap: undo `SET MANAGED`
> Undo = **`UNSET MANAGED`**. Not `SET EXTERNAL` (that converts a **foreign** table), not `RESTORE`, and not drop + recreate.
- Considerations: managed tables need a **UC storage location**; the initial copy may add latency; **DBFS-backed tables need special handling**; use Python utilities for batch conversion.

Why go to managed: full UC features (Predictive Optimization, quality monitoring), **read/write** instead of read-only foreign, unified policies, no sync with external catalogs, better performance.
