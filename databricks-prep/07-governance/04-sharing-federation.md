---
tags: [databricks, notes, governance]
---

# Delta Sharing and Lakehouse Federation

## Delta Sharing

- **Open protocol** for secure data sharing (by Databricks, open source, Linux Foundation). Built into UC.
- Shares tables (Delta format), and with Databricks recipients also **notebooks, dashboards, ML models, volumes**.
- Fixes the old way (SFTP, APIs, email): no copies, no stale data, less egress cost, simpler security.
- Objects: **provider** → **share** → **recipient**.

| Protocol | Recipient |
|---|---|
| **Databricks-to-Databricks** | another Databricks workspace with UC (e.g. in another region). Can receive notebooks, models, volumes |
| **Open sharing** | **non-Databricks tools** (Power BI, Tableau, Spark…), via a credential file |
| **Open-source server** | customer runs the Delta Sharing server themselves |

---

## Lakehouse Federation

**Lakehouse Federation** = umbrella term for querying data **outside UC as if it were a UC asset**, **without copying it**. Steps: UC enabled → **connection** → **foreign catalog** → grant privileges → query.

Two building blocks (shared by both forms):
- **Connection**: holds the **credentials and configuration** for the source.
- **Foreign catalog**: **mirrors the source namespace** into UC, a logical representation of an external catalog/database (e.g. AWS Glue) so UC can query it **as if it were native UC objects**.

```sql
CREATE CONNECTION sqlserver_conn TYPE sqlserver
OPTIONS (host 'srv.database.windows.net', port '1433', user '...', password '...');

CREATE FOREIGN CATALOG IF NOT EXISTS sqlserver_cat USING CONNECTION sqlserver_conn
OPTIONS (database 'gizmobox-db');

SELECT r.*, p.*                                        -- join a federated table with a UC table
  FROM sqlserver_cat.dbo.refunds r
  JOIN gizmobox.silver.payments p ON r.payment_id = p.payment_id;
```

### Query federation vs catalog federation

| | **Query federation** | **Catalog federation** |
|---|---|---|
| Federates | a **database** | a **metastore / catalog** |
| Sources | databases over JDBC: PostgreSQL (incl. Lakebase), MySQL, SQL Server, Oracle, Redshift, Snowflake, BigQuery… | Hive metastore, AWS Glue, Snowflake |
| Query runs on | **the external database** (pushed down) | **Databricks compute**, reading object storage directly |
| Extra setup | — | storage credential + external location |
| Read/Write | read in UC; some sources support write | read in UC; writes go through the source engine |
| Cost/perf | depends on the source | cheaper, faster |
| Best for | **ad-hoc, PoC**; query OLTP / other warehouse data next to lakehouse data | **migration**, hybrid |
| Long term | **long-lived**; data stays in source | **bridge** to UC managed tables |

Both can join with lakehouse tables.

### Pushdown (query federation performance)

| Operation | Pushed down to the source? |
|---|---|
| Filters, projections, limits | all sources |
| Aggregates, arithmetic | most sources, DBR 13.3 LTS+ / SQL warehouses |
| Sort with limit | most sources, DBR 13.3 LTS+ / SQL warehouses |
| Joins | newer DBR (PostgreSQL: DBR 17.2+) |
| Window functions | generally **not** |

Check the **`EXPLAIN`** output to see what was pushed down.

### Migration to UC with a federated catalog

Federation = UC as a **read-through layer** over HMS / Glue while tables are migrated in stages (then converted with `SET EXTERNAL` / `SET MANAGED`, see [[07-governance/01-table-types#In-place conversion: foreign → external → managed|In-place conversion: foreign → external → managed]]), **zero downtime**.

| Pros | Cons |
|---|---|
| UC governance while workflows keep running | performance overhead across federated catalogs |
| zero-downtime migration | managing multiple catalog systems |
| cross-catalog queries over legacy + new | many UC features only after full migration |

### Foreign catalog from AWS Glue (4 steps)

1. Create **IAM role(s)** in AWS for Glue + the underlying S3.
2. Create **storage and service credentials** in Databricks with those roles.
3. Create a **connection** object.
4. Create the **foreign catalog** mirroring the Glue database.

- Glue metadata role → **`databricks credentials create-credential` with `purpose: SERVICE`**. S3 data access → a **storage credential**.
- Creating the service credential returns an **`EXTERNAL_ID`** → put it in the **IAM role trust policy**.
- The `DatabricksGlueAccessRole` policy is **read-only** on Glue: `GetDatabase`, `GetTables`, `BatchGetPartition`… **not `glue:CreateTable`**.
