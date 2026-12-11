---
tags: [databricks, notes, governance]
---

# Access control and service principals

## Access control: identities, privileges, securables

### Security model

- **Identities (principals)**: **users**, **service principals**, **groups**.
- **Service principal** = a **headless identity for tools and automated processes** (jobs, CI/CD, external engines) to connect to Databricks. It is **not** a user account, **not** a UC object that stores credentials, and **not** a cluster.
- **Roles**: account admin, metastore admin, **object owner**, object user. The **owner** has all privileges on the object and can grant them.
- **Securable objects**: metastore, catalog, schema, table, view, volume, function, plus storage credential, external location, connection, share, recipient, provider.

### GRANT / REVOKE (SQL and UI)

```sql
GRANT  SELECT ON TABLE customers TO sales;      -- GRANT  <privilege> ON <securable> TO   <principal>
REVOKE SELECT ON TABLE customers FROM sales;    -- REVOKE <privilege> ON <securable> FROM <principal>
SHOW GRANTS ON TABLE customers;                 -- list grants on a securable
ALTER TABLE customers OWNER TO `data_eng`;      -- transfer ownership
```

- UI: **Catalog Explorer → object → Permissions tab → Grant / Revoke**. Same privileges as SQL.

### Privileges needed at each level

To read a table you need privileges **at every level**:

| Level | Needed to read | Needed to create |
|---|---|---|
| Catalog | **`USE CATALOG`** | `CREATE SCHEMA` |
| Schema | **`USE SCHEMA`** | `CREATE TABLE` / `CREATE FUNCTION` |
| Table / view | **`SELECT`** | — (to **write**: `MODIFY` **+ `SELECT`**) |
| Function | `EXECUTE` | — |

- **Inheritance**: an inheritable privilege granted on a catalog or schema applies to **applicable descendant securables**, now and in the future. `GRANT SELECT ON SCHEMA s` → all tables in `s`. `ALL PRIVILEGES` expands to applicable privileges at that level and descendants, subject to the exclusions below.
- **`MODIFY`** = insert, update, delete (and `MERGE`) in one privilege. Writing also needs **`SELECT`** on the table, plus `USE CATALOG` + `USE SCHEMA`. `MODIFY` can't be granted on a foreign table (read-only).
- `CREATE CATALOG` is a **metastore**-level privilege.
- Privileges are **additive** across a user's groups. `REVOKE` from one group removes only that grant: the user keeps access if **another group** they belong to has it, or if it is granted at a **higher level** (schema/catalog), or if they **own** the object. `USE SCHEMA` alone never gives `SELECT`.

**Read-only on all current and future tables in a schema:**
```sql
GRANT USE CATALOG ON CATALOG main TO analysts;
GRANT USE SCHEMA, SELECT ON SCHEMA main.sales TO analysts;
```

> [!warning] Exam trap
> There is **no** `TABLE main.sales.*` wildcard. Grant on the **schema** and it inherits downward.

### Which grant for which need

| Need | Grant |
|---|---|
| Read **one** table | `USE CATALOG` on catalog + `USE SCHEMA` on schema + `SELECT` **on the table** |
| Read **all current and future** tables in a schema | `USE CATALOG` + `USE SCHEMA` + `SELECT` **on the schema** |
| Read **and insert/update** one table | the read grants + **`MODIFY` on the table** |
| Create tables in a schema | `USE CATALOG` + `USE SCHEMA` + **`CREATE TABLE` on the schema** |
| See that objects exist (name, description, tags) **without reading data**, and request access | **`BROWSE`** on the catalog (needs no `USE CATALOG` / `USE SCHEMA`) |
| Let a non-owner grant/revoke, transfer ownership, drop the object | **`MANAGE`** (does not give the data privileges themselves; the holder can grant them to themselves) |
| Run a UDF | `EXECUTE` on the function |

- Table grant = **that table only**. Schema grant = **every table in the schema, now and later**. Catalog grant = every schema and table in it.
- `USE SCHEMA` alone reads nothing. `SELECT` on a table without `USE SCHEMA` on its schema also reads nothing, **even for the table owner**.
- `ALL PRIVILEGES` = everything on the object and its children, **except** `MANAGE`, `EXTERNAL USE SCHEMA`, `EXTERNAL USE LOCATION`, `READ METADATA`. `SHOW GRANTS` shows it as `ALL PRIVILEGES`, not the individual privileges.

### DENY

- Unity Catalog has **no `DENY` SQL statement** on tables, columns or schemas. Access is removed with **`REVOKE`** or by never granting it. (`DENY` existed in legacy Hive metastore table ACLs, UNVERIFIED.)
- The only deny in UC is an **ABAC DENY policy** (Beta): it denies the `MANAGE ACCESS CONTROL` privilege when a tag condition matches, and it wins over any grant of that privilege.
- "Hide a column's value from everyone except group X" → a **column mask**, not a DENY. "Hide rows" → a **row filter**.

---

## External engines: service principals and privileges

Both patterns use a **service principal** for the external engine and the **`EXTERNAL USE SCHEMA`** privilege. Tables must be UC managed **Iceberg** or **Delta + UniForm**, read through the UC **Iceberg REST** catalog.

> [!tip] The privilege difference
> Read-only → `EXTERNAL USE SCHEMA, USE CATALOG, USE SCHEMA, SELECT`. Read **and write** → add **`MODIFY`** (keep `SELECT`): `EXTERNAL USE SCHEMA, USE CATALOG, USE SCHEMA, SELECT, MODIFY`. `SELECT` only = no writes; `ALL PRIVILEGES` = too broad.

### Use case 1: centralized processing, external analytics

**Databricks is the hub**: it ingests and transforms (Lakeflow Jobs, Spark Declarative Pipelines). UC governs. External engines (Snowflake, Trino) **read** the same tables through Iceberg REST.

Benefits: unified governance, Databricks optimizations (Predictive Optimization, Liquid Clustering), flexibility, simpler architecture (one catalog).

**Reading UC data from Snowflake**

| Side | Step |
|---|---|
| Prereq | user or SP with **Account Admin**, plus an equivalent role in Snowflake |
| Databricks 1 | enable external data access (metastore) |
| Databricks 2 | create managed tables: **managed Iceberg** or **Delta + UniForm** |
| Databricks 3 | create a **service principal** + client secret |
| Databricks 4 | grant **`EXTERNAL USE SCHEMA`, `SELECT`, `USE CATALOG`, `USE SCHEMA`** to the SP |
| Snowflake 1 | `CREATE CATALOG INTEGRATION` with SP credentials + UC Iceberg REST URL |
| Snowflake 2 | `CREATE ICEBERG TABLE` referencing the integration |
| Snowflake 3 | `SELECT` like any other Snowflake table |

- **`ACCESS_DELEGATION_MODE = VENDED_CREDENTIALS`** in the Snowflake catalog integration = **UC issues short-lived, scoped credentials** to Snowflake.

### Use case 2: centralized governance, external compute

**External engines do the work** (EMR ETL, Flink streaming, external Spark batch) and **write** UC managed Iceberg tables. UC is purely the **governance + metadata layer**.

Scenarios: data scientists on EMR, compliance teams wanting the same security everywhere, ETL on external engines, BI through Snowflake.

**Writing UC data from EMR**

| Side | Step |
|---|---|
| Databricks 1–3 | same as use case 1 (enable access, managed tables, service principal) |
| Databricks 4 | grant **`EXTERNAL USE SCHEMA`, `SELECT`, `MODIFY`, `USE CATALOG`, `USE SCHEMA`** |
| EMR 1 | EMR cluster with Spark + Iceberg runtime libraries |
| EMR 2 | Spark config: REST catalog URI, token URI, SP client ID/secret |
| EMR 3 | run ETL with UC tables as targets, write back through the REST catalog |

Same pattern for Spark on Kubernetes, Dataproc, Trino, Flink. Each has its own config syntax.
