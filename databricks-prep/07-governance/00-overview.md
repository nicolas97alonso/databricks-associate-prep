---
tags: [databricks, overview, governance]
---

# §7 Governance and Security

> [!summary] TL;DR
> **15% of the exam (≈ 7 of 45 questions).** Who owns the data and who can see it: managed vs external tables, GRANT and REVOKE down the catalog → schema → table hierarchy, and row and column security (row filters, column masks, ABAC).

## [[07-governance/01-table-types|Table types: managed, external, foreign]]
- **Managed** = UC manages data and metadata (the default, gets automatic optimizations). **External** = UC manages metadata only; data stays at a `LOCATION` path. **Foreign** = federated from HMS or Glue.
- `DROP TABLE`: managed → the data files are deleted too. External → metadata only. `UNDROP TABLE` works within 7 days.
- Convert in place: `SET EXTERNAL` (foreign → external), `SET MANAGED` (external → managed, **moves the data**). `DRY RUN` checks first. Undo `SET MANAGED` = **`UNSET MANAGED`** (within 14 days), not `SET EXTERNAL`.
- Liquid Clustering and Predictive Optimization on managed tables: [[06-troubleshooting/04-delta-optimization|§6 Delta optimization]].

## [[07-governance/02-access-control|Access control and service principals]]
- `GRANT <privilege> ON <securable> TO <principal>`, `REVOKE ... FROM ...`. Principals = users, groups, service principals. UI: Catalog Explorer → Permissions.
- Reading a table needs **USE CATALOG + USE SCHEMA + SELECT**. Writing (insert/update/delete) needs **`MODIFY` + `SELECT`**.
- `BROWSE` = see metadata, no data. `MANAGE` = manage grants without owning the object.
- Grants inherit downward: SELECT on a schema covers its current and future tables. There is no `schema.*` wildcard.
- Privileges add up across groups: after a REVOKE from one group, the user keeps access granted through another group, a higher level, or ownership.
- **Service principal** = headless identity for jobs, CI/CD and external tools. Not a user, not a credential, not a cluster.
- External engines read with `EXTERNAL USE SCHEMA` + `USE CATALOG` + `USE SCHEMA` + `SELECT`. Writing adds `MODIFY`.

- No `DENY` SQL statement in UC: remove access with `REVOKE`. The only deny is an ABAC DENY policy (Beta). Hide values from a group → column mask.

## [[07-governance/03-row-column-security|Row filters, column masks, ABAC]]
- **RBAC** (`GRANT` per object) decides whether you can query; **ABAC** (policy on governed tags) decides which rows and values you see. Both apply.
- Three options: **dynamic view** (logic in a view) · **row filter / column mask** (a UDF attached to the table) · **ABAC** (a policy on governed tags, many tables at once).
- Row filter: the UDF returns a BOOLEAN. `ALTER TABLE t SET ROW FILTER f ON (col)`.
- Column mask: `ALTER TABLE t ALTER COLUMN c SET MASK f` (no `ON`).
- Group check = `is_account_group_member('group')`.

## [[07-governance/04-sharing-federation|Delta Sharing and Lakehouse Federation]]
- **Delta Sharing**: provider → share → recipient. Databricks-to-Databricks, or open sharing for non-Databricks tools.
- **Lakehouse Federation** = connection + foreign catalog: query data outside UC without copying it.
- **Query federation** (a database) runs in the source; long-lived, for ad hoc queries. **Catalog federation** (HMS, Glue) runs on Databricks compute; a bridge for migration.
