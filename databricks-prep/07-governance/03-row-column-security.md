---
tags: [databricks, notes, governance]
---

# Row filters, column masks, ABAC

## Row filters, column masks, ABAC

### RBAC vs ABAC

| | **RBAC** (role/privilege based) | **ABAC** (attribute based) |
|---|---|---|
| Decides | **whether** a principal can use an object at all | **which rows / values** they see (and can grant or deny privileges by tag) |
| Set with | `GRANT` / `REVOKE` a privilege **on each object** to a user, group or service principal | a **policy** that matches **governed tags** on the data |
| Scale | one grant per object (inheritance helps) | one policy covers **every current and future** table/column with the tag |

- They stack: a user still needs `USE CATALOG` + `USE SCHEMA` + `SELECT` (RBAC) to query the table. Row filters, column masks and ABAC policies then decide **what** that query returns.

### Data-level security: three ways

Problem: table-level access shows **all rows and all columns** to everyone who can `SELECT`. Goal: same table, different users, different visibility.

- **Row-level security** = which **rows** a user sees (UK user sees UK rows).
- **Column masking** = how **values** in a column are shown (`J***@gmail.com`). The column stays.

| | 1. Dynamic view | 2. Row filter + column mask | 3. ABAC (governed tags) |
|---|---|---|---|
| Logic lives in | a **view** on top of the table | **UDFs attached to the table** | **policies** on catalog/schema/table |
| Users query | the **view** (table unchanged) | the **table** as usual | the table as usual |
| Best for | **custom logic** | **centralized** enforcement per table | **many tables**: define once, apply by tag |

All three are evaluated **at query time** for the current user, typically with **`is_account_group_member('group')`**.

### 1. Dynamic view

```sql
CREATE VIEW sales_v AS
SELECT id, region,
       CASE WHEN is_account_group_member('admins') THEN email ELSE 'REDACTED' END AS email,
       revenue
FROM sales
WHERE is_account_group_member('admins')
   OR (region = 'UK' AND is_account_group_member('uk_sales'));
```

### 2. Row filter + column mask

```sql
CREATE FUNCTION uk_only(region STRING)
RETURN is_account_group_member('admins') OR region = 'UK';
ALTER TABLE sales SET ROW FILTER uk_only ON (region);

CREATE FUNCTION mask_email(email STRING)
RETURN CASE WHEN is_account_group_member('admins') THEN email ELSE '***' END;
ALTER TABLE sales ALTER COLUMN email SET MASK mask_email;
```

- The row filter function returns a **BOOLEAN** (row kept when true, dropped when false).
- The mask function returns the **value to show**. Its return type must match (or cast to) the column type. **One mask per column.**
- Set by the **table owner** or a user with **`MANAGE`** on the table.
- Can't be set on a **view** (use a dynamic view for that). No time travel or clones on tables with them.
- Compute: **Standard** access mode or **serverless**. **Dedicated** compute can **read** these tables only on DBR **15.4 LTS+** with serverless enabled in the workspace (the filtering runs on serverless); **writes** need DBR **16.3+**. On DBR 15.3 or lower, Dedicated can't access them.

> [!warning] Exam trap: syntax
> - Row filter: `ALTER TABLE t SET ROW FILTER f ON (col)`, set on the **table**, with `ON (columns)`.
> - Column mask: `ALTER TABLE t ALTER COLUMN c SET MASK f`, set on the **column**, no `ON`. Not `SET MASK f ON (c)`, not `MODIFY COLUMN`, not `SET DEFAULT`.
> - Group check: **`is_account_group_member('group')`** (account-level groups, the one to use with UC). `is_member()` checks workspace-local groups and account groups assigned to the workspace; `is_account_group_member()` checks account-level membership and is preferred for UC. There is no `is_user_group_member()`.

### 3. ABAC policies

1. **Tag the data** with a **governed tag** (defined at **account** level; assigning needs `ASSIGN` on the tag + `APPLY TAG` on the object): `ALTER TABLE sales ALTER COLUMN email SET TAGS ('pii' = 'email');`. Tables inherit tags from their catalog/schema; **column tags are not inherited**, set them on the column.
2. **Write the UDF** with the logic (row filter → BOOLEAN, mask → value to show).
3. **Create the policy** and **attach it** at catalog, schema or table scope. `TO` = who it applies to, `EXCEPT` = who is exempt.
4. Enforced at query time on every matching table, now and in the future.

```sql
CREATE FUNCTION ssn_last4(ssn STRING, nr INT) RETURNS STRING RETURN right(ssn, nr);

CREATE POLICY mask_ssn
ON SCHEMA prod.customers
COLUMN MASK ssn_last4
TO us_analysts EXCEPT admins
FOR TABLES
MATCH COLUMNS has_tag_value('pii', 'ssn') AS ssn
ON COLUMN ssn
USING COLUMNS (4);

DROP POLICY mask_ssn ON SCHEMA prod.customers;
```

- Row filter policy: `ROW FILTER f ... FOR TABLES WHEN has_tag_value('sensitivity','high') MATCH COLUMNS has_tag('geo_region') AS region USING COLUMNS (region)`.
- Create a policy: **owner or `MANAGE`** on the securable + **`EXECUTE`** on the UDF; DBR **16.4+** or serverless.

Benefits: **centralized, consistent, scalable**. One policy covers every current and future table that carries the tag.
