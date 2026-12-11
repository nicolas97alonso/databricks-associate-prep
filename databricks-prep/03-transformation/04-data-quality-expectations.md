---
tags: [databricks, notes, transformation]
---

# Data quality with expectations

## Data quality with expectations

**Expectations** = data quality rules, validated **row by row** during ETL.

### SQL expectations

```sql
CONSTRAINT constraint_name
EXPECT (column_condition)
[ON VIOLATION action]
```

| Action | Syntax | Invalid rows | Pipeline |
|---|---|---|---|
| **WARN** (**default**, no `ON VIOLATION`) | `EXPECT (notifications IN ('Y','N'))` | **kept** in target | continues; logs valid vs invalid counts |
| **DROP** | `ON VIOLATION DROP ROW` | **removed** | continues; logs dropped count |
| **FAIL** | `ON VIOLATION FAIL UPDATE` | n/a | **that flow fails**; **other flows unaffected**; **manual intervention** required |

**Constraints go in parentheses after the table name, before `AS`:**
```sql
CREATE OR REFRESH STREAMING TABLE 2_silver_db.orders_silver
 (
   CONSTRAINT valid_notifications EXPECT (notifications IN ('Y','N')),
   CONSTRAINT valid_date EXPECT (order_timestamp > "2021-01-01") ON VIOLATION FAIL UPDATE,
   CONSTRAINT valid_id EXPECT (customer_id IS NOT NULL) ON VIOLATION DROP ROW
 )
AS
SELECT
  order_id,
  timestamp(order_timestamp) AS order_timestamp,
  customer_id,
  notifications
FROM STREAM 1_bronze_db.orders_bronze;
```
- **Multiple constraints** per table, each **evaluated independently**.
- Flow: row enters → checked against all expectations → pass = kept; fail = the constraint's action applies.
- Metrics appear in the **execution insights** panel and the **event log**.

> [!warning] **As of Q2 2025: materialized views that use expectations are always fully refreshed** (no incremental refresh).

### Python expectations

| One rule | Many rules (dict) | Invalid row |
|---|---|---|
| `@dlt.expect` | `@dlt.expect_all` | **kept**, warning logged |
| `@dlt.expect_or_drop` | `@dlt.expect_all_or_drop` | **dropped** |
| `@dlt.expect_or_fail` | `@dlt.expect_all_or_fail` | **update fails** |

```python
valid_records = {"valid_customer_id": "customer_id IS NOT NULL",
                 "valid_name": "name IS NOT NULL"}
@dlt.expect_all_or_drop(valid_records)
```
