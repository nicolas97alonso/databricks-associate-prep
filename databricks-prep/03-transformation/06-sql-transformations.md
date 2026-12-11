---
tags: [databricks, notes, transformation]
---

# SQL transformations

## SQL transformations

The SQL side of bronze → silver → gold cleaning. PySpark versions: [[03-transformation/02-pyspark-dataframes|PySpark DataFrames]]. JSON strings and exploding arrays: [[02-ingestion/04-semi-structured-json#Worked flow: orders JSON string → struct → one row per item|JSON worked flow]].

### Profile the data

- No code: in a notebook result, **+** → **Data Profile**. In code: **`dbutils.data.summarize(df)`**.
- By hand:

```sql
SELECT COUNT(*),                      -- all rows
       COUNT(email),                  -- non-NULL emails only
       COUNT_IF(email IS NULL),       -- NULL emails
       COUNT(DISTINCT customer_id)    -- unique non-NULL ids
  FROM gizmobox.bronze.v_customers;
```

### Remove NULL keys and duplicates

```sql
-- NULL keys + exact duplicate rows
CREATE OR REPLACE TEMPORARY VIEW v_customers_distinct AS
SELECT DISTINCT * FROM gizmobox.bronze.v_customers WHERE customer_id IS NOT NULL;

-- latest row per key: max timestamp per key, joined back
WITH cte_max AS (
  SELECT customer_id, MAX(created_timestamp) AS max_ts
    FROM v_customers_distinct
   GROUP BY customer_id)
SELECT t.*
  FROM v_customers_distinct t
  JOIN cte_max m
    ON t.customer_id = m.customer_id AND t.created_timestamp = m.max_ts;
```
- `DISTINCT *` removes only **fully identical** rows. Two versions of the same customer need the latest-per-key step.
- Two rows with the same max timestamp both survive the join. `row_number()` keeps exactly one: [[03-transformation/02-pyspark-dataframes#Deduplicate: latest row per key|Deduplicate: latest row per key]].
- PySpark: `groupBy("customer_id").agg(F.max("created_timestamp"))`, then join back on key + timestamp and `select(df["*"])`.

### Types, dates, strings, codes

| Need | SQL | PySpark |
|---|---|---|
| Change type | `CAST(dob AS DATE)` | `F.col("dob").cast("date")` |
| Date from a timestamp | `CAST(date_format(ts, 'yyyy-MM-dd') AS DATE)` | `F.date_format("ts", "yyyy-MM-dd").cast("date")` |
| Time as text | `date_format(ts, 'HH:mm:ss')` | `F.date_format("ts", "HH:mm:ss")` |
| Month key | `date_format(ts, 'yyyy-MM')` | `F.date_format("ts", "yyyy-MM")` |
| Code → label | `CASE status WHEN 1 THEN 'Success' WHEN 2 THEN 'Pending' END` | `F.when(F.col("status") == 1, "Success").when(F.col("status") == 2, "Pending")` |
| Part of a string by separator | `split(reason, ':')[0]` | `F.split("reason", ":")[0]` |
| Part of a string by regex | `regexp_extract(reason, '^([^:]+):', 1)` | `F.regexp_extract("reason", r"^([^:]+):", 1)` |
| Id from a file path | `regexp_extract(path, '.*/([0-9]+)\\.png$', 1)` | `F.regexp_extract("path", r".*/([0-9]+)\.png$", 1)` |

- `date_format` returns a **string**. Cast it to get a DATE.
- `split(...)[i]` indexes from **0**. In `regexp_extract(s, pattern, n)`, `n` = capture group (1 = first `( )`, 0 = whole match).
- No `ELSE` in `CASE` (or no `.otherwise()` after `F.when`) → **NULL** for values not listed.

### Pivot rows into columns

```sql
SELECT *
  FROM (SELECT customer_id, address_type, address_line_1, city FROM gizmobox.bronze.v_addresses)
 PIVOT (MAX(address_line_1) AS address_line_1,
        MAX(city)           AS city
        FOR address_type IN ('shipping', 'billing'));
-- one row per customer: shipping_address_line_1, shipping_city, billing_address_line_1, billing_city
```
- Columns that are neither aggregated nor in `FOR` become the row key (here `customer_id`).
- PySpark: `df.groupBy("customer_id").pivot("address_type", ["billing", "shipping"]).agg(F.max("city").alias("city"), ...)`.

### Aggregate for gold

```sql
CREATE TABLE IF NOT EXISTS gizmobox.gold.order_summary_monthly AS
SELECT date_format(transaction_timestamp, 'yyyy-MM') AS order_month,
       customer_id,
       COUNT(DISTINCT order_id) AS total_orders,        -- orders, not item rows
       SUM(quantity)            AS total_items_bought,
       SUM(price * quantity)    AS total_amount
  FROM gizmobox.silver.orders                           -- one row per order item
 GROUP BY order_month, customer_id;
```
- After `explode` one order spans several rows, so count orders with **`COUNT(DISTINCT order_id)`**.
- **`GROUP BY ALL`** = group by every non-aggregated column in the `SELECT`.

### Higher-order functions: arrays and maps without exploding

Syntax: `fn(array, x -> expr)`; for maps `fn(map, (k, v) -> expr)`.

| Function | Does | Example |
|---|---|---|
| `TRANSFORM` | changes every element | `TRANSFORM(items, x -> UPPER(x))` |
| `FILTER` | keeps matching elements | `FILTER(items, x -> x LIKE '%smart%')` |
| `EXISTS` | TRUE if any element matches | `EXISTS(items, x -> x = 'monitor')` |
| `AGGREGATE` | folds the array into one value (start value, merge) | `AGGREGATE(items, 0, (acc, x) -> acc + x.price)` |
| `TRANSFORM_KEYS` | changes map keys | `TRANSFORM_KEYS(prices, (k, v) -> UPPER(k))` |
| `TRANSFORM_VALUES` | changes map values | `TRANSFORM_VALUES(prices, (k, v) -> ROUND(v * 1.10, 2))` |
| `MAP_FILTER` | keeps matching map entries | `MAP_FILTER(prices, (k, v) -> v > 500)` |

- Array of structs: `TRANSFORM(items, x -> named_struct('name', UPPER(x.name), 'price', ROUND(x.price * 1.10, 2)))`.
- Builders: `array(...)`, `map('k1', v1, 'k2', v2)`, `named_struct('k1', v1, 'k2', v2)`.
