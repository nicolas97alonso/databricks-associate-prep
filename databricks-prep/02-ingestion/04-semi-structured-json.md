---
tags: [databricks, notes, ingestion]
---

# Semi-structured JSON

## Semi-structured JSON

JSON structure: **objects** `{}` with **key→value**; values = string, number, boolean, array, object, null; objects can be **flat or nested**.

### Three approaches to a JSON-string column

| Approach | Pros | Cons |
|----------|------|------|
| **STRING** | holds any JSON, no constraints | least performant; access with colon syntax `json_column:name`, `json_column:address:city` |
| **STRUCT** | enforces schema, **efficient querying** | must define schema |
| **VARIANT** | **any data, no upfront schema, best perf** | was public preview in 2025 Q2 (UNVERIFIED: may be GA now) |

> [!tip] Exam: "query nested fields + schema evolution + good performance as usage grows" → **VARIANT**.

### JSON → Databricks SQL type mapping

| JSON | SQL type |
|------|----------|
| String | `STRING` |
| Number | `INT` / `FLOAT` / `DOUBLE` |
| Boolean | `BOOLEAN` |
| Object | `STRUCT<>` |
| Array | `ARRAY<>` |

### Deriving & applying a schema

```sql
-- 1. derive schema from a sample string
SELECT schema_of_json('sample-json-string');
-- returns e.g. STRUCT<name:STRING, age:INT, address:STRUCT<city:STRING,state:STRING>, children:ARRAY<STRUCT<name:STRING,age:INT>>>

-- 2. apply schema to parse the column into a STRUCT
SELECT from_json(json_col, 'json-struct-schema') AS struct_column FROM table;
```
- **`schema_of_json`** auto-infers structure from an example string.
- **`from_json`** parses a JSON string column into a **STRUCT** column using that schema.

### Worked flow: orders JSON string → struct → one row per item

**1. Keep each record as a string.** Read the file with `text` format: one column `value`. Use it when the `json` format can't parse the file.

```sql
CREATE OR REPLACE VIEW gizmobox.bronze.v_orders AS
SELECT * FROM text.`/Volumes/gizmobox/landing/operational_data/orders`;
```

**2. Query the string with colon syntax.**

```sql
SELECT value:order_id,                              -- top-level field
       value:items[0]               AS item_1,      -- array element, index from 0
       value:items[0].item_id::INT  AS item_1_id    -- nested field with a dot, cast with ::
  FROM gizmobox.bronze.v_orders;
```
- `<column>:<path>` returns a **STRING**. Cast with `::TYPE`.

**3. Fix bad JSON, then parse it.**

```sql
-- order_date was written unquoted: "order_date": 2024-10-01 → "order_date": "2024-10-01"
SELECT regexp_replace(value, '"order_date": (\\d{4}-\\d{2}-\\d{2})', '"order_date": "$1"') AS fixed_value
  FROM gizmobox.bronze.v_orders;          -- $1 = first capture group

SELECT schema_of_json(fixed_value) FROM tv_orders_fixed LIMIT 1;   -- copy this schema string
SELECT from_json(fixed_value,
         'STRUCT<order_id: BIGINT, customer_id: BIGINT,
                 items: ARRAY<STRUCT<item_id: BIGINT, price: BIGINT, quantity: BIGINT,
                                     details: STRUCT<brand: STRING, color: STRING>>>>') AS json_value
  FROM tv_orders_fixed;
```

**4. Read the struct with dots, dedupe and explode the array.**

```sql
SELECT json_value.order_id,
       json_value.customer_id,
       explode(array_distinct(json_value.items)) AS item   -- array_distinct drops duplicate elements
  FROM gizmobox.silver.orders_json;

SELECT order_id, customer_id, item.item_id, item.price, item.details.brand
  FROM tv_orders_exploded;                                   -- flatten the struct with dots
```
- **STRING** column → colon (`value:order_id`). **STRUCT** column → dot (`json_value.order_id`).
- `explode` repeats the other columns once per element. NULL or empty arrays give no rows (`explode_outer` keeps them).
- PySpark: same function names in `pyspark.sql.functions`: `F.regexp_replace`, `F.schema_of_json`, `F.from_json("fixed_value", schema_string)`, `F.array_distinct`, `F.explode`. Select struct fields as `"json_value.order_id"`.

### Audit log delivery (sample exam question)

Audit logs delivered to a customer S3 bucket: format **JSON**, usually delivered within **15 minutes**, and new deliveries **can overwrite** existing files.
