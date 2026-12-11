---
tags: [databricks, notes, transformation]
---

# PySpark DataFrames

## PySpark DataFrame traps

> [!tip] The exam shows PySpark code and asks what it does. Read every line: is the result assigned? Which join form? Which union? Which explode?

### Reader → transform → writer

| API | Example |
|---|---|
| **DataFrameReader** | `spark.read.csv("path")`, `spark.read.format("parquet").load("path")`, `spark.read.table("t")` |
| **DataFrame API** | `df.select("name","age")`, `df.filter("age > 30")`, `df.join(other_df, "id")` |
| **DataFrameWriter** | `df.write.parquet("path")`, `df.write.format("delta").save("path")`, `.saveAsTable("t")` |
| Streaming | `spark.readStream` → DataFrame → `df.writeStream` |
| SQL from Python | `spark.sql("SELECT ...")` returns a DataFrame |
| DataFrameWriterV2 | `df.writeTo("t").createOrReplace()` = like `CREATE OR REPLACE TABLE` (schema can change) |

- Same thing, two spellings: `spark.table("t")` = `spark.read.table("t")`; `spark.read.json(p)` = `spark.read.format("json").load(p)`.
- Schema on read: a DDL string `.schema("payment_id INT, payment_method STRING")`, or a `StructType([StructField("payment_id", IntegerType()), ...])` from `pyspark.sql.types`.

- PySpark = Python API for Spark; more flexible than SQL, and works with Python libraries.
- Write modes: `df.write.mode("append" | "overwrite" | "errorifexists" | "ignore")`. **Default = `errorifexists`** (fails if the table exists).
- Lineage columns on ingest: `.withColumn("file_path", col("_metadata.file_path")).withColumn("ingestion_date", current_timestamp())`.

### DataFrames are immutable

Every transformation returns a new DataFrame. If you don't assign the result, nothing changes:
```python
df = spark.table("main.bronze.orders")   # column is named amt
df.withColumnRenamed("amt", "amount")    # result thrown away
df.filter("amount > 0").show()           # error: amount does not exist
# fix: df = df.withColumnRenamed("amt", "amount")
```

### Clean: nulls, types, columns (bronze → silver)

```python
from pyspark.sql import functions as F

df = (spark.read.table("main.bronze.orders")
      .dropna(subset=["order_id"])                    # drop rows where order_id is NULL
      .fillna({"status": "UNKNOWN", "qty": 0})        # replace NULLs per column
      .withColumn("amount", F.col("amount").cast("double"))
      .withColumn("order_date", F.to_date("order_ts"))
      .withColumnRenamed("cust", "customer_id")
      .drop("_rescued_data")
      .filter(F.col("qty") > 0))                      # where() = same as filter()
df.write.mode("overwrite").saveAsTable("main.silver.orders")
```

| Need | Code |
|---|---|
| Add or replace a column | `withColumn("c", expr)` (same name = **replaces** it) |
| Rename / drop | `withColumnRenamed("old", "new")` / `drop("c1", "c2")` |
| Change type | `F.col("c").cast("int")`, `F.to_date(...)`, `F.to_timestamp(...)` |
| Drop rows with NULLs | `dropna()` = `na.drop()`; default `how="any"`; `subset=[...]` limits the columns |
| Replace NULLs | `fillna(value)` or `fillna({"col": value})` |
| Filter rows | `filter(...)` = `where(...)`; accepts a SQL string or a column expression |

### Combine: joins and unions

- `a.join(b, "customer_id", "left")` (column name, or a list `on=["k1", "k2"]` for **multiple keys**) keeps **one** key column.
- `a.join(b, a.customer_id == b.customer_id, "left")` (expression) keeps **both**, so `select("customer_id")` is **ambiguous**. Multiple keys as expression: `(a.k1 == b.k1) & (a.k2 == b.k2)`.
- `left` keeps every row of `a` (NULLs where no match); `right` keeps every row of `b` (`a.join(b, ..., "right")` = keep all of `b`); `full` keeps every row of both; `inner` drops unmatched rows.
- `left_semi` returns the rows of `a` that **have** a match in `b`; `left_anti` returns the rows of `a` that have **no** match. Both return only the columns of `a`.
- `a.crossJoin(b)` = every combination; rows = rows(a) × rows(b).
- **Broadcast join**: a dimension above `spark.sql.autoBroadcastJoinThreshold` (Apache Spark default **10 MB**) may use a shuffle join rather than broadcast. Databricks AQE separately uses `spark.databricks.adaptive.autoBroadcastJoinThreshold` (documented default **30 MB**) for runtime conversion; inspect the effective configuration and query plan. Fix: `fact.join(F.broadcast(dim), "product_id")` or raise the threshold. **`-1` disables** automatic broadcast.

| | Matches columns | Duplicates |
|---|---|---|
| `df1.union(df2)` | **by position** | **kept** (like SQL `UNION ALL`) |
| `df1.unionByName(df2)` | **by name** | kept |
| `unionByName(df2, allowMissingColumns=True)` | by name; missing columns → NULL | kept |
| SQL `UNION` | by position | **removed** |
| SQL `UNION ALL` | by position | kept |

SQL set operators: `INTERSECT` = rows in both queries; `EXCEPT` (synonym `MINUS`) = rows of the first query that are not in the second. Both remove duplicates.

> [!warning] Exam trap
> DataFrame `union` does **not** remove duplicates. For SQL `UNION` behaviour add `.distinct()`. Same columns in a different order → `union` silently mixes them; use `unionByName`.

### Reshape: arrays

- `F.split("tags", ",")` turns a string into an **array**.
- `F.explode(...)` gives one row per element but **drops** rows whose array is NULL or empty.
- `F.explode_outer(...)` **keeps** them, with NULL.
- `F.collect_set(col)` gathers a group's values into an array **without duplicates**; `F.collect_list(col)` keeps duplicates. Neither guarantees order. Collecting an array column gives an array of arrays: `F.flatten(...)` merges them, `F.array_distinct(...)` removes repeats.

### Deduplicate: latest row per key

```python
from pyspark.sql import Window
w = Window.partitionBy("order_id").orderBy(F.col("updated_at").desc(), F.col("event_id").desc())  # stable tie-breaker
df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
```

| Method | Removes |
|---|---|
| `distinct()` | only **fully identical** rows |
| `dropDuplicates(["k"])` | all but one row per key, **which one is not guaranteed** (also after `orderBy`) |
| `row_number()` over a window, `rn = 1` | all but the **chosen** row per key (deterministic only if ordering breaks ties; choose a source sequence or stable unique event ID) |
| `groupBy("k")` | loses the other columns |

### Aggregate and describe

```python
df.groupBy("customer_id").agg(
    F.count("*").alias("orders"),
    F.avg("amount").alias("mean_amount"),          # F.mean = F.avg
    F.approx_count_distinct("product_id").alias("approx_products"))
```
- `count("*")` counts all rows; `count("col")` **skips NULLs**.
- `countDistinct("c")` = exact, expensive. **`approx_count_distinct("c")`** = fast estimate (HyperLogLog++), default max relative error `rsd=0.05`. SQL: `approx_count_distinct(c)`.
- `describe()` = count, mean, stddev, min, max. `summary()` = the same **plus 25%, 50%, 75%**. `summary("count", "50%")` returns only the stats you name.

### Tuning parameters

| Param | Controls |
|---|---|
| `spark.sql.shuffle.partitions` (default 200) | partitions for **DataFrame/SQL** shuffles (`groupBy`, `join`). Too high on small data → thousands of tiny tasks; too low on big data → huge tasks that spill |
| `spark.default.parallelism` | partitions for **RDD** operations only |
| `spark.sql.autoBroadcastJoinThreshold` | max table size broadcast automatically (default 10 MB; `-1` = off) |
| `spark.executor.memory` / `spark.driver.memory` | memory per executor / for the driver |

AQE can coalesce small shuffle partitions and split skewed ones in joins at runtime. After changing a param, **re-measure** in the Spark UI.
