---
tags: [databricks, overview, transformation]
---

# §3 Data Transformation and Modeling

> [!summary] TL;DR
> **22% of the exam (≈ 10 of 45 questions), the biggest section.** Reading PySpark or SQL and predicting the result: cleaning, joins, dedupe, aggregations, tuning. Plus Spark Declarative Pipelines: which dataset type, expectations, AUTO CDC.

## [[03-transformation/01-sql-files-views|Query files, views and external tables with SQL]]
- Query files directly: ``SELECT * FROM json.`/path` `` (a file, a wildcard or a folder). CSV with options → `read_files()` or an external table `USING CSV OPTIONS (...) LOCATION '...'`.
- Files under an external table changed → `REFRESH TABLE t` before querying.
- **View** = stored in UC. **Temporary view** = this session only. **Global temporary view** = all sessions on the same cluster (`global_temp`).
- SQL UDF: `CREATE FUNCTION f(x STRING) RETURNS STRING RETURN ...`. Callers need `EXECUTE`. Prefer SQL UDFs over Python UDFs.

## [[03-transformation/02-pyspark-dataframes|PySpark DataFrames]]
- DataFrames are **immutable**: a transformation whose result isn't assigned changes nothing.
- Join on a column name (`"id"` or `["k1", "k2"]`) keeps one key column. Join on an expression keeps both, so `select("id")` is ambiguous.
- `union` matches columns by **position**, `unionByName` by **name**. Both keep duplicates (SQL `UNION` removes them).
- `explode` drops rows with a NULL or empty array, `explode_outer` keeps them.
- Latest row per key = `row_number()` over a window, keep `rn = 1`. `dropDuplicates` keeps an arbitrary row.
- `count("col")` skips NULLs. `approx_count_distinct` = fast estimate. `summary()` = `describe()` + 25/50/75%.
- `spark.sql.shuffle.partitions` (default 200) = DataFrame and SQL shuffles. `spark.default.parallelism` = RDDs only.
- Small table above the 10 MB `autoBroadcastJoinThreshold` → `F.broadcast(dim)` (`-1` turns automatic broadcast off). Re-measure after tuning.

## [[03-transformation/03-declarative-pipelines|Spark Declarative Pipelines]]
- **Streaming table** = incremental, appends new data, DML allowed. `CREATE OR REFRESH STREAMING TABLE ... AS SELECT ... FROM STREAM ...`; **`STREAM` is required**.
- **Materialized view** = precomputed result, refreshed incrementally when possible (serverless), any layer, no DML, no `STREAM`.
- **View** = virtual. `CREATE VIEW` is registered in UC, `CREATE TEMPORARY VIEW` exists only in the pipeline. No `OR REFRESH`, can't be a streaming source.
- Old DLT syntax still works: `STREAMING LIVE TABLE` → `STREAMING TABLE`, `LIVE TABLE` → `MATERIALIZED VIEW`, `APPLY CHANGES` → `AUTO CDC`.
- Pipeline parameter = `'${key}'`. `{{ }}` is Lakeflow Jobs syntax.
- Dependencies between datasets are resolved automatically; you don't order the code.
- **Stream-snapshot join** (streaming table + static table) = only new rows, joined to the whole static table. **MV join** = all rows every run.
- **Triggered** mode = process what's there, then stop (cheaper). **Continuous** = always on (fresher). Switching needs no code change.
- **Full refresh** = clears streaming tables and their checkpoints, reprocesses everything.

## [[03-transformation/04-data-quality-expectations|Data quality with expectations]]
- `CONSTRAINT name EXPECT (cond) [ON VIOLATION ...]`. No clause = **WARN** (row kept, the default) · `DROP ROW` · `FAIL UPDATE` (that flow stops, other flows continue).
- Python: `@dp.expect` / `@dp.expect_or_drop` / `@dp.expect_or_fail`. The `expect_all*` versions take a dict of rules.
- A materialized view with expectations is always fully refreshed.

## [[03-transformation/05-cdc-scd|Change Data Capture and SCD]]
- **SCD 1** = overwrite, no history. **SCD 2** = a new row per change, with `__START_AT` / `__END_AT` (NULL = current row). SCD 3 is not supported by pipelines.
- `AUTO CDC INTO target FROM STREAM(source)`: `KEYS` and `SEQUENCE BY` required, `APPLY AS DELETE WHEN`, `STORED AS SCD TYPE 1|2` (default 1), `TRACK HISTORY ON` (SCD 2 only).
- The target streaming table must be created first.

## [[03-transformation/06-sql-transformations|SQL transformations]]
- `COUNT(col)` skips NULLs, `COUNT_IF(col IS NULL)` counts them.
- `date_format` returns a **string**: cast it to get a DATE.
- `split(s, ':')[0]` indexes from 0. `regexp_extract(s, re, 1)` = the first capture group.
- `PIVOT (agg FOR col IN (...))` turns rows into columns.
- Work on arrays without exploding: `TRANSFORM`, `FILTER`, `EXISTS`, `AGGREGATE`.
- After `explode`, count orders with `COUNT(DISTINCT order_id)`.
