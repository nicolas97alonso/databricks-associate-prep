---
tags: [databricks, notes, transformation]
---

# Spark Declarative Pipelines

## Spark Declarative Pipelines (SDP)

### What SDP is

Stack: **Optimized storage** (Delta/Parquet/Iceberg) → **Unity Catalog** → **Lakeflow** = **Connect** (ingestion) + **Spark Declarative Pipelines / SDP** (ETL) + **Jobs** (orchestration), all on Apache Spark + Structured Streaming.

**SDP** (formerly **Delta Live Tables / DLT**) = a **declarative** framework to build **batch and streaming** pipelines in **SQL or Python**. You write the transformation logic; SDP handles the rest.

- Pipelines manage the **data flow**; Lakeflow Jobs manage the **workflow** (schedules, file-arrival triggers, ETL/BI/ML tasks, including pipelines).
- Problem it solves: engineers spend effort on things other than transformation logic: version control, deployment infrastructure, quality checks, governance, discovery, **backfills, dependency management, partitions, checkpointing & retries**, streaming, orchestration. Result: labor-intensive development (slow, error-prone), operational complexity (high cost), siloed batch vs streaming (limited flexibility).

| Benefit | What it means |
|---------|---------------|
| **Simplified Pipeline Authoring** | SQL or Python; **no orchestration logic**; zero boilerplate: error handling + dependency management built in |
| **Intelligent Optimization at Scale** | **Auto-scaling**, **self-healing** (automatic recovery), lower overhead → this is the "**Automated Scaling and Recovery**" that improves reliability and reduces maintenance |
| **Unified Batch and Streaming** | one platform, workload-aware, **no rewrites**: same code for batch and streaming |

### Batch vs streaming, medallion layers

- **Batch** = large volume arriving at once. **Streaming** = small continuous increments, near real time. You can **switch modes easily**.
- **Bronze** = raw, as-is (+ optional metadata columns). **Silver** = cleaned/transformed. **Gold** = business-level aggregates for BI/ML/AI.
- **Gold objects** for BI in UC: materialized views, views, streaming tables, Delta tables.

### Dataset types

| | **Streaming Table (ST)** | **Materialized View (MV)** | **View** |
|---|---|---|---|
| Is | Delta table that streams write to, **exactly once** | Delta table holding a **precomputed query result** | **no physical data** (virtual) |
| Processing | **incremental**, only new data, **appends** | recalculated to reflect current upstream state; **incremental when possible** | evaluated from its query |
| SQL | `CREATE OR REFRESH STREAMING TABLE` | `CREATE OR REFRESH MATERIALIZED VIEW` | `CREATE VIEW` / `CREATE TEMPORARY VIEW` |
| Source keyword | **`FROM STREAM …`** (required) | **no `STREAM`** | no `STREAM` |
| DML (`INSERT`/`UPDATE`/`DELETE`) | **allowed** | **not allowed**: change the query | n/a |
| Typical use | Bronze ingestion, Silver incremental transforms; low latency, large volume | aggregations, transformations, **aggregates for BI**, pre-computing slow / frequent queries: **any layer** | intermediate / reusable logic, data quality checks |

### Streaming tables

- Supports **batch or streaming** incremental processing, **exactly-once processing of files**.
- Each refresh **appends** data added to the source.
- **Must use `FROM STREAM read_files()`** for incremental reads with checkpointing → this uses **Auto Loader** (tracks new files; each file name read only once → no duplicate reads).

**Bronze, from files:**
```sql
CREATE OR REFRESH STREAMING TABLE 1_bronze_db.orders_bronze AS
SELECT
  *,
  current_timestamp() AS processing_time,
  _metadata.file_name AS source_file
FROM STREAM read_files(
  "${source_path}/orders",
  format => 'JSON');
```
- `current_timestamp()` and `_metadata.file_name` = metadata columns (ingest time, source file).
- `STREAM` = streaming semantics, process new files as they arrive. `read_files()` = reads files at the path → tabular.

**Silver, from another streaming table:**
```sql
CREATE OR REFRESH STREAMING TABLE 2_silver_db.orders_silver AS
SELECT
  order_id,
  timestamp(order_timestamp) AS order_timestamp,
  customer_id,
  notifications
FROM STREAM 1_bronze_db.orders_bronze;
```
`FROM STREAM <table>` → only rows that landed in Bronze since the last run are transformed.

> [!warning] Exam trap
> Correct form is `CREATE OR REFRESH STREAMING TABLE … AS SELECT …`. A version without `AS` (`CREATE STREAMING TABLE bronze SELECT …`) is wrong.

### Materialized views

1. **Dynamic recalculation**: results reflect changes in upstream datasets on every update.
2. **Pipeline-driven**: created and updated by the pipeline.
3. `CREATE OR REFRESH MATERIALIZED VIEW`.
4. **Usable anywhere** in the pipeline, not only Gold.
5. **Incremental refresh** where applicable: **supported on Serverless**.
6. **Cost-based optimizer** decides incremental refresh vs full recompute.

```sql
CREATE OR REFRESH MATERIALIZED VIEW 3_gold_db.gold_orders_by_date AS
SELECT
  date(order_timestamp) AS order_date,
  count(*) AS total_daily_orders
FROM 2_silver_db.orders_silver
GROUP BY date(order_timestamp);
```
> [!warning] **No `STREAM` keyword** in an MV's `FROM`. The MV tracks upstream changes and manages its own refresh.

### Views in a pipeline

| Temporary View | View |
|---|---|
| exists **only during the pipeline run** | **registered in Unity Catalog**, persists after the run |
| **not** in UC | in UC |
| `CREATE TEMPORARY VIEW`: internal, non-user-facing intermediate step | `CREATE VIEW` |

- Both: virtual, no physical data, **no `OR REFRESH`** clause.
- **Limitations:** pipeline must be a **Unity Catalog pipeline**; views **cannot have streaming queries** and **cannot be used as a streaming source**.
- Old DLT behaviour: `LIVE VIEW` could not be published to the metastore. In current SDP only `CREATE TEMPORARY VIEW` stays unpublished; `CREATE VIEW` is in UC.

```sql
CREATE TEMPORARY VIEW orders_active AS
SELECT * FROM 2_silver_db.orders_silver WHERE notifications = 'Y';

CREATE VIEW 3_gold_db.orders_active_view AS
SELECT * FROM 2_silver_db.orders_silver WHERE notifications = 'Y';
```

### DLT → SDP syntax (old still works; use new)

| Deprecated (Delta Live Tables) | Modern (SDP) |
|---|---|
| `CREATE OR REFRESH STREAMING LIVE TABLE` | `CREATE OR REFRESH STREAMING TABLE` |
| `CREATE OR REFRESH LIVE TABLE` | `CREATE OR REFRESH MATERIALIZED VIEW` |
| `CREATE LIVE VIEW` / `CREATE TEMPORARY LIVE VIEW` | `CREATE VIEW` / `CREATE TEMPORARY VIEW` |
| `APPLY CHANGES INTO` | `AUTO CDC INTO` |
| Python `import dlt` | `from pyspark import pipelines as dp` |
| `LIVE.<table>` prefix to read another dataset | plain table name |
| `FROM cloud_files('path', 'json', map('cloudFiles.inferColumnTypes', 'true'))` | `FROM STREAM read_files('path', format => 'json')` |

Same semantics, renamed to align with industry standards.

### Automatic dependency resolution: the pipeline graph

Dependencies are **parsed automatically** → you **don't manage code order**. The **Declarative Pipeline Graph** links `orders_bronze → orders_silver → gold_orders_by_date` and is used to visualize and monitor flow.

### Incremental processing: run 1 vs run 2

Example pipeline: **Bronze streaming table → Silver streaming table → Gold materialized view**.

| | Bronze ST | Silver ST | Gold MV |
|---|---|---|---|
| **Run 1** (File 1) | raw data **appended** | transformed + **appended** | computed from Silver |
| **Run 2** (File 2 lands) | **only File 2** appended | **only new Bronze rows** transformed + appended | processes the full Silver table: **incrementally or full refresh**, decided by the engine |

> [!tip] How run 2 knows what's new
> **Checkpoints** track what was already ingested/processed (**Auto Loader**). Already-processed data is ignored → no reprocessing overhead. MVs get extra built-in optimizations on **Serverless**.

### Example pipeline: one pipeline, three flows

JSON files in cloud storage:
- **Orders**: `orders_bronze` (ST) → `orders_silver` (ST) → `gold_orders_by_date` (MV).
- **Status**: `status_bronze` → `status_silver` → join with orders → `full_order_info_gold` (MV) → `cancelled_orders`, `delivered_orders` (MVs).
- **Customers**: `customers_bronze` → `customers_bronze_clean` → **CDC (SCD Type 1)** → `type1_customers_silver`.

---

## Building pipelines: editor, settings, Python

### Creating a pipeline (2 ways, same flow)

1. **Workspace menu**: options (⋮) → **Create** → **ETL Pipeline**.
2. **Jobs & Pipelines** → **Create** (top right) → **ETL Pipeline**.

### Multi-file editor

Pipeline = **a set of files** (not one big notebook). Write **`.sql` / `.py` files (recommended)** or notebooks.
Features: **Pipeline asset browser**, **multi-file code editor**, **pipeline toolbars**, **interactive DAG**, **data previews** (inspect intermediate results), **execution insights, debugging & dry run** (validate without a full run).

### Settings (gear icon in the editor)

**3 most common:** **Compute**, **Code Assets**, **Configuration**.

| Compute | Details |
|---|---|
| **Serverless (recommended)** | optimized cost + performance; no infrastructure to manage; **incremental refresh for MVs**; **cost-based optimizer**; optional **Performance Optimized** setting for time-sensitive work |
| **Classic (fixed size)** | fixed-size clusters; users need permission to create compute; admins control access with **cluster policies**; **enhanced autoscaling enabled by default** for new pipelines |

**Code Assets**
- **Pipeline root folder**: includes all relevant files in the folder automatically; **can be a Git folder** (version control).
- **Source code section**: choose which subfolders/files to include (Python scripts, SQL files, notebooks).

**Configuration** = map of **key-value pairs** to parameterize code → readability, reuse across files, no hardcoding.
```sql
-- configuration: source = /Volumes/dbacademy/ops/dbacademy_warehouse
CREATE OR REFRESH STREAMING TABLE bronze AS
SELECT *
FROM STREAM read_files("${source}/orders", format => 'JSON');
```
> [!warning] Parameter syntax
> - Pipeline config params = **`${key}`** (e.g. `'${input_path}'`). Not `$$key$$`, `{key}`, `{{ key }}`, or a bare name.
> - `{{ source_path }}` in some notebook examples is a template placeholder, not pipeline syntax.
> - Don't mix up with **Jobs dynamic value references `{{ }}`** from [[04-lakeflow-jobs/00-overview|Lakeflow Jobs]].

**Other settings:** Pipeline settings (general/metadata), **Default location for data assets** (default catalog/schema), **environment dependencies** (one line per pip requirement), **Tags**, **Budget** (cost controls), **Advanced settings**.

### Pipelines in Python

```python
import dlt   # newer code: from pyspark import pipelines as dp

@dlt.table(name="bronze_addresses", comment="raw addresses data",
           table_properties={"quality": "bronze"})
def bronze_addresses():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("cloudFiles.inferColumnTypes", "true")
            .load("/Volumes/.../addresses/"))

@dlt.table()
@dlt.expect_or_fail("valid_customer_id", "customer_id IS NOT NULL")
@dlt.expect_or_drop("valid_address_line_1", "address_line_1 IS NOT NULL")
@dlt.expect("valid_postcode", "length(postcode) = 5")
def silver_addresses_clean():
    return spark.readStream.table("LIVE.bronze_addresses")
```
- The function **returns a DataFrame**; the decorator makes it a table. Without a `name`, the table gets the **function name**.
- `readStream` in the function → **streaming table**. `read` → **materialized view**.
- Reading another dataset: `spark.readStream.table()` / `dlt.read_stream()` = stream read; `spark.read.table()` / `dlt.read()` = static read.
- Expectation decorators: [[03-transformation/04-data-quality-expectations#Python expectations|Python expectations]]. CDC in Python: [[03-transformation/05-cdc-scd#AUTO CDC INTO (formerly `APPLY CHANGES INTO`)|AUTO CDC INTO]].

---

## Streaming joins

| Join type | Sources | Output | Data processed each run | In scope? |
|---|---|---|---|---|
| **Stream-snapshot** (stream-static) | streaming + **static** | **Streaming table** | **new rows only**, joined to the **entire** static table | ✅ |
| **MV join** | streaming + streaming | **Materialized view** | **all rows** from both sides (incremental refresh where possible) | ✅ |
| **Stream-stream** | streaming + streaming | Streaming table | new rows only, **windowed** (watermarks) | advanced only |

- **Stream-snapshot**: enrich a stream with slowly-changing reference data (country codes, product IDs, user roles). The static table isn't reprocessed; each new record uses the **latest** reference data. Classic pattern: `orders_stream` + `customers_dim`. Don't convert the dim to a stream.
- **MV join**: both inputs keep changing and you need a complete, up-to-date combined result (e.g. activity + product catalog, or `status_silver` ⨝ `orders_silver` → `full_order_info_gold`).
- **Stream-stream**: correlate events close in time (clickstream + ad impressions). Needs windowing + watermarking; beyond Associate scope.

---

## Deploying pipelines to production

Operational tasks: **schedule**, **email notifications**, **monitor with the event log**.

### Pipeline modes

| | **Triggered** | **Continuous** |
|---|---|---|
| Runs | manually or on a schedule (every 15 min, hourly, daily) | always on |
| Behavior | refreshes selected tables using **data available at the start**, then **stops** | continuously processes new data; updates only when source data changes |
| Best for | batch, non-constant workloads: **cost-efficient** | streaming where **freshness** is critical (near real time) |

Switching triggered → continuous needs **no rewrite** of transformations.

### Email notifications

Any combination of: **pipeline starts**, **pipeline succeeds**, **pipeline fails**.

### Full table refresh

Clears streaming table data **and checkpoints**, reprocesses all source data from scratch, and rebuilds all downstream tables and MVs. Use it when you need a clean rebuild (not "delete the pipeline").

---

## Worked example: CircuitBox pipeline

All the rules above in one pipeline:

| Flow | Bronze | Silver clean (rules) | Silver |
|---|---|---|---|
| Customers (SQL) | Auto Loader + `input_file_path`, `ingestion_timestamp` | **fail** if `customer_id` NULL · **drop** if `customer_name` NULL · **warn** on short phone, NULL email, birth date < 1920 · cast dates | **SCD 1** on `customer_id`, sequence by `created_date` |
| Addresses (Python) | Auto Loader | **fail** `customer_id` NULL · **drop** `address_line_1` NULL · **warn** postcode not 5 digits | **SCD 2** (history per address) |
| Orders (SQL) | Auto Loader, append-only source | **fail** `customer_id`/`order_id` NULL · **warn** on bad status/payment method | **`explode`** the items array: one row per item |
| Gold | | | MV: order totals per customer + latest address (join SCD 2 rows where end date is NULL) |
