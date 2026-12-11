---
tags: [databricks, end-to-end, review]
---

# End-to-end project: ShopCo order analytics

One production project, built step by step, that uses every exam objective. Each step links to the full note. The [[#Objective checklist|checklist at the bottom]] maps every objective in the exam guide to the step that covers it.

## The project

ShopCo sells online. The data team must deliver daily revenue and customer value dashboards, with finance-only card numbers and region-restricted payment rows.

| Source | Arrives as | Ingestion method |
|---|---|---|
| Vendor **order events** (JSON, nested `items` array) | files dropped in S3 at **unpredictable** times | **Auto Loader** in a pipeline, job started by a **file arrival** trigger |
| CRM **customer changes** (CDC: `operation`, `updated_at`) | JSON files in S3 | **Auto Loader** (Python) + **AUTO CDC, SCD 2** |
| **Payments** (CSV) | one batch of files per day | **`COPY INTO`** + PySpark clean + **`MERGE`** |
| **Inventory** in SQL Server (private network) | a database table | **Lakeflow Connect managed connector** |
| **FX rates** | a REST API | notebook with `requests`, **scheduled** job |
| **Countries** reference list | a CSV on a laptop | **upload** to a volume, then CTAS |
| **Products**, owned by another team | Delta files in their S3 bucket | **external table**, later converted to **managed** |

```
S3 landing ─┐                            Lakeflow Jobs (orchestration)
SQL Server ─┼─► bronze ──► silver ──► gold ──► SQL warehouse ──► dashboards
REST API   ─┘   (raw)     (clean)   (BI)
        Unity Catalog governs all of it: grants, row filters, masks, lineage
        Bundles (DABs) + Git deploy the same code to dev → stage → prod
```

---

## Step 1 — Platform and compute choices (§1)

Notes: [[01-platform/01-architecture-delta-uc|Architecture, Delta Lake, Unity Catalog]] · [[01-platform/02-compute|Compute]]

- **Lakehouse** = cheap object storage + warehouse features. Every table here is **Delta**: Parquet files + `_delta_log/`, giving ACID, time travel, `MERGE`, schema enforcement. **Unity Catalog** gives one governed copy for BI and AI, with lineage and audit.
- **Control plane** (UI, Unity Catalog, job scheduler) runs in the Databricks account. **Classic** compute runs in ShopCo's cloud account; **serverless** runs in the Databricks account.

| Workload | Compute | Why |
|---|---|---|
| Engineers exploring in notebooks | **all-purpose** cluster (or serverless notebooks) | interactive, shared; auto-termination stops idle cost |
| The pipeline | **serverless** pipeline | no infrastructure, incremental MV refresh, fast start |
| Job tasks (notebooks) | **serverless jobs** (or **job compute** if a specific runtime/VM is needed) | not interactive; job compute is cheaper than all-purpose and isolated per job |
| Lakeflow Connect **ingestion gateway** | **classic**, runs **continuously** | must sit inside the network that reaches SQL Server |
| Analysts' dashboards and ad hoc SQL | **serverless SQL warehouse** with autoscaling | many concurrent users, fast start, **Auto Stop** when idle |

---

## Step 2 — Unity Catalog set-up: catalogs, schemas, volumes (§1, §5, §7)

Notes: [[01-platform/01-architecture-delta-uc#Set-up in SQL|Set-up in SQL]] · [[05-cicd/01-git-and-environments#Environments (dev / stage / prod)|Environments]]

One workspace, **one catalog per environment** (`dev`, `stage`, `prod`). The code is the same; only the catalog name changes. An admin runs this once per catalog:

```sql
-- admin: access to ShopCo's own bucket (storage credential sc_shopco already exists)
CREATE EXTERNAL LOCATION IF NOT EXISTS el_shopco_landing
  URL 's3://shopco-landing/'
  WITH (STORAGE CREDENTIAL sc_shopco);

CREATE CATALOG IF NOT EXISTS prod MANAGED LOCATION 's3://shopco-managed/prod';
CREATE SCHEMA IF NOT EXISTS prod.landing;   -- volumes with raw files
CREATE SCHEMA IF NOT EXISTS prod.bronze;
CREATE SCHEMA IF NOT EXISTS prod.silver;
CREATE SCHEMA IF NOT EXISTS prod.gold;

-- managed volume: files uploaded from a laptop
CREATE VOLUME IF NOT EXISTS prod.landing.uploads;
-- external volume: the bucket vendors and exports write to
CREATE EXTERNAL VOLUME IF NOT EXISTS prod.landing.raw
  LOCATION 's3://shopco-landing/raw/';        -- subfolders: vendor_orders/ customers_cdc/ payments/ api/

ALTER CATALOG prod ENABLE PREDICTIVE OPTIMIZATION;   -- OPTIMIZE / VACUUM / ANALYZE run automatically on managed tables
```

- Files in a volume are read as `/Volumes/prod/landing/raw/vendor_orders/...`.
- Ingested data lands in **UC tables in a catalog + schema**, never the DBFS root.

---

## Step 3 — Ingestion (§2)

Notes: [[02-ingestion/01-lakeflow-connect|Lakeflow Connect]] · [[02-ingestion/02-cloud-storage-auto-loader|CTAS, COPY INTO, Auto Loader]] · [[02-ingestion/04-semi-structured-json|JSON]] · [[02-ingestion/05-merge-into|MERGE]]

### 3a. Which method for which source

| Situation | Pick | Not |
|---|---|---|
| One CSV on a laptop | **Upload files** to a volume → CTAS with `read_files` (one-off, not idempotent) | Auto Loader |
| Files already in cloud storage, scheduled batch, thousands of files | **`COPY INTO`** (idempotent: skips loaded files) | CTAS (reloads everything) |
| Files in cloud storage, arriving continuously or at huge scale, schema changes | **Auto Loader** (`cloudFiles` / `STREAM read_files`) | `spark.read.json` |
| Database or SaaS app (SQL Server, Salesforce, Workday), little custom code | **Lakeflow Connect managed connector** | Auto Loader (reads files only) |
| No managed connector exists | **Partner Connect** (Fivetran, Qlik…) or JDBC / REST in a notebook | |
| Query an external DB without copying it | **Lakehouse Federation** | |

Data already in storage → **standard connectors**. Data still in a database or app → **managed connectors**.

### 3b. Countries: upload a local file

Catalog Explorer → `prod.landing.uploads` → **Upload to this volume** → `countries.csv`. Then, once:

```sql
CREATE OR REPLACE TABLE prod.bronze.countries AS
SELECT * FROM read_files('/Volumes/prod/landing/uploads/countries.csv',
                         format => 'csv', header => true);
```

### 3c. Payments: `COPY INTO` (incremental batch)

Runs in the `load_payments` job task (step 6). Re-running it loads nothing twice.

```sql
CREATE TABLE IF NOT EXISTS prod.bronze.payments;     -- no columns: COPY INTO takes them from the files
COPY INTO prod.bronze.payments
FROM '/Volumes/prod/landing/raw/payments/'
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true')   -- how to parse
COPY_OPTIONS ('mergeSchema' = 'true');                       -- how COPY INTO behaves
```

### 3d. FX rates: REST API in a notebook (scheduled)

```python
import requests
token = dbutils.secrets.get(scope="shopco", key="fx_api_token")      # never hardcode secrets
run_date = dbutils.widgets.get("run_date")                           # job parameter
catalog = dbutils.widgets.get("catalog")

r = requests.get("https://api.example.com/v1/fx-rates",
                 headers={"Authorization": f"Bearer {token}"}, timeout=30)
r.raise_for_status()
dbutils.fs.put(f"/Volumes/{catalog}/landing/raw/api/fx_{run_date}.json", r.text, overwrite=True)
```

The file lands in the volume and is read like any other file. A REST or JDBC read can also write straight to a table with `df.write.saveAsTable(...)`. JDBC from a notebook:

```python
df = (spark.read.format("jdbc")
      .option("url", "jdbc:sqlserver://srv.database.windows.net:1433;database=erp")
      .option("dbtable", "dbo.suppliers")
      .option("user", "reader").option("password", dbutils.secrets.get("shopco", "erp_pwd"))
      .load())
df.write.mode("overwrite").saveAsTable(f"{catalog}.bronze.suppliers")
```

### 3e. Inventory: Lakeflow Connect managed connector

UI: **Data ingestion → SQL Server**. It creates:

| Piece | Compute | Role |
|---|---|---|
| **Connection** | — | UC object with the SQL Server credentials |
| **Ingestion gateway** | **classic, continuous** | connects to the private database, extracts snapshots + change logs, stages them in a **UC volume** |
| **Ingestion pipeline** | **serverless** | turns staged changes into the streaming table `prod.bronze.inventory` |

- Table with a primary key → the connector reads **Change Tracking**; no primary key → **CDC**.
- Databricks manages auth, incremental reads, schema evolution and errors.

### 3f. Order events and customer changes: Auto Loader

Written inside the pipeline (step 4). The order JSON is nested:

```json
{"order_id": 1001, "customer_id": 7, "country_code": "ES", "region": "EU",
 "status": "paid", "operation": "UPDATE", "event_ts": "2026-12-01T10:15:00",
 "items": [{"product_id": 55, "quantity": 2, "price": 19.9}]}
```

- `items` is an **array of structs** → `explode` it into one row per item (step 4).
- New fields appear over time → **schema evolution** (`addNewColumns` is the default); values that don't fit the schema go to **`_rescued_data`** instead of being lost.
- **`_metadata.file_path`** records which file each row came from.

---

## Step 4 — The pipeline: bronze → silver → gold (§3)

Notes: [[03-transformation/03-declarative-pipelines|Declarative Pipelines]] · [[03-transformation/04-data-quality-expectations|Expectations]] · [[03-transformation/05-cdc-scd|CDC and SCD]]

Pipeline `shopco_pipeline`: **serverless**, **triggered** mode (process what arrived, then stop), default catalog = the environment's catalog, default schema `silver`, source files in a **Git folder**. Pipeline **configuration**: `source = /Volumes/<catalog>/landing/raw`, `env = <target>`.

```
src/pipeline/
├── 01_bronze_orders.sql
├── 02_silver_orders.sql
├── 03_customers.py
├── 04_gold.sql
└── 99_tests.py          (integration tests, not created in prod)
```

The pipeline works out the order from the table references (the **pipeline graph**). File order doesn't matter.

### 01_bronze_orders.sql — streaming table from files

```sql
CREATE OR REFRESH STREAMING TABLE bronze.orders_raw
COMMENT "Vendor order events, as delivered"
AS SELECT
  *,
  current_timestamp()  AS ingested_at,
  _metadata.file_path  AS source_file
FROM STREAM read_files(
  "${source}/vendor_orders",
  format => 'json',
  schemaHints => 'order_id BIGINT, event_ts TIMESTAMP');
```

- `STREAM read_files` = **Auto Loader**: each file is read **exactly once**; the pipeline manages checkpoints and schema location.
- `${source}` = pipeline configuration value (not `{{ }}`, that's Jobs).

### 02_silver_orders.sql — clean, check, stream-static join, CDC, explode

```sql
CREATE OR REFRESH STREAMING TABLE silver.order_events_clean (
  CONSTRAINT valid_order_id EXPECT (order_id IS NOT NULL)    ON VIOLATION FAIL UPDATE,
  CONSTRAINT valid_customer EXPECT (customer_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_status   EXPECT (status IN ('CREATED','PAID','SHIPPED','CANCELLED'))   -- warn only
)
AS SELECT
  o.order_id, o.customer_id, upper(o.status) AS status, o.region,
  o.country_code, c.country_name,
  CAST(o.event_ts AS TIMESTAMP) AS event_ts,
  o.operation, o.items, o.source_file
FROM STREAM bronze.orders_raw o
LEFT JOIN bronze.countries c ON o.country_code = c.country_code;   -- stream-static join

CREATE OR REFRESH STREAMING TABLE silver.orders;

CREATE FLOW orders_cdc AS AUTO CDC INTO silver.orders
FROM STREAM(silver.order_events_clean)
KEYS (order_id)
APPLY AS DELETE WHEN operation = 'DELETE'
SEQUENCE BY event_ts
COLUMNS * EXCEPT (operation)
STORED AS SCD TYPE 1;                                              -- current state only

CREATE OR REFRESH MATERIALIZED VIEW silver.order_items AS
SELECT x.order_id, x.customer_id, x.region,
       x.item.product_id, x.item.quantity, x.item.price, p.category
FROM (SELECT order_id, customer_id, region, explode(items) AS item
      FROM silver.orders) x
LEFT JOIN bronze.products p ON x.item.product_id = p.product_id;
```

- **Expectations**: WARN keeps the row, `DROP ROW` removes it, `FAIL UPDATE` stops that flow. Counts show in the pipeline UI and event log.
- **Stream-static join**: each new order uses the latest `countries`; the static side is not re-read as a stream.
- **AUTO CDC**: `KEYS` matches rows, `SEQUENCE BY` resolves out-of-order events (latest wins), SCD 1 overwrites.
- `order_items` is an **MV**: it reads `silver.orders`, which changes in place, so it can't be a stream source. `explode` drops orders with an empty `items` array (`explode_outer` keeps them).

### 03_customers.py — Python, Auto Loader, SCD 2

```python
from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(name="bronze.customers_cdc_raw", comment="CRM change files")
def customers_cdc_raw():
    source = spark.conf.get("source")                       # pipeline configuration
    return (spark.readStream.format("cloudFiles")           # Auto Loader
            .option("cloudFiles.format", "json")
            .option("cloudFiles.inferColumnTypes", "true")
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
            .load(f"{source}/customers_cdc")
            .withColumn("source_file", F.col("_metadata.file_path")))

rules = {"valid_customer_id": "customer_id IS NOT NULL",
         "valid_operation":   "operation IN ('INSERT','UPDATE','DELETE')"}

@dp.table(name="silver.customers_cdc_clean")
@dp.expect_all_or_drop(rules)
@dp.expect("valid_email", "email LIKE '%@%'")
def customers_cdc_clean():
    return (spark.readStream.table("bronze.customers_cdc_raw")   # readStream → streaming table
            .withColumn("updated_at", F.to_timestamp("updated_at")))

dp.create_streaming_table("silver.customers")
dp.create_auto_cdc_flow(
    target="silver.customers",
    source="silver.customers_cdc_clean",
    keys=["customer_id"],
    sequence_by="updated_at",
    apply_as_deletes=F.expr("operation = 'DELETE'"),
    except_column_list=["operation", "source_file"],
    stored_as_scd_type=2)                                   # keeps history: __START_AT / __END_AT
```

Older code writes the same thing as `import dlt`, `@dlt.table`, `dlt.apply_changes`.

### 04_gold.sql — objects for BI

```sql
CREATE OR REFRESH MATERIALIZED VIEW gold.daily_revenue AS
SELECT date(o.event_ts)                     AS order_date,
       o.region,
       count(DISTINCT o.order_id)           AS orders,
       sum(i.quantity * i.price)            AS revenue,
       approx_count_distinct(o.customer_id) AS approx_customers
FROM silver.orders o
JOIN silver.order_items i ON o.order_id = i.order_id
WHERE o.status <> 'CANCELLED'
GROUP BY date(o.event_ts), o.region;

CREATE OR REFRESH MATERIALIZED VIEW gold.customer_value AS
SELECT c.customer_id, c.name, c.country,
       count(o.order_id) AS orders
FROM silver.customers c
LEFT JOIN silver.orders o ON c.customer_id = o.customer_id
WHERE c.__END_AT IS NULL                    -- current SCD 2 version only
GROUP BY c.customer_id, c.name, c.country;

CREATE VIEW gold.v_top_customers AS         -- in UC, no stored data
SELECT * FROM gold.customer_value WHERE orders >= 10;
```

| Gold object | Stores data | Refresh | Use here |
|---|---|---|---|
| **Materialized view** | yes | pipeline refresh, incremental when possible | aggregates for dashboards |
| **Streaming table** | yes | appends new rows | not for aggregates whose values change |
| **View** | no | computed at query time | thin BI layer over an MV |
| Regular Delta **table** | yes | you write it (`MERGE`, `INSERT`) | `silver.payments` (step 5) |

### 99_tests.py — integration test, dev and stage only

```python
from pyspark import pipelines as dp

if spark.conf.get("env") != "prod":
    @dp.materialized_view(comment="Fails the update if gold is wrong")
    @dp.expect_all_or_fail({"known_region":     "region IN ('EU','US','APAC')",
                            "positive_revenue": "revenue >= 0"})
    def test_daily_revenue():
        return spark.read.table("gold.daily_revenue").select("region", "revenue")
```

Dev and stage hold **static** data, so the valid values are known. MVs with expectations are always fully refreshed.

### Running it

- **Triggered** (this project): process what's there, then stop → cheapest. **Continuous**: always on, for near real-time. Switching needs no code change.
- **Full refresh** clears streaming tables **and checkpoints** and rebuilds everything, e.g. after fixing bad bronze logic.
- The pipeline handles the data flow. A **Lakeflow Job** with a **pipeline task** handles when it runs and what runs around it (step 5).

---

## Step 5 — Batch PySpark: payments silver (§3)

Notes: [[03-transformation/02-pyspark-dataframes|PySpark DataFrames]] · [[05-cicd/02-testing#Modular code|Modular code]]

Target table, created once with **Liquid Clustering**:

```sql
CREATE TABLE IF NOT EXISTS prod.silver.payments (
  payment_id BIGINT, order_id BIGINT, customer_id BIGINT, region STRING,
  method STRING, card_number STRING, email STRING,
  amount DECIMAL(10,2), paid_at TIMESTAMP, country_code STRING, country_name STRING)
CLUSTER BY (customer_id);
```

Reusable function in `src/shopco/transforms.py` (imported by the notebook and by the unit test):

```python
from pyspark.sql import Column, functions as F

def normalize_method(c: str) -> Column:
    m = F.upper(F.trim(F.col(c)))
    return F.when(m.isin("CARD", "PAYPAL", "BANK"), m).otherwise("UNKNOWN")
```

Notebook `src/notebooks/silver_payments.py`:

```python
from pyspark.sql import Window, functions as F
from shopco.transforms import normalize_method

catalog = dbutils.widgets.get("catalog")
spark.sql(f"USE CATALOG {catalog}")
spark.conf.set("spark.sql.shuffle.partitions", "64")       # small daily batch; default 200 → tiny tasks

latest = Window.partitionBy("payment_id").orderBy(F.col("updated_at").desc())

clean = (spark.read.table("bronze.payments")
         .dropna(subset=["payment_id", "order_id"])
         .fillna({"region": "UNKNOWN"})
         .withColumn("method", normalize_method("method"))
         .withColumn("amount", F.col("amount").cast("decimal(10,2)"))
         .withColumn("paid_at", F.to_timestamp("paid_at"))
         .withColumn("rn", F.row_number().over(latest))     # keep the latest row per payment
         .filter("rn = 1").drop("rn", "updated_at"))

countries = spark.read.table("bronze.countries")            # small → broadcast, no shuffle of payments
clean = clean.join(F.broadcast(countries), "country_code", "left")

clean.createOrReplaceTempView("payments_clean")
spark.sql("""
  MERGE INTO silver.payments t
  USING payments_clean s
  ON t.payment_id = s.payment_id
  WHEN MATCHED THEN UPDATE SET *
  WHEN NOT MATCHED THEN INSERT *
""")
```

- Each transformation returns a **new** DataFrame: always reassign (`clean = ...`).
- `dropDuplicates(["payment_id"])` would keep **any** row; `row_number()` keeps the **chosen** one.
- `union` matches columns **by position**; for files whose column order differs, use `unionByName`.
- `MERGE` makes the load **idempotent**: a re-run updates instead of duplicating.

---

## Step 6 — Orchestration with Lakeflow Jobs (§4)

Notes: [[04-lakeflow-jobs/01-jobs-tasks-dag|Jobs, tasks, DAG]] · [[04-lakeflow-jobs/02-triggers|Triggers]] · [[04-lakeflow-jobs/03-parameters-task-values|Parameters]] · [[04-lakeflow-jobs/04-control-flow-retries-repair|Control flow, retries, repair]]

### Three jobs, three trigger types

| Job | Trigger | Why |
|---|---|---|
| `shopco_fx_pull` | **Scheduled**, daily 06:00 | the API has no "new data" signal → **time-based** |
| `shopco_main` | **File arrival** on `/Volumes/<catalog>/landing/raw/vendor_orders/` | vendor drops are unpredictable; runs only when files land → no idle compute, no empty runs (**data-driven**) |
| `shopco_reporting` | **Table update** on `gold.daily_revenue` | refresh the exports when gold actually changes (**data-driven**) |

### `shopco_main` DAG

```
unit_tests ──► load_payments ──► silver_payments ──┐
                                                   ├──► pipeline ──► check_rows ──► has_new_rows (If/Else)
                                                   │                                   ├─ true ──► per_region (For Each) ──► refresh_dashboard
                                                   │                                   └─ false ─► (nothing)
                                                                      audit_log (Run if: All done) ◄── pipeline
```

- `unit_tests` first: if it fails, nothing else runs.
- `check_rows` sets a **task value**: `dbutils.jobs.taskValues.set(key="row_count", value=n)`.
- `has_new_rows` (If/Else): `{{tasks.check_rows.values.row_count}} > 0`.
- `per_region` (For Each) runs one notebook per item of `["EU","US","APAC"]`, passed as `{{input}}`, up to 3 in parallel. Downstream tasks depend on the **For Each task**, not the nested one.
- `audit_log` uses **Run if: All done**, so it also runs when the pipeline fails.
- Job parameters `catalog` and `run_date` reach every task. A job parameter **overrides** a task parameter with the same key.

### Reliability settings

| Setting | Here |
|---|---|
| **Retries** | `load_payments`: 2 retries, 1 min apart (transient storage errors). Not on `unit_tests`: a logic failure won't fix itself. |
| **Timeout** (task run-duration threshold) | `pipeline`: 90 min. A **Timed out** status means this threshold was exceeded; raise it if the work legitimately takes longer. |
| **Duration warning** | notify if a run is late, before it times out |
| **Notifications** | job-level on failure → email + Slack |
| **Run as** | the **service principal** `sp-shopco-prod`, not a person |
| **Repair run** | after a failure, reruns the **failed task and everything downstream** of it; fixing a parameter there does not change the job definition |

The job definition itself lives in the bundle (step 7), not in the UI.

---

## Step 7 — CI/CD: Git folders and bundles (§5)

Notes: [[05-cicd/01-git-and-environments|Git and environments]] · [[05-cicd/02-testing|Testing]] · [[05-cicd/03-bundles-dabs|Bundles]]

### Git workflow in the workspace

1. Link GitHub (Settings → Developer → Linked accounts, GitHub App or PAT).
2. **Create Git folder** from the repo URL.
3. Create branch `feature/payments-mask`, edit, **commit and push** from the Git dialog (with the visual diff).
4. Open a **pull request** in GitHub → review → merge to `main`.
5. The merge starts CI/CD (below).

### Repo layout

```
shopco/
├── databricks.yml
├── resources/
│   ├── shopco_pipeline.yml
│   └── shopco_main_job.yml
├── src/
│   ├── shopco/transforms.py
│   ├── notebooks/  (load_payments.py, silver_payments.py, check_rows.py, region_report.py, run_tests.py)
│   └── pipeline/   (01_bronze_orders.sql … 99_tests.py)
└── tests/test_transforms.py
```

### `databricks.yml`

```yaml
bundle:
  name: shopco

include:
  - resources/*.yml

variables:
  catalog:
    description: Catalog for this environment
    default: dev
  erp_password:
    description: SQL Server password; CI sets it with the environment variable BUNDLE_VAR_erp_password

targets:
  dev:
    default: true
    mode: development            # resources get a per-user prefix, schedules/triggers paused
    workspace:
      host: https://shopco.cloud.databricks.com
  stage:
    variables:
      catalog: stage
    workspace:
      host: https://shopco.cloud.databricks.com
  prod:
    mode: production
    variables:
      catalog: prod
    workspace:
      host: https://shopco.cloud.databricks.com
    run_as:
      service_principal_name: "<sp-shopco-prod application id>"
```

### `resources/shopco_pipeline.yml`

```yaml
resources:
  pipelines:
    shopco_pipeline:
      name: shopco_pipeline
      catalog: ${var.catalog}
      schema: silver
      serverless: true
      continuous: false
      configuration:
        source: /Volumes/${var.catalog}/landing/raw
        env: ${bundle.target}
      libraries:
        - file: { path: ../src/pipeline/01_bronze_orders.sql }
        - file: { path: ../src/pipeline/02_silver_orders.sql }
        - file: { path: ../src/pipeline/03_customers.py }
        - file: { path: ../src/pipeline/04_gold.sql }
        - file: { path: ../src/pipeline/99_tests.py }
```

### `resources/shopco_main_job.yml` (excerpt)

```yaml
resources:
  jobs:
    shopco_main:
      name: shopco_main
      trigger:
        file_arrival:
          url: /Volumes/${var.catalog}/landing/raw/vendor_orders/
      parameters:
        - name: catalog
          default: ${var.catalog}
        - name: run_date
          default: "{{job.start_time.iso_date}}"
      email_notifications:
        on_failure: [data-team@shopco.example]
      tasks:
        - task_key: unit_tests
          notebook_task: { notebook_path: ../src/notebooks/run_tests.py }
        - task_key: load_payments
          depends_on: [{ task_key: unit_tests }]
          max_retries: 2
          min_retry_interval_millis: 60000
          notebook_task: { notebook_path: ../src/notebooks/load_payments.py }
        - task_key: silver_payments
          depends_on: [{ task_key: load_payments }]
          notebook_task: { notebook_path: ../src/notebooks/silver_payments.py }
        - task_key: pipeline
          depends_on: [{ task_key: silver_payments }]
          timeout_seconds: 5400
          pipeline_task: { pipeline_id: "${resources.pipelines.shopco_pipeline.id}" }
        - task_key: check_rows
          depends_on: [{ task_key: pipeline }]
          notebook_task: { notebook_path: ../src/notebooks/check_rows.py }
        - task_key: has_new_rows
          depends_on: [{ task_key: check_rows }]
          condition_task:
            op: GREATER_THAN
            left: "{{tasks.check_rows.values.row_count}}"
            right: "0"
        - task_key: per_region
          depends_on: [{ task_key: has_new_rows, outcome: "true" }]
          for_each_task:
            inputs: '["EU","US","APAC"]'
            concurrency: 3
            task:
              task_key: per_region_report
              notebook_task:
                notebook_path: ../src/notebooks/region_report.py
                base_parameters: { region: "{{input}}" }
        - task_key: audit_log
          depends_on: [{ task_key: pipeline }]
          run_if: ALL_DONE
          notebook_task: { notebook_path: ../src/notebooks/audit_log.py }
```

Tasks with no cluster settings run on **serverless** jobs compute. A dashboard task also needs the dashboard **published** and a **SQL warehouse**.

### CLI and CI

```bash
databricks bundle validate -t dev        # check the config (there is no "bundle verify")
databricks bundle deploy   -t dev        # push code + resources to the workspace
databricks bundle run      -t dev shopco_main
```

GitHub Actions on merge to `main`, deploying to stage (prod is the same with `-t prod`, after approval):

```yaml
on:
  push:
    branches: [main]
jobs:
  deploy-stage:
    runs-on: ubuntu-latest
    env:
      DATABRICKS_HOST: ${{ secrets.DATABRICKS_HOST }}
      DATABRICKS_CLIENT_ID: ${{ secrets.SP_CLIENT_ID }}          # service principal, not a person
      DATABRICKS_CLIENT_SECRET: ${{ secrets.SP_CLIENT_SECRET }}
      BUNDLE_VAR_erp_password: ${{ secrets.ERP_PASSWORD }}       # secret → bundle variable, never in YAML
    steps:
      - uses: actions/checkout@v4
      - uses: databricks/setup-cli@main
      - run: databricks bundle validate -t stage
      - run: databricks bundle deploy -t stage
      - run: databricks bundle run -t stage shopco_main
```

- Values a variable can come from: its `default`, a **target override**, `--var="catalog=prod"`, or **`BUNDLE_VAR_<name>`**.
- Deploy-time secret (a value the bundle puts into a resource) → **`BUNDLE_VAR_<name>`**, so it is never in Git or `databricks.yml`. Run-time secret read by a notebook → **secret scope** (`dbutils.secrets.get`), so it never enters the job definition.

### Tests

Unit test, `tests/test_transforms.py` (fast, synthetic rows, one per case):

```python
from pyspark.sql import SparkSession
from pyspark.testing.utils import assertDataFrameEqual
from shopco.transforms import normalize_method

spark = SparkSession.builder.getOrCreate()

def test_normalize_method():
    df = spark.createDataFrame([(" card",), ("PayPal",), ("cash",), (None,)], ["method"])
    actual = df.select(normalize_method("method").alias("method"))
    expected = spark.createDataFrame([("CARD",), ("PAYPAL",), ("UNKNOWN",), ("UNKNOWN",)], ["method"])
    assertDataFrameEqual(actual, expected)       # raises an error showing which values differ
```

`run_tests.py` (the `unit_tests` job task) calls `pytest.main([...])` and fails the task if any test fails. The integration test is `99_tests.py` in the pipeline (step 4).

| Level | Here |
|---|---|
| Unit | `test_normalize_method` (pytest) |
| Integration | `test_daily_revenue` MV with `expect_all_or_fail`, dev/stage only |
| System | the whole `shopco_main` job in stage |

---

## Step 8 — Governance and security (§7)

Notes: [[07-governance/01-table-types|Table types]] · [[07-governance/02-access-control|Access control]] · [[07-governance/03-row-column-security|Row filters, column masks, ABAC]]

### Principals

| Principal | Type | Needs |
|---|---|---|
| `sp-shopco-prod` (member of group `shopco_pipelines`) | **service principal** | run jobs, write all prod schemas |
| `data_engineers` | group | everything in `dev`, read-only in `prod` |
| `analysts` | group | read `prod.gold` |
| `finance_team` | group | read `prod.silver.payments`, full card numbers |
| `eu_sales` | group | payment rows for the EU only |

### Grants (RBAC)

```sql
-- pipelines: create and write tables in every prod schema (inherits to schemas and tables)
GRANT USE CATALOG, USE SCHEMA, CREATE TABLE, CREATE MATERIALIZED VIEW, SELECT, MODIFY
  ON CATALOG prod TO shopco_pipelines;
GRANT READ VOLUME, WRITE VOLUME ON VOLUME prod.landing.raw TO shopco_pipelines;

-- engineers: all of dev, read-only prod
GRANT ALL PRIVILEGES ON CATALOG dev TO data_engineers;
GRANT USE CATALOG, USE SCHEMA, SELECT ON CATALOG prod TO data_engineers;

-- analysts: every current and future table in gold, nothing else
GRANT USE CATALOG ON CATALOG prod TO analysts;
GRANT USE SCHEMA, SELECT ON SCHEMA prod.gold TO analysts;

-- finance: one table only
GRANT USE CATALOG ON CATALOG prod TO finance_team;
GRANT USE SCHEMA ON SCHEMA prod.silver TO finance_team;
GRANT SELECT ON TABLE prod.silver.payments TO finance_team;

-- everyone can find tables and request access, without reading data
GRANT BROWSE ON CATALOG prod TO `account users`;

SHOW GRANTS ON SCHEMA prod.gold;
REVOKE SELECT ON SCHEMA prod.gold FROM analysts;   -- a user keeps access through another group, a higher level, or ownership
```

- Read = `USE CATALOG` + `USE SCHEMA` + `SELECT`. Write = add **`MODIFY`** (keep `SELECT`).
- Schema grant = all tables **now and later**. There is no `prod.gold.*` wildcard.
- No `DENY` statement: to take access away, `REVOKE` it or never grant it.
- Same SQL is available in **Catalog Explorer → object → Permissions**.

### Row filter and column mask on `silver.payments`

```sql
CREATE FUNCTION prod.silver.payments_rows(region STRING)
RETURN is_account_group_member('finance_team')
    OR is_account_group_member('shopco_pipelines')               -- the MERGE job must see every row
    OR (region = 'EU' AND is_account_group_member('eu_sales'));
ALTER TABLE prod.silver.payments SET ROW FILTER prod.silver.payments_rows ON (region);

CREATE FUNCTION prod.silver.mask_card(card STRING)
RETURN CASE WHEN is_account_group_member('finance_team') THEN card
            ELSE concat('****-****-****-', right(card, 4)) END;
ALTER TABLE prod.silver.payments ALTER COLUMN card_number SET MASK prod.silver.mask_card;
```

- Row filter returns a **BOOLEAN**, set on the **table** `ON (col)`. Mask returns the **value to show**, set on the **column**, no `ON`.
- Set by the table **owner** or someone with **`MANAGE`**. Queried on **Standard** access mode or **serverless** compute.
- Tables with row filters or masks: no time travel, no clones; can't be set on a view.
- If the writing job's identity didn't pass the filter, its `MERGE` would see only some rows.

### ABAC: one policy for every email column

```sql
-- governed tag pii defined at account level; column tags are not inherited, tag the column itself
ALTER TABLE prod.silver.payments ALTER COLUMN email SET TAGS ('pii' = 'email');

CREATE FUNCTION prod.silver.redact(v STRING) RETURNS STRING RETURN '***';

CREATE POLICY redact_emails
ON SCHEMA prod.silver
COLUMN MASK prod.silver.redact
TO `account users` EXCEPT finance_team, shopco_pipelines
FOR TABLES
MATCH COLUMNS has_tag_value('pii', 'email') AS e
ON COLUMN e;
```

Any table created later in `prod.silver` with a `pii = email` column is masked with no extra work. RBAC (the grants) decides **whether** a user can query; the filter, masks and ABAC decide **what** they see.

> [!question] UNVERIFIED
> Whether an ABAC policy also applies to pipeline-created streaming tables and MVs, and whether it can coexist with table-level masks on the same table. Check the docs page "ABAC requirements, quotas, and limitations".

### Managed vs external: products

```sql
-- another team's Delta files: external table (UC holds metadata only; needs CREATE EXTERNAL TABLE on the external location)
CREATE TABLE prod.bronze.products LOCATION 's3://shopco-landing/ref/products/';
DROP TABLE prod.bronze.products;      -- external: files stay. Managed: files deleted too (UNDROP within 7 days)
```

Once ShopCo owns the data, convert it in place (names, grants and queries unchanged):

```sql
ALTER TABLE prod.bronze.products SET MANAGED DRY RUN;   -- check only
ALTER TABLE prod.bronze.products SET MANAGED;           -- moves the data into managed storage
ALTER TABLE prod.bronze.products UNSET MANAGED;         -- undo, within 14 days (not SET EXTERNAL)
```

As a managed table it gets **Predictive Optimization** and **Liquid Clustering** (`CLUSTER BY AUTO`).

---

## Step 9 — Monitor, troubleshoot, optimize (§6)

Notes: [[06-troubleshooting/01-monitoring-jobs-pipelines|Monitoring]] · [[06-troubleshooting/02-spark-ui-bottlenecks|Spark UI]] · [[06-troubleshooting/03-cluster-library-oom|Cluster, library, OOM]] · [[06-troubleshooting/04-delta-optimization|Delta optimization]]

### Watching the jobs

- **Runs** tab of `shopco_main`: duration of each run against earlier runs (the baseline). `pipeline` creeping from 20 to 45 min = growth or a bottleneck.
- Matrix view: one column per run, one row per task, colored by status → which task fails, how often.
- Click a run → **DAG** with each task's status: an **Upstream failed** task points to the real blocker earlier in the graph.
- Across many jobs: query the `system.lakeflow` system tables.
- Pipeline: the **event log** and the pipeline UI show expectation pass/fail counts per table.

### What can go wrong here, and the fix

| Symptom | Cause | Fix |
|---|---|---|
| `pipeline` **Timed out** at 90 min, data doubled | timeout too low | raise the task's run-duration threshold |
| `load_payments` failed once, storage error | transient | retries (already set); then **Repair run** |
| `silver_payments` stage: one task 10 min, others 20 s, Max shuffle read ≫ Median | **skew** on a hot `customer_id` | join → AQE skew join (on by default); groupBy → **salt the key** |
| Many tiny tasks, slow scans of `silver.payments` | **small files** | `OPTIMIZE` or Predictive Optimization; Liquid Clustering |
| Spill on even tasks | not enough memory per task | more shuffle partitions or more memory per core |
| `SortMergeJoin` with a 50 MB dimension table | above the 10 MB auto-broadcast threshold | `F.broadcast(dim)` or raise `spark.sql.autoBroadcastJoinThreshold` |
| "driver has stopped unexpectedly" | `collect()` / `toPandas()` on payments | write to a table instead; bigger driver |
| Job cluster won't start | quota, init script, policy, network | compute **Event log** termination reason |
| `ImportError` after `%pip install` | version conflict with the runtime | pin versions, `dbutils.library.restartPython()` |

Salting a skewed aggregation:

```python
salted = (payments.withColumn("salt", (F.rand() * 10).cast("int"))
          .groupBy("customer_id", "salt").agg(F.sum("amount").alias("amount")))
totals = salted.groupBy("customer_id").agg(F.sum("amount").alias("amount"))
```

### Tuning knobs (re-measure in the Spark UI after each change)

| Parameter | Here |
|---|---|
| `spark.sql.shuffle.partitions` | 64 for the small daily batch (default 200) |
| `spark.sql.autoBroadcastJoinThreshold` | default 10 MB; `-1` disables auto broadcast |
| `spark.default.parallelism` | RDD operations only, not DataFrames |
| `spark.executor.memory` / `spark.driver.memory` | classic job compute only; serverless sizes itself |

### Table layout

- `silver.payments`: `CLUSTER BY (customer_id)`; `OPTIMIZE` clusters new data, `OPTIMIZE FULL` reclusters after a key change. `DESCRIBE DETAIL` shows the keys.
- Predictive Optimization on `prod` runs `OPTIMIZE`, `VACUUM` and `ANALYZE` on **managed** tables. Without it, schedule them. `VACUUM` (7-day default) ends time travel to older versions.
- A bad load into `bronze.payments`: `DESCRIBE HISTORY` → `RESTORE TABLE prod.bronze.payments VERSION AS OF <n>`. (`silver.payments` has a row filter and a mask, so time travel doesn't work on it.)

---

## Objective checklist

| § | Objective (exam guide) | Step |
|---|---|---|
| 1 | Architecture, Delta Lake, Unity Catalog | 1, 2 |
| 1 | Compute: characteristics, limits, cost, best fit | 1 |
| 2 | Batch, streaming, incremental; local files, standard and managed connectors | 3a, 3b, 3e, 3f |
| 2 | `COPY INTO` from cloud storage into UC tables | 3c |
| 2 | Auto Loader with schema enforcement and evolution, directory listing or notification | 3f, 4 (bronze files) |
| 2 | Configure Lakeflow Connect for enterprise sources | 3e |
| 2 | JDBC/ODBC or REST in notebooks, orchestrated by Jobs | 3d, 6 |
| 2 | Choose Auto Loader vs Lakeflow Connect vs partner vs other | 3a |
| 2 | Semi-structured JSON and nested data into UC Delta tables | 3f, 4 (`explode`) |
| 3 | Clean bronze → silver: nulls, types | 4, 5 |
| 3 | Joins (inner, left, broadcast, multiple keys, cross), union / union all | 4, 5 |
| 3 | Add, drop, split, rename columns; filter; explode | 4, 5 |
| 3 | Deduplicate; count, approx count distinct, mean, summary | 4 (gold), 5 |
| 3 | Tuning parameters, re-measure | 5, 9 |
| 3 | Gold objects: MVs, views, streaming tables, tables | 4 (gold table) |
| 3 | Data quality checks for silver and gold | 4 (expectations, tests) |
| 4 | Control flow: retries, branching, looping | 6 |
| 4 | Notebook, SQL, dashboard, pipeline tasks + DAG dependencies | 6, 7 (job YAML) |
| 4 | Schedules and trigger types: scheduled, file arrival, table update | 6 |
| 4 | Time-based vs data-driven triggers | 6 |
| 5 | Git folders: branches, commit, push, pull requests | 7 |
| 5 | Bundle variables and overrides across dev/test/prod | 7 |
| 5 | Deploy bundles: jobs, pipelines, assets | 7 |
| 5 | Databricks CLI: validate, deploy, run in CI/CD | 7 |
| 6 | Run history vs historical baseline | 9 |
| 6 | Jobs UI: statuses, DAG blockers, run times, failure rates | 9 |
| 6 | Spark UI: skew, shuffle, spill | 9 |
| 6 | Liquid Clustering and Predictive Optimization | 2, 5, 9 |
| 6 | Cluster startup failures, library conflicts, OOM | 9 |
| 7 | Managed vs external tables: create, modify, drop, convert | 8 |
| 7 | GRANT / REVOKE (and no DENY) to users, groups, service principals | 8 |
| 7 | Column masking and row-level security by group | 8 |
| 7 | ABAC policies for row filters and column masks | 8 |
