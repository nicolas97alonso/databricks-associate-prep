---
tags: [databricks, overview, ingestion]
---
	
# §2 Data Ingestion and Loading

> [!summary] TL;DR
> **21% of the exam (≈ 9 of 45 questions).** Picking the right way to land data in Unity Catalog tables: COPY INTO or Auto Loader for files in cloud storage, Lakeflow Connect for databases and SaaS apps. Plus streaming triggers, JSON handling and MERGE.

## [[02-ingestion/01-lakeflow-connect|Lakeflow Connect and ingestion patterns]]
- Ingestion methods: **batch** (reprocesses everything, e.g. CTAS) · **incremental batch** (only new data, e.g. COPY INTO) · **streaming** (continuous, e.g. Auto Loader, Kafka).
- Land ingested data in a **UC catalog + schema**, not the DBFS root.
- Files already in cloud storage, or Kafka → **standard connectors**. External databases and SaaS apps → **managed connectors**, fully managed by Databricks. No native connector → **Partner Connect**.
- Operational database with ongoing inserts, updates, deletes → **database connector**, not Auto Loader (Auto Loader reads files only).
- Database connector: the **Ingestion Gateway** (classic compute, always on) connects to the database and stages the data in a UC volume. The ingestion pipeline runs on **serverless**. SaaS connectors need no gateway.
- Source table with a primary key → **Change Tracking**. Without one → **CDC**. Both enabled → Change Tracking.

## [[02-ingestion/02-cloud-storage-auto-loader|Cloud storage: CTAS, COPY INTO, Auto Loader]]
- **CTAS** + `read_files()` = one-time batch load. Not idempotent.
- **COPY INTO** = idempotent incremental batch: skips files already loaded. `FORMAT_OPTIONS` = how files are parsed, `COPY_OPTIONS` = how the load behaves (`mergeSchema`, `force`).
- `read_files()` options: `format`, `sep`, `header`, `schema => "col TYPE, ..."`, `rescuedDataColumn`.
- **Auto Loader** = `format("cloudFiles")` on Structured Streaming, scales to billions of files. Finds new files by **directory listing** (default) or **file notification** (`cloudFiles.useNotifications`).
- Auto Loader in SQL = `CREATE OR REFRESH STREAMING TABLE ... FROM STREAM read_files(...)`. Recommended over COPY INTO.
- `cloudFiles.schemaEvolutionMode`: **addNewColumns** (default; the stream stops once and picks up the column on restart) · **rescue** · **failOnNewColumns** · **none**. `mergeSchema` belongs to COPY INTO and Delta writes, not Auto Loader.
- `_rescued_data` = values that don't fit the schema, as JSON (NULL when the row is clean). `_metadata` = file name, path, size, modification time; select it explicitly.

## [[02-ingestion/03-structured-streaming|Structured Streaming]]
- Triggers: default (micro-batch every 500 ms) · `processingTime` (fixed interval) · **`availableNow`** (all available data in several batches, then stop) · `once` (deprecated) · `continuous` (experimental, not micro-batch).
- Output modes: **append** (default, new rows) · **complete** (whole result) · **update** (changed rows).
- **Checkpoint** = processed offsets + committed results, so a restart resumes with no loss or duplicates. One checkpoint per stream.

## [[02-ingestion/04-semi-structured-json|Semi-structured JSON]]
- A JSON column can be a **STRING** (any JSON, slowest), a **STRUCT** (fixed schema, fast) or a **VARIANT** (no schema, fastest). Nested + evolving + fast → VARIANT.
- STRING column: colon path `value:items[0].item_id::INT` (returns a string, cast with `::`). STRUCT column: dot path `json_value.order_id`.
- `schema_of_json` derives the schema, `from_json` uses it to parse the string into a STRUCT.
- Audit logs delivered to a customer S3 bucket: JSON, within ~15 minutes, new deliveries can overwrite existing files.

## [[02-ingestion/05-merge-into|MERGE INTO]]
- **MERGE INTO** = updates, inserts and deletes from a source in one atomic operation (`WHEN MATCHED`, `WHEN NOT MATCHED`, `WHEN NOT MATCHED BY SOURCE`).
- `MERGE WITH SCHEMA EVOLUTION` + `UPDATE SET *` / `INSERT *` adds new source columns to the target automatically.
