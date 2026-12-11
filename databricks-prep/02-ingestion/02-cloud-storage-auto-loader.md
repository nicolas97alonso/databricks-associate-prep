---
tags: [databricks, notes, ingestion]
---

# Cloud storage: CTAS, COPY INTO, Auto Loader

## Ingesting from cloud object storage

Goal: convert raw **CSV/JSON/Parquet/etc.** files → **Delta tables** (gain ACID, time travel, schema enforcement). Done via **Standard Connectors**. Three methods.

### Method 1 — `CREATE TABLE AS` (CTAS) → Batch

```sql
CREATE TABLE new_table AS
SELECT * FROM read_files(
  '<path_to_files>',
  format => '<file_type>',
  <other_format_options>
);
```
- Creates a **Delta table by default**.
- `read_files()` reads files at a path and returns tabular data; can **auto-detect format** and **infer a unified schema**.
- **Best for: one-time / ad-hoc ingestion**, smaller datasets. High latency. **Not idempotent.**

### `read_files()` options cheat sheet

Exact option names are tested. Fake names used as wrong answers: `separator`, `headers`, `enforceSchema`, `rescueColumn`.

| Purpose | Correct option |
|---------|----------------|
| File format | `format => "csv"` |
| Delimiter | `sep => ";"` (`delimiter` is an accepted alias) |
| Header row | `header => true` |
| Explicit schema | `schema => "order_id BIGINT, customer_email STRING, order_total DECIMAL(10,2)"` (a `"col TYPE, ..."` string) |
| Capture malformed data | `rescuedDataColumn => "_rescued_data"` |

### Method 2 — `COPY INTO` → Incremental Batch

```sql
CREATE TABLE new_table;
COPY INTO new_table
FROM '<dir_path>'
FILEFORMAT = <file_type>
FORMAT_OPTIONS (<options>)   -- how source files are parsed
COPY_OPTIONS  (<options>);   -- behavior of COPY INTO (e.g. mergeSchema, force)
```
- **Idempotent & retriable** → **skips files already loaded**, only new files ingested.
- `FORMAT_OPTIONS` = parsing; `COPY_OPTIONS` = operation behavior (schema evolution via `mergeSchema`, idempotency override via `force`).
- **Best for: thousands of files**, scheduled incremental jobs.
- An empty table with no columns (`CREATE TABLE IF NOT EXISTS t;`) works with `FORMAT_OPTIONS ('inferSchema' = 'true')` + `COPY_OPTIONS ('mergeSchema' = 'true')`: COPY INTO takes the schema from the files.

### Method 3 — Auto Loader → Incremental Batch **or** Streaming

Python:
```python
(spark.readStream
  .format("cloudFiles")                                  # = Auto Loader
  .option("cloudFiles.format", "json")                   # file format
  .option("cloudFiles.useManagedFileEvents", "true")     # requires file events enabled on the external location
  .option("cloudFiles.schemaLocation", "/Volumes/.../_schema")  # where the inferred schema is stored
  .option("cloudFiles.inferColumnTypes", "true")         # infer real types, not all strings
  .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
  .load("/Volumes/catalog/schema/files")
 .writeStream
  .option("checkpointLocation", "<checkpoint_path>")
  .trigger(processingTime="5 seconds")
  .toTable("catalog.database.table"))
```
SQL (Declarative Pipelines):
```sql
CREATE OR REFRESH STREAMING TABLE catalog.schema.table
SCHEDULE EVERY 1 HOUR
AS SELECT * FROM STREAM read_files('<dir_path>', format => '<file_type>');
```
- `format("cloudFiles")` enables Auto Loader; `cloudFiles.schemaLocation` tracks schema inference/evolution.
- **`cloudFiles.schemaHints`** = `"date_of_birth DATE, created_timestamp TIMESTAMP"`: fixes the type of the named columns; the others are still inferred.
- **`pathGlobFilter`** = `"customers_2024_*.json"`: loads only file names that match the glob.
- New columns reach the target Delta table only if the writer allows it: `.option("mergeSchema", "true")` on `writeStream`.
- Built on **Spark Structured Streaming**; scales to **billions of files**; **auto schema evolution** (handles new columns).
- **SQL recommendation:** use **streaming tables** (`CREATE STREAMING TABLE` + `read_files` with `STREAM`) **instead of legacy COPY INTO**. Streaming tables are backed by **serverless** Declarative Pipelines.
- **Best for: near real-time / large-scale** ingestion.
- Sources: ADLS, S3, GCS, DBFS. Formats: JSON, CSV, XML, PARQUET, AVRO, ORC, TEXT, BINARYFILE.

**File detection modes:** **directory listing** or **file notification**. Notification mode has two implementations: classic notifications (`cloudFiles.useNotifications = true`) and recommended managed file events (`cloudFiles.useManagedFileEvents = true`, requires file events enabled on the external location). Do not combine these options. Discovery order is not guaranteed. [Docs](https://learn.microsoft.com/en-us/azure/databricks/ingestion/cloud-object-storage/auto-loader/file-detection-modes).

**Why Auto Loader over the plain file stream source:** **efficient file detection** (notifications instead of listing), **scales**, handles **schema evolution**. Recommended inside Declarative Pipelines.

### Auto Loader schema evolution

| `schemaEvolutionMode` | On a new column |
|---|---|
| **`addNewColumns`** | adds the column to the schema |
| **`rescue`** | schema doesn't change; unexpected data goes to **`_rescued_data`** |
| **`failOnNewColumns`** | the stream **fails** |
| **`none`** | ignores the change |

- **`addNewColumns` is the default** when no schema is given. The stream **stops once** on the new column and picks it up **after restart**.

> [!warning] Exam trap: schema evolution vs `mergeSchema`
> The Auto Loader capability that adapts to new or changing fields is **schema evolution** (`cloudFiles.schemaEvolutionMode`, schema tracked in `cloudFiles.schemaLocation`). **`mergeSchema`** is an option of **COPY INTO** and Delta **writes**, not the name of the Auto Loader feature.

### Methods at a glance

| Feature | CTAS | COPY INTO | Auto Loader |
|---------|------|-----------|-------------|
| Type | Batch | Incremental Batch | Incremental (batch/stream) |
| Idempotent | ❌ | ✅ | ✅ |
| Schema evolution | manual/inferred | via options (`mergeSchema`) | **automatic** |
| Scale | small | thousands of files | millions+/billions |
| Latency | High | Moderate (scheduled) | Low/high (configurable) |
| Best for | one-time ad-hoc | repeatable incremental | real-time / huge scale |

---

## Metadata and rescued data

### Metadata columns on ingest

The hidden **`_metadata`** column (available for **all input file formats**) captures file-level context. **Must be explicitly selected** in the read query.

- `_metadata.file_name`: source file name
- `_metadata.file_modification_time`: last modification timestamp
- `_metadata.file_path`: full path
- `_metadata.file_size`: size

`input_file_name()` is **deprecated** from DBR 13.3 LTS: use `_metadata.file_path`.

Use for **auditing, lineage, debugging**. Exam answer: file name + file modification time + file path, **not** permissions, not data schema.

### Rescued data column

**`_rescued_data`** captures values that **don't match the target schema**, stored as **JSON-formatted strings** instead of being dropped → prevents silent data loss.

- Available with **`read_files()`, `spark.read`, and Auto Loader**.
- If a row fully matches the schema → `_rescued_data` is **null**.
- Example: cost column expects `BIGINT` but file has `"$100"` → rescued as `{"cost": "$100", "_file_path": "<path>"}`; valid rows load normally.
