---
tags: [databricks, notes, ingestion]
---

# Structured Streaming

## Structured Streaming

### Triggers, output modes, checkpoints

A stream is treated as an **unbounded table**. It runs in **micro-batches** by default (continuous mode is experimental). Exactly-once comes from **checkpointing + write-ahead logs** (offset log + commit log) and **idempotent sinks**.

```python
(df.writeStream
   .format("delta")
   .outputMode("append")
   .trigger(processingTime="2 minutes")
   .option("checkpointLocation", "/Volumes/.../_checkpoint")
   .toTable("catalog.bronze.customers_streamed"))
```

| Trigger | Behaviour |
|---|---|
| none (default) | next micro-batch starts right away; Databricks default interval is **`processingTime="500ms"`** |
| `processingTime="2 minutes"` | micro-batch at a fixed interval |
| `once=True` | all available data as **one** micro-batch, then stops. **Deprecated** |
| **`availableNow=True`** | all available data as **multiple** micro-batches, then stops |
| `continuous="2 seconds"` | continuous processing, checkpoint every interval. Experimental |

> [!warning] Exam trap: micro-batch every N seconds
> "Micro-batches every 60 seconds, keeps running" → **`processingTime`**: `.trigger(processingTime="1 minute")` (Scala/Java: `Trigger.ProcessingTime("1 minute")`). **`continuous`** (`Trigger.Continuous`) is **not** micro-batch: it is the experimental low-latency mode, and its interval is only the checkpoint interval.

| Output mode | Writes |
|---|---|
| **append** (default) | only new rows since the last micro-batch |
| **complete** | the **whole result** every time (aggregations) |
| **update** | only rows that **changed** |

**Plain file source (no Auto Loader)** needs an explicit schema: file streams don't infer one by default.
```python
df = spark.readStream.format("json").schema(customers_schema).load("/Volumes/.../customers_stream/")
query = (df.writeStream.format("delta")
           .option("checkpointLocation", "/Volumes/.../_checkpoint_stream")
           .toTable("gizmobox.bronze.customers_stream"))
query.stop()   # toTable() returns a StreamingQuery; stop() ends it
```

**Checkpoint** = stores the query metadata and plan, and tracks **processed offsets** and **committed results**, so a restarted query **resumes where it stopped** with no loss or duplicates. **One checkpoint per stream.**

**Unsupported on a streaming DataFrame:** `ORDER BY` / sorting (allowed only after an aggregation in **complete** output mode), `LIMIT` and `DISTINCT`. An aggregation (`GROUP BY`) is supported; without a watermark it can only be written in `complete` or `update` mode, not `append`.

### Kafka source

```python
df = (spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", "host:port")
      .option("subscribe", "topic_name")
      .option("startingOffsets", "earliest")
      .load())
parsed = df.selectExpr("CAST(value AS STRING)")   # value arrives as binary
```
