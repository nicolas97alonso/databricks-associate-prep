---
tags: [databricks, mock-exam]
---

# Mock exam 02

35 official questions · 70 minutes. Write your answers down, then check the key at the bottom.

**1.** Recommended compute for cost-effective, scalable SDP processing?

- a) Serverless compute
- b) A single-node cluster
- c) Classic all-purpose compute
- d) Spot-instance-only clusters

**2.** How do Jobs and Tasks relate?

- a) Jobs and tasks are the same object under two different names
- b) A job is one unit of work; a task orchestrates one or more jobs
- c) A task is one unit of work; a job orchestrates one or more tasks
- d) A task schedules jobs; a job can only run notebook workloads

**3.** Purpose of the rescued data column?

- a) To record which user or job ran each ingestion load
- b) To store a checksum for every ingested source file
- c) To hold primary keys used for deduplicating rows
- d) To capture values that don't match the target table schema

**4.** JSON string column; want nested queries, schema evolution, good performance as usage grows. Best approach?

- a) Keep it as STRING and parse it with regex at query time
- b) Store it as BINARY and decode it in every query
- c) Store it as VARIANT and query the nested fields directly as needed
- d) Flatten it into hundreds of fixed columns at ingest

**5.** Scheduled job, no always-on cluster, auto-shutdown after completion. Best compute?

- a) Instance pools
- b) Job clusters
- c) SQL warehouses
- d) All-purpose clusters

**6.** Migrating full-reprocess batch ETL to SDP with Bronze > Silver > Gold. Best redesign?

- a) Keep the full-reprocess notebook unchanged and trigger it more often from a scheduled job
- b) Bronze materialized views, Silver streaming tables, Gold notebooks; a job manages dependencies
- c) All three layers as plain views, recomputed by a scheduled job that manages the dependencies
- d) Bronze streaming table, Silver cleansing tables, Gold materialized views; SDP manages dependencies

**7.** Need rapid iteration, reliable rollbacks after bad ingests, audit trails for compliance, single source of truth for AI + BI. Strategy?

- a) Parquet files in cloud object storage with manual snapshots
- b) Hive Metastore tables with scheduled full backups
- c) Raw files in DBFS, rebuilding tables whenever needed
- d) Delta Lake ACID + time travel, governed by Unity Catalog with lineage

**8.** Using the _metadata column, which metadata can be extracted from input files?

- a) Only the file content and its inferred schema
- b) File checksum, compression codec, and total row count
- c) File name, file modification time, and file path
- d) File owner, file permissions, and file size

**9.** Repair run of a failed task auto-selects which other tasks?

- a) The failed task and all its dependent downstream tasks
- b) Only the failed task, with no downstream tasks
- c) Every task in the job run, including tasks that already succeeded
- d) The failed task and its immediate upstream task

**10.** Primary focus of data in the Gold layer?

- a) Row-level cleansing and dedup
- b) Temporary staging files
- c) Business-level aggregations
- d) Raw events exactly as received

**11.** Purpose of the event log?

- a) Schedules pipeline runs and records the next trigger time for each update
- b) Stores the raw data ingested into each pipeline table for later replay
- c) Records run progress, row counts, and expectation results for each pipeline update
- d) Encrypts pipeline output tables and records which keys were used for each update

**12.** File Arrival Triggers are ideal for which ingestion pattern?

- a) Unpredictable or irregular data ingestion
- b) Predictable, fixed-schedule recurring ingestion
- c) One-time historical backfills run on demand
- d) Always-on streaming ingestion with built-in retry

**13.** Fan-out pattern: how do downstream tasks execute relative to the source?

- a) Sequentially, one after another in a fixed chain
- b) In parallel, each starting before the source completes
- c) Only if the source task fails, as a fallback path
- d) In parallel, each depending on the same upstream task

**14.** Fundamental purpose of a For Each task?

- a) Branching to a nested task based on a boolean condition
- b) Retrying a failed nested task up to a configured number of times
- c) Running the same nested task once per item in an input array
- d) Running different nested tasks sequentially in a fixed order

**15.** Many analysts running ad-hoc SQL on curated Delta tables; need fast startup, concurrency, cost control. Config?

- a) A single-node cluster shared by all analysts
- b) Standard cluster at fixed size, no autoscaling
- c) A new job cluster created for each query
- d) High-concurrency cluster with autoscaling

**16.** Recommended destination for synchronizing ingested data pipelines?

- a) The local disk of the driver node
- b) A raw external storage path outside UC
- c) The DBFS root of the workspace
- d) A Unity Catalog catalog and schema

**17.** Key drawback of Jobs + notebook tasks for integration testing vs SDP expectations?

- a) Notebook test tasks can never run on serverless job compute
- b) More code for setup, parameter passing, and orchestration
- c) Notebook tasks cannot check row counts in output tables
- d) Unity Catalog must be disabled for the test job to run

**18.** Serverless job must start fast and minimize execution time, can tolerate higher cost. Best action?

- a) Enable Standard mode with Performance Optimized turned off
- b) Enable Performance Optimized mode for the serverless job
- c) Switch the job to a classic job cluster to avoid serverless startup
- d) Switch the job to a classic all-purpose cluster

**19.** Delete checkpoints, clear STs, reprocess all source data, rebuild everything. Action?

- a) Delete the tables and recreate the pipeline
- b) Run a triggered update without any changes
- c) Switch the pipeline to continuous mode
- d) Run the pipeline with a full table refresh

**20.** Core purpose of Lakeflow SDP?

- a) A cluster policy engine that controls which compute configurations users can create
- b) A SQL-only BI layer for building dashboards on top of Delta tables
- c) A tool for managing Git repos and promoting code between workspaces
- d) A declarative framework for batch or streaming pipelines in SQL or Python

**21.** Primary difference between a streaming table and a materialized view?

- a) STs store the results of a query over upstream tables; MVs only ingest new files
- b) STs incrementally ingest new source data; MVs keep a query's results up to date
- c) STs run only on classic compute, while MVs run only on serverless compute
- d) They are identical; the only difference is the name used in the CREATE statement

**22.** CTAS is best suited for what kind of ingestion?

- a) Continuous incremental ingestion
- b) Change data capture ingestion
- c) One-time, ad-hoc ingestion of smaller datasets
- d) Exactly-once streaming ingestion

**23.** Primary advantage of UC as the central governance layer in a multi-engine architecture?

- a) It replicates each table into every engine that reads it
- b) One point of access control, auditing, and metadata for all engines
- c) It converts every table into one common file format for all engines
- d) It removes the need for engines to authenticate to storage

**24.** Notifications in Lakeflow Jobs can trigger in which scenarios?

- a) When the task begins, completes, or fails
- b) Only when the job is started by a trigger
- c) Only when the job fails after all retries
- d) Only when the job is created or deleted

**25.** Lakeflow Connect Managed Connectors are fully managed by whom?

- a) The Databricks platform
- b) The source system vendor
- c) The customer's own team
- d) The cloud provider

**26.** MERGE that auto-handles new columns in source not in target?

- a) MERGE WITH SCHEMA ENFORCEMENT INTO target t USING source s ON t.id=s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *;
- b) MERGE WITH SCHEMA EVOLUTION INTO target t USING source s ON t.id=s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *;
- c) MERGE INTO target t USING source s ON t.id=s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *;
- d) MERGE INTO target t USING source s ON t.id=s.id WITH SCHEMA EVOLUTION WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *;

**27.** Job changes must be reviewed in PRs and deployed identically to dev/stage/prod. Best option?

- a) Define the job as code with an asset bundle or the Databricks SDK
- b) Clone the job manually in each workspace after it is approved
- c) Edit the job in the UI and attach screenshots to the PR
- d) Export the job JSON by hand after each change to each workspace

**28.** Daily incremental batch pipeline must become near real time without rewriting transformations. Change?

- a) Convert all streaming tables and MVs to views
- b) Increase the schedule frequency to run every minute
- c) Switch the pipeline mode from triggered to continuous
- d) Rewrite the transformations as a Structured Streaming notebook

**29.** What is unique to the Continuous Trigger vs Scheduled?

- a) Cron-based timing expressions
- b) Built-in retry management
- c) Manual start from the UI only
- d) File-based arrival detection

**30.** Which feature improves reliability and reduces maintenance in SDP?

- a) Automated Scaling and Recovery
- b) Photon-only query execution
- c) Hive Metastore table integration
- d) Manual cluster tuning and restarts

**31.** A parameter (e.g. input_path) should apply to all tasks unless overridden. Where is it set?

- a) In each task's own "Parameters" section
- b) In the job-level "Job parameters" section
- c) In the job cluster's Spark configuration
- d) In a notebook widget's default value

**32.** Consuming Databricks audit logs from a customer-owned S3 bucket; delivery format / latency / overwrite behavior?

- a) JSON; usually within 15 min; new deliveries can overwrite files
- b) CSV; within 24 hours; existing files are never overwritten
- c) JSON; within 24 hours; existing files are never overwritten
- d) Parquet; near real time; deliveries are append-only, never overwrite

**33.** Main purpose of Lakeflow Jobs?

- a) Storing and versioning machine learning models
- b) Interactive data exploration and ad-hoc analysis in notebooks
- c) Orchestrating end-to-end data, analytics, and AI workflows
- d) Managing Unity Catalog permissions and data lineage

**34.** Primary role of a materialized view?

- a) Producing aggregated or derived results from upstream tables
- b) Storing raw files exactly as received from the source system
- c) Capturing every upstream row change as an append-only event
- d) Appending only new rows from a streaming source on each run

**35.** How is Partner Connect commonly used when ingesting data?

- a) To train machine learning models on data hosted by partners
- b) To set up partner ingestion tools that load external data into Databricks
- c) To export Databricks tables out to partner systems for reporting
- d) To replace Unity Catalog as the governance layer for all partner-sourced data

---

## Answer key

> [!success]- Show answers
> **1. a** · §1 · C3-Q12 — **Serverless compute.**
>
> **2. c** · §4 · C2-Q12 — **A task = an individual unit of work; a job orchestrates/manages execution of one or more tasks.**
>
> **3. d** · §2 · C1-Q12 — **To handle records that don't match the schema of the target table** ✅
>
> **4. c** · §2 · C1-Q16 — **Store the column using the VARIANT data type and query nested fields as needed** ✅
>
> **5. b** · §1 · C2-Q15 — **Job Clusters.**
>
> **6. d** · §3 · C3-Q2 — **Bronze streaming table for raw ingestion, Silver tables for cleansing/enrichment, Gold materialized views for aggregations — the pipeline manages dependencies and incremental updates.**
>
> **7. d** · §1 · EX-Q2 — **Answer: B** — **Delta Lake ACID + time travel, governed by Unity Catalog** for consistent access + lineage.
>
> **8. c** · §2 · C1-Q1 — **File name, file modification time, and file path** ✅
> (Not permissions, not file content/schema.)
>
> **9. a** · §4 · C2-Q9 — **The failed task and all its dependent downstream tasks.** ⚠️ *Note: not "only the failed task" — downstream dependents are included.*
>
> **10. c** · §3 · C1-Q4 — **Business-level aggregations** ✅
>
> **11. c** · §6 · C3-Q11 — **Tracks pipeline runs: start/end time, records processed, and errors or warnings from expectations or transformations.**
>
> **12. a** · §4 · C2-Q13 — **Unpredictable or irregular data ingestion.**
>
> **13. d** · §4 · C2-Q14 — **They run in parallel after the source completes, each depending on the same upstream task.**
>
> **14. c** · §4 · C2-Q10 — **Executing the same nested task multiple times, once per item in an input array.**
>
> **15. d** · §1 · EX-Q4 — **Answer: C** — **High-concurrency cluster with autoscaling**.
>
> **16. d** · §2 · C1-Q6 — **Unity Catalog (catalog and schema)** ✅ · not DBFS/external/local.
>
> **17. b** · §3 · C4-Q2 — **Job-based tests need extra code for setup, dynamic parameter passing, and orchestration → more complexity.**
>
> **18. b** · §1 · C2-Q3 — **Enable Performance Optimized mode** for the serverless job.
>
> **19. d** · §3 · C3-Q15 — **Run the pipeline with a full table refresh.**
>
> **20. d** · §1 · C3-Q19 — **A declarative framework to define incremental batch or streaming pipelines in SQL or Python, handling orchestration, incremental processing, and failure recovery automatically.**
>
> **21. b** · §3 · C3-Q14 — **STs ingest and incrementally process incoming data from a source; MVs incrementally maintain the results of a query over upstream tables when possible.**
>
> **22. c** · §2 · C1-Q17 — **One-time, ad-hoc ingestion** ✅
>
> **23. b** · §1 · C5-Q3 — **A single point of access control, auditing, and metadata management across all engines and formats.** UC doesn't convert formats, replicate data, or drop authentication.
>
> **24. a** · §6 · C2-Q20 — **When the task begins, completes, or fails.**
>
> **25. a** · §2 · C1-Q5 — **Databricks** ✅
>
> **26. b** · §2 · C1-Q13 — **`MERGE WITH SCHEMA EVOLUTION INTO target t USING source s ON t.id=s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *;`** ✅
>
> **27. a** · §5 · C4-Q18 — **Define the job as code (asset bundle or Databricks SDK)** → version-controlled, consistent deployment.
>
> **28. c** · §2 · C3-Q13 — **Switch the pipeline trigger from scheduled to continuous execution.**
>
> **29. b** · §4 · C2-Q19 — **Built-in retry management.**
>
> **30. a** · §1 · C3-Q3 — **Automated Scaling and Recovery.**
>
> **31. b** · §4 · C2-Q18 — **In the job-level "Job parameters" section.**
>
> **32. a** · §2 · EX-Q3 — **Answer: A** — Delivered as **JSON**, typically **< 15 min** after delivery begins, and **new deliveries can overwrite** existing files.
>
> **33. c** · §4 · C2-Q4 — **Orchestrating and automating end-to-end data, analytics, and AI workflows.**
>
> **34. a** · §3 · C3-Q8 — **Producing aggregated or derived results from upstream tables.**
>
> **35. b** · §2 · C1-Q3 — **To configure and launch partner ingestion tools that load data from external systems into Databricks** ✅
