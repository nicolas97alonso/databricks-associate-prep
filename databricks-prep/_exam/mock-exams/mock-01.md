---
tags: [databricks, mock-exam]
---

# Mock exam 01

45 official questions · 90 minutes. Write your answers down, then check the key at the bottom.

**1.** Which layer stores cleaned and filtered data ready for downstream consumption?

- a) Gold
- b) Silver
- c) Platinum
- d) Bronze

**2.** Recommended default table type for new workloads?

- a) External tables
- b) Managed tables
- c) Temporary tables
- d) Foreign tables

**3.** read_files() config for ;-delimited CSV with header, schema, and malformed capture?

- a) format => "csv", sep => ";", header => true, schema => "order_id BIGINT, customer_email STRING, order_total DECIMAL(10,2)", rescuedDataColumn => "_rescued_data"
- b) format => "csv", delimiter => ";", header => true, schema => "order_id BIGINT, customer_email STRING, order_total DECIMAL(10,2)", rescuedDataColumn => "_rescued_data"
- c) format => "csv", sep => ";", headers => true, schema => "order_id BIGINT, customer_email STRING, order_total DECIMAL(10,2)", rescueColumn => "_rescued_data"
- d) format => "csv", separator => ";", header => true, enforceSchema => "order_id BIGINT, customer_email STRING, order_total DECIMAL(10,2)", rescuedDataColumn => "_rescued_data"

**4.** Second run after landing new data: how many rows are processed?

- a) Only rows that failed on the previous run
- b) All rows currently in the Bronze table
- c) Only the new rows added since the last run
- d) All rows in the source folder, old and new

**5.** Purpose of a service principal in the Snowflake + UC integration?

- a) A headless identity for tools and automated processes
- b) A cluster configuration that Snowflake uses to read data
- c) A named user account for BI users who query Snowflake
- d) A UC object that stores Snowflake login credentials

**6.** For incremental batch ingestion, COPY INTO achieves efficiency by…?

- a) Streaming records with a continuous trigger
- b) Reprocessing every file on every run
- c) Deleting source files after loading them
- d) Skipping files that were already loaded

**7.** Major drawback of job clusters vs serverless?

- a) Higher cost per DBU than any other compute type
- b) No Unity Catalog support for job cluster workloads
- c) Limited library support compared with serverless compute
- d) Start-up time, subject to cloud provider start-up latency

**8.** Parameter setting for looping/conditional execution of a specific unit of work?

- a) Cluster Parameters
- b) Task Parameters
- c) Job Parameters
- d) Table Parameters

**9.** Minimum structure for a valid job?

- a) A notebook task plus a scheduled trigger
- b) A single task that defines the work to execute
- c) A job cluster and a cron schedule definition
- d) At least two tasks connected by a dependency edge

**10.** When a streaming table processes new data from its source, how is it written to the target?

- a) The table is dropped and recreated from source each run
- b) Records are merged into the target using a primary key
- c) New records are appended incrementally to the table
- d) All records in the target are overwritten on each run

**11.** Primary purpose of adding an expectation to an ST or MV?

- a) Validate each record against a quality rule and optionally drop or flag invalid rows
- b) Create a backup copy of every invalid record in a separate table
- c) Encrypt each record according to a security rule before it is written
- d) Convert the dataset to a different file format before writing it to the target

**12.** What does AUTO CDC INTO accomplish?

- a) Compacts the small files in Delta tables into larger files on each pipeline run
- b) Incrementally applies inserts, updates, and deletes from a source to a target
- c) Converts streaming tables into materialized views so they can be fully refreshed
- d) Detects and deletes duplicate rows in the target table automatically on each run

**13.** Enrich streaming orders_stream with static customers_dim. Best approach?

- a) Convert customers_dim into a streaming source and use a stream-stream join
- b) Use a Python UDF that looks up each customer from an external REST API
- c) Join the streaming table to the static table in a declarative transformation
- d) Run a separate nightly batch job that exports customers_dim to files for ingestion

**14.** How does the dynamic nature of the If/Else task help pipelines?

- a) It retries failed upstream tasks automatically
- b) It makes the workflow adapt to actual results at runtime
- c) It removes the need to define any task dependencies
- d) It guarantees that all downstream tasks run in parallel

**15.** Auto Loader automatically supports which capability as new columns appear?

- a) Z-ordering
- b) Schema evolution
- c) Time travel
- d) Liquid clustering

**16.** Using dashboard tasks in Lakeflow Jobs, what is required for the dashboard to function?

- a) The dashboard must be published and connected to a SQL warehouse
- b) The dashboard must be exported as a PDF to cloud storage
- c) The dashboard must be published and attached to an all-purpose cluster
- d) The dashboard must be embedded in a notebook task first

**17.** Advantage of creating a workflow with the SDK or DABs vs the UI?

- a) Jobs defined in code run faster on the cluster than UI jobs
- b) Jobs defined in code remove the need for Unity Catalog
- c) Jobs defined in code avoid the need for Git entirely
- d) Code can be versioned, parameterized, and deployed by CI/CD

**18.** Modular way to deploy/version/orchestrate ETL enabling CI/CD + repeatability. Feature?

- a) DABs defining resources + code, versioned in Git, deployed via CI/CD
- b) Jobs cloned per environment through the Databricks UI
- c) Git folders, with clusters and jobs updated by hand in each workspace
- d) Notebooks exported by hand and imported into each environment

**19.** Purpose of the Ingestion Gateway in the database ingestion flow?

- a) Writing transformed data to the Gold layer
- b) Encrypting data at rest in the lakehouse
- c) Connecting to the source database to extract its data
- d) Scheduling the downstream pipeline

**20.** Bronze ST → Silver ST → MV; new files arrive and the pipeline runs. What happens?

- a) The pipeline fails until a full refresh is run to reprocess all of the files
- b) Only new files are ingested; STs append new rows; the MV refreshes incrementally if possible
- c) Only the Bronze ST updates; the Silver ST and the MV stay stale until a full refresh
- d) All files are reprocessed and every table and the MV are fully rebuilt from scratch

**21.** External Spark on EMR must read and write a UC managed Iceberg table. Which privileges for the service principal?

- a) EXTERNAL USE SCHEMA, USE CATALOG, USE SCHEMA, MODIFY
- b) ALL PRIVILEGES on the catalog for the service principal
- c) SELECT, USE CATALOG, USE SCHEMA, CREATE TABLE
- d) EXTERNAL USE SCHEMA, USE CATALOG, USE SCHEMA, SELECT

**22.** Which ingestion method re-processes all records every run?

- a) Incremental batch
- b) Streaming
- c) Micro-batch
- d) Batch

**23.** What does Predictive Optimization do?

- a) Deletes tables that no queries have used for a set period
- b) Runs OPTIMIZE on a manual schedule that you configure
- c) Rotates the storage credentials of managed tables on a fixed schedule
- d) Tunes data layout automatically from query history and statistics

**24.** In Medallion, the Bronze layer is intended for…?

- a) Raw data, ingested as is
- b) Aggregated business metrics
- c) ML feature serving
- d) Cleansed, filtered entities

**25.** Key benefit of Lakeflow Connect for ingestion?

- a) Removes the need for Unity Catalog governance entirely
- b) Custom Spark code written for each source
- c) Support limited to streaming sources only
- d) Scalable, simplified ingestion from many sources

**26.** What cost issue of batch notebook ETL motivates moving to SDP?

- a) Notebook ETL cannot write to Delta tables, so data is copied twice
- b) Notebooks often reprocess all data every run; SDP processes only new data
- c) Notebook ETL always requires GPU clusters, which cost more than CPU
- d) Notebook ETL runs cannot be scheduled, so clusters are left running all day

**27.** Which three components constitute unified data engineering in Lakeflow?

- a) Pipelines, Git Folders, and Job Clusters
- b) Connect, Delta Lake, and Unity Catalog
- c) Auto Loader, Spark Declarative Pipelines, and Photon
- d) Connect, Spark Declarative Pipelines, and Jobs

**28.** What lets SDP process only new data in later runs?

- a) Delta Sharing combined with table versions to track new data
- b) Cluster pools combined with cached data to skip already-processed files
- c) Auto Loader combined with checkpoints to track ingestion progress
- d) Manual file listing compared against a list of processed files

**29.** Branch on upstream success/fail and repeat a task via loops. Which capability?

- a) Delta Lake time travel and versioned table restores
- b) Cluster autoscaling policies combined with automatic task retries
- c) Task orchestration logic with conditional and iterative tasks
- d) Unity Catalog lineage tracking across upstream tasks

**30.** Files already in cloud storage vs data in external DB/SaaS: which connectors?

- a) Managed for cloud storage files; Standard for external DBs/SaaS
- b) Managed for both cloud storage files and external DBs/SaaS
- c) Standard for cloud storage files; Managed for external DBs/SaaS
- d) Upload Files for cloud storage files; Standard for external DBs/SaaS

**31.** Recommended alternative to legacy COPY INTO for incremental ingestion (Auto Loader) from cloud storage?

- a) CREATE TABLE AS SELECT from read_files
- b) COPY INTO with COPY_OPTIONS ('force' = 'true')
- c) CREATE STREAMING TABLE with STREAM read_files
- d) INSERT OVERWRITE TABLE from a directory path

**32.** Required before using a SQL query file in a task?

- a) The query file must be saved in the workspace
- b) The query file must be exported to cloud storage
- c) The query file must be attached to a running cluster
- d) The query file must be converted to a notebook

**33.** Primary purpose of Liquid Clustering?

- a) Group similar data so the engine can skip irrelevant files
- b) Validate incoming schemas against the table at write
- c) Compress data files so the table uses less storage
- d) Encrypt sensitive columns at rest in the data files

**34.** Correct SQL for a streaming table over JSON files in /Volumes/logs/events?

- a) CREATE OR REFRESH STREAMING TABLE events_bronze SCHEDULE EVERY 1 HOUR AS SELECT * FROM read_files('/Volumes/logs/events', format => 'json');
- b) CREATE OR REFRESH STREAMING TABLE events_bronze AS SELECT * FROM STREAM read_files('/Volumes/logs/events', format => 'json');
- c) CREATE OR REFRESH STREAMING TABLE events_bronze AS SELECT * FROM read_files('/Volumes/logs/events', format => 'json');
- d) CREATE OR REFRESH TABLE events_bronze AS SELECT * FROM STREAM read_files('/Volumes/logs/events', format => 'json');

**35.** Same logic in dev/stage/prod, each with its own raw path and catalog. Best design?

- a) Hard-code paths and catalogs, then edit them manually at each release
- b) Copy the pipeline into three codebases and edit each copy separately
- c) Inject environment config (target, raw path) at deploy time; same logic
- d) Use different transformation logic per environment over one shared table

**36.** Validate bronze/silver/gold quality rules on every run, with minimal extra setup code. Best approach?

- a) Define expectations inside the declarative pipeline itself
- b) Write a validation notebook per layer and run it as Job tasks
- c) Compare the row counts of each layer in a shared spreadsheet
- d) Run manual SQL checks on each table after every pipeline run

**37.** Publish task should run only if BOTH parallel validation tasks succeed. Configure as?

- a) Run if at least one dependency succeeds
- b) Run if none of the dependencies failed
- c) Run if all dependencies succeed
- d) Run if all dependencies are done

**38.** Batch job doubled after new source. Longest stage: most tasks < 30s but one > 10 min; Min/Median shuffle read ~400 MB while Max > 5 GB. Which reduces runtime?

- a) Disable AQE and cache the largest table in memory before the join
- b) Increase spark.sql.shuffle.partitions and add more worker nodes to the cluster
- c) Switch to a smaller instance type to cut total shuffle volume
- d) Confirm AQE skew join handling is active to split the skewed partition

**39.** Gold aggregate of orders_silver, stored, incrementally updated, engine-managed refresh. Which SQL?

- a) CREATE OR REFRESH STREAMING TABLE customer_order_summary AS SELECT customer_id, COUNT(order_id) AS order_count FROM STREAM orders_silver GROUP BY customer_id;
- b) CREATE VIEW customer_order_summary AS SELECT customer_id, COUNT(order_id) AS order_count FROM orders_silver GROUP BY customer_id;
- c) INSERT INTO customer_order_summary SELECT customer_id, COUNT(order_id) AS order_count FROM orders_silver GROUP BY customer_id;
- d) CREATE OR REFRESH MATERIALIZED VIEW customer_order_summary AS SELECT customer_id, COUNT(order_id) AS order_count FROM orders_silver GROUP BY customer_id;

**40.** Which SQL command shows the Liquid Clustering configuration and file layout of orders_delta_with_lc?

- a) SHOW TBLPROPERTIES orders_delta_with_lc
- b) DESCRIBE DETAIL orders_delta_with_lc
- c) DESCRIBE HISTORY orders_delta_with_lc
- d) EXPLAIN SELECT * FROM orders_delta_with_lc

**41.** What is a GitHub PAT used for with Databricks Git folders?

- a) Authenticates Databricks to run Git operations on GitHub for you
- b) Lets users sign in to the Databricks workspace through SSO
- c) Encrypts the notebooks and files stored inside the Git folder
- d) Grants the user cluster admin rights in the Databricks workspace

**42.** Main benefit of a target config variable set to 'development' / 'stage' / 'production'?

- a) It encrypts each environment's data with a separate key
- b) It automatically scales the cluster size to match the environment
- c) The same code deploys everywhere by changing only config values
- d) It disables expectations automatically when the target is production

**43.** Fundamental difference between managed and external tables in UC?

- a) Managed: stored as CSV files. External: stored as Delta files
- b) Managed: you control the data files. External: Databricks controls both
- c) Both: Databricks controls the metadata and the data files
- d) Managed: Databricks controls metadata and data. External: metadata only

**44.** What table type does CTAS create by default?

- a) Temporary view
- b) Plain Parquet table
- c) External CSV table
- d) Delta table

**45.** What are expectations used for in an SDP pipeline?

- a) Enforce data quality rules on pipeline tables
- b) Speed up joins by building indexes on pipeline tables
- c) Encrypt sensitive columns as data moves between tables
- d) Schedule pipeline updates to run at fixed intervals

---

## Answer key

> [!success]- Show answers
> **1. b** · §3 · C1-Q2 — **Silver** ✅ · Bronze=raw, Gold=aggregations.
>
> **2. b** · §7 · C5-Q17 — **Managed tables — full governance and automatic performance optimizations.**
>
> **3. a** · §2 · C1-Q20 — **`format => "csv", sep => ";", header => true, schema => "order_id BIGINT, customer_email STRING, order_total DECIMAL(10,2)", rescuedDataColumn => "_rescued_data"`** ✅ · watch fake options `separator`/`headers`/`delimiter`/`enforceSchema`/`rescueColumn`.
>
> **4. c** · §2 · C3-Q18 — **Only the new rows added since the last run.**
>
> **5. a** · §7 · C5-Q20 — **A headless entity for tools and automated processes to connect to Databricks.** Not a named user account, not a UC object that stores Snowflake credentials, not a cluster.
>
> **6. d** · §2 · C1-Q9 — **Skipping previously loaded files** ✅ (idempotent)
>
> **7. d** · §1 · C2-Q11 — **Start-up time** (subject to cloud provider start-up latency).
>
> **8. b** · §4 · C2-Q8 — **Task Parameters.**
>
> **9. b** · §4 · C2-Q6 — **A single task** that defines the work to execute.
>
> **10. c** · §3 · C3-Q1 — **New records are appended incrementally to the streaming table.** (Not overwrite, not MERGE.)
>
> **11. a** · §3 · C3-Q4 — **Apply a data quality constraint that validates each record as it flows through, and optionally drop or flag invalid records.**
>
> **12. b** · §3 · C3-Q6 — **Simplifies CDC by incrementally applying inserts, updates, and deletes to a target table.**
>
> **13. c** · §3 · C3-Q5 — **Join the streaming table with the static table in a declarative transformation and let the pipeline manage incremental updates.** (Stream-snapshot join — don't convert the dim to a stream.)
>
> **14. b** · §4 · C2-Q17 — **Makes the workflow adaptable and responsive to actual results.**
>
> **15. b** · §2 · C1-Q18 — **Schema evolution** ✅
>
> **16. a** · §4 · C2-Q1 — **The dashboard must be published and connected to a SQL warehouse.**
>
> **17. d** · §5 · C4-Q16 — **The code can be version-controlled, parameterized, and run by CI/CD to recreate identical jobs across environments.**
>
> **18. a** · §5 · EX-Q5 — **Answer: D** — Use **DABs (Asset/Automation Bundles)** to define resources + code, version in Git, promote across environments via automated CI/CD.
> 
> **Answer key:** 1-B · 2-B · 3-A · 4-C · 5-D
>
> **19. c** · §2 · C1-Q8 — **Connecting to the source database** ✅ ·
>
> **20. b** · §3 · C3-Q10 — **Only new files ingested, downstream STs updated incrementally, and the MV incrementally updated when possible.**
>
> **21. a** · §7 · C5-Q18 — **`EXTERNAL USE SCHEMA`, `USE CATALOG`, `USE SCHEMA`, and `MODIFY`.** `SELECT` only can't write; `ALL PRIVILEGES` is too broad.
>
> **22. d** · §2 · C1-Q10 — **Batch** ✅
>
> **23. d** · §6 · C5-Q19 — **Uses AI-driven analysis of query history and statistics to automatically tune data layouts.**
>
> **24. a** · §3 · C1-Q14 — **Raw data ingestion** ✅
>
> **25. d** · §2 · C1-Q15 — **It provides scalable and simplified ingestion from various data sources** ✅
>
> **26. b** · §1 · C3-Q16 — **Batch notebook ETL often fully reprocesses data each run (higher compute cost); SDP handles incremental processing automatically.**
>
> **27. d** · §1 · C2-Q2 — **Connect, Spark Declarative Pipelines, and Jobs.**
>
> **28. c** · §2 · C3-Q7 — **Auto Loader combined with checkpoints to track ingestion progress.**
>
> **29. c** · §4 · C2-Q5 — **Task orchestration logic, including conditional and iterative tasks.**
>
> **30. c** · §2 · C1-Q19 — **Standard connectors for data already in cloud storage, Managed connectors for external systems** ✅
>
> **31. c** · §2 · C1-Q7 — **CREATE STREAMING TABLE SQL** ✅
>
> **32. a** · §4 · C2-Q7 — **The query file must be saved in the workspace.**
>
> **33. a** · §6 · C5-Q8 — **Group similar data together so the engine can skip irrelevant files.** Not compression, not schema validation.
>
> **34. b** · §2 · C3-Q9 — ```sql
> CREATE OR REFRESH STREAMING TABLE events_bronze
> AS SELECT * FROM STREAM read_files('/Volumes/logs/events', format => 'json');
> ```
> ⚠️ Distractors: missing `STREAM` before `read_files`, `CREATE OR REFRESH TABLE` (no `STREAMING`), or a `SCHEDULE` clause.
>
> **35. c** · §5 · C4-Q8 — **Parameterize the pipeline with configuration variables (target environment, raw data path) injected at deployment time; keep the transformation logic identical.**
>
> **36. a** · §3 · C4-Q9 — **Define expectations inside the declarative pipeline** — evaluated inline as each table is built and visible in the pipeline UI.
>
> **37. c** · §4 · C2-Q16 — **Run if all dependencies succeed.**
>
> **38. d** · §6 · EX-Q1 — **Answer: B** — Confirm AQE **skew join handling** is active to auto-split the oversized partition at runtime. *(Classic data-skew signature: one giant task.)*
>
> **39. d** · §3 · C3-Q20 — ```sql
> CREATE OR REFRESH MATERIALIZED VIEW customer_order_summary AS
> SELECT customer_id, COUNT(order_id) AS order_count
> FROM orders_silver
> GROUP BY customer_id;
> ```
> ⚠️ Not `CREATE VIEW` (stores nothing), not `INSERT INTO` (no engine-managed refresh), not `CREATE STREAMING TABLE` (STs append new rows; aggregates whose values change belong in an MV).
>
> **40. b** · §6 · C5-Q11 — **`DESCRIBE DETAIL orders_delta_with_lc`.**
>
> **41. a** · §5 · C4-Q17 — **Authenticates Databricks to perform Git operations (clone, push, pull) on GitHub on your behalf.**
>
> **42. c** · §5 · C4-Q11 — **The same pipeline code deploys to every environment by changing only configuration values.**
>
> **43. d** · §7 · C5-Q6 — **Managed: Databricks controls both metadata and data files. External: only the metadata.**
>
> **44. d** · §2 · C1-Q11 — **Delta table** ✅
>
> **45. a** · §3 · C4-Q5 — **Enforce data quality rules on pipeline tables; results are captured in the pipeline event log.**
