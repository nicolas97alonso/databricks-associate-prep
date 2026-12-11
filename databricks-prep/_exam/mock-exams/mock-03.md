---
tags: [databricks, mock-exam]
---

# Mock exam 03 — Ramesh practice exam 1

55 questions · 90 minutes. Kept as published. Write your answers down, then check the key at the bottom.

**1.**

A data engineering team is building a Lakeflow Job to process Formula 1 race result files uploaded to a Unity Catalog Volume.

New race result files are uploaded after a race completes during race weekends. Some weekends contain races, while other weekends do not. Occasionally, sprint race and main race result files may arrive multiple times during the same weekend.

The engineering team wants:

- the job to start when new files arrive
- avoid unnecessary job runs when no new files are available
- minimize unnecessary compute usage

Which approach best meets these requirements?

- a) Configure the Lakeflow Job using a file arrival trigger on the Unity Catalog Volume.
- b) Configure the Lakeflow Job using a scheduled weekly trigger and check at the beginning of every notebook whether new files exist before processing.
- c) Configure the Lakeflow Job using a scheduled weekly trigger and a dedicated task that checks whether new files exist before continuing the job.
- d) Configure the Lakeflow Job to run on demand only through manual execution after each race weekend.

**2.**

A data engineering team is implementing a CI/CD pipeline for deploying Declarative Automation Bundles.

Before deploying changes to production, the engineering team wants the CI/CD workflow to verify the bundle configuration and fail the deployment process if configuration issues are detected.

Which Databricks CLI command best meets these requirements?

- a) databricks bundle run
- b) databricks bundle verify
- c) databricks bundle validate
- d) databricks bundle deploy

**3.**

A data engineering team manages a Unity Catalog table named finance.gold.customers.

Analysts query the table directly using the three-level namespace:

```sql
SELECT customer_id, customer_name, ssn
FROM finance.gold.customers;
```

The team wants users in the finance department to see the real SSN values, while users outside the finance department should see masked values automatically when querying the same table.

Which Unity Catalog feature best meets this requirement?

- a) Row filters
- b) Column masks
- c) Adaptive Query Execution
- d) Dynamic views

**4.**

A data engineer adds new environment variables to a Databricks cluster using init scripts to support connectivity to an external storage system.

After saving the changes and running a notebook, the new environment variables are not available.

What should the engineer do to ensure the updated environment variables are applied?

- a) Create a new notebook session.
- b) Detach and reattach the notebook to the cluster.
- c) Re-run all notebook cells from the beginning
- d) Restart the cluster

**5.**

A manufacturing company ingests IoT telemetry events into a Bronze table using PySpark.

Due to intermittent network retries, some telemetry events are written multiple times into the Bronze layer.

Each record contains:

- machine_id
- event_timestamp
- temperature

The engineering team identifies that a telemetry event should be considered unique based on the combination of:

- machine_id
- event_timestamp

Which transformation best removes duplicate telemetry events before writing to the Silver table?

- a)

  ```sql
  silver_df = bronze_df.distinct(
      ["machine_id", "event_timestamp"]
  )
  ```

- b) silver_df = bronze_df.dropDuplicates() 
- c)

  ```sql
  silver_df = bronze_df.dropDuplicates(
      ["machine_id", "event_timestamp"]
  )
  ```

- d)

  ```sql
  silver_df = bronze_df.drop(
      "machine_id",
      "event_timestamp"
  )
  ```


**6.**

A data engineering team wants to reduce the manual operational effort required to maintain performant Unity Catalog managed Delta tables.

The engineering team wants optimization operations such as:

- file compaction
- statistics collection
- cleanup of unused data files

to run automatically.

Which Databricks feature best meets these requirements?

- a) Adaptive Query Execution
- b) Predictive Optimization
- c) OPTIMIZE
- d) Liquid Clustering

**7.**

A data engineering team is investigating a slow Spark workload in Databricks.

While reviewing the Spark UI, the engineering team notices that:

- one task in a stage is taking significantly longer than all other tasks
- most executors finish quickly while one executor continues processing for an extended period
- shuffle read sizes are highly uneven across tasks

Which issue is the most likely cause of this behavior?

- a) Disk spilling caused by insufficient executor memory.
- b) Excessive cluster startup time delaying task scheduling.
- c) Data skew causing uneven partition distribution across executors.
- d) Predictive optimization creating too many small files during execution.

**8.**

A data engineering team is combining historical sales data with newly arrived sales data using PySpark before writing the results into a Silver table.

Both the historical and current sales DataFrames contain the same columns, but the column order is not consistent between the datasets.

Historical DataFrame columns:

- ["customer_id", "product_id", "quantity"]

Current DataFrame columns:

- ["product_id", "quantity", "customer_id"]

Once combined, the engineering team notices that some values are appearing under incorrect columns in the Silver table.

Which approach best resolves this issue?

- a) combined_df = historical_df.unionByName(current_df)
- b) combined_df = historical_df.unionByColumn(current_df)
- c) combined_df = historical_df.union(current_df)
- d) combined_df = historical_df.unionAll(current_df)

**9.**

A data engineering team is building a Lakeflow Job with the following tasks:

- ingest_customers
- ingest_orders
- build_silver_customers
- build_silver_orders
- build_gold_sales

The engineering team wants:

- ingest_customers and ingest_orders to run in parallel
- each Silver task to begin only after its corresponding ingestion task completes successfully
- build_gold_sales to execute only after both Silver tasks complete successfully

Which approach best meets these requirements?

Configure all tasks sequentially in the following order:

- a) ingest_customers → ingest_orders → build_silver_customers → build_silver_orders → build_gold_sales
- b) Configure build_silver_customers to depend on ingest_customers, configure build_silver_orders to depend on ingest_orders, and configure build_gold_sales to depend on both Silver tasks.
- c) Configure both Silver tasks to depend on both ingestion tasks, then configure build_gold_sales to depend on both Silver tasks.
- d) Create a master notebook that runs the ingestion and transformation notebooks sequentially using %run commands, then run the master notebook using a lakeflow job.

**10.**

A security-conscious enterprise is evaluating Databricks and wants to ensure that all customer data, including file reads/writes and notebook execution, remains within their own cloud environment. However, they are okay with Databricks managing the platform services like the web UI and job scheduler.

Which aspect of the Databricks architecture makes this setup possible?

- a) The control plane is hosted by Databricks, while the data plane runs in the customer’s cloud account.
- b) Databricks SQL provides serverless access to files across multiple regions.
- c) Unity Catalog separates secure and insecure clusters using data tags.
- d) Jobs run on ephemeral clusters with encrypted secrets stored in the control plane.

**11.**

A data engineering team currently runs nightly ETL pipelines on shared all-purpose compute used by analysts and engineers throughout the day.

Over time, the team has observed:

- resource contention with interactive notebook users
- increased compute costs from idle resources
- the ETL pipelines requiring specific runtime version and library setup for each scheduled run

Which approach would best address these issues around running ETL pipelines?

- a) Increase the size of the all-purpose compute
- b) Use serverless compute for all workloads
- c) Run the ETL pipelines on single-node compute
- d) Use job compute for the scheduled ETL pipelines

**12.**

A data engineering team is building a Lakeflow Job with the following workflow:

```sql
execute an existing Lakeflow Spark Declarative Pipelines (SDP) pipeline that builds Bronze and Silver tables
execute a notebook that performs a post-processing step after the pipeline completes
```

The engineering team wants to use the most appropriate Lakeflow Job task types for each workload.

Which approach best meets these requirements?

- a) Use a notebook task for the SDP pipeline and a notebook task for the post-processing notebook.
- b) Use a SQL task for the SDP pipeline and a notebook task for the post-processing notebook.
- c) Use a pipeline task for the SDP pipeline and a notebook task for the post-processing notebook.
- d) Use a Run Job task for the SDP pipeline and a notebook task for the post-processing notebook.

**13.**

A data engineer is working with a column containing raw JSON strings and wants to infer the schema from one of the JSON records before parsing the data.

Which Spark SQL function should the engineer use?

- a) json_schema_extract()
- b) schema_of_json()
- c) infer_json_schema()
- d) get_json_schema()

**14.**

A Lakeflow Job consists of five sequential tasks. The final task generates a critical audit log required for compliance reporting.

The data engineer wants to receive a Slack notification only if the final audit log task fails, without receiving notifications for failures in earlier tasks.

Which configuration best meets this requirement?

- a) Configure a job-level notification that triggers on task failures and sends alerts to Slack.
- b) Configure Slack notifications for all tasks and filter unwanted alerts inside Slack.
- c) Configure a task-level notification on the audit log task to trigger a Slack alert only if that task fails.
- d) Use cluster-level logging and external monitoring tools to notify Slack when the audit log task fails.

**15.**

A global retail company needs to continuously ingest changes from a SQL Server operational database into Unity Catalog governed Delta tables in Databricks.

The ingestion solution must:

- capture inserts, updates, and deletes incrementally
- avoid repeatedly reloading unchanged data
- minimize custom ingestion code
- support reliable enterprise ingestion at scale

Which approach best meets these requirements?

- a) Use Auto Loader with JDBC ingestion from the database
- b) Use nightly JDBC ingestion jobs
- c) Use COPY INTO with scheduled database exports
- d) Use Lakeflow Connect database connector

**16.**

A data engineering team runs several workloads in Databricks with usage patterns that change throughout the day. Some workloads need compute resources quickly during peak periods, but there are also long idle periods when no processing is running.

The team wants to reduce operational overhead by avoiding manual cluster sizing, startup management, and idle compute management.

Which compute option is most appropriate?

- a) Job compute
- b) Serverless compute
- c) All-purpose compute
- d) Single-node compute

**17.**

A company wants to ingest ServiceNow data into Unity Catalog governed Delta tables with:

- minimal custom coding
- managed ingestion infrastructure
- centralized governance
- reliable scheduling support

Which ingestion approach best meets these requirements?

- a) Use Lakeflow Connect managed SaaS connectors
- b) Use COPY INTO from the SaaS application
- c) Use Auto Loader for SaaS ingestion
- d) Use REST API based ingestion

**18.**

A data engineering team is building a Gold analytics dataset using Lakeflow Spark Declarative Pipelines.

The analytics team requires:

- precomputed revenue aggregations by product category
- improved dashboard query performance
- automatic refreshes when upstream Silver tables change
- integration with Unity Catalog governance

Which dataset type best meets these requirements?

- a) Global temporary view
- b) Materialized view
- c) View
- d) Streaming table

**19.**

A global company uses multiple Databricks workspaces across different business units.

The company currently manages data access separately within each workspace, resulting in:

- inconsistent governance policies
- duplicated permission management
- limited visibility into data lineage across teams

Leadership wants a centralized governance solution while continuing to store data in cloud object storage.

Which Databricks component best addresses these requirements?

- a) Hive metastore
- b) Unity Catalog
- c) Delta Live Tables
- d) Delta Lake

**20.**

A marketing agency wants to share campaign performance data stored in Databricks with a partner that uses Tableau for analytics but does not have a Databricks workspace.

The partner requires direct access to the shared data from Tableau.

Which type of Delta Sharing should the agency use?

- a) Databricks-to-Databricks protocol
- b) Lakehouse Federation
- c) Unity Catalog external locations
- d) Open Sharing protocol

**21.**

A retail company receives CSV sales files daily in an ADLS container. The engineering team wants to:

- incrementally ingest only new files
- avoid reprocessing previously loaded files
- load the data into Unity Catalog governed Delta tables
- use a SQL-based ingestion approach

Which solution best meets these requirements?

- a) Use COPY INTO
- b) Use an external table
- c) Use CREATE TABLE AS SELECT
- d) Use INSERT INTO with overwrite mode

**22.**

A retail company is building a Silver sales dataset using PySpark.

The sales DataFrame contains:

- all sales transactions
- a small lookup DataFrame containing product category mappings

The engineering team notices that the join operation is causing excessive shuffle activity and increasing execution time.

The lookup DataFrame contains only a few hundred rows and can fit easily in memory.

Which join strategy would best improve the performance of this workload?

- a) Cross join
- b) Left Join
- c) Self join
- d) Broadcast join

**23.**

A data engineering team stores raw telemetry data in cloud object storage outside the managed storage location of Unity Catalog.

The engineering team wants to create a Unity Catalog table that:

- references the existing data files in cloud storage
- allows the data files to remain accessible even if the table is dropped
- enables multiple external systems to continue using the same storage location

Which approach best meets these requirements?

- a) Create an external table
- b) Create a temporary view referencing the cloud storage path.
- c) Create a managed Delta table and periodically export the files to external storage.
- d) Create a managed table

**24.**

A data engineering team creates the following objects in Unity Catalog:

- Catalog: finance
- Schema: reporting
- Table: monthly_revenue

A data analyst is granted the following privilege:

```sql
GRANT SELECT
ON SCHEMA finance.reporting
TO analysts;
```

The analyst attempts to query the finance.reporting.monthly_revenue table but receives an access error.

Which additional privilege is required for the analyst to successfully query the table?

- a) MODIFY on the monthly_revenue table
- b) USE CATALOG on the finance catalog
- c) SELECT on the monthly_revenue table
- d) MANAGE on the finance catalog

**25.**

A company receives thousands of JSON files every hour in cloud object storage, and the source folder is expected to grow to millions of files over time.

The ingestion pipeline must:

- detect newly arrived files incrementally
- avoid manual tracking of processed files
- scale efficiently as file volume grows
- land data into Unity Catalog governed Delta tables

Which ingestion approach is most appropriate?

- a) COPY INTO
- b) Use external tables
- c) Auto Loader
- d) JDBC ingestion

**26.**

A financial services company continuously ingests transactions into a Delta table from multiple concurrent pipelines.

The engineering team wants to ensure:

- failed writes never leave partially updated data
- concurrent readers always see consistent results
- committed changes remain durable after failures

Which Delta Lake capability directly provides these guarantees?

- a) Liquid Clustering
- b) ACID transactions
- c) Delta Caching
- d) Predictive Optimization

**27.**

A data engineering team is developing a new Lakeflow Spark Declarative Pipelines enhancement inside a Databricks Git Folder connected to a shared Git repository.

The engineer responsible for the enhancement wants to:

- experiment with pipeline changes safely
- avoid exposing unfinished code to the rest of the team
- continue collaborating through the shared repository without exposing unfinished changes

Which approach best meets these requirements?

- a) Continue developing directly on the shared main branch and commit changes incrementally.
- b) Create a second copy of the project inside the workspace and manually merge notebook changes later.
- c) Disconnect the Databricks Git Folder from the remote repository while developing the enhancement.
- d) Create and switch to a feature branch inside the Databricks Git Folder before continuing development.

**28.**

A data engineering team is investigating a slow Spark workload in Databricks.

While reviewing the Spark UI, the engineering team notices:

- high spill-to-disk metrics across multiple tasks
- heavy disk I/O during shuffle operations
- significantly slower stage execution compared to previous runs

Which issue is the most likely cause of this behavior?

- a) Excessive shuffle partition creation causing Spark to spend more time coordinating shuffle tasks.
- b) Liquid Clustering reorganizing Delta files during query execution.
- c) Data skew causing uneven partition distribution across executors.
- d) Disk spilling caused by insufficient executor memory during shuffle-heavy processing.

**29.**

A data engineering team is building a Lakeflow Job with the following tasks:

- ingest_bronze_data
- validate_silver_data
- build_gold_reports
- send_failure_notification

The engineering team wants:

- build_gold_reports to execute if the validation task succeeds
- send_failure_notification to execute if the validation task fails

Which approach best meets these requirements?

- a) Configure a Case when task after validate_silver_data to control downstream branching.
- b) Configure sequential notebook tasks and use notebook-level if statements to control downstream branching.
- c) Configure a Switch task after validate_silver_data to control downstream branching.
- d) Configure an If/else task after validate_silver_data to control downstream branching.

**30.**

A data engineer is building a Spark Structured Streaming pipeline to process IoT sensor data.

The engineering team wants the pipeline to:

- process new data every 60 seconds
- use a micro-batch processing model
- continue running continuously as new data arrives

Which trigger option should the data engineer use for the trigger configuration?

- a) Trigger.AvailableNow()
- b) Trigger.Continuous("60 seconds")
- c) Trigger.ProcessingTime("1 minute")
- d) Trigger.Once()

**31.**

A healthcare organization has already created the following column masking function:

```sql
CREATE FUNCTION diagnosis_mask(diagnosis STRING)
RETURN CASE
         WHEN is_account_group_member('medical_staff')
           THEN diagnosis
         ELSE 'REDACTED'
       END;
```

The data engineer now wants to apply this mask to the diagnosis column in the patients table.

Which statement should the engineer use?

- a)

  ```sql
  ALTER TABLE patients
  ALTER COLUMN diagnosis
  SET DEFAULT diagnosis_mask;
  ```

- b)

  ```sql
  ALTER TABLE patients
  SET MASK diagnosis_mask ON (diagnosis);
  ```

- c)

  ```sql
  ALTER TABLE patients
  ALTER COLUMN diagnosis
  SET MASK diagnosis_mask;
  ```

- d)

  ```sql
  ALTER TABLE patients
  MODIFY COLUMN diagnosis
  SET MASK diagnosis_mask;
  ```


**32.**

A data engineering team is building an Auto Loader pipeline to ingest continuously arriving JSON files from cloud object storage into a Bronze Delta table.

The team wants the pipeline to:

- read JSON files incrementally as they arrive
- use Auto Loader rather than a standard file source
- track schema information in a dedicated schema location

Which code snippet best meets these requirements?

- a)

  ```python
  df = (
      spark.readStream
          .format("json")
          .option("cloudFiles.schemaLocation", "/Volumes/formula1/checkpoints/orders_schema")
          .load("/Volumes/formula1/landing/orders")
  )
  ```

- b)

  ```python
  df = (
      spark.readStream
          .format("cloudFiles")
          .option("format", "json")
          .option("schemaLocation", "/Volumes/formula1/checkpoints/orders_schema")
          .load("/Volumes/formula1/landing/orders")
  )
  ```

- c)

  ```python
  df = (
      spark.readStream
          .format("cloudFiles")
          .option("cloudFiles.format", "json")
          .option("cloudFiles.schemaLocation", "/Volumes/formula1/checkpoints/orders_schema")
          .load("/Volumes/formula1/landing/orders")
  )
  ```

- d)

  ```python
  df = (
      spark.read
          .format("cloudFiles")
          .option("cloudFiles.format", "json")
          .option("cloudFiles.schemaLocation", "/Volumes/formula1/checkpoints/orders_schema")
          .load("/Volumes/formula1/landing/orders")
  )
  ```


**33.**

A retail company maintains a customer dimension table using Lakeflow Spark Declarative Pipelines.

Customer records can change over time, including:

- address updates
- membership tier changes
- phone number updates

The analytics team needs to:

- automatically process CDC updates from the source system
- preserve historical versions of customer records
- track which customer version was active at a given point in time

Which SQL definition best supports these requirements?

- a)

  ```sql
  CREATE OR REFRESH STREAMING TABLE dim_customers;
   
  CREATE FLOW customer_flow AS
  AUTO CDC INTO dim_customers
  FROM stream(customers_bronze_cdc)
  KEYS (customer_id)
  SEQUENCE BY operation_timestamp
  STORED AS SCD TYPE 2;
  ```

- b)

  ```sql
  CREATE OR REFRESH MATERIALIZED VIEW dim_customers AS
  SELECT * FROM customers_bronze_cdc;
  ```

- c)

  ```sql
  CREATE OR REFRESH STREAMING TABLE dim_customers;
   
  CREATE FLOW customer_flow AS
  AUTO CDC INTO dim_customers
  FROM stream(customers_bronze_cdc)
  KEYS (customer_id)
  SEQUENCE BY operation_timestamp
  STORED AS SCD TYPE 1;
  ```

- d)

  ```sql
  CREATE OR REFRESH STREAMING TABLE dim_customers AS
  SELECT DISTINCT * FROM customers_bronze_cdc;
  ```


**34.**

A data engineering team is building a Silver customer table from a Bronze dataset using PySpark.

The Bronze table contains a signup_date column stored as a string in the format yyyy-MM-dd.

The analytics team requires this column to be stored as a DATE type in the Silver table for downstream reporting and filtering.

Which transformation best meets this requirement?

- a)

  ```sql
  silver_df = bronze_df.withColumn(
      "signup_date",
      col("signup_date").format("yyyy-MM-dd")
  )
  ```

- b)

  ```sql
  silver_df = bronze_df.withColumn(
      "signup_date",
      col("signup_date").cast("timestamp")
  )
  ```

- c)

  ```sql
  silver_df = bronze_df.withColumnRenamed(
      "signup_date",
      to_date(col("signup_date"), "yyyy-MM-dd")
  )
  ```

- d)

  ```sql
  silver_df = bronze_df.withColumn(
      "signup_date",
      to_date(col("signup_date"), "yyyy-MM-dd")
  )
  ```


**35.**

A data engineering team is building a Lakeflow Job that loads daily supplier inventory files into a Bronze table.

The ingestion task occasionally fails because the supplier’s cloud storage service temporarily throttles requests during peak hours. In most cases, rerunning the task a few minutes later succeeds successfully.

The engineering team wants the job to automatically recover from these temporary failures without requiring manual reruns of the job.

Which approach best meets these requirements?

- a) Increase the auto-scaling limits for the job cluster.
- b) Convert the ingestion process into a continuously running Lakeflow Spark Declarative Pipelines pipeline.
- c) Create a master notebook that reruns failed notebooks sequentially using %run commands.
- d) Configure retries and retry intervals on the ingestion task.

**36.**

A data engineering team creates a Unity Catalog table using the following SQL statement:

```sql
CREATE TABLE finance.gold.monthly_sales
AS
SELECT * FROM finance.silver.sales;
```


Later, the team runs:

```sql
DROP TABLE finance.gold.monthly_sales;
```

Which statement correctly describes what happens to the underlying data files?

- a) The underlying data files are immediately and permanently deleted from cloud storage when the table is dropped.
- b) The table metadata is removed, and the underlying data files are marked for deletion during managed maintenance operations after the recovery retention period.
- c) Only the table metadata is removed, while the underlying data files remain permanently in cloud storage.
- d) The table is automatically converted into an external table before the underlying data files are removed.

**37.**

A manufacturing company ingests IoT machine telemetry data into a Bronze table using PySpark.

Each record contains:

- a machine_id
- an event_timestamp
- an array column named sensor_readings

For example:

```sql
{
  "machine_id": "M101",
  "event_timestamp": "2026-05-10T10:15:00",
  "sensor_readings": [12.5, 13.1, 11.8]
}
```

The analytics team requires one row per sensor reading for downstream aggregation of sensor metrics

Which transformation best meets these requirements?

- a)

  ```sql
  silver_df = bronze_df.select(
      "machine_id",
      "event_timestamp",
      col_to_rows(col("sensor_readings")).alias("sensor_reading")
  )
  ```

- b)

  ```sql
  silver_df = bronze_df.select(
      "machine_id",
      "event_timestamp",
      split(col("sensor_readings"), ",").alias("sensor_reading")
  )
  ```

- c)

  ```sql
  silver_df = bronze_df.select(
      "machine_id",
      "event_timestamp",
      explode(col("sensor_readings")).alias("sensor_reading")
  )
  ```

- d)

  ```sql
  silver_df = bronze_df.select(
      "machine_id",
      "event_timestamp",
      flatten(col("sensor_readings")).alias("sensor_reading")
  )
  ```


**38.**

A data engineering team grants the following privileges to a group named data_analysts:

```sql
GRANT USE CATALOG ON CATALOG finance TO data_analysts;
 
GRANT USE SCHEMA ON SCHEMA finance.reporting TO data_analysts;
 
GRANT SELECT ON TABLE finance.reporting.customer_sales TO data_analysts;
```

Later, the engineering team runs the following command:

```sql
REVOKE SELECT ON TABLE finance.reporting.customer_sales FROM data_analysts;
```

After the revoke operation, members of the data_analysts group can still access the table successfully.

Which situation most likely explains this behavior?

- a) The USE SCHEMA privilege automatically includes SELECT access on all tables in the schema.
- b) The users belong to another group that also has the SELECT privilege on the table.
- c) SELECT privileges cannot be revoked from Delta tables.
- d) REVOKE only removes privileges after the cluster is restarted.

**39.**

A company uses Lakeflow Spark Declarative Pipelines to process IoT sensor data from manufacturing equipment.

New data arrives in cloud storage approximately every 3 to 4 hours. The engineering team needs to process this data reliably but does not require near real time insights. They also want to minimize compute costs by avoiding unnecessary compute usage between pipeline runs.

Which pipeline mode best suits this use case?

- a) Interactive pipeline mode
- b) Triggered pipeline mode
- c) Streaming Auto Loader mode
- d) Continuous pipeline mode

**40.**

A data engineer wants to create a SQL user-defined function (UDF) in Databricks that:

- accepts a first name and last name
- capitalizes each value
- returns the formatted full name

Which statement correctly creates this function?

- a)

  ```sql
  CREATE OR REPLACE FUNCTION format_name(fname STRING, lname STRING)
  RETURNS STRING
  RETURN INITCAP(fname) || ' ' || INITCAP(lname);
  ```

- b)

  ```sql
  CREATE FUNCTION format_name(fname STRING, lname STRING)
  RETURNS STRING
  AS 'SELECT UPPER(fname) || " " || UPPER(lname)';
  ```

- c)

  ```sql
  CREATE OR REPLACE FUNCTION format_name(fname, lname)
  RETURN INITCAP(fname) || ' ' || INITCAP(lname);
  ```

- d)

  ```sql
  CREATE FUNCTION format_name(fname STRING, lname STRING)
  RETURNS STRING
  USING 'INITCAP(fname) || INITCAP(lname)';
  ```


**41.**

A healthcare organization ingests semi-structured JSON records using Auto Loader.

Over time:

- new fields are added to incoming records
- some existing fields occasionally stop appearing in incoming records
- nested structures occasionally change
- ingestion pipelines should continue processing without frequent manual schema updates

Which Auto Loader capability best supports these requirements?

- a) Schema drift
- b) Schema evolution
- c) Schema inference
- d) mergeSchema

**42.**

A data engineering team is building a Silver customer table using Lakeflow Spark Declarative Pipelines.

The Bronze customer table contains some records where customer_id is NULL. These records should be treated as data quality issues and dropped from the Silver table, while still being tracked by the pipeline’s data quality metrics.

Which code snippet best meets this requirement?

- a)

  ```python
  @dp.table
  @dp.expect_or_drop("valid_customer_id", "customer_id IS NULL")
  def silver_customers():
      return spark.read.table("formula1.bronze.customers")
  ```

- b)

  ```python
  @dp.table
  @dp.expect_or_fail("valid_customer_id", "customer_id IS NOT NULL")
  def silver_customers():
      return spark.read.table("formula1.bronze.customers")
  ```

- c)

  ```python
  @dp.table
  @dp.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
  def silver_customers():
      return spark.read.table("formula1.bronze.customers")
  ```

- d)

  ```python
  @dp.table
  @dp.expect("valid_customer_id", "customer_id IS NOT NULL")
  def silver_customers():
      return spark.read.table("formula1.bronze.customers")
  ```


**43.**

A data engineering team is building a Silver events table from a Bronze events table using Lakeflow Spark Declarative Pipelines.

New event records continuously arrive in the Bronze table throughout the day. The team wants the Silver table to:

- process newly arriving records incrementally
- remain queryable by downstream analytics teams
- be managed by Lakeflow Spark Declarative Pipelines
- integrate with Unity Catalog governance

Which type of table best meets these requirements?

- a) External table
- b) Managed table
- c) Materialized view
- d) Streaming table

**44.**

A retail company ingests daily product and pricing files into a Bronze layer Delta table using cloud object storage as the landing zone. The ingestion process is fully automated and runs several times throughout the day as new files arrive from multiple regional systems.

During a recent auditing investigation, the data engineering team was asked to identify from the Bronze table:

- which source file produced specific records
- when individual records were ingested
- which regional system produced specific records

The team wants to improve ingestion traceability and support future operational investigations without redesigning the overall ingestion architecture.

Which implementation best supports these requirements?

- a) Create a separate Bronze lookup table containing file path, ingestion timestamp, and region information during ingestion
- b) Enable Lakeflow Jobs to capture file path, ingestion timestamp, and region information
- c) Capture source metadata columns such as file path, ingestion timestamp, and region during Bronze table ingestion
- d) Enable Delta table history tracking on the Bronze table to capture file path, ingestion timestamp, and region information

**45.**

A data engineering team is configuring a production Lakeflow Job that loads data into Unity Catalog tables every hour.

Initially, the engineering team configured the job to run using a personal user account belonging to one of the engineers.

During a security review, the team identifies the following concerns:

- pipelines may fail if the employee leaves the company
- password changes could interrupt scheduled workloads
- audit tracking for automated workloads should be separated from individual users

Which approach best addresses these concerns?

- a) Use a personal access token generated from an engineer’s user account.
- b) Use a shared personal user account for all production Lakeflow Jobs.
- c) Store engineer credentials securely in Azure Key Vault and use them for the job.
- d) Use a service principal for the Lakeflow Job.

**46.**

A company wants to store data in cloud object storage while still supporting:

- transactional reliability
- schema enforcement
- support for both batch and streaming workloads
- the ability to access historical versions of data

Which technology provides these capabilities?

- a) Delta Lake
- b) Delta Live Tables
- c) Unity Catalog
- d) Parquet

**47.**

A Delta table receives frequent micro-batch writes from a streaming pipeline.

Over time, the table accumulates a large number of very small Parquet files, and query performance begins to degrade due to excessive file scanning overhead.

Which command should the data engineer use to improve query performance by compacting small files into larger ones?

- a) MERGE INTO
- b) OPTIMIZE
- c) VACUUM
- d) ANALYZE TABLE

**48.**

A data engineering team notices that a Lakeflow Job that previously completed in 18 minutes is now consistently taking more than 40 minutes to finish.

The engineering team wants to identify when the performance degradation started by comparing recent executions against historical job runs.

Which approach best meets this requirement?

- a) Use the Lakeflow Jobs Runs tab to compare current and historical job execution metrics.
- b) Export the Lakeflow Job as a DBC file and compare it with previous exports.
- c) Use the event history of the job compute to compare cluster performance over time.
- d) Use the Spark UI to compare the performance of the Lakeflow Job.

**49.**

A data engineer modifies several notebooks inside a Databricks Git Folder connected to a shared Git repository.

The engineer can see all changes inside the Databricks workspace, but other team members cannot see the updates in the remote repository.

Which action most likely has not yet been completed?

- a) The engineer has not yet pulled the latest changes from the remote repository.
- b) The engineer has not yet switched to the main branch.
- c) The engineer has not yet committed and pushed the changes to the remote repository.
- d) The engineer has not yet created a pull request for the changes.

**50.**

A data engineering team uses the same Declarative Automation Bundle to deploy a Lakeflow Job across development, test, and production environments.

The engineering team wants:

- the same codebase to be reused across all environments
- different catalog names to be used in each environment
- different cluster sizes to be used in production compared to development

Which approach best meets these requirements?

- a) Store environment-specific values directly inside notebooks and update them before deployment.
- b) Use bundle variables and target-specific overrides for environment-specific configuration values.
- c) Create separate Git repositories for development, test, and production deployments.
- d) Create separate copies of the bundle configuration for each environment and maintain them independently.

**51.**

A data engineering team is monitoring a Lakeflow Job that contains multiple dependent tasks.

The engineering team notices that the job is still running and only some of the output tables are refreshed.

The team wants to identify whether an upstream task failure or delay is blocking downstream execution.

Which approach best meets this requirement?

- a) Use the Lakeflow Jobs Runs tab to compare historical task execution durations across previous job runs.
- b) Use the Lakeflow Jobs DAG view to inspect task dependencies and identify upstream blockers affecting downstream tasks.
- c) Use the cluster metrics dashboard to determine whether cluster resource utilization is delaying table refreshes.
- d) Use the Spark UI to identify which Spark stages are preventing downstream Lakeflow Job tasks from starting.

**52.**

A data engineering team manages multiple Lakeflow Jobs and Lakeflow Spark Declarative Pipelines across development, test, and production environments.

The engineering team wants to:

- standardize deployments across environments
- avoid manually recreating jobs and pipelines in each workspace
- package deployment configurations together with workspace assets
- support CI/CD-based deployment workflows

Which approach best meets these requirements?

- a) Develop Lakeflow Jobs and Lakeflow Spark Declarative Pipelines in a common workspace and execute them from each environment.
- b) Use Databricks Git Folders to synchronize Lakeflow Jobs and SDP pipelines across environments.
- c) Use Declarative Automation Bundles to package and deploy Lakeflow Jobs, Lakeflow Spark Declarative Pipelines, and related workspace assets across environments.
- d) Export DBC files for Lakeflow Jobs and Lakeflow Spark Declarative Pipelines and import them into each environment.

**53.**

A retail company currently maintains separate platforms for BI reporting, real-time analytics, and machine learning workloads, leading to:

- inconsistent business metrics
- duplicated storage costs
- separate governance processes across platforms

Leadership wants to modernize the platform while continuing to store data in cloud object storage.

Which approach best meets these requirements?

- a) Maintain separate analytics and machine learning platforms while synchronizing data between systems using scheduled ETL pipelines
- b) Implement a cloud-based data platform using Parquet tables in object storage with separate processing and governance workflows for different teams
- c) Use a traditional enterprise data warehouse for reporting and a separate streaming platform for real-time analytics
- d) Implement a Lakehouse architecture using Delta Lake tables

**54.**

A healthcare organization stores patient records in a Unity Catalog table named patients.

The compliance team requires that:

- members of the medical_staff group can see the full value of the diagnosis column
- all other users should see the value REDACTED

Which function correctly implements this requirement?

- a)

  ```sql
  CREATE FUNCTION diagnosis_mask(diagnosis STRING)
  RETURN CASE
           WHEN is_account_group_member('medical_staff')
             THEN 'REDACTED'
           ELSE diagnosis
         END;
  ```

- b)

  ```sql
  CREATE FUNCTION diagnosis_mask(diagnosis STRING)
  RETURN CASE
           WHEN is_account_group_member('medical_staff')
             THEN diagnosis
           ELSE 'REDACTED'
         END;
  ```

- c)

  ```sql
  CREATE FUNCTION diagnosis_mask(diagnosis STRING)
  RETURN CASE
           WHEN is_user_group_member() = 'medical_staff'
             THEN 'REDACTED'
           ELSE diagnosis
         END;
  ```

- d)

  ```sql
  CREATE FUNCTION diagnosis_mask(diagnosis STRING)
  RETURN CASE
           WHEN is_user_group_member('medical_staff')
             THEN diagnosis
           ELSE 'REDACTED'
         END;
  ```


**55.**

A business intelligence team frequently leaves SQL warehouses running after dashboard usage ends for the day, resulting in unnecessary compute costs during idle periods.

Which configuration change would most directly help reduce these costs?

- a) Enable Auto Scaling
- b) Enable Auto Termination
- c) Enable Auto Stop
- d) Enable Photon

---

## Answer key

> [!success]- Show answers
> **1. a** · §4
>
> Lakeflow Jobs supports multiple trigger types, including:
>
> - scheduled triggers
> - file arrival triggers
> - table update triggers
>
> File arrival triggers are designed for workloads where data arrives unpredictably rather than on a fixed schedule.
>
> In this scenario:
>
> - race weekends do not occur every weekend
> - files may arrive multiple times during some weekends
> - no files may arrive for extended periods
>
> Using a scheduled trigger would result in unnecessary job executions when no new data exists.
>
> A file arrival trigger allows the Lakeflow Job to start automatically only when new files are detected in the Unity Catalog Volume, improving:
>
> - orchestration efficiency
> - compute utilization
> - operational automation
>
> - **a)** A file arrival trigger starts the Lakeflow Job automatically only when new files arrive in the Unity Catalog Volume, making it the most efficient and event-driven approach for this workload.
> - **b)** This approach works functionally, but the job still runs every week even when no files are available, resulting in unnecessary job executions and compute usage.
> - **c)** Although this approach centralizes the file existence check into a dedicated task, the job still runs on a fixed schedule even when no new files are available.
> - **d)** Manual execution requires operational intervention after every race weekend and does not provide automated orchestration.
>
> **2. c** · §5
>
> The Databricks CLI supports Declarative Automation Bundle workflows through commands such as:
>
> - bundle validate
> - bundle deploy
> - bundle run
>
> A common CI/CD workflow is:
>
> - Verify the bundle configuration
> - Detect configuration issues early
> - Deploy the bundle after validation succeeds
>
> The bundle validate command helps identify issues such as:
>
> - invalid configuration values
> - missing deployment targets
> - incorrect resource definitions
> - environment configuration problems
>
> Using validation before deployment improves:
>
> - deployment reliability
> - CI/CD automation quality
> - operational safety
> - deployment consistency
>
> This approach is commonly used in automated deployment pipelines for Lakeflow Jobs, SDP pipelines, and other Databricks workspace assets.
>
> - **a)** bundle run executes bundle-defined workflows or resources and is not used for configuration verification.
> - **b)** bundle verify is not a valid Databricks CLI command for Declarative Automation Bundles.
> - **c)** bundle validate verifies the Declarative Automation Bundle configuration and identifies configuration issues before deployment begins.
> - **d)** bundle deploy deploys bundle resources but does not perform standalone configuration verification before deployment.
>
> **3. b** · §7
>
> Column masks in Unity Catalog allow engineering teams to centrally protect sensitive columns such as:
>
> - Social Security Numbers
> - salary information
> - credit card numbers
> - personally identifiable information (PII)
>
> In this scenario:
>
> - users query the table directly using the three-level namespace
> - the engineering team wants masking to occur automatically at query time
> - different users should see different values for the same column
>
> Column masks are designed specifically for this type of centralized column-level security enforcement.
>
> Unlike dynamic views, column masks allow governance policies to be enforced directly on the table itself without requiring users to query a separate view.
>
> - **a)** Row filters restrict which rows users can access, but they do not mask individual column values within returned rows.
> - **b)** Column masks allow Unity Catalog to automatically mask sensitive column values based on user or group context whenever users query the table directly.
> - **c)** Adaptive Query Execution is a Spark query optimization feature and is unrelated to data governance or column-level security.
> - **d)** Dynamic views can implement masking logic, but users would need to query the view instead of directly querying the underlying table.
>
> **4. d** · §1
>
> In Databricks, changes to cluster-level configuration such as:
>
> - environment variables
> - init scripts
> - installed libraries
>
> are applied during cluster startup. After modifying these settings, the cluster must be restarted so the runtime environment is recreated with the updated configuration.
>
> - **a)** Creating a new notebook session still uses the existing cluster runtime environment, which has not been restarted.
> - **b)** Detaching and reattaching a notebook does not reload the cluster runtime environment or reapply init scripts.
> - **c)** Re-running notebook cells only re-executes code in the current session and does not reload cluster-level environment configuration.
> - **d)** Changes to environment variables and init scripts are applied only during cluster startup, so the cluster must be restarted for the updated configuration to take effect.
>
> **5. c** · §3
>
> The dropDuplicates() function is used in PySpark to remove duplicate rows from a DataFrame.
>
> When specific columns are provided:
>
> dropDuplicates(["machine_id", "event_timestamp"])
>
> PySpark uses the combination of those columns to identify duplicate records.
>
> For example, if the Bronze table contains:
>
> machine_id   | event_timestamp      | temperature
>
> ---------------------------------------------------
>
> M101         | 2026-05-10 10:15:00 | 45.2
>
> M101         | 2026-05-10 10:15:00 | 46.1
>
> PySpark would treat these rows as duplicates because they share the same:
>
> - machine_id
> - event_timestamp
>
> After applying dropDuplicates(["machine_id", "event_timestamp"]), one of the rows would be retained and the other removed.
>
> The specific row retained is not guaranteed unless additional ordering logic is applied before deduplication.
>
> - **a)** distinct() does not accept column arguments in this format and cannot perform composite-key deduplication this way.
> - **b)** dropDuplicates() without specifying columns removes only fully identical rows. Records with different temperature values or metadata could still remain even if they represent the same logical telemetry event.
> - **c)** dropDuplicates(["machine_id", "event_timestamp"]) removes duplicate telemetry events using the composite business key that uniquely identifies each event. 
> - **d)** drop() removes columns from the DataFrame rather than removing duplicate rows.
>
> **6. b** · §6
>
> Predictive Optimization is a Databricks feature that automatically performs maintenance and optimization operations for Unity Catalog managed Delta tables.
>
> Predictive Optimization can automatically run operations such as:
>
> - OPTIMIZE
> - VACUUM
> - ANALYZE
>
> This helps engineering teams:
>
> - reduce manual maintenance effort
> - improve query performance
> - maintain efficient Delta table layouts
> - automate operational optimization tasks
>
> Liquid Clustering is a separate feature that improves clustering flexibility and data organization for Delta tables but does not replace Predictive Optimization maintenance operations.
>
> - **a)** Adaptive Query Execution optimizes Spark query execution dynamically at runtime but does not automate Delta table maintenance operations.
> - **b)** Predictive Optimization automatically performs operations such as OPTIMIZE, VACUUM, and ANALYZE for Unity Catalog managed tables to improve performance and reduce manual maintenance effort.
> - **c)** OPTIMIZE is a manual Delta Lake command used for file compaction and layout optimization rather than an automated background optimization feature.
> - **d)** Liquid Clustering improves clustering flexibility and data layout management but does not automatically perform maintenance operations such as VACUUM and ANALYZE.
>
> **7. c** · §6
>
> Data skew is a common Spark performance bottleneck where data is distributed unevenly across partitions.
>
> Common symptoms visible in the Spark UI include:
>
> - one or a few tasks running much longer than others
> - uneven shuffle read sizes
> - executors finishing at very different times
> - long-running stages despite most tasks completing quickly
>
> Data skew commonly occurs during:
>
> - joins
> - aggregations
> - shuffle-heavy transformations
>
> Skew can lead to:
>
> - poor parallelism
> - long-running stages
> - inefficient resource utilization
> - extended pipeline runtimes
>
> The Spark UI helps engineering teams identify skew-related bottlenecks through stage-level execution metrics and task distribution analysis.
>
> - **a)** Disk spilling usually results in heavy disk I/O and spill metrics across multiple tasks rather than one significantly slower task caused by uneven partition processing.
> - **b)** Cluster startup delays affect overall job startup time rather than causing one task within a Spark stage to run significantly longer than others.
> - **c)** Data skew occurs when partitions contain uneven amounts of data, causing some executors or tasks to process far more data than others.
> - **d)** Predictive optimization focuses on Delta table maintenance and optimization rather than causing uneven Spark stage task execution.
>
> **8. a** · §3
>
> When combining DataFrames in PySpark, standard union operations align columns by position rather than by column name.
>
> If source systems generate datasets with inconsistent column ordering, this can lead to incorrect data being written into downstream Silver tables.
>
> unionByName() is commonly used in ingestion and transformation pipelines to safely combine DataFrames when column ordering may vary between datasets.
>
> - **a)** unionByName() matches columns using column names instead of positional order, preventing incorrect column mapping when schemas contain the same columns in different orders.
> - **b)** unionByColumn() is not a valid PySpark DataFrame method.
> - **c)** union() combines DataFrames using column position rather than column names. If column ordering differs, values can be written into incorrect columns.
> - **d)** unionAll() also combines data positionally and does not resolve column ordering mismatches. In modern Spark, union()  behaves the same as UNION ALL.
>
> **9. b** · §4
>
> Lakeflow Jobs uses a DAG-based task graph to manage workflow orchestration.
>
> A well-designed DAG should:
>
> - maximize parallel execution where possible
> - avoid unnecessary task dependencies
> - clearly define upstream and downstream relationships
>
> In this scenario:
>
> - ingestion tasks can run independently in parallel
> - each Silver task depends only on its corresponding ingestion task
> - the Gold task depends on both Silver tasks because it requires outputs from both pipelines
>
> This dependency structure improves:
>
> - execution efficiency
> - pipeline maintainability
> - observability
> - retry handling
>
> Compared to older notebook orchestration approaches using %run, Lakeflow Jobs provides native dependency management, task-level monitoring, retries, and scalable orchestration capabilities.
>
> - **a)** This approach forces all tasks to run sequentially, reducing parallelism and increasing overall pipeline execution time.
> - **b)** This configuration creates the most efficient DAG by allowing ingestion tasks to run in parallel while ensuring each downstream task waits only for the required upstream dependency.
> - **c)** This configuration works functionally, but it introduces unnecessary waiting because each Silver task waits for both ingestion tasks instead of only its required upstream dependency.
> - **d)** Using %run inside a master notebook reduces task-level observability, dependency management, retry handling, and monitoring capabilities compared to native Lakeflow Job task dependencies.
>
> **10. a** · §1
>
> Databricks uses a control plane and data plane architecture where Databricks manages platform services such as the web UI, job scheduling, and APIs in the control plane, while customer data processing, notebook execution, and file access occur within the customer’s cloud environment in the data plane.
>
> - **a)** Databricks uses a control plane and data plane architecture. The control plane, managed by Databricks, handles services such as the UI, job orchestration, and APIs, while the data plane runs within the customer’s cloud account where data access and notebook execution occur.
> - **b)** Databricks SQL Serverless simplifies compute management and query execution but does not define the platform’s control plane and data plane architecture.
> - **c)** Unity Catalog provides governance and access control capabilities but does not control infrastructure placement or execution boundaries between Databricks-managed services and customer-managed compute.
> - **d)** Ephemeral clusters and encrypted secrets are security-related features but do not define the architectural separation that keeps customer data within the customer’s cloud environment.
>
> **11. d** · §1
>
> The main issue in this scenario is that production ETL pipelines are sharing compute resources with interactive notebook users. This creates operational challenges such as resource contention and unnecessary idle compute costs.
>
> In addition, the pipelines require consistent runtime versions and library configurations for reliable scheduled execution. Job compute is designed for scheduled and automated workloads and provisions dedicated compute environments specifically for each job run. This provides better workload isolation, more predictable execution environments, and improved cost efficiency for production ETL pipelines.
>
> - **a)** Increasing compute size may temporarily reduce resource contention, but the pipelines would still share compute resources with interactive users resulting in resource contention. Also, this also does not address the need for isolated runtime and library configurations for production jobs.
> - **b)** Serverless compute reduces infrastructure management overhead, but this option does not specifically address the requirement for dedicated job-specific runtime and library configurations for scheduled production pipelines.
> - **c)** Single-node compute is generally intended for smaller-scale or lightweight workloads. It does not address the broader operational challenges related to workload isolation, scalability, or production pipeline configuration management.
> - **d)** Job compute is correct because it creates dedicated compute resources specifically for scheduled pipeline execution. This helps isolate production workloads from interactive users, reduces idle compute costs through automatic termination after job completion, and allows pipelines to use consistent runtime versions and library configurations for each run.
>
> **12. c** · §4
>
> Lakeflow Jobs supports multiple task types designed for different orchestration scenarios.
>
> Common task types include:
>
> - Pipeline tasks for Lakeflow Spark Declarative Pipelines workloads
> - Notebook tasks for notebook-based processing
> - SQL tasks for SQL query execution
> - Run Job tasks for orchestrating other jobs
>
> Using the appropriate task type improves:
>
> - orchestration clarity
> - operational monitoring
> - workflow maintainability
> - task-level visibility
>
> Pipeline tasks are the preferred approach when directly orchestrating Lakeflow Spark Declarative Pipelines workloads within a Lakeflow Job.
>
> - **a)** Lakeflow Jobs provides a dedicated pipeline task type specifically designed for orchestrating Lakeflow Spark Declarative Pipelines workloads.
> - **b)** SQL tasks are used for executing SQL queries and are not designed for orchestrating Lakeflow Spark Declarative Pipelines pipelines.
> - **c)** Pipeline tasks are designed for executing Lakeflow Spark Declarative Pipelines pipelines, while notebook tasks are appropriate for notebook-based post-processing logic.
> - **d)** Run Job tasks are used to execute another Lakeflow Job as part of a workflow and are not the most appropriate task type for directly executing an SDP pipeline.
>
> **13. b** · §2
>
> In Spark SQL, when working with raw JSON strings, it's often necessary to infer the schema before parsing the data. This is particularly helpful when you don’t already know the structure of the JSON in advance or want to dynamically define the schema for use in functions like from_json().
>
> The function that enables this is: schema_of_json(json_string)
>
> This function:
>
> - Takes a JSON string as input.
> - Returns the inferred schema as a string in struct<...> format.
> - Is commonly used to dynamically generate the schema for functions like from_json() or from_json(col, schema_of_json(col)).
>
> - **a)** json_schema_extract() is not a valid Spark SQL function.
> - **b)** schema_of_json() infers the schema of a JSON string and returns the schema in struct<...> format, which can later be used with functions such as from_json().
> - **c)** infer_json_schema() is not a built-in Spark SQL function.
> - **d)** get_json_schema() is not a valid Spark SQL function in Spark SQL.
>
> **14. c** · §4
>
> Lakeflow Jobs support both job-level and task-level notifications, allowing engineering teams to configure alerts with different levels of granularity. Task-level notifications are useful when alerts should only be triggered for failures in specific critical tasks rather than for every task failure in the workflow.
>
> - **a)** Job-level notifications trigger for failures across the entire workflow and would send alerts for failures in earlier tasks as well.
> - **b)** Sending notifications for all task failures and filtering them externally creates unnecessary alert noise and operational overhead.
> - **c)** Task-level notifications allow alerts to be configured for specific tasks only. This ensures Slack notifications are triggered only if the audit log task fails.
> - **d)** External monitoring tools can be used for notifications, but this approach is unnecessarily complex because Lakeflow Jobs already support native task-level notifications.
>
> **15. d** · §2
>
> The scenario focuses on continuously ingesting incremental changes from an operational relational database into Databricks.
>
> A managed database ingestion solution should:
>
> - support incremental ingestion patterns
> - avoid loading unchanged data
> - minimize custom operational logic
> - provide scalable enterprise ingestion capabilities
>
> Lakeflow Connect database connectors are designed for these types of enterprise database ingestion workloads while integrating with Unity Catalog governed Delta tables.
>
> - **a)** Auto Loader is designed for scalable incremental ingestion of files from cloud object storage. It is not intended for direct JDBC-based database ingestion workflows.
> - **b)** JDBC ingestion can extract data from relational databases, but scheduled JDBC jobs typically require additional custom logic to efficiently manage incremental database changes and operational reliability at scale.
> - **c)** COPY INTO is designed for incremental ingestion of files from cloud object storage rather than directly ingesting incremental changes from operational databases.
> - **d)** This is correct because Lakeflow Connect database connectors are designed for managed database ingestion scenarios and support scalable ingestion of continuously changing operational data with reduced custom development effort.
>
> **16. b** · §1
>
> The key requirement is to reduce compute management overhead while supporting workloads with changing demand. Serverless compute is the best fit because it removes much of the manual responsibility for provisioning, sizing, starting, scaling, and stopping compute resources.
>
> This makes it suitable when teams want Databricks to handle more of the infrastructure lifecycle automatically.
>
> - **a)** Job compute is useful for scheduled or automated production jobs. However, it is still more workload-specific and does not generally provide the same fully managed, elastic compute experience described in the question.
> - **b)** Serverless compute is correct because Databricks manages the underlying compute infrastructure. It helps reduce manual cluster management, supports faster startup, and can scale resources based on workload demand while reducing idle compute overhead.
> - **c)** All-purpose compute is useful for interactive development and collaborative notebook work. However, the team would still need to manage compute configuration, sizing, and idle usage more directly than with serverless compute.
> - **d)** Single-node compute is useful for small workloads or local-style processing. It is not the best fit for faster start-up, when workloads have changing demand and need elastic resource management.
>
> **17. a** · §2
>
> The scenario focuses on ingesting enterprise SaaS application data into Databricks with minimal operational overhead and centralized governance support.
>
> Lakeflow Connect managed SaaS connectors are designed to:
>
> - simplify ingestion from supported SaaS applications
> - reduce custom ingestion code
> - provide managed ingestion infrastructure
> - support centralized governance with Unity Catalog
> - simplify operational management and scheduling
>
> This makes them well suited for enterprise SaaS ingestion workloads.
>
> - **a)** This is correct because Lakeflow Connect managed SaaS connectors provide managed ingestion infrastructure for supported SaaS platforms while reducing custom coding and integrating with centralized governance capabilities.
> - **b)** COPY INTO is designed for loading files from cloud object storage into Delta tables. It is not a direct SaaS ingestion solution.
> - **c)** Auto Loader is designed primarily for incremental ingestion of files from cloud object storage. It is not intended for managed ingestion directly from SaaS applications such as ServiceNow.
> - **d)** REST API ingestion is possible, but it typically requires significantly more custom development, authentication handling, operational monitoring, and scheduling management compared to managed SaaS connectors.
>
> **18. b** · §3
>
> Materialized views are designed for analytical serving workloads where query performance is important.
>
> Unlike standard views, materialized views physically store the results of the query definition. Lakeflow Spark Declarative Pipelines automatically refreshes the materialized view when upstream datasets change.
>
> This helps:
>
> - improve dashboard query performance
> - reduce repeated computation
> - simplify analyst access to curated Gold-layer datasets
>
> - **a)** Global temporary views are temporary session-scoped objects and are not designed for persisted governed analytical serving datasets.
> - **b)** Materialized views store precomputed query results and automatically refresh when upstream data changes. They are commonly used for Gold-layer aggregations and BI-serving workloads.
> - **c)** A standard view stores only the query definition and recalculates the results each time the view is queried rather than storing precomputed results.
> - **d)** Streaming tables are primarily designed for incremental processing of continuously arriving data rather than serving precomputed analytical aggregations for BI workloads.
>
> **19. b** · §1
>
> The company’s main challenge is fragmented governance across multiple Databricks workspaces.
>
> Unity Catalog provides a centralized governance layer that allows organizations to:
>
> - manage permissions consistently
> - track lineage across workloads
> - audit data access centrally
> - govern data across multiple workspaces
>
> This helps organizations standardize governance while continuing to store data in cloud object storage as part of a Lakehouse architecture.
>
> - **a)** Hive metastore is a legacy feature in Databricks that provides metadata management for tables and databases, but it does not provide the centralized governance, cross-workspace access control, auditing, and lineage capabilities available in Unity Catalog.
> - **b)** Unity Catalog is correct because it provides centralized governance, access control, auditing, and lineage capabilities across Databricks workspaces.
> - **c)** Delta Live Tables (aka Lakeflow Spark Declarative Pipelines) simplifies the development and management of data pipelines. It does not provide centralized governance or cross-workspace access management capabilities.
> - **d)** Delta Lake provides transactional reliability and table management capabilities on top of cloud object storage. However, it does not centrally manage governance, permissions, or lineage across workspaces.
>
> **20. d** · §7
>
> Delta Sharing supports:
>
> - Databricks-to-Databricks sharing
> - Open Sharing
>
> Databricks-to-Databricks sharing is used when both organizations use Unity Catalog-enabled Databricks workspaces.
>
> Open Sharing is designed for external systems and tools such as:
>
> - Tableau
> - Power BI
> - pandas
> - Apache Spark
>
> allowing secure read-only access to shared Delta tables without requiring the recipient to use Databricks.
>
> - **a)** The Databricks-to-Databricks sharing protocol requires both the provider and recipient to use Unity Catalog-enabled Databricks workspaces.
> - **b)** Lakehouse Federation is used to query external data sources from Databricks rather than share Delta tables with external BI tools.
> - **c)** Unity Catalog external locations manage access to cloud storage locations but are not designed for governed data sharing with external analytics platforms.
> - **d)** The Open Sharing protocol allows external tools such as Tableau, Power BI, pandas, and Spark to securely access shared Delta tables without requiring a Databricks workspace.
>
> **21. a** · §2
>
> The requirement is to ingest newly arriving CSV files from cloud object storage into a governed Delta table using SQL while avoiding duplicate file processing.
>
> COPY INTO is the best fit because it is designed for incremental file ingestion from cloud object storage into Delta tables. It tracks files that have already been loaded and processes only new files during later runs.
>
> - **a)** This is correct because COPY INTO supports SQL-based incremental ingestion from cloud object storage into Delta tables. It tracks previously loaded files and avoids reprocessing files that have already been ingested.
> - **b)** This is incorrect because an external table can reference data stored outside the managed storage location, but it does not automatically track and incrementally ingest only new files into a Delta table.
> - **c)** This is incorrect because CREATE TABLE AS SELECT creates a table from query results, but it does not provide built-in incremental file loading or tracking of previously processed files.
> - **d)** This is incorrect because overwrite mode can replace existing table data and does not provide built-in file tracking for incremental ingestion.
>
> **22. d** · §3
>
> A broadcast join is an optimization technique used when one side of a join is small enough to fit in executor memory.
>
> Instead of shuffling both DataFrames across the cluster, Spark broadcasts the smaller DataFrame to all executors:
>
> - broadcast(product_lookup_df)
>
> This allows each executor to perform the join locally against its partition of the larger DataFrame.
>
> Broadcast joins are commonly used in Silver and Gold transformation pipelines when joining large transactional datasets with small reference or lookup tables because they help:
>
> - reduce shuffle operations
> - lower network traffic
> - improve join performance
>
> - **a)** A cross join creates a Cartesian product between DataFrames and would significantly increase the amount of processed data.
> - **b)** A left join controls which records are preserved during the join but does not optimize shuffle behavior.
> - **c)** A self join joins a DataFrame with itself and does not address shuffle reduction for small lookup tables.
> - **d)** A broadcast join sends the smaller lookup DataFrame to all executors, allowing Spark to avoid large shuffle operations during the join.
>
> **23. a** · §7
>
> External tables are commonly used when:
>
> - data already exists in cloud storage
> - multiple systems need to access the same files
> - storage lifecycle management must remain outside Unity Catalog
> - dropping the table should not remove the underlying data files
>
> External tables are created by specifying a LOCATION clause that points to an existing storage path.
>
> In contrast, managed tables allow Databricks to manage both metadata and storage lifecycle operations.
>
> - **a)** External tables allow Unity Catalog to manage metadata while the underlying data files remain in externally managed cloud storage. Dropping the table removes only the metadata and leaves the files unchanged.
> - **b)** Temporary views do not provide persistent table metadata or governed table access through Unity Catalog.
> - **c)** Managed tables are not intended for shared external ownership of the underlying storage location. Periodically exporting files adds unnecessary operational complexity.
> - **d)** Managed tables store data in storage locations managed by Unity Catalog. Dropping the table can eventually remove the underlying data files.
>
> **24. b** · §7
>
> Unity Catalog uses a hierarchical security model.
>
> To successfully query a table, users typically require:
>
> - USE CATALOG on the catalog
> - USE SCHEMA on the schema
> - SELECT on the table
>
> Privileges granted at the schema level can inherit downward to tables within the schema. However, users must still have permission to access the parent catalog before querying objects inside it.
>
> In this scenario:
>
> - the analyst already inherits SELECT access through the schema-level grant
> - but they do not have USE CATALOG on the finance catalog
>
> As a result, the query fails before table-level access is evaluated.
>
> - **a)** MODIFY allows users to change table data, but it is not required for querying table contents. The missing privilege is access to use the parent catalog.
> - **b)** Users must have USE CATALOG privileges on the catalog in addition to object-level privileges in order to access objects within the catalog hierarchy.
> - **c)** The user already inherits SELECT access from the schema-level grant. The missing privilege is access to use the parent catalog.
> - **d)** MANAGE allows administrative management of securable objects and is not required for basic query access.
>
> **25. c** · §2
>
> The scenario focuses on continuously ingesting very large volumes of files from cloud object storage with minimal operational overhead.
>
> Auto Loader is designed specifically for this type of workload and provides:
>
> - scalable incremental ingestion
> - automatic file discovery
> - efficient handling of directories containing millions of files
> - reduced operational management overhead
> - direct ingestion into Delta tables
>
> This makes Auto Loader a strong fit for large-scale continuous ingestion pipelines in Databricks.
>
> - **a)** COPY INTO supports incremental ingestion from cloud object storage, but it is generally more suitable for batch-oriented ingestion scenarios rather than continuously arriving high-volume file streams with millions of files.
> - **b)** External tables can reference data stored in cloud object storage, but they do not provide scalable incremental ingestion or automatic file discovery for continuously arriving files.
> - **c)** This is correct because Auto Loader is designed for scalable incremental ingestion of files from cloud object storage. It supports automatic file discovery, efficient processing of continuously arriving files, and avoids manual tracking of previously processed files.
> - **d)** JDBC ingestion is typically used for extracting data from relational databases. It is not designed for scalable incremental ingestion of continuously arriving cloud storage files.
>
> **26. b** · §1
>
> The company is processing transactions through multiple concurrent ingestion pipelines, making transactional consistency extremely important.
>
> Delta Lake uses ACID transactions to ensure:
>
> - incomplete writes are not exposed to downstream readers
> - concurrent operations do not corrupt table state
> - committed updates remain durable after failures
>
> These guarantees are especially important in production environments where multiple streaming and batch workloads may read and write to the same Delta tables simultaneously.
>
> Without ACID transaction support, concurrent updates could lead to inconsistent reads, partially written data, or corrupted table state.
>
> - **a)** Liquid Clustering improves data layout and query performance by organizing data more efficiently over time. It does not provide transactional guarantees or concurrency control.
> - **b)** ACID transactions ensure that Delta Lake operations are atomic, consistent, isolated, and durable. This prevents partially completed writes from becoming visible, allows concurrent readers to see consistent data, and ensures committed changes remain reliable even after failures.
> - **c)** Delta Caching improves query performance by caching frequently accessed data locally on compute resources. It does not control transactional behavior, concurrent writes, or data consistency guarantees.
> - **d)** Predictive Optimization helps automate maintenance operations such as optimization and compaction for Delta tables. It improves operational efficiency and query performance but does not provide transactional consistency guarantees.
>
> **27. d** · §5
>
> Databricks Git Folders support Git-based collaborative development directly within the Databricks workspace UI.
>
> Feature branches are commonly used to:
>
> - isolate development work
> - safely test new features
> - avoid impacting shared production-ready code
> - support collaborative review workflows
>
> A typical workflow is:
>
> - Create a feature branch
> - Make and test changes
> - Commit and push changes
> - Create a pull request
> - Merge into the main branch after review
>
> Using feature branches improves:
>
> - development safety
> - collaboration
> - version control
> - CI/CD integration
>
> - **a)** Developing directly on the shared main branch increases the risk of exposing incomplete or untested code to other team members.
> - **b)** Maintaining duplicate workspace copies creates manual merge overhead and bypasses proper Git-based branching workflows.
> - **c)** Disconnecting from the remote repository removes Git-based collaboration and version control synchronization during development.
> - **d)** Creating and switching to a feature branch isolates development work from the main branch while still allowing collaboration through the shared Git repository.
>
> **28. d** · §6
>
> Disk spilling is a common Spark performance bottleneck that occurs when Spark does not have enough memory to process intermediate shuffle data in memory.
>
> Spilling commonly occurs during:
>
> - joins
> - aggregations
> - sorts
> - other shuffle-heavy transformations
>
> Typical Spark UI symptoms include:
>
> - high spill-to-disk metrics
> - increased disk I/O
> - slower stage execution
> - shuffle-related performance degradation
>
> When spilling occurs, Spark writes intermediate data to disk instead of processing it entirely in memory, which significantly reduces performance.
>
> The Spark UI helps engineering teams diagnose spilling-related bottlenecks through stage-level execution metrics and spill statistics.
>
> - **a)** Excessive shuffle partitions can introduce coordination overhead, but they do not directly explain high spill-to-disk metrics and heavy disk I/O caused by memory pressure.
> - **b)** Liquid Clustering optimizes Delta table layout and query performance but does not directly cause widespread spill-to-disk behavior during Spark execution.
> - **c)** Data skew typically causes uneven shuffle read sizes and a small number of long-running tasks rather than widespread spill-to-disk activity across many tasks.
> - **d)** Disk spilling occurs when Spark does not have enough executor memory to process intermediate shuffle data in memory, causing data to spill to disk and increasing disk I/O.
>
> **29. d** · §4
>
> Lakeflow Jobs supports conditional workflow execution using If/else tasks.
>
> Conditional branching is commonly used when workflows require different downstream behavior depending on:
>
> - validation outcomes
> - quality checks
> - task success or failure
> - business rule evaluation
>
> In this scenario:
>
> - Gold reporting should execute only after successful validation
> - failure notifications should execute only when validation fails
>
> Using native If/else tasks improves:
>
> - workflow readability
> - orchestration maintainability
> - task-level observability
> - operational reliability
>
> Compared to notebook-based orchestration approaches, native task branching provides clearer DAG-based workflow management and better operational visibility.
>
> - **a)** Case when task is not a supported Lakeflow Jobs orchestration feature.
> - **b)** Notebook-level branching works functionally, but it hides orchestration logic inside notebooks and reduces the benefits of native Lakeflow Jobs workflow management.
> - **c)** Switch task is not a valid Lakeflow Jobs task type.
> - **d)** Lakeflow Jobs supports If/else tasks that allow workflows to branch into different execution paths based on task outcomes or conditions.
>
> **30. c** · §2
>
> In Spark Structured Streaming, triggers control how frequently streaming queries process incoming data.
>
> When using a micro-batch processing model, Trigger.ProcessingTime() is commonly used to define recurring execution intervals.
>
> For example:
>
> - Trigger.ProcessingTime("1 minute")
>
> configures Spark to:
>
> - check for new data every 60 seconds
> - process available records as a micro-batch
> - continue running continuously
>
> This model supports common streaming operations such as:
>
> - aggregations
> - joins
> - watermarking
> - checkpointing
>
> Trigger.Continuous() uses continuous processing mode instead of standard micro-batching and is not typically used for scheduled micro-batch processing workloads.
>
> Trigger.Once() and Trigger.AvailableNow() process data and then terminate rather than running continuously.
>
> - **a)** Trigger.AvailableNow() processes all currently available data and then terminates rather than running continuously.
> - **b)** Trigger.Continuous("60 seconds") uses continuous processing mode rather than the standard micro-batch model.
> - **c)** Trigger.ProcessingTime("1 minute") configures Spark Structured Streaming to process data using recurring micro-batches every 60 seconds.
> - **d)** Trigger.Once() processes available data one time and then stops. It does not continuously process data every 60 seconds.
>
> **31. c** · §7
>
> After creating a masking function, the function must be attached to a specific column. Unity Catalog does this using the ALTER TABLE ... ALTER COLUMN ... SET MASK statement. Once applied, the masking function is evaluated whenever users query the column, allowing authorized users to see the original value while returning a masked value for everyone else.
>
> - **a)** SET DEFAULT defines a default value for new records and does not apply a column mask.
> - **b)** This is not valid Unity Catalog syntax for applying a column mask.
> - **c)** ALTER COLUMN ... SET MASK is the correct syntax for applying a masking function to a column in Unity Catalog.
> - **d)** MODIFY COLUMN ... SET MASK is not valid Databricks SQL syntax for column masking.
>
> **32. c** · §2
>
> Auto Loader is designed for scalable incremental ingestion of files arriving in cloud object storage.
>
> A typical Auto Loader ingestion pipeline uses:
>
> - spark.readStream
> - .format("cloudFiles")
> - cloudFiles.format to define the underlying file type
> - cloudFiles.schemaLocation to persist schema tracking information
>
> This allows ingestion pipelines to efficiently process continuously arriving files while maintaining schema tracking across runs.
>
> - **a)** This is incorrect because it uses the standard JSON source instead of the Auto Loader cloudFiles source. As a result, Auto Loader incremental file discovery capabilities are not used.
> - **b)** This is incorrect because the Auto Loader option names are incorrect. Auto Loader requires options such as cloudFiles.format and cloudFiles.schemaLocation.
> - **c)** This is correct because it uses Auto Loader with: spark.readStream the cloudFiles source cloudFiles.format to specify JSON input files cloudFiles.schemaLocation to track schema information across ingestion runs
> - **d)** This is incorrect because it uses spark.read instead of spark.readStream. Auto Loader is designed for incremental streaming-style ingestion of arriving files.
>
> **33. a** · §3
>
> SCD Type 2 is used when a dimension table must preserve history instead of only storing the latest version of each record.
>
> In Lakeflow Spark Declarative Pipelines, AUTO CDC INTO applies change data from a CDC source into a target streaming table. The KEYS clause identifies the business key for matching records, and SEQUENCE BY defines the ordering column used to apply changes in the correct sequence.
>
> Using:
>
> - STORED AS SCD TYPE 2
>
> tells the pipeline to maintain historical versions of changed records. This allows analysts to see not only the current customer details, but also previous versions that were valid at earlier points in time.
>
> - **a)** AUTO CDC INTO with STORED AS SCD TYPE 2 applies CDC changes into the target streaming table while preserving historical versions of each customer record.
> - **b)** A materialized view can store precomputed query results, but this definition does not apply CDC logic or preserve SCD Type 2 history.
> - **c)** STORED AS SCD TYPE 1 applies changes by updating the current version of each record. This is useful when only the latest state is required, but it does not preserve historical versions.
> - **d)** SELECT DISTINCT can remove duplicate rows, but it does not process CDC operations or track historical record versions.
>
> **34. d** · §3
>
> Using to_date(col("signup_date"), "yyyy-MM-dd") correctly converts the string column into a Spark SQL DATE type using the specified input format.
>
> - **a)** PySpark Column objects do not support a .format() method for converting string columns into DATE types.
> - **b)** This converts the column into a TIMESTAMP type rather than the required DATE type.
> - **c)** withColumnRenamed() only renames a column and does not perform data type conversion.
> - **d)** to_date() converts the string column into a DATE type using the specified source format, making the transformation explicit and reliable for downstream analytics workloads.
>
> **35. d** · §4
>
> Lakeflow Jobs supports configurable retry behavior at the task level.
>
> Retries are commonly used for workloads that interact with external systems that may occasionally experience:
>
> - temporary throttling
> - intermittent network failures
> - transient cloud storage issues
> - short-lived service interruptions
>
> By configuring:
>
> - retry count
> - retry interval
>
> Lakeflow Jobs can automatically rerun failed tasks without requiring operators to manually restart the job.
>
> This improves:
>
> - operational resilience
> - workflow reliability
> - automated recovery from transient failures
>
> Task-level retries are commonly used for ingestion workloads where temporary external failures are expected occasionally.
>
> - **a)** Cluster auto-scaling adjusts available compute resources but does not automatically recover from temporary external throttling failures.
> - **b)** Continuous pipeline execution is designed for continuously running streaming workloads and does not directly address transient ingestion failure recovery.
> - **c)** Using %run inside notebooks does not provide native retry handling, task-level monitoring, or orchestration capabilities available in Lakeflow Jobs.
> - **d)** Lakeflow Jobs supports task-level retries and retry intervals, allowing failed tasks to automatically rerun after transient failures such as temporary throttling or network interruptions.
>
> **36. b** · §7
>
> In Unity Catalog, tables created without a LOCATION clause are managed tables.
>
> For managed tables, Databricks manages:
>
> - the table metadata
> - the storage location
> - lifecycle management of the underlying data files
>
> When a managed table is dropped:
>
> - the table metadata is removed
> - the table can still be recovered during the recovery retention period using UNDROP TABLE
> - after the recovery period expires, the underlying data is deleted during Databricks-managed maintenance operations
>
> In contrast, external tables only remove metadata when dropped, while the underlying files remain in cloud storage.
>
> - **a)** Because no LOCATION clause was specified, the table is created as a managed table in Unity Catalog. When the table is dropped, Unity Catalog removes the metadata and manages the lifecycle of the underlying data files, including recovery retention and eventual deletion through managed maintenance operations. The underlying data files are NOT immediately and permanently deleted.
> - **b)** Because no LOCATION clause was specified, the table is created as a managed table in Unity Catalog. When the table is dropped, Unity Catalog removes the metadata and manages the lifecycle of the underlying data files, including recovery retention and eventual deletion through managed maintenance operations.
> - **c)** This behavior applies to external tables, where Unity Catalog removes only the metadata while the underlying files remain in cloud storage. In Unity Catalog, tables created without a LOCATION clause are managed tables.
> - **d)** Dropping a managed table does not convert it into an external table.
>
> **37. c** · §3
>
> The explode() function is used in PySpark to transform array elements into individual rows.
>
> In this scenario, each Bronze table record contains a sensor_readings array:
>
> - {
> -   "machine_id": "M101",
> -   "event_timestamp": "2026-05-10T10:15:00",
> -   "sensor_readings": [12.5, 13.1, 11.8]
> - }
>
> Using:
>
> - explode(col("sensor_readings"))
>
> produces multiple output rows:
>
> - machine_id event_timestamp sensor_reading
> - M101 2026-05-10T10:15:00 12.5
> - M101 2026-05-10T10:15:00 13.1
> - M101 2026-05-10T10:15:00 11.8
>
> This type of transformation is commonly used in Silver-layer pipelines when nested or array-based Bronze data needs to be converted into a more relational structure for downstream analytics, aggregations, filtering, and BI reporting.
>
> - **a)** col_to_rows() is not a valid PySpark function. The required operation is array to rows, which is handled by explode().
> - **b)** split() is used to split a string into an array. In this scenario, sensor_readings is already an array, so split() does not solve the requirement.
> - **c)** explode(col("sensor_readings")) creates a new row for each element in the sensor_readings array. This meets the requirement to create one Silver table row per sensor reading.
> - **d)** flatten() is used to flatten nested arrays, such as array<array<double>>, into a single array. It does not convert array elements into separate rows.
>
> **38. b** · §7
>
> In Unity Catalog, users can receive effective permissions through multiple sources, including:
>
> - direct user grants
> - multiple group memberships
> - inherited privilege assignments
>
> As a result, revoking a privilege from one group does not necessarily remove access if another grant path still provides the same permission.
>
> In this scenario:
>
> - the engineering team revoked SELECT from the data_analysts group
> - however, the users still likely receive SELECT access through another group membership
>
> This is a common operational troubleshooting scenario in environments where users belong to multiple governance groups.
>
> - **a)** USE SCHEMA allows users to access objects within the schema hierarchy, but it does not automatically grant permission to query table data.
> - **b)** The users belong to another group that also provides the SELECT privilege on the finance.reporting.customer_sales table. Revoking the privilege from one group does not remove access if another active group assignment still grants the same permission.
> - **c)** SELECT privileges can be revoked from Unity Catalog managed Delta tables.
> - **d)** Unity Catalog privilege changes are applied immediately and do not require cluster restarts.
>
> **39. b** · §3
>
> Lakeflow Spark Declarative Pipelines supports two primary execution modes:
>
> - Triggered pipeline mode
> - Continuous pipeline mode
>
> Triggered mode is designed for workloads where data arrives periodically and does not require continuous low-latency processing. The pipeline processes available data during a run and then stops automatically after completion.
>
> Continuous mode keeps compute resources running continuously to process new data with lower latency, making it better suited for near real time streaming workloads.
>
> Since this workload receives new data only every few hours and prioritizes cost efficiency over low-latency processing, Triggered pipeline mode is the most appropriate choice.
>
> - **a)** Interactive pipeline mode is not a valid Lakeflow Spark Declarative Pipelines execution mode.
> - **b)** Triggered pipeline mode processes available data when the pipeline starts and automatically stops compute resources after processing completes. This makes it well suited for periodic ingestion workloads where low-latency processing is not required.
> - **c)** Auto Loader is a file ingestion mechanism that can be used within a pipeline, but it is not a pipeline execution mode.
> - **d)** Continuous pipeline mode keeps the pipeline running continuously to process newly arriving data with lower latency, which increases compute cost.
>
> **40. a** · §3
>
> In Databricks SQL, SQL user-defined functions (UDFs) are created using CREATE FUNCTION or CREATE OR REPLACE FUNCTION. SQL UDFs require:
>
> - parameter names and data types
> - a return type
> - a valid SQL expression using the RETURN keyword
>
> For example:
>
> - CREATE OR REPLACE FUNCTION format_name(fname STRING, lname STRING)
> - RETURNS STRING
> - RETURN INITCAP(fname) || ' ' || INITCAP(lname);
>
> This function:
>
> - accepts two string inputs
> - capitalizes the first letter of each value using INITCAP
> - concatenates the values using ||
> - returns the formatted full name
>
> - **a)** This is the correct SQL UDF syntax in Databricks SQL. The function defines: parameter names and types a return type using RETURNS a valid SQL expression using RETURN
> - **b)** Databricks SQL UDFs do not use AS 'SELECT ...' syntax for function bodies.
> - **c)** The function parameters are missing required data types such as STRING.
> - **d)** USING is not valid syntax for defining SQL UDF expressions in Databricks SQL.
>
> **41. b** · §2
>
> The scenario focuses on continuously ingesting semi-structured JSON data where source schemas evolve over time.
>
> Auto Loader schema evolution capabilities help ingestion pipelines:
>
> - adapt to newly added fields
> - continue processing evolving nested structures
> - reduce manual schema maintenance
> - support long-running ingestion pipelines despite changing source schemas
>
> This is especially important for large-scale semi-structured ingestion workloads where source systems evolve independently over time.
>
> - **a)** Schema drift describes the condition where source schemas change unexpectedly over time. It is a data engineering challenge rather than an Auto Loader capability used to manage evolving schemas.
> - **b)** This is correct because schema evolution allows Auto Loader ingestion pipelines to adapt automatically to changing schemas over time, including newly added fields and evolving nested structures.
> - **c)** Schema inference helps Auto Loader detect the initial structure of incoming data, but it does not automatically adapt ingestion pipelines when schemas continue changing over time.
> - **d)** mergeSchema is used during write operations to merge schemas into Delta tables. While it can help handle schema changes during table writes, it is not the Auto Loader capability specifically responsible for automatically handling evolving ingestion schemas over time.
>
> **42. c** · §3
>
> Lakeflow Spark Declarative Pipelines supports declarative data quality expectations that can:
>
> - track invalid records
> - drop invalid records
> - fail pipeline updates when quality checks fail
>
> In this scenario, the requirement is to:
>
> - prevent invalid records from reaching the trusted Silver layer
> - continue processing valid records
> - maintain visibility into data quality issues through pipeline metrics
>
> @dp.expect_or_drop() is specifically designed for this pattern.
>
> - **a)** The expectation condition is reversed. This logic would keep records where customer_id is NULL and drop valid customer records instead.
> - **b)** @dp.expect_or_fail() causes the pipeline update to fail if invalid records are detected. The requirement is to drop bad records rather than stop the pipeline.
> - **c)** @dp.expect_or_drop() records expectation metrics and automatically removes records that fail the condition. This satisfies both requirements: invalid records are dropped expectation metrics are still captured
> - **d)** @dp.expect() tracks data quality metrics but does not remove invalid records from the resulting table. Records with NULL customer_id values would still be written into the Silver table.
>
> **43. d** · §3
>
> Streaming tables are designed for incremental processing workloads where new records continuously arrive over time.
>
> In Lakeflow Spark Declarative Pipelines, streaming tables automatically process newly arriving data from upstream streaming sources while remaining queryable like standard tables.
>
> Streaming tables are commonly used in Bronze and Silver layers where pipelines continuously ingest and refine incoming data.
>
> Materialized views are more commonly used in Gold layers for serving precomputed aggregations and analytics results to downstream reporting workloads.
>
> - **a)** An external table defines where data is stored, but it does not provide incremental stream processing behavior.
> - **b)** A managed table controls how table data is stored and governed, but it does not itself provide streaming or incremental processing capabilities.
> - **c)** Materialized views store precomputed query results, but they are primarily designed for query optimization and pre-aggregation rather than continuously processing streaming data.
> - **d)** A streaming table is designed to incrementally process newly arriving data while remaining queryable like a regular table. Streaming tables are commonly used in Lakeflow Spark Declarative Pipelines for continuously updated Bronze and Silver datasets.
>
> **44. c** · §2
>
> The scenario focuses on operational auditing and ingestion traceability within Bronze layer ingestion pipelines.
>
> Capturing source metadata directly during ingestion helps organizations:
>
> - trace records back to original source files
> - identify ingestion timing
> - track originating systems or regions
> - support auditing and compliance investigations
> - improve operational troubleshooting and lineage visibility
>
> Common metadata captured during ingestion includes:
>
> - source file path
> - ingestion timestamp
> - batch identifiers
> - source system or region identifiers
>
> This metadata is commonly stored directly alongside Bronze records to simplify downstream investigations and operational support.
>
> - **a)** A separate lookup table could store ingestion metadata, but it adds additional operational complexity and indirect joins for investigations. Capturing metadata directly within Bronze records provides simpler and more reliable traceability.
> - **b)** Lakeflow Jobs orchestrates and schedules workflows, but it does not automatically persist record-level ingestion metadata within Bronze table records.
> - **c)** This is correct because storing ingestion metadata directly alongside Bronze records allows engineers to trace records back to their original source files, ingestion time, and originating regional systems during auditing and operational investigations.
> - **d)** Delta table history tracks table-level operations such as writes, updates, and deletes. It does not provide record-level lineage metadata for individual ingested records.
>
> **45. d** · §7
>
> Service principals are commonly used for automated Databricks workloads such as:
>
> - Lakeflow Jobs
> - ingestion pipelines
> - scheduled ETL workloads
> - CI/CD deployments
>
> Using a service principal provides several advantages for production environments:
>
> - reduces dependency on individual employees
> - improves auditability for automated workloads
> - avoids failures caused by password resets or disabled user accounts
> - supports centralized permission management
>
> In production systems, automated workloads should generally use dedicated non-human identities rather than personal user accounts or user-generated tokens.
>
> - **a)** Personal access tokens generated from employee accounts still depend on human identities and can create operational risks if accounts are disabled or permissions change.
> - **b)** Shared personal accounts still create dependency on human-managed credentials and are generally discouraged for production automation workloads.
> - **c)** Azure Key Vault can securely store credentials, but using engineer-owned credentials still creates dependency on individual user accounts.
> - **d)** Service principals provide a dedicated non-human identity for automated workloads, helping improve security, auditability, and operational stability.
>
> **46. a** · §1
>
> The company wants to continue using scalable cloud object storage while adding capabilities commonly required for reliable data engineering and analytics workloads.
>
> Delta Lake extends cloud object storage with features such as:
>
> - ACID transactions
> - schema enforcement
> - support for both batch and streaming processing
> - historical table versioning through Time Travel
>
> These capabilities allow organizations to build reliable Lakehouse architectures while continuing to use open storage formats and cloud object storage.
>
> Parquet is only a file format, while Delta Lake builds additional reliability and table management capabilities on top of storage formats such as Parquet.
>
> - **a)** Delta Lake is correct because it adds transactional reliability, schema enforcement, support for both batch and streaming workloads, and historical versioning capabilities on top of cloud object storage.
> - **b)** Delta Live Tables (aka Lakeflow Spark Declarative Pipelines) simplifies the development and management of data pipelines in Databricks. However, the underlying transactional storage capabilities described in the question are provided by Delta Lake rather than the pipeline framework itself.
> - **c)** Unity Catalog provides centralized governance, access control, and data discovery capabilities across Databricks workspaces. However, it does not provide transactional storage behavior, schema enforcement, or historical table versioning capabilities.
> - **d)** Parquet is an open columnar storage file format commonly used in data lakes. However, Parquet alone does not provide transactional guarantees, schema enforcement, or built-in table versioning capabilities.
>
> **47. b** · §6
>
> Streaming pipelines that write frequent small batches to Delta tables can create many small Parquet files over time.
>
> This small file problem can lead to:
>
> - excessive file scanning
> - increased metadata overhead
> - slower query performance
>
> The OPTIMIZE command rewrites small files into a smaller number of larger files, improving read efficiency and query performance.
>
> OPTIMIZE is commonly used as part of Delta Lake maintenance and performance optimization workflows.
>
> - **a)** MERGE INTO is used for upsert operations and does not optimize file sizes or compact small files.
> - **b)** OPTIMIZE compacts many small Parquet files into a smaller number of larger files, improving query performance and reducing file scanning overhead.
> - **c)** VACUUM removes obsolete files that are no longer referenced by the Delta table but does not compact small files.
> - **d)** ANALYZE TABLE updates table statistics used by the query optimizer but does not change the physical file layout.
>
> **48. a** · §6
>
> The Lakeflow Jobs monitoring UI provides operational visibility into job execution history and pipeline health.
>
> The Runs tab helps engineering teams:
>
> - compare current runtimes against historical baselines
> - identify performance degradation trends
> - investigate failed or slow runs
> - review task execution details over time
>
> This helps teams diagnose issues such as:
>
> - increasing data volumes
> - inefficient transformations
> - resource bottlenecks
> - infrastructure-related slowdowns
>
> Monitoring historical execution trends is an important operational practice for maintaining reliable and performant data pipelines.
>
> - **a)** The Lakeflow Jobs Runs tab provides historical execution information such as runtime duration, run status, and task execution details that help identify performance trends over time.
> - **b)** DBC exports contain workspace assets and configuration information but do not provide historical execution performance metrics.
> - **c)** Cluster event history focuses on infrastructure and cluster lifecycle events rather than historical job execution trends.
> - **d)** The Spark UI is primarily used for stage-level execution analysis during individual runs rather than comparing historical job execution trends over time.
>
> **49. c** · §5
>
> Databricks Git Folders integrate directly with remote Git repositories and support standard Git development workflows.
>
> When working inside a Git Folder:
>
> - notebook changes initially exist only in the local working branch
> - changes must be committed to Git history
> - committed changes must then be pushed to the remote repository before other team members can access them
>
> A common workflow is:
>
> - Modify notebooks
> - Review changes
> - Commit changes
> - Push changes to the remote repository
> - Create a pull request if required
>
> Understanding the distinction between:
>
> - local workspace changes
> - committed changes
> - pushed remote changes
>
> is important for collaborative CI/CD workflows in Databricks.
>
> - **a)** Pulling retrieves changes from the remote repository into the local branch and does not publish local notebook changes to the remote branch
> - **b)** Branch selection affects where changes are made, but it does not automatically publish local changes to the remote repository.
> - **c)** Changes made inside a Databricks Git Folder remain local until they are committed and pushed to the remote Git repository.
> - **d)** A pull request is typically created after changes have already been pushed to the remote repository.
>
> **50. b** · §5
>
> Declarative Automation Bundles support environment-specific deployment configuration through:
>
> - variables
> - target definitions
> - target overrides
>
> This allows teams to:
>
> - reuse the same codebase across environments
> - customize deployment settings per environment
> - avoid maintaining duplicate deployment logic
>
> Common environment-specific configurations include:
>
> - catalog names
> - cluster configurations
> - schedules
> - workspace targets
>
> Using variables and target overrides improves:
>
> - deployment consistency
> - CI/CD maintainability
> - environment isolation
> - configuration management
>
> This approach is commonly used when promoting the same Lakeflow Jobs and SDP pipelines across development, test, and production environments.
>
> - **a)** Embedding environment-specific configuration directly inside notebooks reduces maintainability and complicates CI/CD workflows.
> - **b)** Declarative Automation Bundles support variables and target-specific overrides, allowing the same codebase to be reused while customizing environment-specific settings such as catalogs, clusters, and schedules.
> - **c)** Separate Git repositories increase operational complexity and do not provide centralized environment-specific deployment management.
> - **d)** Maintaining separate bundle configurations for each environment increases duplication and can lead to configuration drift.
>
> **51. b** · §6
>
> The Lakeflow Jobs UI provides DAG-based workflow visualization for monitoring orchestration behavior.
>
> The DAG view helps engineering teams:
>
> - visualize task dependencies
> - identify upstream blockers
> - monitor task execution states
> - investigate failed or delayed tasks
> - troubleshoot orchestration issues
>
> When only some downstream tables are refreshed, the DAG view helps determine whether:
>
> - upstream tasks are still running
> - failures occurred
> - dependency conditions were not met
>
> This operational visibility is important when troubleshooting complex Lakeflow Job workflows with multiple dependent tasks.
>
> - **a)** The Runs tab is useful for comparing historical execution trends and runtimes but does not specifically visualize active dependency blockers in the current workflow execution.
> - **b)** The Lakeflow Jobs DAG view visualizes task dependencies, execution states, and upstream blockers, helping identify why downstream tasks are not executing.
> - **c)** Cluster metrics can help diagnose infrastructure bottlenecks but do not directly identify workflow dependency blockers between Lakeflow Job tasks.
> - **d)** The Spark UI provides stage-level execution details for Spark workloads but does not visualize Lakeflow Job task dependencies or orchestration blockers.
>
> **52. c** · §5
>
> Declarative Automation Bundles are used to package, configure, and deploy Databricks workspace assets across environments.
>
> Bundles commonly manage:
>
> - Lakeflow Jobs
> - Lakeflow Spark Declarative Pipelines
> - notebooks
> - deployment configurations
> - environment settings
>
> Bundles help teams:
>
> - standardize deployments
> - reuse the same codebase across environments
> - support CI/CD workflows
> - reduce manual deployment effort
> - avoid environment drift
>
> This approach improves deployment consistency and operational maintainability across development, test, and production environments.
>
>
> - **a)** Using a shared common workspace reduces environment isolation and does not provide proper environment-specific deployment management.
> - **b)** Databricks Git Folders support source control collaboration but do not package and deploy workspace assets across environments.
> - **c)** Declarative Automation Bundles package workspace assets and deployment configurations together, enabling consistent CI/CD-based deployments across environments.
> - **d)** Manual DBC export and import processes are difficult to maintain and do not support scalable CI/CD deployment workflows.
>
> **53. d** · §1
>
> The company is trying to modernize its analytics platform while reducing the operational complexity caused by maintaining separate systems for reporting, streaming analytics, and machine learning workloads.
>
> A Lakehouse architecture allows organizations to use cloud object storage as the foundation for multiple workload types while adding capabilities such as:
>
> - transactional reliability
> - centralized governance
> - support for both streaming and batch processing
> - reduced data duplication across teams
>
> This enables organizations to work from a more consistent and governed source of data without maintaining separate copies across multiple platforms.
>
> - **a)** Synchronizing data between platforms may reduce some inconsistencies, but this approach still relies on duplicated datasets and separate systems, increasing operational complexity and governance challenges.
> - **b)** Although this approach uses modern cloud storage, teams still manage independent governance and processing workflows. This continues operational fragmentation and does not provide the unified data management capabilities of a Lakehouse architecture.
> - **c)** This approach continues maintaining separate platforms for different workloads, which does not solve the company’s existing problems around duplicated datasets, fragmented governance, and inconsistent business metrics.
> - **d)** A Lakehouse architecture combines the scalability and flexibility of cloud object storage with the reliability and management capabilities needed for analytics, streaming, and machine learning workloads. Delta Lake provides transactional reliability and unified support for multiple workload types from the same underlying data.
>
> **54. b** · §7
>
> Column masking functions are used to dynamically determine what value should be returned to a user when they query a sensitive column.
>
> In this example, the function uses is_account_group_member('medical_staff') to check whether the current user belongs to the medical_staff group.
>
> If the user is a member of that group, the function returns the original diagnosis value. Otherwise, it returns the masked value REDACTED.
>
> This approach allows all users to query the same table while ensuring that only authorized users can view sensitive information in the diagnosis column. Users who are not members of the medical_staff group still see the row, but the sensitive column va
>
> - **a)** The logic is reversed. Members of the medical_staff group would see REDACTED, while all other users would see the actual diagnosis value.
> - **b)** This function correctly returns the diagnosis value for members of the medical_staff group and returns REDACTED for all other users.
> - **c)** This example uses an invalid function call and also reverses the required masking logic.
> - **d)** is_user_group_member() is not a valid Databricks SQL function for checking group membership.
>
> **55. c** · §1
>
> The problem in this scenario is unnecessary cost caused by SQL warehouses remaining active even when no dashboard queries are running.
>
> Auto Stop directly addresses this issue by automatically stopping SQL warehouses after inactivity is detected. This helps organizations reduce idle compute costs while still allowing warehouses to restart automatically when new queries arrive.
>
> The question also tests the distinction between SQL warehouse terminology and cluster-based compute terminology. SQL warehouses use Auto Stop, while cluster-based compute uses Auto Termination.
>
> - **a)** Auto Scaling automatically adjusts compute resources based on workload demand. While this can improve performance and resource utilization, it does not stop SQL warehouses during idle periods.
> - **b)** Auto Termination is associated with all-purpose compute, not SQL warehouses. The SQL warehouse equivalent feature is Auto Stop.
> - **c)** Auto Stop is correct because it automatically stops SQL warehouses after a configured period of inactivity. This helps reduce unnecessary compute costs caused by idle SQL warehouses remaining active outside business hours.
> - **d)** Photon improves query execution performance for supported SQL workloads. It helps accelerate query processing but does not reduce costs caused by idle SQL warehouses remaining active.
