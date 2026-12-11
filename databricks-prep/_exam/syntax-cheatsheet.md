---
tags: [databricks, certification, revision]
---

# Exact syntax cheat sheet

Exam-oriented patterns from the topic notes; placeholders must be replaced with actual objects. SQL examples are illustrative, not Wanderbricks implementation solutions. Check runtime/compute prerequisites before running.

## Unity Catalog and Delta

~~~sql
CREATE CATALOG IF NOT EXISTS dev MANAGED LOCATION 'abfss://managed@account.dfs.core.windows.net/catalog/';
CREATE SCHEMA IF NOT EXISTS dev.bronze;
CREATE TABLE IF NOT EXISTS dev.bronze.t (id BIGINT, amount DECIMAL(15,4)) USING DELTA;
CREATE TABLE dev.bronze.ext (id BIGINT) USING DELTA LOCATION 'abfss://landing@account.dfs.core.windows.net/ext/';
CREATE VOLUME IF NOT EXISTS dev.bronze.state;
CREATE EXTERNAL VOLUME IF NOT EXISTS dev.bronze.files LOCATION 'abfss://landing@account.dfs.core.windows.net/files/';
DESCRIBE HISTORY dev.bronze.t;
SELECT * FROM dev.bronze.t VERSION AS OF 2;
RESTORE TABLE dev.bronze.t VERSION AS OF 2;
INSERT OVERWRITE TABLE dev.bronze.t SELECT id, amount FROM source;
ALTER TABLE dev.bronze.ext SET MANAGED;
ALTER TABLE dev.bronze.ext UNSET MANAGED;
~~~
Managed LOCATION is for catalog/schema, LOCATION for external tables/volumes. UNSET MANAGED is rollback of supported recent conversion, not general conversion of arbitrary managed tables. [[01-platform/01-architecture-delta-uc]] · [[07-governance/01-table-types]]

## File ingestion

~~~sql
CREATE TABLE dev.bronze.once AS SELECT * FROM read_files('/Volumes/dev/landing/files/', format => 'csv', header => true);

COPY INTO dev.bronze.t
FROM '/Volumes/dev/landing/files/'
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true')
COPY_OPTIONS ('mergeSchema' = 'true');
~~~
COPY OPTIONS control ingestion; FORMAT OPTIONS control parsing. COPY INTO defaults to skipping previously loaded files; force overrides tracking. New files can carry duplicate keys.

~~~python
df = (spark.readStream.format("cloudFiles")
      .option("cloudFiles.format", "json")
      .option("cloudFiles.schemaLocation", schema_path)
      .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
      .load(source_path))
query = (df.writeStream
         .option("checkpointLocation", checkpoint_path)
         .option("mergeSchema", "true")
         .trigger(availableNow=True)
         .toTable("dev.bronze.events"))
~~~
Schema location tracks source schema; checkpoint tracks progress/state; writer mergeSchema permits compatible target evolution. addNewColumns assumes schema inference rather than a fully supplied schema. A schema-change failure can require restart. Do not use the same checkpoint for unrelated queries. Managed notifications: cloudFiles.useManagedFileEvents; classic: cloudFiles.useNotifications; prerequisites differ. [[02-ingestion/02-cloud-storage-auto-loader]]

## Delta MERGE and CDF

~~~sql
MERGE INTO target AS t
USING source_deduplicated AS s ON t.id = s.id
WHEN MATCHED AND s.deleted THEN DELETE
WHEN MATCHED THEN UPDATE SET t.amount = s.amount
WHEN NOT MATCHED AND NOT s.deleted THEN INSERT (id, amount) VALUES (s.id, s.amount);

ALTER TABLE target SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
SELECT * FROM table_changes('target', 2);
~~~
Ensure a deterministic source version per key; absent incremental rows do not imply deletes. CDF returns change metadata including _change_type, _commit_version, _commit_timestamp. [[02-ingestion/05-merge-into]]

## PySpark and SQL transformations

~~~python
from pyspark.sql import functions as F, Window

df.select("id", "amount").filter(F.col("amount") > 0)
df.dropna(subset=["id"]).fillna({"status": "UNKNOWN"})
df.withColumn("amount", F.col("amount").cast("decimal(15,4)"))
a.join(b, ["id"], "left")
a.join(F.broadcast(b), "id")
a.unionByName(b, allowMissingColumns=True)
df.distinct()
df.dropDuplicates(["id"])  # arbitrary surviving version
w = Window.partitionBy("id").orderBy(F.col("updated_at").desc(), F.col("event_id").desc())
df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
df.withColumn("parsed", F.from_json("payload", "items ARRAY<STRUCT<id: BIGINT, qty: INT>>"))
df.select("id", F.explode_outer("parsed.items").alias("item"))
df.groupBy("id").agg(F.count("*"), F.avg("amount"), F.approx_count_distinct("event_id"))
~~~
Each transformation returns a new DataFrame; assign it or chain it. For conflicting rows with identical order keys, establish a meaningful tie-breaker rather than assuming row_number solves ambiguity.

~~~sql
SELECT * FROM t QUALIFY row_number() OVER (PARTITION BY id ORDER BY updated_at DESC, event_id DESC) = 1;
SELECT transform(items, x -> x.qty) FROM t;
SELECT filter(items, x -> x.qty > 0) FROM t;
SELECT try_cast(amount AS DECIMAL(15,4)) FROM t;
~~~
[[03-transformation/02-pyspark-dataframes]] · [[03-transformation/06-sql-transformations]]

## Declarative pipelines (SQL + modern Python)

~~~sql
CREATE OR REFRESH STREAMING TABLE bronze_events
AS SELECT *, _metadata.file_path AS source_file
FROM STREAM read_files('/Volumes/dev/landing/files/', format => 'json');

CREATE OR REFRESH STREAMING TABLE silver_events (
  CONSTRAINT valid_id EXPECT (id IS NOT NULL) ON VIOLATION DROP ROW
) AS SELECT * FROM STREAM bronze_events;

CREATE OR REFRESH MATERIALIZED VIEW gold_counts
AS SELECT id, count(*) AS n FROM silver_events GROUP BY id;

CREATE OR REFRESH STREAMING TABLE customers_current;
CREATE FLOW customer_changes AS AUTO CDC INTO customers_current
FROM STREAM(customer_events)
KEYS (customer_id)
APPLY AS DELETE WHEN operation = 'DELETE'
SEQUENCE BY STRUCT(updated_at, event_id)
COLUMNS * EXCEPT (operation)
STORED AS SCD TYPE 1;
~~~
SCD2: STORED AS SCD TYPE 2; current rows have __END_AT IS NULL. Plain EXPECT warns, ON VIOLATION DROP ROW rejects, ON VIOLATION FAIL UPDATE fails affected update. MV query uses no STREAM keyword.

~~~python
from pyspark import pipelines as dp

@dp.table
@dp.expect_or_drop("valid_id", "id IS NOT NULL")
def silver_events():
    return spark.readStream.table("bronze_events")

@dp.materialized_view
def gold_counts():
    return spark.read.table("silver_events").groupBy("id").count()

dp.create_streaming_table("customers_current")
dp.create_auto_cdc_flow(
    target="customers_current", source="customer_events",
    keys=["customer_id"], sequence_by=F.struct("updated_at", "event_id"),
    apply_as_deletes=F.expr("operation = 'DELETE'"),
    except_column_list=["operation"], stored_as_scd_type=1)
~~~
Legacy exam syntax: import dlt, @dlt.table, dlt.apply_changes, APPLY CHANGES INTO; recognize both generations. [[03-transformation/03-declarative-pipelines]] · [[03-transformation/05-cdc-scd]]

## Permissions, masking and filtering

~~~sql
GRANT USE CATALOG ON CATALOG dev TO analysts;
GRANT USE SCHEMA, SELECT ON SCHEMA dev.gold TO analysts;
REVOKE SELECT ON SCHEMA dev.gold FROM analysts;
SHOW GRANTS ON TABLE dev.gold.sales;

CREATE FUNCTION dev.gold.mask_email(v STRING)
RETURN CASE WHEN is_account_group_member('finance') THEN v ELSE '***' END;
ALTER TABLE dev.gold.sales ALTER COLUMN email SET MASK dev.gold.mask_email;

CREATE FUNCTION dev.gold.region_filter(region STRING)
RETURN is_account_group_member('admins') OR region = 'ES';
ALTER TABLE dev.gold.sales SET ROW FILTER dev.gold.region_filter ON (country);
~~~
Mask attaches to column, row filter attaches to table with ON (columns). Usage privileges still required. For tag-based ABAC policy syntax see [[07-governance/03-row-column-security]].

## Optimization

~~~sql
OPTIMIZE dev.bronze.t;
VACUUM dev.bronze.t DRY RUN;
ALTER TABLE dev.bronze.t CLUSTER BY (id);
OPTIMIZE dev.bronze.t FULL;
ALTER SCHEMA dev.bronze ENABLE PREDICTIVE OPTIMIZATION;
DESCRIBE DETAIL dev.bronze.t;
~~~
Liquid clustering and ZORDER/partitioning are alternative layouts; FULL requires supported runtime. VACUUM can remove files needed for old versions. [[06-troubleshooting/04-delta-optimization]]

## Jobs and bundles

~~~python
dbutils.jobs.taskValues.set(key="row_count", value=42)
~~~
Job dynamic references: {{tasks.check_rows.values.row_count}}, {{job.parameters.environment}}, {{input}} for For each. SDP config substitution uses ${key}; bundles use ${var.name}.

~~~yaml
bundle:
  name: exam_revision
variables:
  catalog:
    default: dev
targets:
  dev:
    default: true
    mode: development
  prod:
    mode: production
    variables:
      catalog: prod
resources:
  jobs:
    example:
      name: example-${var.catalog}
      tasks:
        - task_key: transform
          notebook_task:
            notebook_path: ./transform.py
~~~
Illustrative serverless notebook task; deployment requires a real notebook and workspace/auth configuration. 
~~~bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev example
~~~
BUNDLE_VAR_catalog supplies a variable override. Do not deploy raw DB passwords as resource configuration; prefer runtime secret references. [[05-cicd/03-bundles-dabs]] · [[04-lakeflow-jobs/03-parameters-task-values]]
