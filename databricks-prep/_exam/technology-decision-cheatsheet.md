---
tags: [databricks, certification, revision]
---

# Technology decision cheat sheet

Companion to [[_exam/exam-blueprint-may-2026|Exam blueprint]] and [[_exam/personal-mistake-bank|Mistake bank]]. Choose according to source, semantics, latency, operational burden, governance and target state.

## Ingestion (21%)

| Requirement | Choose | Why / trap |
|---|---|---|
| One-off bounded files into a new table | CTAS + read_files | Not incremental tracking |
| Scheduled incremental file drops, modest file counts | COPY INTO | File-level idempotency, not row deduplication |
| Huge file counts, new files, schema evolution | Auto Loader | Persistent checkpoint; supports AvailableNow or micro-batch |
| SQL declarative incremental file ingestion | Streaming table + STREAM read_files | Auto Loader under the hood |
| Supported enterprise DB/SaaS, managed incremental ingestion | Lakeflow Connect managed connector | Database gateway where required, not Auto Loader |
| Custom DB extraction or unsupported API | JDBC / REST notebook + Jobs | Own watermarks, retry, pagination, secrets and deletes |
| Query external DB without copying | Lakehouse Federation | Remote query, not ingestion |
| Local file, manual upload | Upload to volume/table | Not production ingestion automation |

**Three independent decisions:** source delivery (snapshot/change/events), processing (bounded/streaming), target write (append/overwrite/upsert). Batch can be incremental; streaming need not run continuously.

[[02-ingestion/01-lakeflow-connect]] · [[02-ingestion/02-cloud-storage-auto-loader]]

## Delta and transformation (22%)

| Requirement | Choose |
|---|---|
| Append raw delivered versions | INSERT INTO / append writer |
| Replace entire data, preserve compatible schema | INSERT OVERWRITE |
| Replace data and table definition while preserving Delta history | CREATE OR REPLACE TABLE |
| Insert/update/delete by business key | MERGE INTO; deduplicate source first |
| Capture actual Delta row changes | Change Data Feed (enable where required) |
| Declarative ordered change events, current state | AUTO CDC, SCD1 |
| Ordered change events, historical versions | AUTO CDC, SCD2 |
| Incremental append-only transformation | Streaming table |
| Join/aggregate current upstream state | Materialized view (incremental when eligible) |
| Virtual reusable query | View |
| Internal pipeline intermediate | Temporary view |
| Data quality monitor without dropping | Expect / warn |
| Reject invalid rows | Expect or drop; quarantine separately if required |
| Stop affected update on bad data | Expect or fail |
| Keep latest per key | row_number + deterministic order |
| Remove exact row duplicates | distinct |
| Small dimension enrichment | Broadcast join if safe |
| Preserve null/empty parent arrays | explode_outer |

[[03-transformation/03-declarative-pipelines]] · [[03-transformation/05-cdc-scd]] · [[03-transformation/02-pyspark-dataframes]]

## Compute and orchestration (6% + 16%)

| Requirement | Choose |
|---|---|
| Interactive collaborative exploration | All-purpose or serverless notebook compute |
| Scheduled job with specific runtime / VM | Classic job compute |
| Minimal infrastructure management | Serverless where supported |
| BI / concurrent SQL analysts | SQL warehouse with autoscaling |
| Irregular file arrival | File arrival trigger |
| Upstream Delta table changes | Table update trigger (where supported) |
| Fixed calendar cadence | Scheduled trigger |
| Branch by data value | If/Else |
| Branch by upstream outcome | Run if |
| Iterate array of dates/regions | For each |
| Transient failure | Retry policy |
| Resume failed workflow without unrelated work | Repair run |
| Multi-task workflow | Lakeflow Jobs DAG |
| Declare dataset dependencies and transformations | SDP pipeline |

[[01-platform/02-compute]] · [[04-lakeflow-jobs/00-overview]]

## CI/CD (10%)

Git Folders = version control and collaboration. Declarative Automation Bundles = declarative deployable resources and environment overrides. Databricks CLI = validate, deploy, run. Jobs run identity = service principal for automation where appropriate. Secret scope = runtime credential retrieval; bundle variables are configuration, not inherently a secret store.

[[05-cicd/03-bundles-dabs]]

## Troubleshooting (10%)

| Symptom | First choice |
|---|---|
| Small files | OPTIMIZE |
| Selective filters scan too many files | Liquid clustering / data skipping |
| Automatic maintenance on UC managed tables | Predictive optimization |
| One hot join partition | AQE skew join handling |
| One hot groupBy key, AQE already on | Salt, partial aggregation, combine |
| Even tasks spill | More/smaller shuffle partitions or more memory per core |
| Driver OOM | Avoid collecting large data; driver memory if justified |
| Executor OOM | Partition size/skew/memory per task; inspect Spark UI |
| Task timeout | Increase timeout if workload duration justified |
| Need previous Delta version | Time travel; RESTORE to change current state |
| Need reclaim obsolete files | VACUUM (retention affects recovery/time travel) |

[[06-troubleshooting/00-overview]]

## Governance (15%)

| Requirement | Choose |
|---|---|
| UC controls lifecycle and optimization | Managed table |
| Keep existing files after DROP | External table |
| Federated external catalog/source | Foreign table |
| Govern arbitrary files | Volume |
| Authenticate cloud storage access | Storage credential |
| Authorize cloud path using credential | External location |
| Discover metadata without reading | BROWSE |
| Read data | USE CATALOG + USE SCHEMA + SELECT |
| Modify table data | Usage privileges + SELECT + MODIFY |
| Read all future tables | SELECT at schema/catalog scope |
| Hide values, keep columns | Column mask |
| Hide rows | Row filter |
| Custom restricted query | Dynamic view |
| Scale policies by governed tags | ABAC |
| Share governed data externally | Delta Sharing |
| Convert external to managed | SET MANAGED |
| Undo supported recent conversion | UNSET MANAGED (14-day window) |

[[07-governance/00-overview]]
