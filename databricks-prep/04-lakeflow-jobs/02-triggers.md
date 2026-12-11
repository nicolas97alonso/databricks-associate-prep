---
tags: [databricks, notes, lakeflow-jobs]
---

# Triggers

## Triggers

> A **trigger** = rule that auto-starts a job run based on a condition/schedule.

| Trigger | Fires when | Best for |
|---------|-----------|----------|
| **Scheduled** | set times/intervals (UI or **cron**) | predictable recurring (daily ETL, weekly reports) |
| **File Arrival** | new files in S3 / Azure Storage / GCS / **UC Volumes** | event-driven, irregular ingestion; runs **only when new files land** → no idle compute, no empty runs (unlike scheduled polling or continuous) |
| **Continuous** | starts new run as soon as previous finishes/fails; **built-in retry** | streaming / always-on |
| **Manual (None)** | on demand (UI/API/CLI/SDK/DABs) | dev, debugging, backfills |
| **Table Update** | monitored UC tables change (insert/update/delete/merge) | real-time orchestration, replaces cron |

> [!tip] Exam framing — **time-based vs data-driven**
> - **Time-based**: scheduled / continuous → fixed cadence.
> - **Data-driven**: **file arrival + table update** → react to data availability.

### Table Update trigger config

1. Select **Table update** trigger.
2. Add **up to 10 tables** (UC-managed Delta/Iceberg, external UC tables, materialized views, streaming tables).
3. Condition: **Any table updated** (first change) or **All tables updated** (after all change).
4. Advanced: **Min time between triggers** (prevent over-triggering) + **Wait after last change** (let all data land).
