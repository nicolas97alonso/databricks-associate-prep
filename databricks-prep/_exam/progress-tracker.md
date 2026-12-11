---
tags: [databricks, certification, tracker]
---

# ✅ Progress Tracker

## Sources ingested
- [x] Course 01 — Data Ingestion with Lakeflow Connect (quiz 17/20)
- [x] Course 02 — Deploy Workloads with Lakeflow Jobs (quiz 20/20)
- [x] Course 03 — Build Data Pipelines with Apache Spark Declarative Pipelines (quiz 20/20)
- [x] Course 04 — DevOps Essentials for Data Engineering (quiz 20/20)
- [x] Course 05 — Data Interoperability with Unity Catalog (quiz 18/20)
- [x] Ramesh Retnasamy, Udemy "Ultimate Prep" — full slide deck V7, merged into the topics
- [x] Ramesh Retnasamy, Udemy "Ultimate Prep" — course notebooks (`dea-course-v5.dbc`, 83 notebooks), merged into the topics
- [ ] Bought practice exams → mocks 03+ (Ramesh practice exam 1 = mock 03, exam 2 = mock 04, done)

## Exam section coverage
- [x] [[01-platform/00-overview|§1 Platform]] (6%)
- [x] [[02-ingestion/00-overview|§2 Data Ingestion and Loading]] (21%)
- [ ] [[03-transformation/00-overview|§3 Transformation and Modeling]] (22%) — *SQL + PySpark cleaning, dedupe, pivot, JSON/explode, aggregations now from the Ramesh notebooks; tuning params and broadcast joins only from mock traps*
- [x] [[04-lakeflow-jobs/00-overview|§4 Lakeflow Jobs]] (16%)
- [x] [[05-cicd/00-overview|§5 CI/CD]] (10%) — *thin: DAB variables/targets/overrides + `databricks bundle` CLI were only named in Course 04*
- [x] [[06-troubleshooting/00-overview|§6 Troubleshooting]] (10%) — *gap: cluster startup failures, library conflicts, OOM (no course)*
- [x] [[07-governance/00-overview|§7 Governance and Security]] (15%) — *DENY resolved from the docs: no SQL DENY, only ABAC DENY policies (Beta)*

## Mock scores
| Mock | Date | Score | Misses |
|------|------|-------|--------|
| 01 (official, 45) | | | |
| 02 (official, 35) | | | |
| Exam guide samples (10) | 2026-12-10 | 8/10 | §6 1/2 (Q1 skew in groupBy) · §7 1/2 (Q8 undo SET MANAGED) · rest all right |
| 03 (Ramesh practice 1, 55) | 2026-11-24 | 39/55 (70%), 1:30 | §1 6/9 · §2 5/9 · §3 8/11 · §4 6/6 · §5 4/5 · §6 4/6 · §7 6/9 |
| 04 (Ramesh practice 2, 55) | 2026-12-02 | 48/55 (87%) | §1 9/9 · §2 7/7 · §3 11/13 · §4 5/6 · §5 6/6 · §6 4/5 · §7 6/9 |

## Study log
| Date | What I did | Notes |
|------|-----------|-------|
| 2026-10-19 | Built vault, Course 01 notes + quiz | Scored 17/20 on quiz |
| 2026-10-22 | Course 02 (Lakeflow Jobs) notes + quiz + 25 practice Qs | Scored 20/20 on quiz |
| 2026-11-04 | Course 03 (Spark Declarative Pipelines) notes + quiz + 36 practice Qs | Scored 20/20 on quiz — no misses |
| 2026-11-04 | Course 04 (DevOps Essentials) notes + quiz + 30 practice Qs | Scored 20/20 on quiz. Didn't get the SDP-expectations integration test code (decorators, synthetic data) → explained in [[05-cicd/02-testing#Integration test as an SDP table with expectations\|§5 notes]] |
| 2026-11-11 | Course 05 (Data Interoperability with UC) notes + quiz + 40 practice Qs | Scored 18/20. Missed Iceberg v3 deletion vectors + service principal definition. Most of the course (Iceberg REST, Snowflake, EMR, Glue, federation) is outside the blueprint; the exam parts are managed/external tables, conversion, privileges, Liquid Clustering, Predictive Optimization |
| 2026-11-11 | Checked the Aug 6, 2026 exam guide: same exam (published May 4, 2026), same objectives. Picked Course 06 = Ramesh Ultimate Prep (gap sections), skipped free Governance course | Exam date 2026-12-15. Biggest gap: §3 (22%) |
| 2026-11-12 | Course 06 (Ramesh): Lakehouse Platform + Workspace Components (architecture, compute) → §1 notes + 16 practice Qs. Built question bank (272 Qs) + 2 mock exams | §1 now covered. Next: Spark Querying + Transforming (§3) |
| 2026-11-17 | Mock 01 report: 37/45 (82%). Missed: audit-log delivery (EX-Q3), workload patterns, job vs task parameter, DAB flow, sync destination | Report in `mock-exams/mock-01-report_2026-11-17.md` |
| 2026-11-17 | External mock exam found online (X1): 36/45 (80%), 33:04 of 90:00. §3 5/10, §7 5/7, §6 3/4, rest ≥ 6/7. Added as `mock-03.md` + 19 code-reading variants; bank now 336 Qs | Next: drill the X1 weak spots above, then mock 02 |
| 2026-11-18 | Course 06 completed from the full slide deck (V7, 425 slides): §2–§7 notes + 48 new practice Qs (C6-P17…P64); bank now 384 Qs. Mock 06 built | Next: Udemy practice exam, mock 02 |
| 2026-11-25 | Vault reorganized by exam section; Ramesh merged into the topics. Deleted the old mocks 01–06, their reports, and every non-official question. Bank = 105 official questions (80 in the blueprint). New mocks: 01 (45, weighted) + 02 (35) | Next: bought practice exams |
| 2026-11-25 | Ramesh practice exam 1 (taken 2026-11-24, 39/55) added as mock 03. Gaps from it added to the notes: SQL warehouse Auto Stop, job compute vs serverless, Delta Lake vs DLT, `processingTime` vs `continuous`, Auto Loader schema evolution vs `mergeSchema`, DB connector vs Auto Loader, SQL UDF syntax, column mask syntax + `is_account_group_member`, REVOKE with other groups, no `bundle verify`, Predictive Optimization vs manual OPTIMIZE | |
| 2026-11-30 | Ramesh course notebooks (`dea-course-v5.dbc`) merged. Added: JSON string → struct → explode flow, new §3 file `06-sql-transformations` (profiling, dedupe, dates/strings, PIVOT, higher-order functions), time travel / RESTORE / INSERT OVERWRITE vs CREATE OR REPLACE, UC set-up SQL, Auto Loader `schemaHints` / `pathGlobFilter`, JDBC + federation SQL, row filters on Dedicated compute. Fixed: `delimiter` is a valid alias of `sep` | |
| 2026-11-30 | Rewrote the 8 overviews: TL;DR says what the section tests, facts grouped under the note they come from, one fact per bullet, no fact repeated across sections. §1 now states the compute plane, not only the control plane | |
| 2026-12-02 | Ramesh practice exam 2 added as mock 04 (48/55). Gaps added to the notes: `right` / `full` join, full Run-if list (all done, at least one failed, all failed) | |
| 2026-12-10 | Exam guide (updated 2026-08-06) sample questions: 8/10. Bank: EX-Q1 and EX-Q4 replaced by the new versions (salting; serverless SQL warehouse), EX-Q6…Q10 added → 110 questions, 85 in the blueprint. Notes: AQE skew handling is joins only, groupBy skew → salt; `UNSET MANAGED` details (14 days) and not `SET EXTERNAL`; `BUNDLE_VAR_<name>` for secrets; "Timed out" → raise the task run-duration threshold; serverless SQL warehouse for many ad hoc SQL users; file arrival = no empty runs | Mocks 01–02 still show the old EX-Q1 / EX-Q4 answers |
| 2026-12-10 | Rechecked the exam guide page: still the August 2026 guide, no exam change announced. §7 checked against docs.databricks.com: write needs `MODIFY` + `SELECT`; grant-per-need table (table vs schema, `BROWSE`, `MANAGE`, `ALL PRIVILEGES` exclusions); no SQL `DENY` (only ABAC DENY policies, Beta); RBAC vs ABAC; ABAC `CREATE POLICY` syntax, governed tags, requirements; table-level mask/filter rules | |
| 2026-12-10 | Added `end-to-end-project.md`: one project through all 7 sections, with an objective checklist | YAML and Python blocks parse; not run on a workspace |
