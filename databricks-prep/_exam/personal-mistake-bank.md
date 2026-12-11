---
tags: [databricks, certification, revision]
---

# Personal mistake bank — Monday 14 December

> [!info] Evidence and scope
> Based on [[_exam/progress-tracker|Progress tracker]] and the [[_exam/exam-blueprint-may-2026|August-updated blueprint]]. Latest Ramesh mock: 48/55; official samples: 8/10. The tracker identifies some individual misses but not all seven latest mock errors. The questions below are original drills, not actual exam items. Mark a concept mastered only when you can answer and explain why the alternatives fail.

## P0 — Confirmed official sample misses (10 December)

- [ ] **Skewed aggregation** (§6, Q1). One groupBy task has 5 GB shuffle read while median is 400 MB; AQE already enabled. What changes? → Salt the hot key, partial aggregate, then combine without salt. AQE skew join optimization is not a general cure for aggregation skew. More executors alone do not split the hot key. [[06-troubleshooting/02-spark-ui-bottlenecks]]
- [ ] **Undo table conversion** (§7, Q8). An external Delta table was converted with SET MANAGED last week. How revert? → ALTER TABLE t UNSET MANAGED, within the documented 14-day rollback window and subject to feature prerequisites. Not SET EXTERNAL (foreign conversion), not RESTORE (data version). [[07-governance/01-table-types]]

## P1 — Governance (6/9 in both recorded Ramesh mocks)

- [ ] Analyst can SELECT on a table but lacks USE SCHEMA. Query? → Fails; also needs USE CATALOG and USE SCHEMA.
- [ ] User belongs to A and B; both grant SELECT. REVOKE from A. Access? → Remains via B (also check inherited grants and ownership).
- [ ] New tables should automatically be readable. → Grant SELECT on schema plus USE privileges; no wildcard table name.
- [ ] Discover metadata without data access. → BROWSE on catalog. MANAGE administers grants; does not itself confer SELECT.
- [ ] Only finance can see full card numbers. → Column mask UDF with is_account_group_member; return compatible type. Not row filter.
- [ ] Country-specific rows across hundreds of tagged tables. → Governed tags + ABAC policy, rather than manually attaching filters everywhere.
- [ ] Drop external table vs managed table. → External files remain; managed data lifecycle controlled by UC (recovery window, eventual deletion).
- [ ] Automated principal for jobs and CI/CD. → Service principal, not storage credential or human account.
- [ ] DENY in syllabus. → UC object privileges use GRANT/REVOKE; distinguish legacy table ACL DENY and documented ABAC deny policies. Do not invent a UC table-level DENY statement.
- [ ] ALL PRIVILEGES. → Applicable privileges, not MANAGE or EXTERNAL USE privileges (see current privilege reference).
Sources: [[07-governance/02-access-control]], [[07-governance/03-row-column-security]], [[07-governance/01-table-types]].

## P1 — Transformation (11/13 latest mock; exact two misses not logged)

- [ ] Sort by timestamp then dropDuplicates(key). Latest guaranteed? → No. Use row_number with timestamp and deterministic tie-breaker.
- [ ] Left/right/full join: left preserves left; right preserves right; full preserves both. Duplicate join keys can multiply rows.
- [ ] DataFrame union vs SQL UNION. → DataFrame union retains duplicates and aligns by position. unionByName aligns names; SQL UNION distinct.
- [ ] Array NULL, [], [1,2]: explode produces 2 rows; explode_outer produces 4 (two NULLs plus two elements).
- [ ] count(*) vs count(column). → All rows vs non-null column values. approx_count_distinct estimates cardinality.
- [ ] Raw JSON string containing array of structs. → from_json with explicit schema, then explode/posexplode as needed; avoid accidental Cartesian product of independent arrays.
- [ ] Validating source without losing bad rows. → warn retains, drop removes, fail fails the affected flow/update; quarantine needs explicit design.
- [ ] CDC update arrives late with lower sequence. → AUTO CDC uses logical sequence, not arrival order; SCD2 keeps history.
- [ ] Delta streaming source gets UPDATE/DELETE. → Append-only read is not a general change feed; use CDF or appropriate CDC strategy; skipChangeCommits skips changed commits rather than propagating updates.
Sources: [[03-transformation/02-pyspark-dataframes]], [[03-transformation/05-cdc-scd]], [[03-transformation/04-data-quality-expectations]], [[02-ingestion/04-semi-structured-json]].

## P1 — Troubleshooting and jobs

- [ ] Even task durations but significant disk spill. → Reduce per-task memory pressure, tune shuffle partitions or memory per core; salting is for skew.
- [ ] Small dimension join causes huge shuffle. → Broadcast if safely small; inspect plan and AQE.
- [ ] Many tiny files. → OPTIMIZE compaction; predictive optimization automates eligible UC managed tables.
- [ ] Timed Out task needs longer. → Increase timeout, not retry count or warning-only duration threshold.
- [ ] Failed middle task with downstream tasks. → Repair run, select failed/dependent tasks; successful unrelated tasks need not rerun. Persist job definition fixes separately.
- [ ] Run cleanup regardless of upstream success. → All done. If/Else tests values, Run if tests dependency outcomes; For each iterates an input array.
Sources: [[06-troubleshooting/02-spark-ui-bottlenecks]], [[06-troubleshooting/04-delta-optimization]], [[04-lakeflow-jobs/04-control-flow-retries-repair]].

## P2 — Earlier recorded gaps (regression checks)

- [ ] SQL warehouse inactivity → Auto Stop; classic cluster → auto-termination.
- [ ] Need a specific runtime and isolated scheduled compute → classic job compute.
- [ ] Delta Lake storage format vs DLT/SDP pipeline framework.
- [ ] Auto Loader schema inference/evolution vs Delta writer mergeSchema; schemaLocation vs checkpointLocation.
- [ ] Auto Loader processes files, not JDBC database rows; Lakeflow Connect managed connector where supported.
- [ ] COPY INTO skips previously loaded files, not business-key duplicates in new files.
- [ ] Bundle CLI validate → deploy → run; no bundle verify. Environment override BUNDLE_VAR_<name>; runtime secrets should use a secret reference rather than materializing a password into deployed config.
- [ ] Job parameters vs task parameters vs task values; dynamic references use double braces.
- [ ] Audit-log delivery sample: JSON; typically under 15 minutes once delivery starts; later deliveries can overwrite. Specific sample scenario, not universal latency promise.
- [ ] File arrival trigger vs schedule: irregular files, no empty polling job → file arrival.
- [ ] Integration-test expectation: a fail expectation can turn an invalid fixture into a failing pipeline test.

## Final self-check

Friday: governance and two confirmed official misses. Saturday: predict outputs and practice selected weak tasks. Sunday: fresh timed mock and add only genuine remaining misses here. Monday: reread unchecked items, not the entire vault.

> [!warning] Existing tracker caveat
> Mock 01–02 may contain outdated official sample Q1/Q4 versions per the tracker. Use the August-updated blueprint for those official sample answers. Do not interpret repeated familiar questions as fresh performance.
