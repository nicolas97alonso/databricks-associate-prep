---
tags: [databricks, notes, off-blueprint]
---

# Off-blueprint: Iceberg and interoperability

> [!note] No exam objective covers this. Know it only well enough to recognize it in an answer option.

## Why interoperability matters

Organizations run many data technologies across clouds, on-prem and SaaS. Copying data between them costs money, adds complexity and increases disclosure risk. Separate governance per platform causes compliance gaps.

**The 4 recurring blockers:**

| Blocker | What goes wrong | Impact |
|---|---|---|
| **Format incompatibility** | proprietary formats lock data to one engine; metadata and schema-evolution rules differ | data silos, less flexibility |
| **Data access barriers** | each system has its own auth, credential flow, permission model, SDK | low productivity, slow integration |
| **Governance fragmentation** | policies re-implemented per platform; lineage stops at system edges; scattered audit | compliance risk, audit gaps |
| **Operational complexity** | separate tooling/runtimes per platform; specialist skills; config drift | higher cost, slower delivery |

**Business value of removing silos:** lower storage cost (no duplicates → also supports **data minimization / GDPR**), faster time-to-insight, more productive teams, future-proof and multi-cloud architecture.

The building blocks: **open table formats** + **one governance layer (Unity Catalog)**.

---

## Open table formats: Delta and Iceberg

### Evolution

Raw files (no guarantees, schema-on-read) → **columnar** (Parquet / ORC, faster) → **open table formats** (Delta Lake, Apache Iceberg: ACID, time travel, cross-engine) → **unified governance** (Unity Catalog).

Both formats = columnar files (Parquet/ORC) + a **transaction log / metadata layer** → ACID, schema evolution, time travel, versioning, consistent reads during concurrent writes, batch + streaming.

### Anatomy of an Iceberg table

```
my_iceberg_table/
├── metadata/
│   ├── version-hint.text     ← points to the current metadata version
│   ├── v1.metadata.json      ← table state: schema, partition spec, snapshots
│   ├── v2.metadata.json
│   ├── snap-xxx.avro         ← manifest LIST (one per snapshot)
│   └── xxx-m0.avro           ← manifest FILE (data files + per-file stats)
└── data/
    ├── data-00001.parquet
    └── data-00002.parquet
```
Layers: **metadata file → manifest list → manifest files → data files**.

> [!tip] One-line difference
> **Delta = JSON transaction log (`_delta_log`). Iceberg = layered metadata with manifest lists and manifest files.** Both use Parquet data files; both support time travel.

### Shared capabilities

Schema evolution (add/rename/reorder without rewriting data) · time travel · ACID · complex types (struct, array, map) · statistics + data skipping · streaming and batch.

### Optimization techniques compared

| Technique | Delta Lake | Apache Iceberg |
|---|---|---|
| Data organization | Z-Ordering, **Liquid Clustering** | position-based ordering |
| Small files | **`OPTIMIZE`** | `rewrite_data_files` procedure |
| Cleanup | **`VACUUM`** | `expire_snapshots` procedure |
| Advanced features | **Deletion Vectors**, Automatic Liquid Clustering | positional delete files, **Deletion Vectors (v3)** |
| Partitioning | dynamic with auto-optimization | **hidden partitioning** with evolution |
| Caching | Delta Cache for metadata | metadata + manifest caching |
| Compaction | auto-optimize, bin-packing | bin-packing with sort orders |

Both: min/max/null-count stats, automatic data skipping, partition + statistics pruning.

### UniForm (Universal Format)

UniForm keeps **Iceberg-compatible metadata next to the Delta log**, so external **Iceberg clients read the same Parquet files**.

| | |
|---|---|
| No duplication | only **metadata** is translated, not data files |
| Transparent | Databricks SQL and Spark query without conversion |
| Governance | existing UC security and policies still apply |
| Runtime | **DBR 14.3+** |
| Use it when | Delta stays your primary format but Iceberg clients must read |

### Iceberg versions

| Version | Added |
|---|---|
| v1 | foundation |
| v2 | **row-level deletes** (positional deletes) |
| **v3** | **deletion vectors** (row-level deletes without rewriting data files, **also in Delta**), **VARIANT** type (semi-structured/JSON), **row lineage** (automatic tracking of row-level changes) |
| v4 | coming soon, out of scope |

v3 is Public Preview on **DBR 17.3+**. New tables should target **format-version 3**.

> [!warning] Exam trap
> "New in Iceberg v3 **and** available in Delta" = **deletion vectors**. The traps: **manifest files** (Iceberg since v1), **schema evolution** (both formats from the start), **hidden partitioning** (Iceberg-only, not new in v3).

### Managed Delta vs Delta + UniForm vs managed Iceberg

```
External Iceberg clients need to read?
├── no  → Managed Delta  (default)
└── yes → Is an Iceberg engine the primary writer/reader?
          ├── no  → Managed Delta + UniForm
          └── yes → Managed Iceberg (v3)
```

| Choose | When |
|---|---|
| **Managed Delta** (default) | Databricks and Delta-aware tools (Fabric, Spark, Trino) are the readers |
| **Managed Delta + UniForm** | Delta stays primary, Iceberg clients also read |
| **Managed Iceberg (v3)** | an external Iceberg engine is the **primary writer/reader**, or the org standardized on Iceberg |

v3 entry points: **`format-version=3`** (Iceberg table) and **`delta.enableIcebergCompatV3`** (Delta + UniForm).

---

## Interoperability patterns

**Unity Catalog sits above storage** and governs every asset type the same way: UC managed tables, Iceberg tables, external tables, foreign tables, volumes and models. For all of them you get **access control (incl. fine-grained), auditing, automated lineage, discovery**.

| Pattern | What it does | Use when | Examples |
|---|---|---|---|
| **1. Iceberg REST Catalog** | external Iceberg engines read (sometimes write) UC managed tables directly, via credential vending | another engine needs UC tables; one copy of data, many engines | Snowflake, Trino, Flink, PyIceberg, Dremio, Starburst |
| **2. Catalog federation** | registers an external **metastore** as a **foreign catalog** | migrating from HMS / Glue without disruption | Hive Metastore, AWS Glue |
| **3. Lakehouse federation** | **connection + foreign catalog** to an external **database**, queried in place | join OLTP / other warehouse data with lakehouse data, no ETL | PostgreSQL (Lakebase), SQL Server, Snowflake |
| *Open Sharing* | open protocol to share live data with **other organizations**, no copy | cross-organization sharing | Delta Sharing (see the tip under credential vending) |

Catalog federation and lakehouse federation are both sometimes called "Lakehouse Federation". The difference is **what** is federated: a **metastore** vs a **database**.

### Best practices

| | **UC1: Centralized processing** | **UC2: Centralized governance** | **UC3: Federated migration** |
|---|---|---|---|
| Compute | Databricks | external engines | mixed / transitional |
| Governance | UC | UC | federated catalogs → UC |
| Data flow | ingest → process → serve | read/write from external | migration path |
| Architecture | centralized | decoupled | bridge / hybrid |
| Target | new / greenfield | multi-platform | legacy migration |
| Performance | full Databricks optimizations | limited, engine-dependent | partial, migrated tables only |

**Decision:** process centrally and let Snowflake read → **UC1**. External compute (EMR) modifies UC data → **UC2**. Read external data or migrate from an external catalog → **UC3**.

**Principles:** UC as single source of truth for metadata + access control; consistent policies everywhere; audit + lineage across systems; pick the pattern by need; start with high-value datasets; build security, monitoring and observability in from day one.

| Pitfall | Fix |
|---|---|
| Siloed governance | UC as central policy engine + credential vending |
| Over-copying data | REST APIs for in-place processing |
| Security as afterthought | column/row-level controls from the start |
| Poor metadata management | capture and sync metadata across systems |
| Neglecting monitoring | cross-platform monitoring (performance + governance) |
| Ignoring legacy systems | federation as a bridge + planned migration |

**Most costly mistake:** treating governance as a post-implementation concern. Federation is a **bridge**, not a long-term architecture.

---

## External access to managed tables

### Two open access paths

| | **Unity REST API** | **Iceberg REST Catalog (IRC)** |
|---|---|---|
| For | **Delta** clients | **Iceberg** clients |
| Clients | external Spark (UC Spark connector), DuckDB, Daft, Microsoft Fabric | Snowflake, Trino, Dremio, Flink, Spark (Iceberg connector), PyIceberg |
| Endpoint | `/api/2.1/unity-catalog` | `/api/2.1/unity-catalog/iceberg-rest` |
| Access | read / write / create on managed + external UC tables | read / write / create on **managed Iceberg**; **read-only** on Delta tables with **UniForm** |

Spark is in both: Unity REST API for Delta tables, IRC for Iceberg tables.

**UC REST API** also covers catalog/schema/table management, permissions, metadata, lineage and audit logs. Auth: OAuth 2.0 + service principals, PATs, AWS IAM / Azure AD. Access via **CLI, SDK, REST**. Spec is open source (github.com/unitycatalog/unitycatalog).

### Iceberg REST Catalog

A **centralized directory service** that serves metadata and access to Iceberg tables through a **standardized, open API**. UC implements the full spec. One engine creates a table, others see and query it, **no data duplication**.

| Engine | Access |
|---|---|
| Snowflake | **Read** (via catalog integration) |
| Trino / Presto | Read/Write |
| Apache Flink | Read/Write |
| Iceberg Kafka Connect | Write |
| Apache Spark | Read/Write |
| PyIceberg | Read |

### Credential vending (the mechanism under both APIs)

Not a third access pattern. It's how UC hands out **short-lived, path-scoped storage credentials** on each table access. **Same mechanism UC uses for Databricks clusters.** In Iceberg REST, the credential comes back inside the `loadTable` response.

```
1. Client authenticates to UC (OAuth / service principal)
2. UC issues a UC API token
3. Client calls loadTable() on the Iceberg REST endpoint
4. UC authorizes: SELECT or MODIFY on the table?
5. UC writes the audit record (caller, table, action, scope)
6. UC returns Iceberg metadata + short-lived, path-scoped storage credential
7. Client reads/writes files directly in S3 / ADLS / GCS
8. Data comes back
   → credential expires (default ~1h), scoped to specific paths only
   → audit is at step 5 (control plane), not step 7 (data plane)
```

Security controls: fine-grained scopes, token expiration + rotation, IP restrictions, audit of all external access. Best practice: **always time-limited tokens, never long-lived credentials**.

> [!tip] Credential vending vs Delta Sharing
> **Delta Sharing (Open Sharing)** = the sharing server **pre-signs URLs** to data files for recipients. **Credential vending** = UC issues **storage credentials** directly to the client. Both are governed by UC.

### Setting up external access (4 steps)

1. **Enable external access** — metastore-level toggle exposes the Iceberg REST endpoint (+ IP / network policies). Done once by a platform admin.
2. **Configure authentication** — an **OAuth service principal** is the identity the external engine uses; grant it UC privileges. Store the SP secret in a secret scope.
3. **External client setup** — point the engine at the endpoint URL with SP credentials + catalog name. Snowflake = `CATALOG INTEGRATION`, EMR = Spark catalog config, PyIceberg = `load_catalog("rest", ...)`.
4. **Monitor and manage** — `system.access.audit` (who touched what), `system.query.history` (what ran), rotate SP secrets, adjust grants.
