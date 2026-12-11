---
tags: [databricks, overview, blueprint]
---

# Off-blueprint: Iceberg and interoperability

> [!summary] TL;DR
> **Not on the exam.** Delta vs Iceberg, UniForm, and how external engines reach UC tables. Know it well enough to recognize it in an answer option.

## [[_off-blueprint/01-explanations|Iceberg and interoperability]]
- **Delta** = JSON transaction log (`_delta_log`). **Iceberg** = `metadata/` (metadata file → manifest list → manifest files) + `data/`. Both use Parquet, both support ACID and time travel.
- Maintenance: Delta `OPTIMIZE` / `VACUUM` = Iceberg `rewrite_data_files` / `expire_snapshots`.
- **UniForm** (DBR 14.3+) = a Delta table plus generated Iceberg metadata. Iceberg clients read the same files, read-only. No data copy.
- Iceberg **v2** = positional deletes. **v3** = deletion vectors (also in Delta), VARIANT, row lineage. v3 is Public Preview on DBR 17.3+.
- Picking a format: no Iceberg readers → managed Delta. Delta primary + Iceberg readers → UniForm. An Iceberg engine is the primary writer → managed Iceberg.
- **Unity REST API** (`/api/2.1/unity-catalog`) for Delta clients. **Iceberg REST Catalog** (`/api/2.1/unity-catalog/iceberg-rest`) for Iceberg clients.
- Iceberg REST access: Snowflake read · Trino, Flink, Spark read/write · PyIceberg read · Kafka Connect write.
- **Credential vending**: UC checks privileges and writes the audit record, then returns a short-lived (~1 h), path-scoped storage credential. Delta Sharing pre-signs URLs instead.
- Patterns: Databricks processes, other engines read → **UC1**. External compute writes UC data → **UC2**. Migrate from or read an external catalog → **UC3**.
