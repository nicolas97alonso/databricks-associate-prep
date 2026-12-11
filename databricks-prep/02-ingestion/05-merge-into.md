---
tags: [databricks, notes, ingestion]
---

# MERGE INTO

## MERGE INTO — upsert into existing Delta tables

Applies **updates + inserts + deletes** from a source into a target Delta table in a **single atomic operation**. Supports schema enforcement **or** evolution. Ideal for **SCD, incremental loads, CDC**.

Clauses:
- **Matched rows** → `UPDATE` or `DELETE`
- **Not matched by target** → `INSERT`
- **Not matched by source** → `UPDATE` or `DELETE`

```sql
MERGE INTO target_table target
USING source_table source
ON target.id = source.id
WHEN MATCHED AND source.status = 'update' THEN UPDATE SET email = source.email, status = source.status
WHEN MATCHED AND source.status = 'delete' THEN DELETE
WHEN NOT MATCHED THEN INSERT (id, users, email, status) VALUES (source.id, source.users, source.email, source.status);
```

**Auto-handle new source columns → schema evolution syntax:**
```sql
MERGE WITH SCHEMA EVOLUTION INTO target t
USING source s
ON t.id = s.id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

> [!tip] `UPDATE SET *` / `INSERT *` copies all columns; prepend **`MERGE WITH SCHEMA EVOLUTION`** so new columns in the source are added automatically.
