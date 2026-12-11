---
tags: [databricks, notes, transformation]
---

# Change Data Capture and SCD

## Change Data Capture and SCD

### CDC and SCD types

**CDC** = track inserts, updates and deletes in a source and apply them to a target to keep it in sync. Linked to **Slowly Changing Dimensions (SCD)**.

| | **SCD Type 1** | **SCD Type 2** | **SCD Type 3** |
|---|---|---|---|
| Update | **overwrite** the row by key | keep old row (now inactive) + **insert new row** | keep **only the previous value** in an extra column |
| Delete | **remove** the row | keep the row, mark **inactive** (`__END_AT` set) | n/a |
| Insert | add row | add row (active) | add row |
| History | **none**: current snapshot only | **full history** with start/end dates | one previous value |
| Example: phone changes | one row, new phone | old row gets an end date, new row open | `telephone` = new, `prev_telephone` = old |
| Use when | only current data matters (simplest) | you need to track how attributes change over time | n/a |

**Declarative Pipelines support SCD 1 and SCD 2 only.**

> [!tip] SCD 2 columns: **`__START_AT`** = when the row became active; **`__END_AT`** = when it became inactive. **NULL `__END_AT` = current row.** Latest version of each key: filter `__END_AT IS NULL`.

### Worked example (customers target ← updates source)

- Peter (id 1): two address updates (5/15, 5/20) → the **latest by sequence column (ProcessDate)** wins.
- Samarth (id 2): delete. Kostas (id 3): new insert.
- **SCD 1 result:** Peter = latest address, Samarth **gone**, Kostas added.
- **SCD 2 result:** Peter has an inactive row (old address, `__END_AT` set) + an active row (`__END_AT` NULL); Samarth's row stays with `__END_AT` set; Kostas inserted (`__END_AT` NULL).

### AUTO CDC INTO (formerly `APPLY CHANGES INTO`)

Replaces hand-written `MERGE INTO` logic with a declarative statement. `APPLY CHANGES INTO` = same syntax, old name. The target must be a **streaming table** created first.

```sql
CREATE OR REFRESH STREAMING TABLE type1_customers_silver;

CREATE FLOW customers_cdc AS AUTO CDC INTO type1_customers_silver
FROM STREAM(customers_bronze_clean)
KEYS (customer_id)
APPLY AS DELETE WHEN operation = "DELETE"
SEQUENCE BY timestamp
COLUMNS * EXCEPT (operation, timestamp)
STORED AS SCD TYPE 1;
```
`operation` and `timestamp` stand for the source's change-type and ordering columns (the docs example calls them `operation` and `sequenceNum`).

Old form, still valid:
```sql
CREATE OR REFRESH STREAMING TABLE silver_customers;

APPLY CHANGES INTO LIVE.silver_customers
FROM STREAM(LIVE.silver_customers_clean)
KEYS (customer_id)
SEQUENCE BY created_date
STORED AS SCD TYPE 1;
```

| Clause | Role |
|---|---|
| `KEYS (…)` | **required**: column(s) that uniquely identify a row; matches changes to target rows |
| `SEQUENCE BY …` | **required**: logical order of events → handles **out-of-order** changes (latest wins) |
| `APPLY AS DELETE WHEN …` | condition that makes an event a **delete** instead of an upsert |
| `APPLY AS TRUNCATE WHEN …` | condition that truncates the target |
| `IGNORE NULL UPDATES` | NULL values in an update don't overwrite existing values |
| `COLUMNS …` / `COLUMNS * EXCEPT (…)` | which columns land in the target (default: all) |
| `STORED AS SCD TYPE 1 \| 2` | overwrite vs keep history. **Default = SCD Type 1** |
| `TRACK HISTORY ON …` | SCD 2 only: which columns create a new version |

**Python:** create the target with `dlt.create_streaming_table("silver_addresses")`, then
```python
dlt.apply_changes(target="silver_addresses", source="silver_addresses_clean",
                  keys=["customer_id"], sequence_by="created_date",
                  stored_as_scd_type=2)
```
New name: `dp.create_auto_cdc_flow(...)`, same arguments.
