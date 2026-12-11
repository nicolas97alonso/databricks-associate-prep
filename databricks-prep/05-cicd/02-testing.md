---
tags: [databricks, notes, cicd]
---

# Modular code and testing

## Modular code

**Before**: everything in one block; hard to modify or test one piece; logic gets duplicated.
```python
df = spark.read.csv("health.csv", header=True, inferSchema=True)
df = df.withColumn("NewColumn", when(col("Column") == 0, 'Normal').otherwise('Unknown'))
```
**After**: reusable functions:
```python
def load_data(file_path):
    return spark.read.csv(file_path, header=True, inferSchema=True)

def add_new_col(df, new, s_col):
    return df.withColumn(new, when(col(s_col) == 0, 'Normal').otherwise('Unknown'))
```
Better names describe the job (e.g. `add_age_category()`).

**Benefits:** (1) **easier maintenance**: change one function, not the whole script; (2) **reuse** across projects; (3) **testing**: each function gets its own unit test; (4) **team members work on separate modules without conflicts**.

- Put helper functions in a **separate Python module**, usually under **`src/`** = production source code that is deployed and tested in every environment. The pipeline **and** the tests import it.
- Make the gold aggregation a function that takes **catalog, schema, table name** as parameters → the same code runs in dev, stage and prod.
- For mappings, a function that returns a **`Column` expression** beats one that returns a DataFrame: Columns are **composable and lazily evaluated** and can go inside `withColumn` or `select`.

---

## Testing

### Testing pyramid

| Level | Tests | Speed / cost | Databricks example |
|---|---|---|---|
| **System** (top) | whole application in a real-world scenario | slow, costly, prod-like env | end-to-end pipeline in a **Job** |
| **Integration** | interaction between components | slower than unit | **notebooks / SDP / Jobs** working together |
| **Unit** (base) | one function in isolation | **fast, cheap, broadest coverage, automated** | custom PySpark functions |

### Unit tests for PySpark

**Benefits:** test one function on a small amount of data; catch bugs before deploying; safer refactoring; easier debugging.

**`pyspark.testing.utils`:**
- **`assertDataFrameEqual(actual, expected[, ...])`**: checks two DataFrames are equal (has optional parameters). Mismatch → **error showing which values differ**.
- **`assertSchemaEqual(actual, expected)`**: checks schemas only.

**Example.** Function under test: `add_new_col(df, new, s_col)` → `'Normal'` when value = 0, else `'Unknown'`.

| original | desired |
|---|---|
| 0 | Normal |
| 1 | Unknown |
| -1 | Unknown |
| null | Unknown |

```python
def test_add_new_col():
    data = [(0,), (1,), (-1,), (None,)]                      # 1. synthetic input: every case
    df = spark.createDataFrame(data, ["value"])

    actual_df = add_new_col(df, "new_value", "value")        # 2. run the function

    expected_data = [(0, 'Normal'), (1, 'Unknown'), (-1, 'Unknown'), (None, 'Unknown')]
    expected_df = spark.createDataFrame(expected_data, ["value", "new_value"])  # 3. expected result

    assertDataFrameEqual(actual_df, expected_df)             # 4. compare → error if different
```

### pytest

- **Simple syntax**: just define functions starting with **`test_`**.
- **Assertions**: plain `assert` (or PySpark's asserts) with detailed failure messages.
- **Automatic discovery**: finds and runs every `test_` file/function, no registration needed.
- **Plugins**: coverage, parallel tests, and more.

### Synthetic data

**Synthetic = fake data made up on purpose.** It shows up in two places:

| Where | What it is | Why |
|---|---|---|
| **Unit test** | a few rows typed by hand: `spark.createDataFrame([(0,), (1,), (-1,), (None,)], ["value"])` | one row per case to check (zero, positive, negative, null). No tables, no storage → **fast, same result every time, works in any environment** |
| **Dev environment data** | a fake or anonymized dataset shaped like prod | developers build and test **without touching real user data** |

### Integration tests: two methods

| | **Method 1: SDP expectations** | **Method 2: Lakeflow Jobs tasks** |
|---|---|---|
| Where tests live | **test materialized views with expectations** inside the pipeline | separate **notebook tasks** in a job |
| Pipeline | same shared pipeline + test tables (**dev and stage only**) | same pipeline, **no expectations** |
| Results | **pipeline UI and event log** | task results in the job run |
| Extra code | little: rules run **inline as each table is built** | more: **setup, parameter passing per environment, orchestration** |

**Method 1: SDP expectations**
- **Shared SDP code**: the **same** pipeline (with custom functions) runs in dev, stage and prod. A **pipeline configuration variable** picks the target catalog to read CSVs from.
- Tables: `health_bronze` → `health_silver` → **`chol_age_agg`** (gold MV).
- Test MVs are added **only in dev and stage**. That data is **static**, so the exact expected output is known (row counts, distinct values in new columns).
- Code: see [[#Integration test as an SDP table with expectations|Integration test as an SDP table with expectations]].

**Method 2: Lakeflow Jobs tasks**

Job: **unit tests** (fail → job fails) → **SDP pipeline task** (same pipeline, **no expectations**) → **integration-test notebook tasks** → visualization.
Tests can check: row counts, tables created, correct distinct values, values within a range, no duplicates.

> [!warning] Exam trap: job that combines tests and an SDP pipeline
> - **Unit tests run first.** If one fails, the **job fails and the pipeline never runs**.
> - With notebook-task integration tests, the pipeline task runs **without** the test expectations; the **notebook tasks do the validation** after the pipeline.

### Integration test as an SDP table with expectations

![[integration-test-expectations.png]]

Method 1 in Python. Same idea as the SQL in [[03-transformation/04-data-quality-expectations#Data quality with expectations|Data quality with expectations]].

**What `dp` and the `@` lines are**
- `dp` = the **Python module for Spark Declarative Pipelines**, the Python twin of the SQL syntax: `from pyspark import pipelines as dp`. Older code uses `import dlt` with the same decorators (`@dlt.table` → `@dp.table`).
- A line starting with **`@` right above a `def` is a decorator**: a label on the function. You never call the function yourself; the pipeline runs it and uses the result.
  - **`@dp.table(comment=...)`** → the returned DataFrame is a **table** in the pipeline, named after the function: `test_calculated_columns_age_cholesterol`.
  - **`@dp.expect_all_or_fail(rules)`** → check **every row** against **all** rules; if **any** row breaks **any** rule, **fail**.
- Both decorators apply to the **same** function (the `def` right below them). Blank lines and comments between them don't matter.

```python
def test_gold_table_columns():                       # (a) wrapper, see below
    check_silver_calc_columns = {                    # (b) the rules: {rule name: SQL condition}
        "valid age group":     "Age_Group in ('0-9','10-19','20-29','30-39','40-49','50+','Unknown')",
        "valid cholest group": "HighCholest_Group in ('Normal','Above Average','High','Unknown')"
    }

    @dp.table(comment="Check age group and high cholest group in the gold table")   # (c) make a table
    @dp.expect_all_or_fail(check_silver_calc_columns)                                # (d) apply the rules, fail on any violation
    def test_calculated_columns_age_cholesterol():                                   # (e) the table's name
        return (dp.read("chol_age_agg")                                              # (f) read the gold table
                  .select("Age_Group", "HighCholest_Group"))                         #     keep only the 2 columns to check
```
(b) is a Python dict: key = rule name (shows in the UI and event log), value = condition written like a SQL `WHERE`. The dict is named `check_silver_calc_columns` but it checks the **gold** table.

**Same test in SQL:**
```sql
CREATE OR REFRESH MATERIALIZED VIEW test_calculated_columns_age_cholesterol
(
  CONSTRAINT valid_age_group     EXPECT (Age_Group IN ('0-9','10-19','20-29','30-39','40-49','50+','Unknown')) ON VIOLATION FAIL UPDATE,
  CONSTRAINT valid_cholest_group EXPECT (HighCholest_Group IN ('Normal','Above Average','High','Unknown'))    ON VIOLATION FAIL UPDATE
)
COMMENT "Check age group and high cholest group in the gold table"
AS SELECT Age_Group, HighCholest_Group FROM chol_age_agg;
```

| SQL | Python, one rule | Python, a dict of rules |
|---|---|---|
| `EXPECT (...)` → WARN | `@dp.expect(name, cond)` | `@dp.expect_all({...})` |
| `ON VIOLATION DROP ROW` | `@dp.expect_or_drop(name, cond)` | `@dp.expect_all_or_drop({...})` |
| `ON VIOLATION FAIL UPDATE` | `@dp.expect_or_fail(name, cond)` | **`@dp.expect_all_or_fail({...})`** |

**Why this counts as a test**
- Nobody uses this table for analysis. **It exists only to fail if the gold table is wrong.**
- In **dev and stage the data is static**, so the valid values of `Age_Group` and `HighCholest_Group` are known.
- Pipeline builds bronze → silver → gold → this test table → checks every row:
  - all rows pass → pipeline succeeds → **test passed**;
  - one row has e.g. `Age_Group = '60-69'` → **`_or_fail`** stops the update → pipeline fails → **test failed**. The event log says which rule broke.
- The wrapper `def test_gold_table_columns():` means the test table exists only when that function is called, so it can be created only in dev and stage (e.g. called only when `target` isn't production). *(UNVERIFIED: the calling code isn't shown. Look for a call like `test_gold_table_columns()` in the pipeline notebook.)*
- The **`test_`** names here are **just names**. This isn't pytest; the **pipeline** runs it. pytest is for [[#Unit tests for PySpark|unit tests]].
- Current docs split the decorator: **`@dp.table`** for streaming DataFrames, **`@dp.materialized_view`** for batch DataFrames. This code reads gold as a batch (`dp.read`), which is why these are called "**test materialized views**".

### Unit test vs integration test

| | **Unit test** | **Integration test** (SDP expectations) |
|---|---|---|
| Tests | **one function** (`add_new_col`) | **the whole pipeline's output** (gold table) |
| Data | **synthetic** rows typed in the test | **static dev/stage data** read by the real pipeline |
| Tool | **pytest** + `assertDataFrameEqual` | **SDP expectations** (`@dp.expect_all_or_fail`) |
| Fails when | function returns a wrong value | a row in a real table breaks a rule |
| Catches | logic bugs inside a function | problems **between** steps (e.g. a join that drops rows) |
