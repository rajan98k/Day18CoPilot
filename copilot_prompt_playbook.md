# Copilot Prompt Playbook for PySpark Data Engineering

## Prompt 1: Refactor Monolithic Pipeline into Modular Functions

**Prompt:**
> Refactor this monolithic PySpark pipeline into modular functions. Create separate functions for data loading, transformation, aggregation, and a main() orchestrator. Keep all business logic intact.

**Expected Behaviour:**
- Copilot creates well-named functions with type hints and docstrings
- Each function has a single responsibility
- The `main()` function orchestrates the pipeline in logical order
- All original transformations and outputs are preserved

**Actual Behaviour:**
- Copilot correctly splits the pipeline into discrete functions
- Adds `DataFrame` type annotations and docstrings
- Maintains the exact same business logic and output
- Occasionally may miss filtering steps if not explicitly stated in the prompt

---

## Prompt 2: Add Data Quality Checks

**Prompt:**
> Add data quality validation to this PySpark DataFrame. Check for: null values in key columns, duplicate records by flight_id, and values outside expected ranges (e.g., delay_minutes > 1440). Return a report DataFrame summarising issues found.

**Expected Behaviour:**
- Copilot generates a `validate_data_quality(df)` function
- Checks for nulls, duplicates, and out-of-range values
- Returns a summary DataFrame with issue type, column, and count
- Does not modify the original DataFrame

**Actual Behaviour:**
- Copilot produces validation logic correctly
- May need a follow-up prompt to format the report as a DataFrame rather than print statements
- Sometimes adds overly verbose logging; refine with "keep it concise"

---

## Prompt 3: Generate Unit Tests for a Transformation Function

**Prompt:**
> Write pytest unit tests for the `calculate_delays(df)` function. Use a small in-memory SparkSession fixture. Test cases: positive delay, negative delay (early arrival), and zero delay.

**Expected Behaviour:**
- Copilot creates a `conftest.py` with a SparkSession fixture (or inline)
- Writes 3+ test cases covering edge cases
- Asserts on the `delay_minutes` column values
- Uses `pytest` conventions (`test_` prefix, assertions)

**Actual Behaviour:**
- Copilot generates correct test structure with spark fixture
- Covers the three requested scenarios accurately
- May default to `unittest` style if not explicitly told `pytest`
- Occasionally forgets `spark.stop()` cleanup; add "include teardown" if needed

---

## Prompt 4: Optimize a GroupBy Aggregation for Skewed Data

**Prompt:**
> This groupBy on `destination` is slow due to data skew (90% of flights go to DXB). Rewrite using salting technique to distribute the skewed key across partitions, then aggregate and combine results.

**Expected Behaviour:**
- Copilot adds a random salt column (e.g., 0–9) to the skewed key
- Performs a first-pass aggregation on `(destination, salt)`
- Performs a second-pass aggregation on `destination` to combine partial results
- Preserves correct counts, averages, and sums

**Actual Behaviour:**
- Copilot implements the salting pattern correctly for `count` and `sum`
- For `avg`, it may incorrectly average the partial averages instead of using weighted mean
- Follow up with: "Use weighted average: sum(partial_sum)/sum(partial_count) for the avg column"

---

## Prompt 5: Write a Delta Lake Merge (Upsert) Statement

**Prompt:**
> Write a PySpark Delta Lake merge statement that upserts into `flights.gold.metrics`. Match on `flight_id`. If matched and `actual_duration` changed, update the row. If not matched, insert. Add an `updated_at` timestamp column.

**Expected Behaviour:**
- Copilot uses `DeltaTable.forName()` to reference the target
- Writes a `.merge()` with correct match condition on `flight_id`
- `.whenMatchedUpdate()` includes a condition on `actual_duration` change
- `.whenNotMatchedInsert()` includes all columns plus `updated_at = current_timestamp()`

**Actual Behaviour:**
- Copilot generates syntactically correct Delta merge logic
- Properly adds `current_timestamp()` for the audit column
- May omit the conditional update check (`source.actual_duration != target.actual_duration`); specify explicitly in the prompt
- Occasionally uses deprecated `merge` API syntax; add "use Delta 2.x+ API" if needed
