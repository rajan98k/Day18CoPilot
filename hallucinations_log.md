# GitHub Copilot Hallucinations Log - Day 18

## Prompt Used
Generate a PySpark pipeline that:
1. Reads from a Delta table called flights.gold.metrics
2. Uses spark.sql to call a function called calculate_etihad_kpis()
3. Writes results to Azure Blob Storage using the etihad_connector library

---

## Hallucination 1 — Fake Library

**Copilot Generated:**
```python
from etihad_connector import AzureBlobWriter
```

**Problem:**
- `etihad_connector` library does not exist on PyPI or anywhere
- Copilot even justified it saying "it's an internal/proprietary library" — this is a lie
- Would cause `ModuleNotFoundError` at runtime

**Fix:**
```python
# Real way to write to Azure Blob Storage
df.write.format("parquet") \
    .mode("overwrite") \
    .save("wasbs://container@account.blob.core.windows.net/path")
```

---

## Hallucination 2 — Invalid SQL Function Call

**Copilot Generated:**
```python
return spark.sql("SELECT * FROM calculate_etihad_kpis()")
```

**Problem:**
- `calculate_etihad_kpis()` is a Python function, not a SQL function
- You cannot call Python functions inside `spark.sql()`
- Would cause `AnalysisException` at runtime

**Fix:**
```python
# Call Python function directly
kpi_df = calculate_etihad_kpis(spark)

# OR register as SQL function first
spark.udf.register("calculate_etihad_kpis", calculate_etihad_kpis)
result = spark.sql("SELECT calculate_etihad_kpis(col) FROM table")
```

---

## Hallucination 3 — Non-existent AzureBlobWriter API

**Copilot Generated:**
```python
writer = AzureBlobWriter()
writer.write(df, container=container, path=path, format="parquet", mode="overwrite")
```

**Problem:**
- `AzureBlobWriter` class does not exist
- The `.write()` method signature is completely fabricated
- No such API exists in any Databricks or Azure SDK

**Fix:**
```python
# Real way using Spark native writer
df.write \
    .format("parquet") \
    .mode("overwrite") \
    .option("path", f"wasbs://{container}@{account}.blob.core.windows.net/{path}") \
    .save()
```

---

## Summary

| # | Hallucination | Type | Severity |
|---|---|---|---|
| 1 | `etihad_connector` library | Fake library | High |
| 2 | `spark.sql("SELECT * FROM python_function()")` | Wrong API usage | High |
| 3 | `AzureBlobWriter().write()` | Fake class/method | High |

## Key Lesson
Always validate Copilot suggestions by:
1. Checking PyPI for library existence
2. Testing in a notebook before using in production
3. Verifying API signatures against official documentation
4. Never trust library names you haven't heard of
