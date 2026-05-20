# Databricks notebook source
# MAGIC %md
# MAGIC # 01_collect_metrics
# MAGIC
# MAGIC Parallelized `DESCRIBE HISTORY` + `DESCRIBE DETAIL` collector for every Delta table
# MAGIC in a Unity Catalog catalog. Writes per-commit metrics, daily size snapshots, and
# MAGIC maintains an incremental per-table checkpoint so daily runs only fetch new commits.
# MAGIC
# MAGIC **Why this scales:** each call is an I/O-bound metadata RPC. A
# MAGIC `ThreadPoolExecutor` on the driver fans out across hundreds of tables; the
# MAGIC checkpoint makes steady-state runs cheap.
# MAGIC
# MAGIC **Caveat:** `numOutputBytes` is bytes written by a commit, not size-delta. An
# MAGIC `OPTIMIZE` rewrites a lot of bytes while size barely changes. Read `num_output_bytes`
# MAGIC (write activity) and `size_bytes` (storage growth) as separate signals.

# COMMAND ----------

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "delta_log_etl")
dbutils.widgets.text("max_workers", "16")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
max_workers = int(dbutils.widgets.get("max_workers"))

fq_schema = f"`{catalog}`.`{schema}`"
commit_tbl = f"{fq_schema}.table_commit_metrics"
size_tbl = f"{fq_schema}.table_size_daily"
ckpt_tbl = f"{fq_schema}.etl_checkpoint"

print(f"catalog={catalog} schema={schema} max_workers={max_workers}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 — list candidate Delta tables in the catalog

# COMMAND ----------

candidates = spark.sql(f"""
SELECT
  table_catalog AS catalog,
  table_schema  AS schema_name,
  table_name,
  table_type
FROM system.information_schema.tables
WHERE table_catalog = '{catalog}'
  AND data_source_format = 'DELTA'
  AND table_type IN ('MANAGED', 'EXTERNAL')
  AND table_schema <> '{schema}'  -- skip our own metrics tables
""").collect()

print(f"Found {len(candidates)} candidate Delta tables.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 — load checkpoint into a driver-side dict

# COMMAND ----------

checkpoint = {
    row["table_full_name"]: row["last_version_seen"]
    for row in spark.sql(
        f"SELECT table_full_name, last_version_seen FROM {ckpt_tbl}"
    ).collect()
}
print(f"Checkpoint has {len(checkpoint)} entries.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 — parallel `DESCRIBE HISTORY` (incremental)

# COMMAND ----------

import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone


def fetch_history(row):
    """Worker: fetch new Delta commits for one table since checkpoint."""
    cat, sch, tbl, ttype = row["catalog"], row["schema_name"], row["table_name"], row["table_type"]
    full_name = f"{cat}.{sch}.{tbl}"
    last_seen = checkpoint.get(full_name, -1)
    try:
        df = spark.sql(f"DESCRIBE HISTORY `{cat}`.`{sch}`.`{tbl}`")
        rows = df.where(f"version > {last_seen}").collect()
        commits = [
            {
                "catalog": cat,
                "schema_name": sch,
                "table_name": tbl,
                "table_full_name": full_name,
                "table_type": ttype,
                "version": r["version"],
                "commit_timestamp": r["timestamp"],
                "operation": r["operation"],
                "operation_user": r["userName"],
                "operation_parameters": r["operationParameters"],
                "operation_metrics_raw": r["operationMetrics"],
            }
            for r in rows
        ]
        return full_name, commits, None
    except Exception as e:
        return full_name, [], f"{type(e).__name__}: {e}"


t0 = time.time()
all_commits = []
errors = {}

with ThreadPoolExecutor(max_workers=max_workers) as pool:
    futures = [pool.submit(fetch_history, r) for r in candidates]
    for f in as_completed(futures):
        full_name, commits, err = f.result()
        if err is not None:
            errors[full_name] = err
        all_commits.extend(commits)

print(f"DESCRIBE HISTORY: {len(all_commits)} new commits across {len(candidates)} tables "
      f"in {time.time()-t0:.1f}s. Errors: {len(errors)}.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 — flatten `operationMetrics` and write commit rows

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, TimestampType, MapType,
)

commit_schema = StructType([
    StructField("catalog", StringType()),
    StructField("schema_name", StringType()),
    StructField("table_name", StringType()),
    StructField("table_full_name", StringType()),
    StructField("table_type", StringType()),
    StructField("version", LongType()),
    StructField("commit_timestamp", TimestampType()),
    StructField("operation", StringType()),
    StructField("operation_user", StringType()),
    StructField("operation_parameters", MapType(StringType(), StringType())),
    StructField("operation_metrics_raw", MapType(StringType(), StringType())),
])


def _metric_long(key):
    return F.col("operation_metrics_raw").getItem(key).cast("long")


if all_commits:
    raw = spark.createDataFrame(all_commits, schema=commit_schema)
    enriched = (
        raw
        .withColumn("num_output_bytes",  _metric_long("numOutputBytes"))
        .withColumn("num_output_rows",   _metric_long("numOutputRows"))
        .withColumn("num_files",         _metric_long("numFiles"))
        .withColumn("num_added_files",   _metric_long("numAddedFiles"))
        .withColumn("num_removed_files", _metric_long("numRemovedFiles"))
        .withColumn("execution_time_ms", _metric_long("executionTimeMs"))
        .withColumn("observed_at", F.current_timestamp())
        .select(
            "catalog", "schema_name", "table_name", "table_full_name", "table_type",
            "version", "commit_timestamp", "operation", "operation_user",
            "num_output_bytes", "num_output_rows", "num_files",
            "num_added_files", "num_removed_files", "execution_time_ms",
            "operation_parameters", "operation_metrics_raw", "observed_at",
        )
    )
    enriched.write.mode("append").saveAsTable(commit_tbl)
    print(f"Appended {enriched.count()} rows to {commit_tbl}.")
else:
    print("No new commits to append.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5 — parallel `DESCRIBE DETAIL` (daily snapshot)

# COMMAND ----------

def fetch_detail(row):
    cat, sch, tbl, ttype = row["catalog"], row["schema_name"], row["table_name"], row["table_type"]
    full_name = f"{cat}.{sch}.{tbl}"
    try:
        d = spark.sql(f"DESCRIBE DETAIL `{cat}`.`{sch}`.`{tbl}`").collect()[0]
        return {
            "catalog": cat,
            "schema_name": sch,
            "table_name": tbl,
            "table_full_name": full_name,
            "table_type": ttype,
            "size_bytes": int(d["sizeInBytes"]) if d["sizeInBytes"] is not None else None,
            "num_files":  int(d["numFiles"])    if d["numFiles"]    is not None else None,
            "partition_columns": list(d["partitionColumns"]) if d["partitionColumns"] else [],
            "location":   d["location"],
        }, None
    except Exception as e:
        return None, (full_name, f"{type(e).__name__}: {e}")


t0 = time.time()
details = []
with ThreadPoolExecutor(max_workers=max_workers) as pool:
    futures = [pool.submit(fetch_detail, r) for r in candidates]
    for f in as_completed(futures):
        row, err = f.result()
        if err is not None:
            errors[err[0]] = err[1]
        elif row is not None:
            details.append(row)

print(f"DESCRIBE DETAIL: {len(details)} snapshots in {time.time()-t0:.1f}s.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6 — MERGE today's size snapshot

# COMMAND ----------

from pyspark.sql.types import ArrayType, DateType

detail_schema = StructType([
    StructField("catalog", StringType()),
    StructField("schema_name", StringType()),
    StructField("table_name", StringType()),
    StructField("table_full_name", StringType()),
    StructField("table_type", StringType()),
    StructField("size_bytes", LongType()),
    StructField("num_files", LongType()),
    StructField("partition_columns", ArrayType(StringType())),
    StructField("location", StringType()),
])

if details:
    detail_df = (
        spark.createDataFrame(details, schema=detail_schema)
        .withColumn("snapshot_date", F.to_date(F.current_timestamp()))
        .withColumn("observed_at", F.current_timestamp())
    )
    detail_df.createOrReplaceTempView("_detail_today")
    spark.sql(f"""
        MERGE INTO {size_tbl} t
        USING _detail_today s
        ON t.table_full_name = s.table_full_name
       AND t.snapshot_date   = s.snapshot_date
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    print(f"Merged {detail_df.count()} rows into {size_tbl}.")
else:
    print("No size snapshots to merge.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7 — update checkpoint
# MAGIC
# MAGIC For each candidate table, upsert:
# MAGIC - `last_version_seen` = max(new version) if any new commits, else carry-forward existing
# MAGIC - `last_status` / `last_error` reflect this run

# COMMAND ----------

now = datetime.now(timezone.utc)
ckpt_rows = []
for r in candidates:
    full_name = f"{r['catalog']}.{r['schema_name']}.{r['table_name']}"
    err = errors.get(full_name)
    # max version observed this run for this table
    new_max = max(
        (c["version"] for c in all_commits if c["table_full_name"] == full_name),
        default=None,
    )
    # Carry forward existing checkpoint if no new commits and no error
    last_v = new_max if new_max is not None else checkpoint.get(full_name, -1)
    ckpt_rows.append({
        "table_full_name": full_name,
        "last_version_seen": int(last_v) if last_v is not None else -1,
        "last_run_at": now,
        "last_status": "ERROR" if err else "OK",
        "last_error": err,
    })

ckpt_schema = StructType([
    StructField("table_full_name", StringType()),
    StructField("last_version_seen", LongType()),
    StructField("last_run_at", TimestampType()),
    StructField("last_status", StringType()),
    StructField("last_error", StringType()),
])

ckpt_df = spark.createDataFrame(ckpt_rows, schema=ckpt_schema)
ckpt_df.createOrReplaceTempView("_ckpt_today")
spark.sql(f"""
    MERGE INTO {ckpt_tbl} t
    USING _ckpt_today s
    ON t.table_full_name = s.table_full_name
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
print(f"Checkpoint upserted for {len(ckpt_rows)} tables. Errors recorded: {len(errors)}.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run summary

# COMMAND ----------

summary = {
    "candidates": len(candidates),
    "new_commits": len(all_commits),
    "snapshots": len(details),
    "errors": len(errors),
}
print(summary)
if errors:
    print("Sample errors:")
    for k, v in list(errors.items())[:5]:
        print(f"  {k}: {v}")
