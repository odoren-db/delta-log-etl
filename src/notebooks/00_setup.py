# Databricks notebook source
# MAGIC %md
# MAGIC # 00_setup
# MAGIC
# MAGIC Idempotently provisions the schema and the three metrics tables used by the
# MAGIC Delta-log ETL: per-commit metrics, daily size snapshots, and the incremental
# MAGIC checkpoint table. Safe to re-run.

# COMMAND ----------

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "delta_log_etl")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
fq_schema = f"`{catalog}`.`{schema}`"

# COMMAND ----------

spark.sql(
    f"CREATE SCHEMA IF NOT EXISTS {fq_schema} "
    f"COMMENT 'Delta-table observability: parallelized DESCRIBE HISTORY/DETAIL output'"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## `table_commit_metrics` — append-only, one row per Delta commit observed
# MAGIC
# MAGIC `num_output_bytes` is *bytes written by this commit*, NOT the change in table size.
# MAGIC `OPTIMIZE` rewrites a lot of bytes while net size barely changes — pair with `table_size_daily`.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {fq_schema}.table_commit_metrics (
  catalog               STRING,
  schema_name           STRING,
  table_name            STRING,
  table_full_name       STRING,
  table_type            STRING,
  version               BIGINT,
  commit_timestamp      TIMESTAMP,
  operation             STRING,
  operation_user        STRING,
  num_output_bytes      BIGINT,
  num_output_rows       BIGINT,
  num_files             BIGINT,
  num_added_files       BIGINT,
  num_removed_files     BIGINT,
  execution_time_ms     BIGINT,
  operation_parameters  MAP<STRING, STRING>,
  operation_metrics_raw MAP<STRING, STRING>,
  observed_at           TIMESTAMP
)
USING DELTA
PARTITIONED BY (catalog, schema_name)
TBLPROPERTIES (
  'delta.enableChangeDataFeed' = 'false',
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact'   = 'true'
)
COMMENT 'One row per Delta commit. Append-only. Keyed by (table_full_name, version).'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## `table_size_daily` — one row per (table, snapshot_date); MERGE-idempotent

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {fq_schema}.table_size_daily (
  catalog            STRING,
  schema_name        STRING,
  table_name         STRING,
  table_full_name    STRING,
  table_type         STRING,
  snapshot_date      DATE,
  size_bytes         BIGINT,
  num_files          BIGINT,
  partition_columns  ARRAY<STRING>,
  location           STRING,
  observed_at        TIMESTAMP
)
USING DELTA
PARTITIONED BY (snapshot_date)
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact'   = 'true'
)
COMMENT 'Daily DESCRIBE DETAIL snapshot. MERGE on (table_full_name, snapshot_date).'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## `etl_checkpoint` — one row per table; MERGE upsert keyed on `table_full_name`

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {fq_schema}.etl_checkpoint (
  table_full_name    STRING,
  last_version_seen  BIGINT,
  last_run_at        TIMESTAMP,
  last_status        STRING,
  last_error         STRING
)
USING DELTA
TBLPROPERTIES (
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact'   = 'true'
)
COMMENT 'Per-table incremental cursor: last commit version successfully ingested.'
""")

# COMMAND ----------

display(spark.sql(f"SHOW TABLES IN {fq_schema}"))
