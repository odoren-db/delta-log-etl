# Databricks notebook source
# MAGIC %md
# MAGIC # 99_sample_queries
# MAGIC
# MAGIC Reference queries against the Delta-log ETL metrics tables. Mirrors the dashboard
# MAGIC and is a good place to prototype new charts.

# COMMAND ----------

dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "delta_log_etl")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
spark.sql(f"USE `{catalog}`.`{schema}`")

# COMMAND ----------

# MAGIC %md ## Catalog size today

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   SUM(size_bytes)            AS total_bytes,
# MAGIC   SUM(size_bytes) / 1e12     AS total_tb,
# MAGIC   COUNT(*)                   AS table_count
# MAGIC FROM table_size_daily
# MAGIC WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM table_size_daily);

# COMMAND ----------

# MAGIC %md ## Top 20 tables by current size

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH latest AS (
# MAGIC   SELECT *
# MAGIC   FROM table_size_daily
# MAGIC   WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM table_size_daily)
# MAGIC )
# MAGIC SELECT table_full_name, table_type, size_bytes, num_files
# MAGIC FROM latest
# MAGIC ORDER BY size_bytes DESC NULLS LAST
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %md ## Daily catalog size over time

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT snapshot_date, SUM(size_bytes) AS total_bytes
# MAGIC FROM table_size_daily
# MAGIC GROUP BY snapshot_date
# MAGIC ORDER BY snapshot_date;

# COMMAND ----------

# MAGIC %md ## Daily bytes written by operation type

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   DATE(commit_timestamp) AS commit_date,
# MAGIC   operation,
# MAGIC   SUM(num_output_bytes) AS bytes_written
# MAGIC FROM table_commit_metrics
# MAGIC WHERE commit_timestamp >= current_timestamp() - INTERVAL 30 DAYS
# MAGIC GROUP BY commit_date, operation
# MAGIC ORDER BY commit_date, operation;

# COMMAND ----------

# MAGIC %md ## Top 20 noisiest tables (last 7 days, by bytes written)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT table_full_name, SUM(num_output_bytes) AS bytes_written_7d, COUNT(*) AS commits_7d
# MAGIC FROM table_commit_metrics
# MAGIC WHERE commit_timestamp >= current_timestamp() - INTERVAL 7 DAYS
# MAGIC GROUP BY table_full_name
# MAGIC ORDER BY bytes_written_7d DESC NULLS LAST
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %md ## Managed vs external split

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   table_type,
# MAGIC   COUNT(*)        AS table_count,
# MAGIC   SUM(size_bytes) AS total_bytes
# MAGIC FROM table_size_daily
# MAGIC WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM table_size_daily)
# MAGIC GROUP BY table_type;

# COMMAND ----------

# MAGIC %md ## ETL health — any tables in error?

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT table_full_name, last_status, last_error, last_run_at
# MAGIC FROM etl_checkpoint
# MAGIC WHERE last_status = 'ERROR'
# MAGIC ORDER BY last_run_at DESC;
