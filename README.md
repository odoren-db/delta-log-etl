# delta-log-etl

Parallelized `DESCRIBE HISTORY` + `DESCRIBE DETAIL` ETL for tracking Delta table
statistics — total size, daily bytes written, write churn — across every Delta
table in a Unity Catalog catalog.

If your tables are mostly **UC managed**, you can't parse the `_delta_log/*.json`
files directly: UC owns the storage credential and blocks path-based access to
managed-table locations. The supported path is `DESCRIBE HISTORY` and
`DESCRIBE DETAIL`. Per-table on its own that's slow, but parallelized across
hundreds of tables with a `ThreadPoolExecutor` on the driver it's fast enough
for a daily job. A **per-table incremental checkpoint** makes steady-state runs
cheap — each daily run only fetches commits with `version > last_seen`.

## What you get

Three Delta tables under `${catalog}.${schema}` (defaults `main.delta_log_etl`):

| Table | Grain | Notes |
|---|---|---|
| `table_commit_metrics` | one row per Delta commit | append-only; flattens `operationMetrics` |
| `table_size_daily` | one row per (table, date) | MERGE-idempotent on `(table_full_name, snapshot_date)` |
| `etl_checkpoint` | one row per table | `last_version_seen` cursor + last error/status |

Plus a Lakeview dashboard with KPIs, catalog size over time, top tables by size,
managed-vs-external split, daily bytes written by operation, and a top-N
noisiest-tables table.

## Read the metrics right

`num_output_bytes` is **bytes written by a commit**, not size delta. `OPTIMIZE`
rewrites a lot of bytes without changing table size. Treat the two as separate
signals:

- **Write activity** → sum `num_output_bytes` from `table_commit_metrics`
- **Storage growth** → diff `size_bytes` from `table_size_daily` over time

## Prerequisites

- A Databricks workspace on Unity Catalog
- The [Databricks CLI](https://docs.databricks.com/en/dev-tools/cli/install.html)
- A SQL warehouse you can query the metrics tables from
- Permissions: `USE CATALOG` on the catalog to be scanned, plus `SELECT` on every
  Delta table in it. (The job runs as the deploying user by default.)

## Configure

Edit `databricks.yml`:

1. **Workspace host** — `targets.dev.workspace.host`. Or omit and use
   `--profile <name>` on every command.
2. **Catalog** — the `catalog` variable (default `main`). Must match the
   catalog containing the tables you want to track.
3. **Warehouse** — the `warehouse_id` variable (required for the dashboard).
4. **Notification email** — the `notify_email` variable (or leave blank).

The Lakeview dashboard at `dashboards/delta_log_etl.lvdash.json` has the catalog
name baked into its SQL queries. If you change the `catalog` variable, do a
find-and-replace from `main` → `<your_catalog>` in that file too. (`lvdash.json`
doesn't templatize on bundle variables.)

## Deploy + run

```bash
databricks bundle validate -t dev
databricks bundle deploy   -t dev

# First run — create schema + tables
databricks bundle run setup -t dev

# Backfill (and the daily run thereafter)
databricks bundle run collect_metrics -t dev
```

The `collect_metrics` job has a daily 06:00 UTC schedule defined in
`databricks.yml` (UNPAUSED). Adjust or remove the `schedule:` block as needed.

## Tunables

| Bundle var | Default | What it does |
|---|---|---|
| `catalog` | `main` | Catalog to scan |
| `schema` | `delta_log_etl` | Where the metrics tables live |
| `max_workers` | `16` | ThreadPoolExecutor concurrency for per-table calls |
| `notify_email` | _(empty)_ | On-failure notification recipient |
| `warehouse_id` | _(empty)_ | SQL warehouse the dashboard runs against |

Override per-run with `--var key=value`, or set defaults under
`targets.<name>.variables:` for environment-specific values.

## Layout

```
.
├── databricks.yml              # bundle config: vars, target, jobs, dashboard
├── src/notebooks/
│   ├── 00_setup.py             # creates schema + 3 Delta tables (idempotent)
│   ├── 01_collect_metrics.py   # parallelized DESCRIBE HISTORY + DETAIL ETL
│   └── 99_sample_queries.py    # exploration queries against the metrics tables
└── dashboards/
    └── delta_log_etl.lvdash.json
```

## Scope

- ✅ Every Delta table (managed + external) in one catalog
- ❌ Cross-catalog / cross-workspace collection
- ❌ External-table `_delta_log` direct-parse fast path (only worth building if
  DESCRIBE HISTORY becomes a bottleneck — likely well above 1,000 tables)
- ❌ Alerts or OPTIMIZE/VACUUM recommendations (downstream layer)

## License

MIT.
