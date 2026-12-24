# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Repository overview

Airflow DAGs that merge small files in Impala tables (Spark via Livy → HDFS swap → Impala partition refresh).
Operational details (Variables, failure handling, manual recovery, monitoring) live in
[merge/ops_manual.md](merge/ops_manual.md). Per-directory conventions are in [common/CLAUDE.md](common/CLAUDE.md)
and [merge/CLAUDE.md](merge/CLAUDE.md) — read the relevant one before editing files in that directory.

## Environment & validation

- Targets **Airflow 3** (`from airflow.sdk import dag, task, task_group, WeightRule, Variable`). No local Airflow install,
  dependency manifest, or test suite — DAGs run on a remote Airflow cluster.
- The practical local check is Python syntax/compile validity:
  ```bash
  python3 -m py_compile merge/*.py common/*.py
  ```
  Delete the generated `__pycache__/` directories afterwards; they must not be committed.
- `livy` (`SessionState`), `common.alarm_wrapper` (`send_alarm`) and the Airflow providers are supplied by the
  target Airflow environment, not this repo. Import errors for them when run locally are expected.
- DAGs import shared code as a package: `from common.postgres_wrapper import ...`, `from common.impyla_wrapper import ...`,
  `from common.livy_wrapper import ...`. The repo file is `common/Impyla_wrapper.py`, but it is deployed as
  `impyla_wrapper.py` on the server — keep the lowercase import.
- **Do not modify anything under `common/`.** Work around wrapper behaviour in the DAG files instead.

## Big-picture architecture

### Pipeline (per table, per run)

```
Impala(base) count → Spark(Livy) merge → HDFS temp
    → HDFS swap(base ↔ temp) → Impala partition refresh (HTTP API, impala_query fallback) → after_count check
```

Each table runs as a fixed task chain inside a `task_group` (`group_id=table_{table_id}`):

- daily: `get_metadata_task → impala_health_check_task → count_before → livy_task → check_new_file_task →
  compare_file_stats_task → get_partitions_task → swap_refresh_task`
- monthly: `get_metadata_task → impala_health_check_task → log_before_count_task → livy_task →
  compare_file_stats_task → get_partitions_task → swap_refresh_task[0..N-1]` (expanded per date)

### Independent DAG families, one shared shape

- `merge/merge_daily_dag.py`, `merge/merge_monthly_dag.py` and `merge/merge_monthly_parallel_dag.py` implement the
  same pipeline steps but **must not import each other**. Constants (`pg_conn_id`, `base_impala_cluster`,
  `livy_cluster`, `DOMAIN_PATH_MAP`, …), `dag_failure_alarm`, and the task implementations are intentionally
  duplicated — when changing one file, check whether the others need the matching change.
- Daily merges one date (`days_ago` → `target_date`) on a cron schedule. Monthly merges a whole month
  (`months_ago` → `start_date`/`end_date`), is **manual-trigger only** (`schedule=None`), and expands
  `swap_refresh_task` per date via `.expand_kwargs()` over `get_partitions_task`'s grouped output.
- Monthly parallel is a manual-trigger monthly variant with capped concurrency, without Airflow pools: phase 1 maps
  `table_group` over the tables (max 5 Livy jobs); once every table has succeeded, `collect_swap_targets_task` flattens
  the dates and phase 2 maps `swap_refresh_task` over all (table, date) pairs (max 20). The caps use
  `max_active_tis_per_dagrun`, which only works because all tables share one task_id. It shares the Variable and
  temp/backup paths with monthly, so the two must not run at the same time.
- Each family is built by a factory (`create_daily_dag()` / `create_monthly_dag()` / `create_monthly_parallel_dag()`);
  new DAGs are one extra call at the bottom of the file.

### Data flow & state

- `table_meta` (Postgres, `postgres_db` connection) is the source of truth for each table's `db_name`,
  `table_name`, HDFS `save_path`, `partitions`, and `domain` (mapped to an HDFS base URL via `DOMAIN_PATH_MAP`).
- `merge_log` (Postgres) records `before_count`/`after_count` per `(table_id, target_date)`. The before-count
  upsert touches only `before_count`, so retries never reset `after_count`.
- Manifest files written by the Spark job under `{temp_path}/manifest/*.json` are the handoff between `livy_task`
  and `get_partitions_task` — one JSON object per line, partition-column order preserved.
- The `impala_refresh_flags` Variable gates which Impala clusters get health-checked, refreshed and counted.

### Retry/idempotency design

- Every task except `swap_refresh_task` has `retries=3`, `retry_delay=60s`. Transient failures (Impala connection,
  `merge_log` write, Livy submission/RUNNING timeout, HDFS listing/manifest read) raise `AirflowException` and are
  retried. Failures that would repeat (bad config, missing table, new file detected, empty manifest, any Livy step
  after submission, Spark final state not `SUCCESS`) raise `AirflowFailException`, which bypasses retries.
- `swap_refresh_task` checks whether the `temp` HDFS path still exists to decide whether a previous attempt already
  completed the swap; any HDFS error other than "No such file or directory" fails the task. Swap order is `base →
  backup`, then `temp → base`; on failure it tries a `backup → base` rollback and logs the manual recovery command if
  that also fails.
- Refresh: per cluster, the HTTP API (`http_{cluster}_impala` connection, `GET /api/partition/refresh`) is called
  in parallel, 3 attempts per partition. Partitions that still fail are retried sequentially with
  `impala_query("refresh ...")`. A failed refresh is caught by the following count step.
- `after_count` must match across all refreshed clusters, otherwise the task raises `AirflowException`.

## Conventions worth knowing

- Airflow connections: `postgres_db` (Postgres), `cluster1` (preferred Impala cluster for the before count; the
  first other active cluster is used when `cluster1` is flagged off), `cluster2` (Livy),
  `http_{cluster}_impala` (Impala refresh API), plus the Impala clusters listed in `impala_refresh_flags`.
- `impala_query` returns `None` on failure and never raises — callers must check for `None`.
  `postgres_query` raises on failure — callers use try/except.
- Context values such as `data_interval_end` are injected by name and must default to `None` in the task signature.
- New DAG groups get their own subdirectory with a `CLAUDE.md`; shared wrappers go in `common/`.
