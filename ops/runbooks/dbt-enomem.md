# Runbook: dbt build fails with "Cannot allocate memory"

**Seen in production:** `eod.dbt_build` on 2026-12-04, 12-08 and 12-15 (3 of 12 runs). Each time the next run worked.

## How it happens

`dbt build` (about 17:32 ET in `eod`) reads every staged Parquet file of option snapshots and equity bars through the
Windows bind mount (`E:` -> `/opt/airflow/data`). Some reads fail with errno 12 even though the container has
gigabytes free: on 12-15, 12 GB was available right after the failure. The failures cluster when several heavy
models read at once. Since 12-15 dbt runs 2 threads instead of 4 (`dbt/profiles.yml`), and the task retries twice,
5 minutes apart.

## Symptoms

- A `❌ 任务失败：dbt build` card, and the close summary shows `❌ dbt build`.
- The `eod.dbt_build` task log contains one or more of:
  - `IO Error: Could not read from file ".../staged/option_snapshots/...parquet": Cannot allocate memory`
  - `IO Error: Could not read from file ".../staged/equity_bars/...parquet": Cannot allocate memory`
  - `Could not write file ".../curated/tmp_universe_daily.parquet": Cannot allocate memory`
- The failing models vary: `option_quotes`, `bars_current`, `universe_daily`. Their tests show `SKIP`.
- Collection is **not** affected. Only the curated tables keep the previous session's data.

## Fix

1. Check it was not a real out-of-memory kill: `docker stats --no-stream` and `dmesg`. A killed process ends without
   these IO errors. In that case see what else was running (a minute-bar backfill, an identity build).
2. Re-run the build after the collection window:

   ```bash
   docker compose exec airflow bash -c "cd /opt/airflow && /home/airflow/dbt/bin/dbt build --project-dir dbt --profiles-dir dbt"
   ```

   Or clear the `dbt_build` task of today's `eod` run in the Airflow UI, so `close_summary` runs again too.

## Verify

`dbt build` ends with `Completed successfully`. The next close summary shows `✅ dbt build` with today's date.

## If it keeps happening

- Lower `threads` to 1 in `dbt/profiles.yml`.
- Fewer, larger files: compact old `ingest_date=` partitions of staged option snapshots and equity bars.
