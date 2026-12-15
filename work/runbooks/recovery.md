# Recovery runbook: Kloud Kart batch jobs

This runbook is for someone who did not build the pipeline. It explains how to tell whether a
run finished, how to recover from a failed or killed run, how to re-run one month, how to roll
a table back, and what to do when a source file changes shape.

## Before you start

- Run every command from the repository root in PowerShell, with the containers up
  (`docker compose up -d`).
- There are two datasets, each with its own Iceberg namespace in the catalog `lake`:

  | Dataset | `--dataset` | Namespace (`ns`) | Database name (`db`) |
  |---|---|---|---|
  | 2% development copy | `dev` | `lake.kloudkart_dev` | `kloudkart_dev` |
  | Full history | `history` | `lake.kloudkart` | `kloudkart` |

  Try every recovery step on `dev` first. The examples below use dev. For history, replace
  `dev`, `lake.kloudkart_dev` and `kloudkart_dev` with `history`, `lake.kloudkart` and
  `kloudkart`.
- The raw exports in `/home/jovyan/data` are evidence. Never write, move or delete anything
  there. Every fix below works on the Iceberg tables only.
- The SQL files are in `work/sql/` (in the container: `/home/jovyan/work/sql/`). Multi-line
  SQL always goes in a file run with `spark-sql -f`, because PowerShell breaks inline quoting.

### The jobs and the tables they write

| Job | Writes | `--month` |
|---|---|---|
| `ingest_events.py` | `events`, `rejected_rows` (source `events`), `reconciliation`, `run_log` | not supported yet |
| `ingest_orders.py` | `order_lines`, `rejected_rows` (source `order_lines`), `reconciliation`, `run_log` | yes |
| `ingest_reference.py` | `products`, `promotions`, `rejected_rows` (sources `products`, `promotions`), `reconciliation`, `run_log` | no (always the whole file) |

`ingest_orders.py` reads the curated `events` table to correct app order times, so run
`ingest_events.py` before it. The full order is `ingest_reference`, `ingest_events`,
`ingest_orders`.

Run a job like this (example: events on dev). The output is also saved to a log file:

```powershell
docker compose exec spark bash -c "set -o pipefail; spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/ingest_events.py --dataset dev 2>&1 | tee /home/jovyan/work/evidence/phase2/ingest_events_dev.log"
```

A job exits with code 0 when it succeeded and 1 when it stopped on a check (schema contract,
reconciliation or the H2 gate). A crash prints a Python traceback and exits with a non-zero code.

## 1. How to tell whether a run finished

Every run writes a `started` row to `run_log` before it does anything else. When it ends it
writes `succeeded` or `failed`. `succeeded` is written last, only after every table has been
written and reconciled. So:

| What `run_log` shows for a `run_id` | Meaning |
|---|---|
| `started` and `succeeded` | Finished; every table committed and every month balanced. |
| `started` and `failed` | Stopped by a check or an error; the `message` column says why. |
| `started` only | Killed (out of memory, container stopped, Ctrl+C), or still running. |

```powershell
docker compose exec spark bash -c "spark-sql --hivevar ns=lake.kloudkart_dev -f /home/jovyan/work/sql/run_status.sql 2>/dev/null"
```

`run_status.sql` prints one row per run, newest first. A run whose `ending` is `NULL` never
finished. Before treating it as killed, make sure nothing is still running:

```powershell
docker compose exec spark bash -c "ps aux | grep [s]park-submit"
```

No output means no job is running, so a `NULL` ending means the run was killed.

`check_run.sql` shows the latest run log rows plus the reconciliation of the latest events run:

```powershell
docker compose exec spark bash -c "spark-sql --hivevar ns=lake.kloudkart_dev -f /home/jovyan/work/sql/check_run.sql 2>/dev/null"
```

## 2. How to recover a failed or killed run

### Step 1: find out what happened

Run `run_status.sql` (section 1). For a `failed` run, read `message`. For more detail, read the
job's log file in `work/evidence/phase2/` and look for lines containing `ERROR`.

- **Schema contract error** (`schema problem(s)` or `file(s) in no known export folder`): the
  job stopped before writing any data. Go to section 5.
- **Reconciliation failed for months [...]** or **H2 check failed**: the data or a rule
  changed. Do not re-run until you understand why, and never change a rule just to make a
  number match.
- **A Python traceback, or no ending row at all**: usually memory or an interruption. Continue
  with step 2.

### Step 2: show that no half-result was visible

Each table is replaced in a single Iceberg commit (one snapshot). Readers always see either the
whole previous snapshot or the whole new one, never part of a write. To confirm this, list the
commits of every table the job writes (see the table in "Before you start"):

```powershell
docker compose exec spark bash -c "spark-sql --hivevar db=kloudkart_dev --hivevar tbl=events -f /home/jovyan/work/sql/table_history.sql 2>/dev/null"
```

How to read the output:
- If the newest snapshot's `committed_at` is before the failed run's `started_at`, the run
  committed nothing to this table. Readers still see the previous complete version.
- If there is a snapshot after `started_at`, the run committed this table completely, in one
  step, but did not reach `succeeded`. Its reconciliation may be missing. The re-run in step 3
  replaces it.
- `total_after` is the row count readers see. It never shows a partial number.

### Step 3: re-run the job

Re-run the same job with the same arguments (section "Before you start"). Every write is an
overwrite of the same data, so re-running is safe and gives the same result. The new run gets
a new `run_id`, and the old run's rows stay in `run_log` and `reconciliation` as history.
Check that the new run shows `succeeded` in `run_status.sql`.

### Step 4: clean up leftover files

A killed write can leave data files in the table folder that no snapshot refers to (orphan
files). They take disk space but readers never see them. Remove them with Iceberg's
`remove_orphan_files`, through `remove_orphans.sql`.

Safety rules:
- No job may be running (`ps aux | grep [s]park-submit` shows nothing).
- `older_than` must be safely in the past: at least 24 hours ago, and before the start of any
  run that might still be writing. Files newer than `older_than` are never touched, so a write
  in progress cannot lose its files. Orphans from a run killed today are removed by a clean-up
  run tomorrow or later.
- Always run a dry run first (`dry_run=true`): it lists the files it would delete and deletes
  nothing.

```powershell
# 1. Dry run: lists orphan files, deletes nothing
docker compose exec spark bash -c "spark-sql --hivevar db=kloudkart_dev --hivevar tbl=events --hivevar 'older_than=2026-12-14 00:00:00' --hivevar dry_run=true -f /home/jovyan/work/sql/remove_orphans.sql 2>/dev/null"

# 2. Read the list. If every file is under the table's own data folder, delete them:
docker compose exec spark bash -c "spark-sql --hivevar db=kloudkart_dev --hivevar tbl=events --hivevar 'older_than=2026-12-14 00:00:00' --hivevar dry_run=false -f /home/jovyan/work/sql/remove_orphans.sql 2>/dev/null"
```

Repeat for each table the killed job writes. An empty list (`orphan_file_location` with no rows
under it) means there is nothing to clean.

Tested on dev on 2026-12-15: both commands ran on `kloudkart_dev.events` and found no orphan
files, as expected, because no write had been killed
(`work/evidence/phase2/runbook_test_07_orphans_dry_run_dev.log`, `runbook_test_08_orphans_remove_dev.log`).

## 3. How to re-run one month safely

Only `ingest_orders.py` supports `--month YYYY-MM` at present. It reads all order exports (they
are few), keeps the lines whose corrected order time falls in that month, and replaces only that
month's time window of `order_lines`, and only that month's `order_lines` rejects, each in one
commit. The other months are not touched.

1. Note the current snapshot of `order_lines` (the newest `snapshot_id` in the output). You
   need it to compare afterwards:

   ```powershell
   docker compose exec spark bash -c "spark-sql --hivevar db=kloudkart_dev --hivevar tbl=order_lines -f /home/jovyan/work/sql/table_history.sql 2>/dev/null"
   ```

2. Re-run the month:

   ```powershell
   docker compose exec spark bash -c "set -o pipefail; spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/ingest_orders.py --dataset dev --month 2025-11 2>&1 | tee /home/jovyan/work/evidence/phase2/ingest_orders_dev_month_2025-11.log"
   ```

   The log's `reconciliation totals` line covers that month only, and the run must end with
   `succeeded`. After a month run, the job also checks that the whole table still has the
   expected number of corrected orders (H2), and fails otherwise.

3. Compare with the snapshot from step 1 using time travel. Put that snapshot in `snap`:

   ```powershell
   docker compose exec spark bash -c "spark-sql --hivevar ns=lake.kloudkart_dev --hivevar snap=<snapshot_id> --hivevar month_start=2025-11-01 --hivevar month_end=2025-12-01 -f /home/jovyan/work/sql/compare_orders_month.sql 2>/dev/null"
   ```

   Expected: the month has the same number of lines before and after; `only_in_full_rebuild`
   and `only_after_month_run` are both 0 (no line differs in any column except `ingested_at`);
   only the re-run month appears under `rewritten_lines`; the reconciliation row is balanced.

`ingest_events.py` has no `--month` yet: re-run it in full (about 2 minutes on dev). Late
events arrive up to 7 days after the event date, so a future events month run must also read
the first folders of the next month.

## 4. How to roll a table back to a known-good snapshot

Use this when a run completed but wrote wrong data and you need the previous version back
quickly. A rollback is one metadata commit: no data files are rewritten, and the undone
snapshot stays in the history.

1. List the table's snapshots and choose the last good one (by `committed_at`, and the run in
   `run_status.sql` that wrote it):

   ```powershell
   docker compose exec spark bash -c "spark-sql --hivevar db=kloudkart_dev --hivevar tbl=events -f /home/jovyan/work/sql/table_history.sql 2>/dev/null"
   ```

2. Roll back (`rollback_table.sql` calls `CALL lake.system.rollback_to_snapshot`):

   ```powershell
   docker compose exec spark bash -c "spark-sql --hivevar db=kloudkart_dev --hivevar tbl=events --hivevar snap=<snapshot_id> -f /home/jovyan/work/sql/rollback_table.sql 2>/dev/null"
   ```

   It prints `previous_snapshot_id` and `current_snapshot_id`, then the current snapshot and
   row count. The stderr log contains a harmless warning,
   `WARN Spark3Util: Failed to load catalog: kloudkart_dev` with `CATALOG_NOT_FOUND`: Iceberg
   first tries the database name as a catalog, then finds the table in `lake`.

3. Verify: run `table_history.sql` again. The newest row under `made_current_at` must be the
   chosen snapshot, the snapshots you undid show `is_current_ancestor = false`, and `rows_now`
   must be the chosen snapshot's `total_after`. Then run the table's check file
   (`check_events.sql`, `check_orders.sql` or `check_reference.sql`).

4. A rollback changes only that table. `rejected_rows` and `reconciliation` still describe the
   later run. To make everything consistent again, fix the cause and re-run the job.

Tested on dev on 2026-12-15: `kloudkart_dev.events` was rolled back from snapshot
6486025122133911507 to 6604518080856613047, verified, and restored by re-running
`ingest_events.py` (new snapshot 3678926131452296991, 2,156,831 rows, run succeeded). Evidence:
`work/evidence/phase2/runbook_test_01` to `runbook_test_06`.

## 5. When a source column changes

Every job checks each raw file's schema (the Parquet footer, or the CSV header row) against the
contract in `work/jobs/common.py` before it reads any data. You can run the same check on its
own without reading data rows:

```powershell
docker compose exec spark bash -c "set -o pipefail; spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/check_sources.py --dataset dev 2>&1 | tee /home/jovyan/work/evidence/phase2/check_sources_dev.log"
```

Good output ends with `INFO check_sources All sources match the contract` (exit code 0). A
problem looks like this (from `work/evidence/phase2/contract_selftest_dev.log`, where an
old-era file was deliberately checked against the new-era schema):

```
selftest: 4 schema problem(s) across 1 file(s). Stopping before any write.
  .../year=2024/month=10/part-00000.parquet: column 'event_ts' is timestamp[us], expected timestamp[us, tz=UTC]
  .../year=2024/month=10/part-00000.parquet: column 'price_pesewas' is missing
  .../year=2024/month=10/part-00000.parquet: column 'app_version' is missing
  .../year=2024/month=10/part-00000.parquet: unexpected column 'price_ghs' (double)
```

What each message means:
- `column 'x' is missing`: the file no longer has a column the job needs.
- `column 'x' is <type>, expected <type>`: the column's type changed, for example a number
  that became text.
- `unexpected column 'x'`: the file has a column the contract does not know about.
- `file(s) in no known export folder`: a file is in a folder whose name matches no known
  export pattern, so the job cannot tell which schema applies.

In every case the job wrote nothing: it logged `failed` in `run_log`, and the tables still show
the last good run.

What to do:
1. Do not edit or move the raw file, and do not switch to schema inference or `mergeSchema`.
2. Find out from the source owner whether this is a new export era (a deliberate format
   change) or a broken export. Compare with `work/evidence/phase1/*/schema_eras.csv`.
3. If it is a broken export, ask for a corrected re-export. The pipeline stays on the last
   good data in the meantime.
4. If it is a new era: add an explicit schema for it to `common.py` (`SOURCE_SCHEMAS`), route
   its files to it in `list_source_files`, and map it to the curated columns in the job (as
   `read_old_era` and `read_new_era` do in `ingest_events.py`). Test on dev, run
   `check_sources.py` on both datasets, then re-run the job.

## 6. Known limitation: one commit per table, not per run

A run writes several tables, each in its own commit: for example `ingest_events.py` commits
`events`, then `rejected_rows`, then `reconciliation`, then `run_log`. Each commit is complete
on its own, but there is no single commit across tables. If a run is killed between two
commits, one table can hold the new run's data while another still holds the previous run's.

This is why `succeeded` is written last: a run without `succeeded` is never to be trusted,
even if its main table looks complete. The fix for any partial run is always the same: re-run
the job (section 2, step 3). Because every write is an overwrite, the re-run brings all the
tables back in line.
