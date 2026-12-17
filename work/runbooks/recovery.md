# Recovery runbook: Kloud Kart batch jobs

This runbook is for someone who did not build the pipeline. It explains how to tell whether a
run finished, how to recover from a failed or killed run, how to re-run one month, how to roll
a table back, and what to do when a source file changes shape.

## Before you start

- Run every command from the repository root in PowerShell, with the containers up
  (`docker compose up -d`).
- There are two datasets, each with its own Iceberg namespace in the catalog `lake`:

  | Dataset | `--dataset` | Namespace |
  |---|---|---|
  | 2% development copy | `dev` | `lake.kloudkart_dev` |
  | Full history | `history` | `lake.kloudkart` |

  Try every recovery step on `dev` first. The examples below use dev. For history, replace
  `--dataset dev` with `--dataset history`.
- The raw exports in `/home/jovyan/data` are evidence. Never write, move or delete anything
  there. Every fix below works on the Iceberg tables only.
- Every check and maintenance step is a Python script in `work/jobs/` (in the container:
  `/home/jovyan/work/jobs/`), run with `spark-submit`. There are no SQL files.
  - `check_tables.py --check <name>` reads the tables and prints results; it never writes.
  - `table_admin.py --action rollback|remove_orphans` changes table metadata or files.
- Adding `2>/dev/null` to a command hides Spark's own warnings, so only the results and the
  script's log lines are printed.

### The jobs and the tables they write

| Job | Writes | `--month` |
|---|---|---|
| `ingest_events.py` | `events`, `rejected_rows` (source `events`), `reconciliation`, `run_log` | yes |
| `ingest_orders.py` | `order_lines`, `rejected_rows` (source `order_lines`), `reconciliation`, `run_log` | yes |
| `ingest_reference.py` | `products`, `promotions`, `rejected_rows` (sources `products`, `promotions`), `reconciliation`, `run_log` | no (always the whole file) |
| `apply_corrections.py` | `order_lines` (Finance's discounts and `correction_reason`, one MERGE), `correction_outcomes`, `run_log` | yes: only the month's order lines are read, merged and checked; every row of the list still gets one outcome (`outside_month` for a line in another month) |
| `build_promo_performance.py` | `promo_performance`, `run_log` | yes: only the promotions with a window day (own or baseline) in the month are recomputed and their rows replaced (one MERGE); falls back to the full build if the table does not exist |
| `evolve_tables.py` | Table definitions only, no data: `order_lines` gets `correction_reason`; `events` is partitioned by day and hash-distributed; `run_log` | no (whole tables; a second run makes 0 changes) |
| `maintain_tables.py` | Tags, compaction, snapshot expiry, orphan clean-up on every table; `run_log` (section 7) | no (whole tables) |

Existing namespaces need `evolve_tables.py` once before `apply_corrections.py` (it stops with
`run evolve_tables.py first` otherwise). New namespaces are created with these changes already.
A month run skips evolve_tables; on a new or rebuilt namespace, run a full rebuild first.
(Month run: `scripts/rebuild.sh <dataset> YYYY-MM`; its summary lists `evolve_tables` and
`ingest_reference` as `SKIPPED`. Full rebuild: `scripts/rebuild.sh <dataset>`.)

### rebuild.sh: every step in one Spark session

`rebuild.sh` runs the steps in the one correct order in a single `spark-submit` of
`jobs/run_pipeline.py` (one Spark session; the cache is cleared between steps). It stops at the
first failing step and exits with code 1. Each job still runs alone with `spark-submit` exactly as
in the commands below. Run it from the repository root:

```powershell
docker compose exec spark bash /home/jovyan/work/scripts/rebuild.sh dev            # full rebuild
docker compose exec spark bash /home/jovyan/work/scripts/rebuild.sh dev 2026-02    # one month
```

It writes `work/logs/<UTC time>_<dataset>[_<month>]/`: `pipeline.log` (all output, Spark's
included), `NN_<step>.log` (each step's own log lines), `steps.tsv` and `summary.txt` (one row
per step with its result and seconds, the time outside the steps and the total). A month run
passes `--month` to `ingest_events`, `ingest_orders`, `apply_corrections` and
`build_promo_performance`, so it already re-applies the month's corrections and rebuilds the
affected promotions (next section). A full rebuild remains the authority: run one after any
doubt about a month run, or after the promotions or the correction list change.

`ingest_orders.py` reads the curated `events` table to correct app order times, so run
`ingest_events.py` before it. The full order is `ingest_reference`, `ingest_events`,
`ingest_orders`, then `apply_corrections` and `build_promo_performance` (next section).

### ⚠ Required after every ingest_orders run: re-apply corrections, rebuild promo_performance

> **After `ingest_orders.py` finishes (full rebuild or one `--month`), always run
> `apply_corrections.py` and then `build_promo_performance.py` on the same dataset, in that
> order.** `ingest_orders` rewrites `order_lines` from the exports, which still contain the
> uncorrected discounts, so Finance's corrections would be lost.

```powershell
docker compose exec spark bash -c 'mkdir -p /home/jovyan/work/logs; set -o pipefail; spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/apply_corrections.py --dataset dev 2>&1 | tee /home/jovyan/work/logs/apply_corrections_dev_$(date +%Y%m%d_%H%M%S).log'
docker compose exec spark bash -c 'mkdir -p /home/jovyan/work/logs; set -o pipefail; spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/build_promo_performance.py --dataset dev 2>&1 | tee /home/jovyan/work/logs/build_promo_performance_dev_$(date +%Y%m%d_%H%M%S).log'
```

Both must end with `succeeded`. To check the corrections are in place, run `apply_corrections.py`
once more: on history it must report `already_applied` 1,884 and `nothing to change; no merge,
no new snapshot` (on dev: `already_applied` 28). After a month run of `ingest_orders.py`, both
jobs may instead be given the same `--month` (as `rebuild.sh <dataset> YYYY-MM` does): with
`--month 2026-03`, the month of every corrected line, the result is the same as above; with any
other month it reports `outside_month` for the 1,886 rows whose line is in March 2026 (on dev:
30) and changes nothing.

Outcomes `apply_corrections.py` reports: `applied` (discount and reason set), `reason_added`
(the discount was already right, only Finance's reason was set; expected once, on the first run
after `evolve_tables.py`: 1,884 on history, 28 on dev), `already_applied`, `duplicate`,
`rejected_unknown`, `rejected_conflict` (the same line with different discounts, or the same
discount with different reasons), `rejected_too_large`, `rejected_unreadable`, and in a month
run only `outside_month` (the line exists, but in another month: that run neither applies nor
rejects it; a full run decides). A month run still reports `rejected_unknown` for a line that is
in no month at all (it looks the list's keys up in the whole table).

Run a job like this (example: events on dev). The output is also saved to a new log file in
`work/logs/`, named `<job>_<dataset>_<timestamp>.log`, so a run never overwrites an earlier log
or the phase evidence in `work/evidence/`. Keep the single quotes: they stop PowerShell from
running `$(date ...)` itself.

```powershell
docker compose exec spark bash -c 'mkdir -p /home/jovyan/work/logs; set -o pipefail; spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/ingest_events.py --dataset dev 2>&1 | tee /home/jovyan/work/logs/ingest_events_dev_$(date +%Y%m%d_%H%M%S).log'
```

A job exits with code 0 when it succeeded and 1 when it stopped on a check (schema contract,
reconciliation or the H2 gate). A crash prints a Python traceback and exits with a non-zero code.

Run a check like this (example: `status` on dev):

```powershell
docker compose exec spark bash -c "spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/check_tables.py --dataset dev --check status 2>/dev/null"
```

| `--check` | What it shows |
|---|---|
| `status` | One row per run with its ending (section 1). |
| `run` | Latest run log rows, latest reconciliation of every source, rejects by reason. |
| `events` | Rows per era and event type, leftover duplicates, anonymous customers, commits. |
| `orders` | H2 correction, customer_id equivalence, order lines against purchases, reconciliation, commits. |
| `reference` | Products and promotions counts, parsed promotion times, reconciliation. |
| `edge` | Events outside October 2024 to September 2026 and the sessions they belong to. |
| `history --table <table>` | A table's snapshots, which were current, and its row count now. |
| `compare --table events\|order_lines --before <snapshot id> --month YYYY-MM` | A month re-run against an earlier snapshot (section 3). |
| `promo_compare --before <snapshot id>` | `promo_performance` now against an earlier snapshot of it, by time travel: every column except `computed_at` and the two snapshot-id columns; exit code 1 if any row differs. |
| `files --table events\|order_lines --month YYYY-MM` | Data files per partition spec id, the month's files per spec id and partition, rows in the month and the months either side. |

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
docker compose exec spark bash -c "spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/check_tables.py --dataset dev --check status 2>/dev/null"
```

`--check status` prints one row per run, newest first. A run whose `ending` is `NULL` never
finished. Before treating it as killed, make sure nothing is still running:

```powershell
docker compose exec spark bash -c "ps aux | grep [s]park-submit"
```

No output means no job is running, so a `NULL` ending means the run was killed. With no output the
command also exits with code 1 (that is `grep` finding nothing, not an error).

`--check run` shows the latest run log rows plus the latest reconciliation of every source:

```powershell
docker compose exec spark bash -c "spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/check_tables.py --dataset dev --check run 2>/dev/null"
```

## 2. How to recover a failed or killed run

### Step 1: find out what happened

Run `--check status` (section 1). For a `failed` run, read `message`. For more detail, read the
job's newest log file in `work/logs/` and look for lines containing `ERROR`.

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
commits of every table the job writes (see the table in "Before you start"). `--table` takes
`events`, `order_lines`, `products`, `promotions`, `rejects`, `reconciliation`, `run_log`,
`promo_performance` or `correction_outcomes`:

```powershell
docker compose exec spark bash -c "spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/check_tables.py --dataset dev --check history --table events 2>/dev/null"
```

The table the job list calls `rejected_rows` is `--table rejects` here.

How to read the output (take `started_at` of the killed or failed run from `--check status`):
- If the newest snapshot's `committed_at` is before the failed run's `started_at`, the run
  committed nothing to this table. Readers still see the previous complete version.
- `run_log` is the exception: it always has a commit just after `started_at`, the run's own
  `started` row (one row, `added` 1). That is expected and is not a data write.
- If there is a snapshot after `started_at`, the run committed this table completely, in one
  step, but did not reach `succeeded`. Its reconciliation may be missing. The re-run in step 3
  replaces it.
- `total_after` is the row count readers see. It never shows a partial number.

### Step 3: re-run the job

Re-run the same job with the same arguments (section "Before you start"). Every write is an
overwrite of the same data, so re-running is safe and gives the same result. The new run gets
a new `run_id`, and the old run's rows stay in `run_log` and `reconciliation` as history.
Check that the new run shows `succeeded` in `--check status` (the killed run keeps its `NULL`
ending for good), then that the reconciliation balances with `--check run` (section 1): the
latest rows of the job's source carry the new `run_id`, every one is `balanced` = `true`, and the
log ends with `unbalanced rows in the latest reconciliations: 0`. Run `--check history` on the
table once more: one new snapshot, with the expected `total_after`.

**⚠ If the job you re-ran is `ingest_orders.py`:** next run `apply_corrections.py`, then
`build_promo_performance.py`, on the same dataset (see "Required after every ingest_orders run"
in "Before you start"). `ingest_orders` rewrites `order_lines` from the exports, which still
contain the uncorrected discounts, so Finance's corrections would be lost.

### Step 4: clean up leftover files

A killed write can leave data files in the table folder that no snapshot refers to (orphan
files). They take disk space but readers never see them. Remove them with Iceberg's
`remove_orphan_files`, through `table_admin.py --action remove_orphans`.

Safety rules:
- No job may be running (`ps aux | grep [s]park-submit` shows nothing).
- `--older-than` (UTC, `YYYY-MM-DD HH:MM:SS`) must be at least 24 hours ago: the script refuses
  anything newer, and so does Iceberg's procedure itself, even for a dry run. Files newer than
  `--older-than` are never touched, so a write in progress cannot lose its files.
- **So orphans from a run killed today cannot be removed today.** A dry run on the same day
  reports `0 orphan file(s)`: that does not mean there are none. Do the clean-up at least 24 hours
  after the kill, with `--older-than` after the kill time and at least 24 hours ago. Example: a
  run killed at 2026-12-17 14:03:53 is cleaned from 2026-12-18 14:05 with
  `--older-than '2026-12-17 14:05:00'`. If nobody does, `maintain_tables.py` (section 7) removes
  them once they are 72 hours old.
- Always run a dry run first (without `--apply`): it lists the files it would delete and
  deletes nothing.

To see today how many files the killed run left (read-only), count the table's data files written
between the killed run's `started_at` and the re-run's `started_at` (from `--check status`; no
other job may have written the table in between):

```powershell
docker compose exec spark bash -c "find /home/jovyan/lake/warehouse/kloudkart_dev/events/data -type f -name '*.parquet' -newermt '<killed started_at>' ! -newermt '<re-run started_at>' | wc -l"
```

Then, at least 24 hours after the kill (replace `<older-than>` as described above):

```powershell
# 1. Dry run: lists orphan files, deletes nothing
docker compose exec spark bash -c "spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/table_admin.py --dataset dev --table events --action remove_orphans --older-than '<older-than>' 2>/dev/null"

# 2. Read the list. If every file is under the table's own data folder, delete them:
docker compose exec spark bash -c "spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/table_admin.py --dataset dev --table events --action remove_orphans --older-than '<older-than>' --apply 2>/dev/null"
```

Repeat for each table the killed job writes. An empty list (`orphan_file_location` with no rows
under it, and `0 orphan file(s)` in the log) means there is nothing to clean.

Tested on dev: on 2026-12-15 (with the earlier SQL version: `runbook_test_07`, `runbook_test_08`)
and on 2026-12-16 with `table_admin.py` (`table_admin_orphans_dry_run_dev.log`). Both found no
orphan files, as expected, because no write had been killed.

Rehearsed on dev on 2026-12-17 (`work/evidence/phase5/drill_rehearsal/`): `ingest_events.py` was
killed (`pkill -9 -f SparkSubmit`) 14 s into its write to `events`. No snapshot was committed,
readers kept 2,156,831 rows, the re-run succeeded and balanced, and the kill left 714 data files
(32.6 MiB with their checksums) that no snapshot refers to. The same-day clean-up found 0, as
described above; they are due for removal from 2026-12-18.

## 3. How to re-run one month safely

`ingest_events.py` and `ingest_orders.py` accept `--month YYYY-MM`. Each replaces only that
month's time window of its table, and only that month's rejects for its source, each in one
commit. The other months are not touched.
- **Events** read only the export folders of that month and of the next month (events arrive up
  to 7 days late), keep the events whose `event_ts` falls in the month, and remove duplicates
  among them. The log says how many files of each era it read.
- **Orders** read all order exports (they are few, and a re-export of one month sits in a later
  month's folder), and keep the lines whose corrected order time falls in the month. Before
  writing anything, the job checks that the month's corrected orders plus the corrected orders
  already in the table for all other months equal the expected H2 count, and that every
  corrected gap is 0 to 1 minute. If not, it logs `failed` and writes nothing.

The example below re-runs February 2026 of events; for orders use `--table order_lines` and
`ingest_orders.py`.

1. Note the current snapshot of the table (the newest row under `made_current_at` in the
   history). You need it to compare afterwards:

   ```powershell
   docker compose exec spark bash -c "spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/check_tables.py --dataset dev --check history --table events 2>/dev/null"
   ```

2. Re-run the month:

   ```powershell
   docker compose exec spark bash -c 'mkdir -p /home/jovyan/work/logs; set -o pipefail; spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/ingest_events.py --dataset dev --month 2026-02 2>&1 | tee /home/jovyan/work/logs/ingest_events_dev_$(date +%Y%m%d_%H%M%S).log'
   ```

   The log's `reconciliation totals` line covers that month only, and the run must end with
   `succeeded`.

   **⚠ Orders only: before step 3, run `apply_corrections.py` and then
   `build_promo_performance.py` on the same dataset** (commands in "Required after every
   ingest_orders run"). `ingest_orders` rewrites the month's `order_lines` from the exports,
   which still contain the uncorrected discounts, so Finance's corrections in that month would
   be lost. Re-applying them first also means the comparison in step 3 sees the month with its
   corrections, as it was in the snapshot from step 1. To check the corrections are in place,
   run `apply_corrections.py` once more: on history it must report `already_applied` 1,884 and
   no new snapshot.

3. Compare with the snapshot from step 1 using time travel:

   ```powershell
   docker compose exec spark bash -c "spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/check_tables.py --dataset dev --check compare --table events --before <snapshot_id> --month 2026-02 2>/dev/null"
   ```

   It prints, for the month and for everything outside it, the row count and a fingerprint (the
   sum of a hash of every column except `ingested_at`) before and after. Expected: `before and
   after are identical in the month and outside it`, exit code 0. If they differ, it logs
   `before and after differ in: ...` and exits with code 1.

4. Check the month's reconciliation and run log rows with `--check run`: the latest `events`
   reconciliation is the one month, and it must be balanced.

## 4. How to roll a table back to a known-good snapshot

Use this when a run completed but wrote wrong data and you need the previous version back
quickly. A rollback is one metadata commit: no data files are rewritten, and the undone
snapshot stays in the history.

1. List the table's snapshots and choose the last good one (by `committed_at`, and the run in
   `--check status` that wrote it):

   ```powershell
   docker compose exec spark bash -c "spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/check_tables.py --dataset dev --check history --table events 2>/dev/null"
   ```

2. Roll back (`table_admin.py` calls Iceberg's `rollback_to_snapshot` procedure):

   ```powershell
   docker compose exec spark bash -c "spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/table_admin.py --dataset dev --table events --action rollback --snapshot <snapshot_id> 2>/dev/null"
   ```

   It logs the previous and current snapshot ids, then the latest history rows and the row
   count. Spark's warnings (hidden by `2>/dev/null`) include a harmless
   `WARN Spark3Util: Failed to load catalog: kloudkart_dev` with `CATALOG_NOT_FOUND`: Iceberg
   first tries the database name as a catalog, then finds the table in `lake`.

3. Verify: run `--check history --table <table>` again. The newest row under `made_current_at`
   must be the chosen snapshot, the snapshots you undid show `is_current_ancestor = false`, and
   `rows now` must be the chosen snapshot's `total_after`. Then run the table's check
   (`--check events`, `--check orders` or `--check reference`).

4. A rollback changes only that table. `rejected_rows` and `reconciliation` still describe the
   later run. To make everything consistent again, fix the cause and re-run the job.
   **⚠ If that job is `ingest_orders.py`**, follow it with `apply_corrections.py` and then
   `build_promo_performance.py` on the same dataset ("Required after every ingest_orders run"):
   `ingest_orders` rewrites `order_lines` from the exports, which still contain the uncorrected
   discounts, so Finance's corrections would be lost.

Tested on dev:
- 2026-12-15, with the earlier SQL version: `kloudkart_dev.events` was rolled back from
  snapshot 6486025122133911507 to 6604518080856613047, verified, and restored by re-running
  `ingest_events.py` (new snapshot 3678926131452296991, 2,156,831 rows, run succeeded).
  Evidence: `work/evidence/phase2/runbook_test_01` to `runbook_test_06`.
- 2026-12-16, with `table_admin.py`: `kloudkart_dev.order_lines` was rolled back from the
  2025-11 month-run snapshot 335110848374499924 to its parent 5606727851448308305 (the full
  rebuild, which `--check compare` had shown to hold identical data); 101,727 rows. Evidence:
  `table_admin_rollback_dev.log`.

## 5. When a source column changes

Every job checks each raw file's schema (the Parquet footer, or the CSV header row) against the
contract in `work/jobs/common.py` before it reads any data. You can run the same check on its
own without reading data rows:

```powershell
docker compose exec spark bash -c 'mkdir -p /home/jovyan/work/logs; set -o pipefail; spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/check_sources.py --dataset dev 2>&1 | tee /home/jovyan/work/logs/check_sources_dev_$(date +%Y%m%d_%H%M%S).log'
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

A renamed column shows as two messages: the old name `is missing` and the new name is an
`unexpected column`.

In every case the job wrote nothing: it logged `failed` in `run_log` (with the messages in
`message`), and the tables still show the last good run. `check_sources.py` only prints; it writes
no `run_log` row. While the file is there, every full run and `rebuild.sh` stops at the check;
a `--month` run stops too if the file's folder is the month's or the next month's (a month run
checks only those folders).

Rehearsed on dev on 2026-12-17 (`work/evidence/phase5/drill_rehearsal/`): a copy of a new-era file
with `price_pesewas` renamed to `price_pesewa` in a new folder made `check_sources.py` and
`ingest_events.py` stop with exactly those two messages and no new `events` snapshot.

What to do:
1. Do not edit or move the raw file, and do not switch to schema inference or `mergeSchema`.
2. Find out from the source owner whether this is a new export era (a deliberate format
   change) or a broken export. Compare with `work/evidence/phase1/*/schema_eras.csv`.
3. If it is a broken export, ask for a corrected re-export. The pipeline stays on the last
   good data in the meantime.
4. If it is a new era: add an explicit schema for it to `common.py` (`SOURCE_SCHEMAS`), route
   its files to it in `list_source_files`, and map it to the curated columns in the job (as
   `read_old_era` and `read_new_era` do in `ingest_events.py`). Test on dev, run
   `check_sources.py` on both datasets, then re-run the job. **⚠ If that job is
   `ingest_orders.py`**, follow it with `apply_corrections.py` and then
   `build_promo_performance.py` ("Required after every ingest_orders run").

## 6. Known limitation: one commit per table, not per run

A run writes several tables, each in its own commit: for example `ingest_events.py` commits
`events`, then `rejected_rows`, then `reconciliation`, then `run_log`. Each commit is complete
on its own, but there is no single commit across tables. If a run is killed between two
commits, one table can hold the new run's data while another still holds the previous run's.

This is why `succeeded` is written last: a run without `succeeded` is never to be trusted,
even if its main table looks complete. The fix for any partial run is always the same: re-run
the job (section 2, step 3). Because every write is an overwrite, the re-run brings all the
tables back in line. **⚠ After re-running `ingest_orders.py`**, run `apply_corrections.py` and
then `build_promo_performance.py` ("Required after every ingest_orders run"), or Finance's
corrections are lost.

## 7. Routine maintenance (`maintain_tables.py`)

`maintain_tables.py` keeps the warehouse from growing without limit. For every table it:
creates the evidence tags, compacts the small bookkeeping tables (`run_log`, `reconciliation`,
`correction_outcomes`, `rejected_rows`), expires old snapshots and deletes orphan files. It never
changes the rows readers see.

- **When to run:** as its own scheduled job (for example weekly, at a quiet hour), not inside
  `rebuild.sh`. Do not run it straight after a rebuild you may still want to roll back.
- **It must run alone.** No other job may be running (`ps aux | grep [s]park-submit` shows
  nothing): compaction of `run_log` or `reconciliation` can make another job's commit fail.
- **`--retain-last 5` (default):** each table keeps its current snapshot and the 4 before it.
  That is the rollback window of section 4: the last 4 runs for `events` (one commit per full
  or month run), about the last 2 rebuilds for `order_lines` (`ingest_orders` and the
  `apply_corrections` MERGE each commit). Older snapshots cannot be rolled back to or read by
  time travel after the run, so take any rollback decision before maintenance.
  `promo_performance` keeps only its current snapshot and the month builds since the last full
  build (a full build replaces the table, so older versions are not its ancestors; a month build's
  MERGE is an ordinary commit): fix it by rebuilding, not by rolling back.
- **Tags never expire.** `order_lines` keeps `phase3_before` and `phase3_after`, `events` keeps
  `phase4_before_dayspec`, with their data files, until someone drops the tag. Read a tag with
  `spark.read.option("tag", "phase3_before").table(...)`. The job stops before expiring anything
  if a tagged snapshot is missing or a tag points elsewhere.
- **Orphan files** are only deleted when older than 72 hours, so files of a write still in
  progress are never touched. The log lists them (dry run) before deleting.
- `events` is never compacted: it would rewrite the month-partitioned files into the day spec.

```powershell
docker compose exec spark bash -c "mkdir -p /home/jovyan/work/logs; set -o pipefail; spark-submit --py-files /home/jovyan/work/jobs/common.py,/home/jovyan/work/jobs/table_admin.py /home/jovyan/work/jobs/maintain_tables.py --dataset dev --retain-last 5 2>/home/jovyan/work/logs/maintain_tables_dev.err | tee /home/jovyan/work/logs/maintain_tables_dev.log"
```

The log ends with a summary table: snapshots, data files, data bytes and folder size per table,
before and after, and the warehouse size. The run must end with `succeeded`.
