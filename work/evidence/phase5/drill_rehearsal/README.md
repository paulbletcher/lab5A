# Drill rehearsal on dev (2026-12-17)

**Rehearsal, not the instructor's drill.** Both Lab 5A incident drills were rehearsed on the dev
dataset only (`lake.kloudkart_dev`, raw exports `/home/jovyan/data/dev`); history was not touched.
Every recovery step followed `work/runbooks/recovery.md` as written before this rehearsal, as an
on-call person would. Times are UTC (host and container clocks). Files named below are in this
folder; the full Spark logs are in `work/logs/drill_rehearsal/` (not in git).

## Drill 1: job killed mid-write

### Timeline

| Time (UTC) | What happened | Evidence |
|---|---|---|
| 14:00:52 | Before: `events` current snapshot 503038728256398912 (13:30:04), 2,156,831 rows; 3,418 files in the table's data folder | `d1_00_history_events_before.log`, `d1_01_kill_driver.log` |
| 14:01:17.296 | Attempt 1: `spark-submit ingest_events.py --dataset dev` started (run 7abc0daa…, `started` 14:01:25) | `d1_01_kill_driver.log` |
| 14:02:18 | Write to `events` started (`OverwriteByExpressionExec: Start processing … kloudkart_dev.events`) | `d1_01_ingest_events_killed_key_lines.log` |
| 14:02:18.696 | Attempt 1 killed: `pkill -9 -f SparkSubmit`, exit code 137. My trigger matched an earlier `run_log` commit, so the kill came 16 ms after the write started: no data file had been written (3,418 files after). Kept as attempt 1; repeated so that the kill would leave files behind | `d1_01_kill_driver.log` |
| 14:02:37.539 | Attempt 2 started (run ab97bb98…, `started` 14:02:46) | `d1_02_kill_driver_attempt2.log` |
| 14:03:39 | Write to `events` started | `d1_02_ingest_events_killed_attempt2_key_lines.log` |
| 14:03:46 | Writers of partitions 0-3 committing their data files | same |
| 14:03:53 | Partition 0 committed (the trigger) | same |
| **14:03:53.539** | **Attempt 2 killed**: `pkill -9 -f SparkSubmit`, exit code 137, 14 s into the write; the table commit (`IcebergBatchWrite … is committing`) never happened. Data folder 3,418 → 4,846 files | `d1_02_kill_driver_attempt2.log` |
| 14:04:19 | Runbook section 1: `--check status`: both runs `started`, ending `NULL`; `ps` shows no job | `d1_03_status.log` |
| 14:04:49-14:05:36 | Section 2 step 2: `--check history` on `events`, `rejects`, `reconciliation`, `run_log` | `d1_05_history_*.log` |
| 14:05:46 | Section 2 step 3: re-run (run 339f22e3…, `started` 14:06:02) | `d1_06_rerun_ingest_events_key_lines.log` |
| 14:07:31 | New `events` snapshot 3386022649878183595, 2,156,831 rows | `d1_09_history_events_after.log` |
| 14:07:39 | Re-run `succeeded` in 100 s; totals raw 2,165,073, rejected 0, duplicates 8,242, curated 2,156,831 | `d1_06_rerun_ingest_events_key_lines.log`, `d1_07_status_after.log` |
| 14:08:22 | `--check run`: 25 `events` months, every row `balanced` = `true`, `unbalanced rows in the latest reconciliations: 0` | `d1_08_run_after.log` |
| 14:08:51 | Section 2 step 4: dry run with `--older-than` = now: refused, `--older-than must be at least 24 hours in the past` | `d1_10_orphans_dry_run_now.log` |
| 14:09:06-14:09:54 | Dry run, then `--apply`, with `--older-than '2026-12-16 14:08:00'` (24 h ago, as the runbook requires): `0 orphan file(s)` both times | `d1_11_orphans_dry_run_24h.log`, `d1_12_orphans_apply_24h.log` |
| about 14:10 | Outside the runbook, read-only: Iceberg's own procedure also refuses a dry run under 24 hours; a metadata check finds that all 1,428 files written at 14:03 are in no snapshot: 714 Parquet data files (one per day partition) and their 714 `.crc` checksums, 32.6 MiB | `d1_13a_iceberg_refusal.log`, `d1_13_orphan_count_direct.log` and `.py` |

### What the table history showed

- `events`: newest snapshot 13:30:04, before both killed runs started (14:01:25, 14:02:46); `rows
  now` 2,156,831. No half-written snapshot: readers saw the previous complete version throughout.
- `rejects` (13:30:24) and `reconciliation` (13:30:25): nothing after the killed runs started.
- `run_log`: two commits after the start (14:01:28 and 14:02:48), each the killed run's own
  `started` row, not data.
- After the re-run: exactly one new `events` snapshot (14:07:31, `total_after` 2,156,831).

### Commands (from the repository root, PowerShell)

```powershell
docker compose exec spark bash -c "spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/check_tables.py --dataset dev --check status 2>/dev/null"
docker compose exec spark bash -c "ps aux | grep [s]park-submit"
docker compose exec spark bash -c "spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/check_tables.py --dataset dev --check history --table events 2>/dev/null"
#   ... and --table rejects, reconciliation, run_log
docker compose exec spark bash -c 'mkdir -p /home/jovyan/work/logs; set -o pipefail; spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/ingest_events.py --dataset dev 2>&1 | tee /home/jovyan/work/logs/ingest_events_dev_$(date +%Y%m%d_%H%M%S).log'
docker compose exec spark bash -c "spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/check_tables.py --dataset dev --check run 2>/dev/null"
docker compose exec spark bash -c "spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/table_admin.py --dataset dev --table events --action remove_orphans --older-than '2026-12-17 14:08:51' 2>/dev/null"   # refused
docker compose exec spark bash -c "spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/table_admin.py --dataset dev --table events --action remove_orphans --older-than '2026-12-16 14:08:00' 2>/dev/null"
docker compose exec spark bash -c "spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/table_admin.py --dataset dev --table events --action remove_orphans --older-than '2026-12-16 14:08:00' --apply 2>/dev/null"
docker compose exec spark bash -c "find /home/jovyan/lake/warehouse/kloudkart_dev/events/data -type f -name '*.parquet' -newermt '2026-12-17 14:02:46' ! -newermt '2026-12-17 14:06:02' | wc -l"   # new runbook command: 714
```

The kill itself (inside the container): `spark-submit … ingest_events.py --dataset dev > <log> &`,
a loop that waits for a `Committed partition` line after the `events` write starts, then
`pkill -9 -f SparkSubmit` (`d1_02_kill_driver_attempt2.log`).

### What the runbook got right

- `--check status` showed the killed runs exactly as section 1 says (`started`, ending `NULL`).
- Section 2 step 2's rule held for every data table: no snapshot after the start, so nothing half
  written was visible; `total_after` never showed a partial number.
- Re-running the same command recovered everything; the re-run balanced and the killed runs stayed
  in `run_log` as history.
- The 24-hour safety rule is real and enforced, by the script and by Iceberg.

### What it got wrong, unclear or missing

1. The `ps` check exits with code 1 when nothing runs (`grep` found nothing). Not said; it looks like
   an error.
2. Step 2: `run_log` always has a commit after `started_at` (the run's own `started` row). Read
   literally, the rule "a snapshot after `started_at` … the run committed this table completely"
   called that a completed write. Also, the job table says `rejected_rows` but `--table` takes
   `rejects`.
3. Step 3 said only "check `succeeded`". It did not say how to confirm the reconciliation
   balances (`--check run`) or to check the table's history again.
4. Step 4 did not say that orphans from a kill **today** cannot be removed today: a same-day dry run
   reports `0 orphan file(s)` while 714 data files are orphaned. The example's fixed date
   (`2026-12-14 00:00:00`) gave no rule for choosing `--older-than`, and there was no way to see the
   orphans on the day.

## Drill 2: changed column in a new export

### Timeline

| Time (UTC) | What happened | Evidence |
|---|---|---|
| 14:11:00 | Added `/home/jovyan/data/dev/clickstream/ingest_date=2026-10-04/part-rehearsal.parquet` (new folder): a pyarrow copy of `ingest_date=2026-10-03/part-00000.parquet`, 12 rows, `price_pesewas` renamed `price_pesewa`. Source SHA-256 500dab9f… before and after; dev files 9,226 → 9,227 | `d2_01_add_file.log` |
| 14:11:09-14:11:22 | `check_sources.py` and `ingest_events.py` (run 17ddf984…) both stopped before any write, exit 1, but with **3** problems: my copy used `pq.read_table`, which added `ingest_date` from the folder name as a column. A mistake in the rehearsal, not in the pipeline (the contract caught it too) | `d2_02_check_sources.log`, `d2_03_ingest_events.log` |
| 14:11:32 | Rewrote my file from the file alone (`pq.ParquetFile(...).read()`): exactly one change, the rename | `d2_04_rewrite_file.log` |
| 14:11:41 | `check_sources.py`: `ERROR … clickstream_new: 2 schema problem(s) across 9189 file(s). Stopping before any write.` `column 'price_pesewas' is missing`; `unexpected column 'price_pesewa' (int64)`; exit 1 | `d2_05_check_sources.log` |
| 14:11:50-14:11:53 | `ingest_events.py` (run d6d3b969…): the same 2 messages, `failed` in `run_log` with them in `message`, exit 1 | `d2_06_ingest_events.log`, `d2_08_status.log` |
| 14:12:10 | `events` history: no new snapshot (still 3386022649878183595, 2,156,831 rows) | `d2_07_history_events.log` |
| 14:12:32 | Deleted my file and the empty folder I had created (`rmdir`, which only removes an empty folder); dev files back to 9,226; source SHA-256 unchanged | `d2_09_remove_file.log` |
| 14:12:36 | `check_sources.py`: `All sources match the contract`, exit 0 | `d2_10_check_sources_after.log` |

The rehearsal needed one added file beside the dev exports, as the real drill will add one; no
generated file was modified, moved or deleted (checksum confirmed), and the added file and folder
were removed afterwards.

### What the table history showed

`events` kept snapshot 3386022649878183595 (14:07:31) through both failed runs: the contract
stopped the job before it read any data. `run_log` has the two `failed` rows with the full messages.

### Commands

```powershell
docker compose exec spark bash -c 'mkdir -p /home/jovyan/work/logs; set -o pipefail; spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/check_sources.py --dataset dev 2>&1 | tee /home/jovyan/work/logs/check_sources_dev_$(date +%Y%m%d_%H%M%S).log'
docker compose exec spark bash -c 'mkdir -p /home/jovyan/work/logs; set -o pipefail; spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/ingest_events.py --dataset dev 2>&1 | tee /home/jovyan/work/logs/ingest_events_dev_$(date +%Y%m%d_%H%M%S).log'
docker compose exec spark bash -c "spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/check_tables.py --dataset dev --check history --table events 2>/dev/null"
```

The file was added and removed with the pyarrow and `rm` / `rmdir` commands in `d2_04_rewrite_file.log`
and `d2_09_remove_file.log`.

### What the runbook got right

- Section 5's messages are the ones printed, and its rule held: the job wrote nothing, logged
  `failed`, and the tables showed the last good run.
- Its advice not to edit or move the raw file, and to ask the source owner, fits this case.

### What it got wrong, unclear or missing

1. A rename shows as two messages (old name `is missing`, new name `unexpected column`); not said.
2. "it logged `failed` in `run_log`" is true for the jobs, not for `check_sources.py`, which only
   prints.
3. It did not say what stays blocked while the file is there: every full run and `rebuild.sh`, and
   a `--month` run whose month or previous month owns the file's folder (from
   `files_for_month` in `ingest_events.py`, which checks only those folders).

## Runbook changes made (`work/runbooks/recovery.md`)

- Section 1: the `ps` check's exit code 1 with no output is normal.
- Section 2 step 2: `--table rejects` is the `rejected_rows` table; take `started_at` from
  `--check status`; `run_log`'s `started` commit is expected and is not a data write.
- Section 2 step 3: confirm with `--check status`, then `--check run` (new `run_id`, every row
  balanced, `unbalanced … 0`), then `--check history` (one new snapshot).
- Section 2 step 4: the 24-hour limit is the script's and Iceberg's; orphans from today's kill
  cannot be removed today and a same-day dry run reports 0; how to choose `--older-than` (after
  the kill and at least 24 hours ago, with an example); `maintain_tables.py` removes them after
  72 hours; a read-only `find` command to count them on the day (tested: 714). The fixed date in
  the commands became `<older-than>`. This rehearsal is added to "Tested on dev".
- Section 5: a rename gives two messages; `check_sources.py` writes no `run_log` row; what stays
  blocked while the file is there; this rehearsal noted.

## Left as it is

- The 714 orphan data files (and checksums, 32.6 MiB) are still in
  `/home/jovyan/lake/warehouse/kloudkart_dev/events/data`. They are due for removal with
  `--older-than '2026-12-17 14:05:00'` from 2026-12-18 14:05 UTC, or by `maintain_tables.py` after
  72 hours. Readers never see them.
- `run_log` keeps the two killed runs (ending `NULL`) and the two failed runs as history.
