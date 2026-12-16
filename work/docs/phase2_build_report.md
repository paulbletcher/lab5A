# Phase 2 build report: Kloud Kart batch pipeline

Built on 15 and 16 December 2026. This report explains what was built in Phase 2, what every
check showed against the Phase 1 evidence, which decisions were made and by whom, and how to
verify it all yourself.

**Short version.** The three batch jobs (reference, events, orders) ran on the 2% dev copy and
on the full history. Every count matched the Phase 1 evidence and every month balanced. The
one-month re-run of orders matched the full rebuild exactly on both datasets. One item was not
done: the one-month re-run of events (February 2026). The events job does not support
`--month` yet, because the instructions for that step (pass 2c) never reached the build
(section 5). The events job on history took about 6 hours; that is a Phase 4 problem, not a
correctness problem.

## 1. What was built

All commands run from the repository root in PowerShell, with `docker compose up -d` done.
`<dataset>` is `dev` or `history`. Dev tables live in `lake.kloudkart_dev`, history tables in
`lake.kloudkart`.

Every job is run the same way:

```powershell
docker compose exec spark bash -c "set -o pipefail; spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/<job>.py --dataset <dataset> 2>&1 | tee /home/jovyan/work/evidence/phase2/<log name>.log"
```

Every check is run like this (`2>/dev/null` hides Spark's own warnings):

```powershell
docker compose exec spark bash -c "spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/check_tables.py --dataset <dataset> --check <name> 2>/dev/null"
```

Since 16 December there are no SQL files: the checks first written as `work/sql/*.sql` were
ported to `check_tables.py` (DataFrame API) and the SQL files deleted (section 8). The
evidence files from 15 December (`*_checks_*.log`, `compare_orders_month_*.log`,
`runbook_test_*.log`) were produced by the SQL versions.

### Jobs (`work/jobs/`)

| File | What it does |
|---|---|
| `common.py` | Shared by every job: dataset paths, table names, the explicit schema of every source era, the schema contract check, the logger, the Spark session (UTC), the `--dataset` / `--month` arguments, the DDL for the three shared tables (`rejected_rows`, `reconciliation`, `run_log`), `log_run()`, and `H2_EXPECTED_CORRECTED_ORDERS` with its evidence source. |
| `check_sources.py` | Checks every raw file against the contract without reading data rows (built before this pass). |
| `contract_selftest.py` | Proves the contract stops on a wrong schema (built before this pass). |
| `ingest_events.py` | Pass 2b. Reads both clickstream eras with their own schemas, maps old event names to new ones, converts prices to DECIMAL(12,2) cedis, turns anonymous customer 0 into null, rejects invalid rows, keeps one row per `event_id`, replaces `events` in one commit, reconciles per month. Full rebuild only. |
| `ingest_orders.py` | Part 6. Reads both order export eras, writes `customer_id` as text (`C` + 7 digits), rejects invalid lines, keeps the latest export of each order line, corrects the one-hour app time shift (H2) using the purchase events in `events`, replaces `order_lines` in one commit, reconciles per month. Supports `--month YYYY-MM`. Run it after `ingest_events.py`. |
| `ingest_reference.py` | Part 7. Replaces `products` (Parquet) and `promotions` (CSV, times parsed to UTC timestamps) in one commit each, with rejects and reconciliation under month `all`. |

Each job writes `started` to `run_log` first and `succeeded` or `failed` last, and checks the
schema contract before reading any data.

### Checks and maintenance (`work/jobs/`)

`check_tables.py --check <name>` (read-only, DataFrame API, one function per check):

| `--check` | What it shows | Replaces |
|---|---|---|
| `run` | Latest 10 run log rows, latest reconciliation of every source, rejects by source and reason. | `check_run.sql` |
| `events` | Rows per era, event types, leftover duplicates, zero customer ids, events commits. | `check_events.sql` |
| `edge` | Events outside October 2024 to September 2026, and whether their sessions cross midnight. | `check_edge_months.sql` |
| `orders` | H2 counts by `ts_check`, corrected orders by month, customer_id equivalence across eras, order lines against purchase events, reconciliation, rejects, commits. | `check_orders.sql` |
| `compare --table events\|order_lines --before <id> --month YYYY-MM` | Rows and fingerprint inside and outside the month, before (time travel) and after; exits 1 if they differ. | `compare_orders_month.sql` |
| `reference` | Product and promotion counts, parsed times against the original text, Black Fridays, reconciliation. | `check_reference.sql` |
| `status` | One row per run with its ending (`NULL` = killed). | `run_status.sql` |
| `history --table <table>` | A table's snapshots, history and current row count. | `table_history.sql` |

`table_admin.py --action rollback|remove_orphans` runs Iceberg's two maintenance procedures
(replaces `rollback_table.sql` and `remove_orphans.sql`); see the runbook.

### Runbook

`work/runbooks/recovery.md`: how to tell whether a run finished, recover a failed or killed run,
re-run one month, roll a table back, handle a changed source column, and the known
limitation. The rollback and orphan clean-up steps were tested on dev.

### Evidence (`work/evidence/phase2/`)

Every job log and check output is saved there; section 2 names the file for each check.

## 2. Results

### Dev (2% copy)

| Check | Expected | Actual | Evidence |
|---|---|---|---|
| Events raw / rejected / duplicates / curated | 2,165,073 / 0 / 8,242 / 2,156,831 | 2,165,073 / 0 / 8,242 / 2,156,831 | `ingest_events_2b_dev.log` |
| Events months balanced | all | 25 of 25 (2024-10 to 2026-10) | `run_checks_dev.log` |
| Events edge month 2026-10 | explained | 46 events, 1 session started 2026-09-30 23:47:46 and crossed midnight | `edge_months_dev.log` |
| Orders raw lines | 106,023 | 106,023 | `ingest_orders_dev.log` |
| Orders superseded | 4,296 | 4,296 (all from export 2025-12-02) | `ingest_orders_dev.log` |
| Orders rejected | 0 | 0 | `ingest_orders_dev.log` |
| Orders curated | 101,727 | 101,727 | `ingest_orders_dev.log` |
| Orders months, all balanced | 24 | 24, all balanced | `orders_checks_dev.log` |
| H2 distinct corrected orders | 14,524 | 14,524; every corrected gap 0 to 1 min; app channel only | `ingest_orders_dev.log`, `orders_checks_dev.log` |
| Curated order lines = purchase events | 101,727 = 101,727 | 101,727 = 101,727 | `orders_checks_dev.log` |
| customer_id equivalence | not known (Phase 1 could not verify) | all orders match: old era 18,121, new era 39,788, 0 mismatches | `orders_checks_dev.log` |
| Orders `--month 2025-11` = full rebuild | 0 differences | 4,296 = 4,296 lines; 0 / 0 differing lines; only 2025-11 rewritten | `ingest_orders_dev_month_2025-11.log`, `compare_orders_month_dev_2025-11.log` |
| Products | 1,200 | 1,200 (1,200 distinct ids) | `ingest_reference_dev.log`, `reference_checks_dev.log` |
| Promotions | 74 (72 flash + 2 Black Friday) | 74 (72 + 2); parsed times reproduce the text exactly | `reference_checks_dev.log` |
| Rollback of `events` by one snapshot | rolled back, verified, restored | done; restored run 2,156,831 rows, succeeded | `runbook_test_01` to `runbook_test_06` |
| Orphan clean-up (dry run, then real) | runs without error | ran; 0 orphan files found (none expected) | `runbook_test_07`, `runbook_test_08` |

### History (full data)

| Check | Expected | Actual | Evidence |
|---|---|---|---|
| Free disk before the run | at least 5 GB | 938 GB in the container volumes, 361 GB on C: | `disk_before_history.log` |
| Products / promotions | 1,200 / 74 | 1,200 / 74 (72 + 2) | `ingest_reference_history.log`, `reference_checks_history.log` |
| Events raw | 107,923,388 | 107,923,388 | `ingest_events_history.log` |
| Events duplicates | 429,495 | 429,495 (all in 2026-02) | `ingest_events_history.log`, `run_checks_history.log` |
| Events curated | 107,493,893 | 107,493,893 | `ingest_events_history.log` |
| Events rejected | 0 | 0 | `ingest_events_history.log` |
| Events months balanced | all | 26 of 26 (2024-09 to 2026-10) | `run_checks_history.log` |
| Events leftover duplicates, zero customer ids | 0, 0 | 0, 0 | `events_checks_history.log` |
| Events edge months | explained | 2024-09: 113 events; 2026-10: 470 events; all from 69 sessions crossing midnight | `edge_months_history.log` |
| Orders raw / superseded / rejected / curated | 5,310,290 / 220,811 / 0 / 5,089,479 | 5,310,290 / 220,811 / 0 / 5,089,479 | `ingest_orders_history.log` |
| Orders months, all balanced | 24 | 24, all balanced | `orders_checks_history.log` |
| H2 distinct corrected orders | 724,621 | 724,621; every corrected gap 0 to 1 min; app only; months 2025-03 to 2026-04 | `ingest_orders_history.log`, `orders_checks_history.log` |
| Curated order lines = purchase events | equal | 5,089,479 = 5,089,479 | `orders_checks_history.log` |
| customer_id equivalence | not known | all orders match: old 906,739, new 1,987,471, 0 mismatches | `orders_checks_history.log` |
| Orders `--month 2025-11` = full rebuild | 0 differences | 220,811 = 220,811 lines; 0 / 0 differing lines; only 2025-11 rewritten | `ingest_orders_history_month_2025-11.log`, `compare_orders_month_history_2025-11.log` |
| Events `--month 2026-02` = full rebuild | 0 differences | **not run** (section 5) | none |

### Runtimes (first measurements only, not the Phase 4 timing method)

Taken from the `succeeded in N s` line of each log.

| Job | Dev | History |
|---|---|---|
| `ingest_reference` | 14 s | 13 s |
| `ingest_events` | 131 s (133 s on the restore run) | 21,656 s (6 h 1 min) |
| `ingest_orders` | 36 s | 102 s |
| `ingest_orders --month 2025-11` | 33 s | 59 s |

## 3. Decisions you specified, and why

- **Explicit schema per source era, never inferred or merged.** The two eras store the same
  fields differently (F-08). Inference would mix them silently.
- **Schema contract check before reading data.** A changed source stops the job before it
  writes anything, so the tables keep the last good data.
- **One commit per table (`writeTo(...).overwrite(filter)` or `.append()`), never
  delete-then-insert.** Readers always see a whole table version, and a killed run never
  leaves half a table.
- **Run log `started` / `succeeded` / `failed`, `succeeded` last.** A run without `succeeded`
  is visibly unfinished.
- **Rejects with a reason instead of dropping rows.** Every raw row is accounted for and can be
  audited.
- **Per-month reconciliation read back from the written table.** Proves that raw rows =
  rejected + duplicates/superseded + rows actually committed, month by month.
- **Money as DECIMAL(12,2); timestamps stored as UTC.** Exact sums; Ghana time is UTC, so
  naive export times need no shift.
- **Built-in Spark functions only, no UDFs.** Faster and runs in the JVM.
- **customer_id as text, old numeric ids formatted `C` + 7 digits.** One type for both eras.
  The check confirmed the formats refer to the same customers (section 2).
- **Latest export per order_id + line_no (exported_at desc, then source_file desc).** The
  2026-01-05 re-export supersedes November 2025 and carries the final statuses (F-03).
- **H2: subtract one hour only for app orders with a 60 to 61 minute gap and a purchase in
  March 2025 to April 2026; flag everything else, never change it.** That is exactly the
  pattern Phase 1 found (F-02). The job fails unless the corrected count equals the Phase 1
  count and every corrected gap becomes 0 to 1 minute, so a wrong correction can never be
  written silently.
- **Month = month of the corrected order_ts.** The month the order really happened in.
- **`--month` for orders reads all exports.** There are only 25 export files, and the
  re-export of one month sits in a later month's folder.
- **Promotions parsed with format `yyyy-MM-dd HH:mm`, original text kept.** Auditable, and the
  check confirms the parse reproduces the text exactly.
- **Finance corrections not ingested.** That is Phase 3.

## 4. Decisions Claude Code made (review these)

**Process**
1. **Pass 2c was not received.** Your message said to do pass 2c first, but no pass 2c
   instructions reached me (the previous message was the edge-months query, which was already
   done). From the references to `work/sql/compare_month.sql` and an events month re-run, pass
   2c probably added `--month` to `ingest_events.py`. I did not invent that change. See
   section 5.
2. **The pass 2b events work was committed together with Part 6** (commit `3eaabd9`), because
   `common.py` held both. Pass 2b had been left uncommitted on your instruction.
3. **`work/jobs/__pycache__/common.cpython-313.pyc` is tracked by git and was left out of every
   commit.** It changes on every run. Suggested fix: `git rm --cached` it and add `__pycache__/`
   to `.gitignore`.
4. **The history jobs ran in the background** and I waited for each to finish. The events job
   did not fail for memory, so `flagged.persist()` was **not** changed to `DISK_ONLY`.

**`ingest_orders.py`**

5. **Old customer_id formatted with `format_string('C%07d', ...)`**, not `lpad`: `lpad` would
   silently cut an id longer than 7 digits. A null id stays null.
6. **Null-safe rejects:** a null `quantity` is rejected as "quantity not positive", and a null
   `status` or `channel` as "unknown status" / "unknown channel" (the same style as the events
   job). There were none.
7. **Order of `ts_check`:** `no_purchase_event` is checked first, then `corrected`, `ok`,
   `unusual_gap`.
8. **The H2 correction is computed for every line, including superseded and rejected ones**,
   so every line gets its month the same way. Lines with no `order_ts` get month `unknown`.
9. **H2 window held as constants in the job**: purchase time from 2025-03-01 00:00 (inclusive)
   to 2026-05-01 00:00 (exclusive) UTC, with the Phase 1 evidence file named in a comment.
   Only the expected counts are in `common.py`, as you asked.
10. **When the H2 gate runs.** Full rebuild: the count and the gaps are both checked
    **before** any write. `--month`: the gaps are checked before the write. The expected count
    is for the whole dataset, so it is checked **after** the write on the whole table. If that
    check failed, the month would stay committed but the run would be logged `failed`.
11. **`--month` purchase window:** purchase events from the first day of the month minus one
    day up to the end of the month plus one day. That covers an order corrected across a month
    boundary.
12. **The `--month` overwrite filter uses UTC datetime literals** on `order_ts`, the partition
    column.
13. **Extra log line:** how many lines each export had superseded, by export date (Phase 1
    suggested reporting this).

**`ingest_reference.py`**

14. **`try_to_timestamp` instead of `to_timestamp`.** Spark 4 runs in ANSI mode, where
    `to_timestamp` raises an error on a bad string. `try_to_timestamp` (also built-in) returns
    null, so a bad row is rejected with a reason instead of crashing the job. The format is
    the one you specified.
15. **The only product reject rule is "missing product_id"**, because none was specified.
16. **Reference tables are not partitioned**, and `source_file` is kept only in rejects (the
    source is a single file). Reconciliation `duplicate_rows` is 0 for reference data.
17. **`--month` is refused for the reference job** with an argument error.

**SQL, runbook and tests**

18. **New SQL files print column headers** (`SET spark.sql.cli.print.header=true`), so the
    evidence is readable. The existing `check_run.sql`, `check_events.sql` and
    `check_edge_months.sql` were left as they were, without headers.
19. **`check_orders.sql` section 7** takes the latest *full* orders run (joined to `run_log`
    with month null and status succeeded), so a later month run does not hide the 24 months.
20. **`compare_orders_month.sql` compares the whole table** (except `ingested_at`), not just the
    month. This also proves that the month run did not touch the other months.
21. **Runbook helper SQL files** (`run_status.sql`, `table_history.sql`, `rollback_table.sql`,
    `remove_orphans.sql`) were added so the runbook has exact commands.
22. **Rollback test:** dev `events` was rolled back from snapshot 6486025122133911507 (pass 2b
    run) to 6604518080856613047 (the 16:18 run from before pass 2b), then restored by
    re-running the events job. The rollback logs a harmless `CATALOG_NOT_FOUND` warning,
    explained in the runbook.
23. **Orphan clean-up used `older_than = 2026-12-14 00:00:00`**, one day before any Phase 2
    write. It found nothing to delete (section 5).
24. **`disk_before_history.log` was rewritten as UTF-8**, because PowerShell 5.1's
    `Tee-Object` writes UTF-16.

## 5. Mismatches, failures and anything stopped

**No count mismatched the Phase 1 evidence, and no job failed.** All of these items are
"not done" or "worth knowing":

1. **Stopped: events one-month re-run (history, 2026-02).** `ingest_events.py` refuses
   `--month`. Running it prints:

   ```
   ingest_events.py: error: --month is not supported by this job yet
   ```

   The pass 2c instructions that would have added it (and `work/sql/compare_month.sql`) were
   not received, so this step and its time-travel comparison were not run. Everything else in
   Part 9 was independent of it and ran.
2. **Orphan clean-up was tested, but found nothing to remove.** No write had been killed, so
   the commands are proven to run, but the deletion of real orphan files has not been
   exercised. To exercise it, kill a dev job during its write, then run the dry run with an
   `older_than` after the kill.
3. **The events job on history took 21,656 s (about 6 hours).** It succeeded. The log shows
   488 `Not enough space to cache ... in memory` warnings, followed by
   `Persisting block ... to disk instead`: the persisted data did not fit in memory and spilled
   to disk. This is a Phase 4 item.
4. **Corrected orders per month differ slightly from Phase 1's per-month figures**, for
   example dev 2025-05: 944 here against 943 in `h2_gap_by_channel_month.csv`. Phase 1 grouped
   by the original order month, while Phase 2 uses the corrected month as specified, so a few
   orders near midnight on the last day of a month move back into the earlier month. The
   totals are identical (14,524 and 724,621).
5. **History has 26 event months, not 24.** 2024-09 holds 113 events and 2026-10 holds 470.
   `check_edge_months.sql` shows that all of them belong to 69 sessions that cross midnight at
   the edges of the history: 25 sessions start on 30 September 2024 and run into October, and
   44 start on 30 September 2026 and run into October. This resolves Phase 1's "could not
   verify" item about 113 September 2024 events. Orders have exactly 24 months.

## 6. Open items for Phase 3 and Phase 4

**Phase 3**
- Merge Finance's corrections: 1,884 valid of 1,891 rows (F-07); FS2603A app discounts (F-04).
- Decide which order statuses count as revenue, and record it in an ADR (F-05).
- The customer_id equivalence check found every order matching its purchase events in both
  eras. Cross-era customer analysis now has evidence behind it; record that decision.
- Add `--month` to `ingest_events.py` (pass 2c), including the next month's first folders for
  late events (F-09), and run the February 2026 time-travel comparison.
- Report the maximum event arrival lag on every run (F-09 residual risk); not built yet.

**Phase 4**
- Events on history: about 6 h, with cache spill to disk. Candidates: persist storage level
  (`DISK_ONLY` or no persist), shuffle partitions (still the default 200), the ~9,200 small
  input files (F-11), product skew (F-10).
- Compact the curated tables' files and expire old snapshots (`rollback` needs old snapshots,
  so agree a retention period first).
- Measure runtimes with the Phase 4 timing method; the figures above are first measurements.
- `reconciliation` and `run_log` grow by append on every run; decide on retention.
- Remove the tracked `.pyc` file from git (decision 3).

## 7. How to verify it all yourself tomorrow

Run from the repository root in PowerShell. Dev takes a few minutes. History takes about
6.5 hours in total (mostly `ingest_events`), so start it in a separate window, or skip it and
read the history evidence files instead.

```powershell
# 0. Containers up, and what was committed
docker compose up -d
git log --oneline -6

# 1. Source contract (dev)
docker compose exec spark bash -c "set -o pipefail; spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/check_sources.py --dataset dev 2>&1 | tail -3"

# 2. Jobs on dev, in this order (each must end with 'succeeded')
docker compose exec spark bash -c "set -o pipefail; spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/ingest_reference.py --dataset dev 2>&1 | grep -E 'INFO ingest|ERROR'"
docker compose exec spark bash -c "set -o pipefail; spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/ingest_events.py --dataset dev 2>&1 | grep -E 'INFO ingest|ERROR'"
docker compose exec spark bash -c "set -o pipefail; spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/ingest_orders.py --dataset dev 2>&1 | grep -E 'INFO ingest|ERROR'"

# 3. Checks on dev (compare with section 2); repeat the line with --check status, run,
#    events, orders, reference and edge
docker compose exec spark bash -c "spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/check_tables.py --dataset dev --check status 2>/dev/null"

# 4. One-month re-run of orders on dev, and the time-travel comparison.
#    First note the current order_lines snapshot_id (latest row of the history table):
docker compose exec spark bash -c "spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/check_tables.py --dataset dev --check history --table order_lines 2>/dev/null"
docker compose exec spark bash -c "set -o pipefail; spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/ingest_orders.py --dataset dev --month 2025-11 2>&1 | grep -E 'INFO ingest|ERROR'"
docker compose exec spark bash -c "spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/check_tables.py --dataset dev --check compare --table order_lines --before <snapshot_id> --month 2025-11 2>/dev/null"

# 5. History: read the saved evidence (or re-run steps 2 to 4 with --dataset history,
#    ns=lake.kloudkart and db=kloudkart)
Get-Content work/evidence/phase2/run_checks_history.log, work/evidence/phase2/orders_checks_history.log
Select-String -Path work/evidence/phase2/ingest_*_history*.log -Pattern "INFO ingest|ERROR ingest"
```

For recovery, rollback and orphan clean-up, follow `work/runbooks/recovery.md`.
