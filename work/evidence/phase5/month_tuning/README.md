# Phase 5: month command tuning (history, 2026-02)

Goal: the month command `rebuild.sh history 2026-02` under 180 s (warm median 165 s or less).
Starting point (Phase 4): warm median 266 s (cold 280 s, warm 260 s and 271 s;
`work/evidence/phase4/timing/*2026-02*.txt`).

Result: **warm median 138 s (warm 148 s and 128 s), worst 192 s (the cold run)**. The warm goal is met.
The cold run is over 180 s. All files named below are in this folder unless a path is given.
Runs: 2026-12-17 (UTC); the Phase 4 runs they are compared with: 2026-12-16.

## 1. What changed

| Change | Where | What it does |
|---|---|---|
| B1 | `scripts/rebuild.sh` | A month run skips `evolve_tables` and `ingest_reference`; the summary lists them as `SKIPPED` (0 s, `-`), so every summary shows all 8 steps. Full runs unchanged. |
| B2 (reverted) | `jobs/build_promo_performance.py` | Filter events and order_lines to the window days (an OR of ~190 day ranges). Identical figures, but 59 s became 354 s on history; reverted (section 4). |
| 1 | `jobs/build_promo_performance.py --month` | Recomputes only the promotions with a window day in the month and replaces their rows in one MERGE (note below the table). |
| 2 | `jobs/apply_corrections.py --month` | Reads only the month's order lines (one partition) for the classify join and the after-merge check; the MERGE target is limited to the month. New outcome `outside_month` for a row whose line exists in another month. A key-only lookup (order_id, line_no) in the whole table keeps truly unknown lines `rejected_unknown`. |
| 3 | `jobs/run_pipeline.py`, every job | Each job's `main()` is split into `parse_args(argv)`, `run(spark, args)` and a thin `main()`, so each job still runs alone with spark-submit. `run_pipeline.py` runs the steps in one Spark session (cache cleared between steps). `rebuild.sh` calls it once and builds `summary.txt` from its `steps.tsv`. |
| checks and tools | `jobs/check_tables.py`, `work/bench/` | `--check promo_compare --before <snapshot>`; `scan_metrics.py` (Iceberg files and bytes per scan from event logs), `job_spans.py` (wall-clock job spans), `proof_counts.py`; `stage_analysis.py --out-dir`; `screen_run.py --conf`, `--csv`, `--against baseline`. |

Note on change 1: all 367 windows are built as before; only the promotions with a window day (own or baseline) in the month are computed, reading events and order_lines with one range predicate (earliest to the day after the latest window day of those promotions); only their rows are replaced, in one MERGE on `promo_code`. Checks on the new rows before the write and on the whole table after it (74 rows, 2 or more baseline days, views above 0). Falls back to the full build if the table does not exist.

## 2. Month command, per step (history 2026-02, seconds)

| Step | Phase 4 warm 1 / warm 2 | Phase 5 warm 1 / warm 2 | Phase 5 cold |
|---|---|---|---|
| check_sources | 6 / 4 | 5 / 2 | 5 |
| evolve_tables | 18 / 19 | SKIPPED | SKIPPED |
| ingest_reference | (not run) | SKIPPED | SKIPPED |
| ingest_events | 61 / 64 | 62 / 58 | 89 |
| ingest_orders | 48 / 62 | 38 / 31 | 48 |
| apply_corrections | 34 / 37 | 7 / 5 | 9 |
| build_promo_performance | 79 / 70 | 22 / 18 | 29 |
| check_tables | 14 / 15 | 2 / 2 | 2 |
| outside the steps (Spark start-up and shutdown) | (inside each step) | 12 / 12 | 10 |
| **Total** | **260 / 271** | **148 / 128** | **192** |

Evidence: Phase 4 `work/evidence/phase4/timing/20261216T234603Z_history_2026-02_warm1.txt`,
`20261216T235024Z_history_2026-02_warm2.txt`; Phase 5 `20261217T100712Z_history_2026-02_warm1.txt`,
`20261217T100940Z_history_2026-02_warm2.txt`, `20261217T100356Z_history_2026-02_cold.txt`.
Median and worst: warm median (mean of the two warm runs, as in Phase 4) 138 s against 266 s; worst 192 s
(cold) against 280 s. In Phase 5 a step's seconds exclude Spark start-up, which is counted once in
"outside the steps"; in Phase 4 each step paid its own (about 5 s each).

## 3. Full rebuild (history; it changed through run_pipeline.py)

| Run | Phase 4 | Phase 5 on AC | Phase 5 on AC, ingest_events | Phase 5 first timing (void, battery) | its ingest_events |
|---|---|---|---|---|---|
| cold | 1210 | 1103 | 923 | 1283 | 1041 |
| warm 1 | 1169 | 1073 | 885 | 1378 | 1126 |
| warm 2 | 1188 | 1084 | 897 | 1163 | 969 |
| warm median / worst | 1179 / 1210 | **1079 / 1103** | | 1271 / 1378 | |

Evidence: `work/evidence/phase4/timing/*_history_tuned_{cold,warm1,warm2}.txt`; on AC
`work/evidence/phase5/full_rebuild_timing/` (three summaries with power and memory, and README.md);
first timing `20261217T101455Z_history_full_cold.txt`, `20261217T103619Z_history_full_warm1.txt`,
`20261217T105918Z_history_full_warm2.txt`.

On AC the full rebuild is faster than Phase 4: warm median 1,079 s against 1,179 s, worst 1,103 s
against 1,210 s, so every run is under the 1,200 s target. The first Phase 5 timing (1283, 1378 and
1163 s) was slower because the laptop ran on battery: the Windows Kernel-Power log shows the power
source change to battery at 10:24:15 UTC, part-way through the cold run, and back to AC at 10:59:11, 6 s
before the end of warm 1; warm 2 ran while the battery recharged from about 30 %
(`power_events_2026-12-17.txt`, `full_rebuild_stages.md`). Those three runs are void and kept only as
evidence. `full_ingest_events_stages.md` and `full_rebuild_stages.md` show the plan, task counts and
data were the same in every run (7,866 MB shuffle write, about 7,477 MB write shuffle, no spill); only
the time per task changed, and the untimed proof rebuild on AC (852 s ingest_events, same
single-session code) was as fast as Phase 4 (889 s).

## 4. Where the time went before the changes (Phase 4 warm 1 month run)

`month_warm1_stages.md` (stage table), `month_warm1_job_spans.txt` (wall-clock spans; stages overlap,
so spans, not summed stage times, are used):
- build_promo_performance (app 73.0 s): the events scan and window join take 45.2 s (jobs 24-28,
  23.4 s to 68.6 s), inside SQL execution 10 (49.3 s). Two events scans of 732 files each
  (1.69 GB, 107.5 M rows each, nothing skipped; `month_warm1_scan_metrics.md`).
- apply_corrections (app 28.2 s): the two full order_lines reads cost 13.6 s: the classify join
  (SQL 7, 8.6 s, of which the scan job 4.7 s) and the after-merge check (SQL 9, 5.0 s, scan 3.6 s).
  Under the 15 s bar, so B3 was not proposed.

`month_warm1_ingest_stages.md`, `month_warm1_ingest_job_spans.txt` (Step 0): no obvious over-read.
ingest_events lists 60 export folders (February and March, for 7-day late events) but reads 5.27 M
records for 4.85 M kept (row-group pruning on event_ts); its time is the event_id window (20.1 s in
6 tasks) and the write (12 s). ingest_orders reads all 25 exports (5.31 M rows) and deduplicates them
before keeping the month's 209,168 lines; that is by design (re-exports of a month sit in later
folders, and the month is decided by the corrected order_ts).

## 5. B2: files and bytes, and why it was reverted

`promo_scan_metrics_history.md`, `promo_scan_metrics_dev.md`, `promo_stages_history_before_after_b2.md`:

| history, build_promo_performance | events files read / skipped | events bytes | order_lines files | time |
|---|---|---|---|---|
| before (pre-change code) | 1464 / 0 | 3,375,980,904 | 48 | 59 s |
| B2 (OR of day ranges) | 622 / 842 | 1,540,715,070 | 48 | 354 s |

Pushdown worked (the filter appears in the Iceberg scan; 842 file reads skipped), and the figures
were identical (`proof/b2_reverted/promo_compare_b2_{dev,history}.log`: 0 rows differ). But Spark keeps
the pushed predicate as a row filter after the scan; with ~190 ranges the scan's generated method grew
to ~12.6 KB, above the JVM's 8,000-byte JIT limit ("Generated method too long to be JIT compiled" in the
run log), so every row ran interpreted (order_lines tasks 1.4 s to 9 s on the same data). Capping the
ranges (merging the smallest gaps) kept the figures identical but did not help: 24 ranges cover
606 days (65 s), 64 ranges 487 days (75 s) (`proof/b2_reverted/promo_variant_cap{24,64}_history.txt`).

## 6. What the month mode reads now (Phase 5 warm 1 month run)

`month_warm1_scan_metrics.md` (Phase 4 warm 1 apps against the Phase 5 warm 1 pipeline app):

| Scan | Phase 4 | Phase 5 |
|---|---|---|
| build_promo_performance, events | 2 x 732 files, 3,375,980,904 bytes | 2 x 67 files, 324,850,252 bytes (SQL 49) |
| build_promo_performance, order_lines | 2 x 24 files, 198,020,154 bytes | 2 x 3 files, 26,587,422 bytes |
| apply_corrections, classify join | 24 files (whole table) | 1 file (the month), plus the key lookup over 24 files (SQL 32) |
| apply_corrections, after-merge check | 24 files | 1 file (SQL 34) |

Bytes are Iceberg's "total data file size" of the files planned; the key lookup reads only the
order_id and line_no columns of its 24 files.

## 7. Screening (ingest_events --month 2026-02, history, 3 runs per row)

`screening_shuffle.csv`, `screening_shuffle.log`, `screening_shuffle_stages.md`. Verdict rule from
Phase 4: keep only if every run beats every baseline run.

| Row | Runs (s) | Verdict |
|---|---|---|
| 0 baseline (current code) | 64.6, 62.1, 60.3 | baseline |
| 1 spark.sql.shuffle.partitions 64 | 58.8, 60.4, 61.5 | inconclusive (overlaps): not kept |
| 2 spark.sql.adaptive.enabled false | 70.7, 70.6, 69.1 | every run slower: AQE is worth about 8 s; never kept |

With AQE on, the baseline and row 1 both run the window stage in 6 tasks and the write in 5, so 64
partitions change no stage. common.py was not changed.

## 8. Proof that nothing changed (`proof/`)

| Proof | dev | history |
|---|---|---|
| Full rebuild through run_pipeline.py against the previous tables: row counts (`proof_counts_*_{before,after}_full.log`), events and order_lines (`full_compare_*`), promo figures (`full_promo_compare_*`) | identical | identical (events 107,493,893; order_lines 5,089,479 with 1,884 reasons; 74 promotions) |
| Month 2026-02 against that full rebuild, inside and outside the month (`month_compare_*_2026-02.log`, `month_promo_compare_*_2026-02.log`) | identical | identical |
| Month 2026-03 against the full rebuild (`month_compare_*_2026-03.log`, `month_promo_compare_*_2026-03.log`) | identical | identical |
| Corrections, month 2026-02 (`month_run_*_2026-02_corrections_promo.txt`) | outside_month 30, rejected_unknown 5 | outside_month 1,886, rejected_unknown 5 |
| Corrections, month 2026-03 (`month_run_*_2026-03_corrections_promo.txt`, `proof_counts_*_after_month_2026-03.log`) | applied 28; 28 lines with reason | applied 1,884; 1,884 lines hold Finance's discount and reason |
| Promotions replaced by a month run | 2026-02: FS2602A-C, FS2603A-B (5); 2026-03: 6 | same |

The full-rebuild promo comparison on history is against snapshot 2535023207920206781, built by the
pre-change code. The summaries of these untimed proof runs are `proof/summary_*.txt`; every step
ended OK or SKIPPED.

## 9. Commands

Inside the container (`docker compose exec spark ...` from the repository root):

```
bash /home/jovyan/work/scripts/rebuild.sh history 2026-02        # month command (timed 1 cold + 2 warm)
bash /home/jovyan/work/scripts/rebuild.sh history                # full rebuild (timed 1 cold + 2 warm)
spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/jobs/check_tables.py \
  --dataset history --check compare --table events --before <snapshot> --month 2026-02
spark-submit ... check_tables.py --dataset history --check promo_compare --before <snapshot>
spark-submit --py-files /home/jovyan/work/jobs/common.py /home/jovyan/work/bench/proof_counts.py history
python /home/jovyan/work/bench/stage_analysis.py --out month_warm1_stages \
  --out-dir /home/jovyan/work/evidence/phase5/month_tuning \
  --app corrections=eventlog_v2_local-1797464902081 --app promo=eventlog_v2_local-1797464935804
python /home/jovyan/work/bench/stage_analysis.py --out month_warm1_ingest_stages --out-dir <this folder> \
  --app events=eventlog_v2_local-1797464791222 --app orders=eventlog_v2_local-1797464853049
python /home/jovyan/work/bench/job_spans.py <event log> ...
python /home/jovyan/work/bench/scan_metrics.py --out <name> --out-dir <this folder> --app LABEL=<event log> ...
python /home/jovyan/work/bench/screen_run.py --dataset history --job ingest_events --month 2026-02 \
  --csv <this folder>/screening_shuffle.csv --row N --change TEXT [--conf KEY=VALUE] --run R
```

Cold runs: `docker compose down`, `wsl --shutdown`, Docker Desktop restarted, `docker compose up -d`
(done by hand before the month cold run at 10:03 UTC and the full cold run at 10:14 UTC); notebook
kernels shut down, nothing else running, PC set not to sleep. Run logs: `work/logs/<run folder>/`
(`pipeline.log`, `NN_<step>.log`, `steps.tsv`, `summary.txt`) and `work/logs/phase5_month_tuning/`.
