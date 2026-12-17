# Runtime report — Kloud Kart curated history

## Target

From the brief, measured on the lab machine inside the pinned containers:

- A full rebuild of the curated history in under 20 minutes (1,200 s).
- One month reprocessed in under 3 minutes (180 s) without touching the other months.

The brief also asks where and why Adwoa's Pandas script fails, how the same work runs in Spark, and
what tuning and file layout changed. Those are under Results and Before / after.

## Method

- **Hardware / container spec.** One Windows 11 laptop: Intel Core i7-1165G7, 4 cores (8 logical
  processors), 15.7 GiB RAM; Docker Desktop memory 7.6 GiB (`evidence/phase5/machine_spec.txt`).
  The Phase 5 runs (17 Dec) were on mains power with the Balanced power plan, and the Windows
  Kernel-Power log shows no power-source change, sleep or standby in any of their windows. The Phase 4
  runs (16 Dec) were not checked at the time; the same log, read afterwards, shows events inside some
  of them (listed under Caveats).
  Spark container 4 CPUs / 6 GB (local mode); "laptop" container 2 CPUs / 2 GB for the Pandas baseline.
  Spark 4.1.2 (Scala 2.13.17, Java 21.0.11), Iceberg 1.11.0, DuckDB 2.0.1. Limits as pinned in
  `docker-compose.yml`, never raised. All timings in this report come from this one machine.
- **What was timed.** `scripts/rebuild.sh` from the start of its first step to the end of its last
  (bash's `SECONDS` timer, reset just before the first step). In Phase 4 each step was its own Spark
  application and its seconds include its start-up; in Phase 5 all steps share one session
  (`jobs/run_pipeline.py`) and start-up and shutdown are counted once, in their own row. The `summary.txt` of each run records the exact command, the seconds per step and the Spark
  event log per step. The Pandas baseline was timed by `scripts/run_baseline.ps1`, with memory
  sampled from `docker stats` about every 3 s (2.7-3.0 s mean gap per run).
- **Runs, warm or cold, and which figure is reported.** Cold = first run after `docker compose down`,
  `wsl --shutdown` and a Docker Desktop restart. Warm = the runs that follow without a restart.
  Each scenario: one cold run and two warm runs. The reported median is the median of the warm runs;
  with two warm runs that is their mean. Worst is the slowest of all three runs (always the cold run
  so far). Notebook kernels shut down, nothing else running, PC set not to sleep. For the Phase 5 full
  rebuild, container memory was sampled with `docker stats` (about every 3.6 s on average).
  From the Phase 5 runs on, a run with a power change or standby in its window is void; void runs are
  listed under Caveats.
- **How to reproduce.** From the repository root:
  `docker compose exec spark bash /home/jovyan/work/scripts/rebuild.sh history` (full rebuild) and
  `docker compose exec spark bash /home/jovyan/work/scripts/rebuild.sh history 2026-02` (one month).
  Stage tables: `python bench/stage_analysis.py` on the event logs named in each summary.
- **Units.** "MB" in this report, as in the measuring tools' output, means MiB (2^20 bytes;
  `bench/measure.py`, `bench/stage_analysis.py`); GB in container limits means GiB.

## Results

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| Full rebuild, as built (16 Dec) | 1 cold | n/a | n/a | 1,351 s | No, 151 s over |
| Full rebuild, Phase 4 tuned (16 Dec) | 1 cold + 2 warm | 1,179 s | n/a | 1,210 s | Warm runs yes; cold run 10 s over |
| Full rebuild, after Phase 5 changes (17 Dec) | 1 cold + 2 warm | 1,079 s (1,073 and 1,084) | n/a | 1,103 s | Yes, every run (97 s margin on the worst) |
| One month 2026-02, whole command, Phase 4 (16 Dec) | 1 cold + 2 warm | 266 s | n/a | 280 s | No: worst 100 s over, warm median 86 s over |
| One month 2026-02, events + orders steps only, Phase 4 | 1 cold + 2 warm | 118 s | n/a | 132 s | Yes |
| One month 2026-02, whole command, after Phase 5 changes (17 Dec) | 1 cold + 2 warm | 138 s (148 and 128) | n/a | 192 s | Warm runs yes; cold run 12 s over |

Evidence: `evidence/phase4/timing/*.txt` (Phase 4 rows), `evidence/phase5/month_tuning/` (Phase 5 month
rows), `evidence/phase5/full_rebuild_timing/` (Phase 5 full rebuild rows, with power state, battery and
peak memory per run). Peak container memory in the Phase 5 full rebuilds: 5.84, 5.71 and 5.74 GiB of
6 GiB, during `ingest_events`, as `docker stats` reports it; this includes reclaimable file cache, while
the Spark process itself is capped at a 4 GB heap (`spark-defaults.conf`). No run failed for memory.
The cold month run's extra time is mostly first reads from disk (`ingest_events` 89 s cold against
58-62 s warm).
The "events + orders only" row adds the `ingest_events` and `ingest_orders` seconds of the same three
month runs (cold 72 + 60; warm 61 + 48 and 64 + 62). It is shown beside the whole command because those
two steps are the reprocessing itself; the reported target is the whole command, which also refreshes
corrections and the promotion table.

### Pandas baseline (2 CPUs / 2 GB)

| Dataset | Events generated | Exit code | Peak memory (sampled) | Time | Survived? |
|---|---|---|---|---|---|
| dev (2% scale) | 2,156,831 (2,165,073 rows loaded, resent copies included) | 0 | 1,425 MiB | 54 s | Yes |
| scale 0.05 | not recorded (no generator log kept) | 137 (killed, out of memory) | 1,787 MiB | 34 s | No |
| scale 0.1 | 10,768,351 | 137 | 1,999 MiB | 33 s | No |
| full history | 107,493,893 | 137 | 1,770 MiB | 25 s | No |

Evidence: `evidence/phase1/baseline/baseline_runs.csv` (runs on 15 Dec); event counts from the generator logs
(`evidence/phase1/regen_dev.log`, `gen_scale_0.1.log`, `regen_history.log`) and `baseline/dev_output.log`. Largest scale it survives: 2%.
Nothing between 2% and 5% was tried. Every killed run died while loading the clickstream, before any
promotion was counted.

Why it fails (`docs/analyst_script_review.md`): `load_folder` reads every file of a folder into memory,
keeps the list of per-file tables and the combined `pd.concat` result at the same time (roughly double
the memory at the peak), and opens about 9,000 small files one by one. Peaks below 2,048 MiB in the
table are a limit of sampling about every 3 s; the process was killed at the 2 GB limit, which exit code 137
proves.

### The same work in Spark

The step that kills Pandas is loading and unifying the clickstream. The comparison job does that step
from the raw exports and then finishes the work: unify both eras, drop invalid rows, keep one row per
`event_id`, count events by date and type. Every engine had to produce the same result fingerprint as
the curated table (`bench/question.py`).

| Engine and limits | Volume | Runs | Median | Worst | Peak memory (MiB) | Result |
|---|---|---|---|---|---|---|
| Spark, default settings, 4 CPUs / 6 GB | 1x (107.5 M events) | 2 | 315 s | 318 s | 4,880 | correct |
| Spark, tuned, 4 CPUs / 6 GB | 1x | 3 | 245 s | 271 s | 4,796 | correct |
| DuckDB, 4 threads / 5 GB, same container | 1x | 3 | 170 s | 179 s | 5,262 | correct |
| DuckDB on the 2 CPU / 2 GB laptop | 1x | 3 | n/a | n/a | 1,770 | out of memory (exit 1) every run |
| Spark, tuned | 3x (322.5 M events) | 1 | 720 s | 720 s | 4,818 | correct |
| DuckDB, 4 threads / 5 GB | 3x | 1 | 782 s | 782 s | 5,723 | correct |
| DuckDB on the laptop | 3x | 1 | n/a | n/a | 1,960 | killed (137) after 105 s |

Evidence: `evidence/phase4/cluster_question_history.csv` and `.log` (16 Dec; warm-up runs not counted;
the "MB" columns there are MiB, `bench/measure.py`).
Asked of the curated table instead of the raw exports, the same question takes 26 s (query time,
same file). The 3x figure re-reads the history three times with shifted ids and dates; its limits are
under Caveats. The decision this supports is in `decisions/ADR-001-single-machine-no-cluster.md`.

### Where the Spark time goes

From the as-built full rebuild's `ingest_events` (1,014 s; event log `eventlog_v2_local-1797433609071`;
`evidence/phase4/tuning/asbuilt_stage_analysis.md`):

| Stage | What it does | Tasks | Time | Shuffle | Spill | Task-time skew (max / median) |
|---|---|---|---|---|---|---|
| 1 | List 9,199 source files | 9,199 | 72 s | 0 | 0 | 10.0 (tiny tasks) |
| 2 | Read both eras, unify, shuffle out | 303 | 187 s | 7,866 MB written | 0 | 90.2 |
| 4 | Deduplicate by `event_id` (window), cache | 200 | 421 s | 7,866 MB read | 0 | 1.7 |
| 6 | Shuffle for the write | 200 | 85 s | 7,462 MB written | 0 | 3.1 |
| 9 | Write the Iceberg table | 24 | 175 s | 7,462 MB read | 0 | 1.3 |

- **No spill** in any stage of any of the three as-built jobs (memory and disk spill 0 MB): the work
  fits in the 6 GB container. Garbage collection takes 96 s of stage 4.
- **The only uneven stage is the raw read** (stage 2): old-era files are far larger than the many
  small new-era files, so the longest task takes 90 times the median. It costs no wall time, because
  303 tasks over 4 cores keep every core busy until the end. The most frequent product (10846, 13.5% of
  events) is never a shuffle key, so it causes no skew. See `decisions/ADR-004-uneven-work.md`.
- Settings in force: 200 shuffle partitions, adaptive query execution on (the plan shows AQE shuffle
  reads). Both were screened in Phase 5 (Before / after): AQE is kept, and the partition count makes
  no measurable difference because AQE coalesces it.

## Before / after

### Tuning

| Query / stage | Before | After | Change |
|---|---|---|---|
| Full rebuild, cold (as built vs Phase 4 tuned) | 1,351 s | 1,210 s | −141 s (−10%); includes the day layout and a new 20 s `evolve_tables` step, so not tuning alone |
| `ingest_events`, full rebuild, cold | 1,014 s | 923 s | −91 s (−9%) |
| File listing moved to the driver (`parallelPartitionDiscovery.threshold` 100000) | 56-58 s listing stage, 9,199 tasks | 0.5-0.7 s, no stage | Kept |
| AQE may coalesce cached plans (`canChangeCachedPlanOutputPartitioning`), `build_promo_performance` | 91.1 s median (3 runs) | 82.1 s | −9.0 s; every run faster. Kept |
| Same setting, `ingest_events` month 2026-02 | 73.0 s | 73.8 s | Run ranges overlap: no effect claimed |
| File number instead of file path through dedupe, `ingest_events` month | 71.9 s (excluding listing) | 69.5 s | Ranges overlap; shuffle −2% (669.6 → 654.7 MB). Rejected and reverted |
| Uncompressed in-memory cache, `ingest_events` month | 73.8 s | 73.7 s | No gain; peak memory +496 MB (3,373 → 3,869 MB). Rejected |
| Phase 5 failed attempt: day-range filter before the window join, `build_promo_performance` | 59 s | 354 s | 6x slower: files read 1,464 → 622, bytes 3.38 → 1.54 GB, but the filter re-checked on every row was too long for the JVM to compile. Reverted |
| Month command 2026-02, whole (Phase 4 → Phase 5) | warm median 266 s, worst 280 s | warm median 138 s, worst 192 s | −128 s warm (−48%) |
| Month mode skips `evolve_tables` (changes already in place) | 18-19 s | skipped | −18 s |
| `build_promo_performance --month`: only promotions using a day of the month, one date range read | 79 / 70 s (warm) | 22 / 18 s | −55 s; all 74 rows equal a full rebuild |
| `apply_corrections --month`: the month's lines only | 34 / 37 s | 7 / 5 s | −30 s; outcomes proven for 2026-02 and 2026-03 |
| One Spark session for all steps (`run_pipeline.py`) | start-up about 5 s in each of 6 steps | 12 s once (start-up and shutdown) | about −18 s; per-step seconds not one-to-one comparable with Phase 4 |
| Full rebuild (Phase 4 → Phase 5, one session) | warm median 1,179 s, worst 1,210 s | warm median 1,079 s, worst 1,103 s | −100 s warm, −107 s worst |
| Shuffle partitions 200 → 64, `ingest_events` month 2026-02 (fresh baseline) | 62.1 s (64.6, 62.1, 60.3) | 60.4 s (58.8, 60.4, 61.5) | Ranges overlap: no effect claimed. AQE already coalesces both to the same 6 window tasks and 5 write tasks. Not kept |
| Adaptive query execution on → off, same job (to show what AQE is worth) | 62.1 s | 70.6 s (70.7, 70.6, 69.1) | Every run slower: AQE saves about 8 s (12%). AQE stays on |

Evidence: `evidence/phase4/timing/`, `evidence/phase4/tuning/screening_history.csv` and `.log`
(3 timed runs per row on history, 16 Dec), `evidence/phase4/cluster_question_history.*` (listing row),
`evidence/phase5/month_tuning/` (Phase 5 rows; shuffle and AQE rows in `screening_shuffle.csv`, `.log`
and `screening_shuffle_stages.md`, 17 Dec). A change is kept only if every run beats every run of
the row before; overlapping ranges count as no effect.

### File layout

On a copy of June to September 2026 (21.4 M events), three timed runs after a warm-up, for Adwoa's two
typical queries. Sizes in MiB. Every variant returned the same result as the baseline.

| Query / stage | Before | After | Change |
|---|---|---|---|
| Storage, events: months (A) → days (B) | 4 files, 383.1 MiB | 122 files, 324.8 MiB | −15% disk |
| 90-day query, events: months → days | 2.44 s, 291.8 MiB read | 2.76 s, 242.9 MiB read | +0.3 s (every days run slower than every months run), −17% read |
| 7-day query, events: months → days | 0.65 s, 97.6 MiB read | 0.43 s, 18.3 MiB read | −34% time, −81% read. **Days chosen** |
| Compression zstd (A) → snappy (C) | 383.1 MiB; 90-day 2.44 s | 547.6 MiB; 90-day 2.44 s | +43% disk, no speed gain. zstd kept |
| Target file size default (A) → 16 MB (D) | 4 files; 90-day 2.44 s, 7-day 0.65 s | 29 files; 2.35 s, 0.49 s | Small gain, smaller than days. Default kept |
| `order_lines` months (E1) → days (E2), 90-day query | 4 files of 4.9 MiB; 0.79 s | 122 files of 0.16 MiB; 0.85 s | Months kept: tiny files for no gain |
| `order_lines` months → days, 7-day query | 0.37 s | 0.27 s | −0.1 s; not worth 730 tiny files over two years |

Evidence: `evidence/phase4/layout_experiments_history.csv` and `.log` (16 Dec). Test tables were
dropped with PURGE after recording. The decision is in `decisions/ADR-002-table-layout.md`.

## Caveats

- Three runs per scenario, so no p95 is given; the median and the worst are both shown.
- The median of two warm runs is their mean.
- The full rebuild meets its target with a margin of about 100 s; at triple volume it would not
  (estimated 52-54 minutes from the comparison job's 2.9-3.0× scaling, not measured). `ingest_events`
  is still 82-84% of the rebuild; the next fix is a duplicate search that shuffles only the keys instead
  of every column (stage 4, 354-421 s); its saving is not estimated or built.
- Void runs, kept as evidence: the Phase 5 full rebuilds of 17 Dec at 10:15 (cold, switched to battery
  part-way, 1,283 s) and 10:36 (warm, entirely on battery, 1,378 s); the Windows power log shows the power-source changes
  (`evidence/phase5/month_tuning/power_events_2026-12-17.txt`,
  `evidence/phase5/month_tuning/full_rebuild_stages.md`). The third run of that series (1,163 s) ran
  while the battery recharged after the drain and is not used either.
- Power and standby events inside reported Phase 4 runs (16 Dec, same power log, read afterwards; host
  clock UTC): the tuned cold full rebuild (1,210 s) had a 3 s switch to battery (22:38:31-22:38:34);
  the tuned warm 1 full rebuild (1,169 s) had 44 s of Modern Standby (23:14:39-23:15:23); in the
  comparison job, Spark default run 2 had 4 s of Modern Standby (20:35:48-20:35:52) and the DuckDB 3x
  run (782 s) had 66 s (21:10:29-21:11:35); in the screening, all three runs of the rejected
  file-number row and the first `build_promo_performance` run of the kept cached-plan row (65.3 s)
  fell in a Modern Standby period (22:02:58-22:11:09). Their effect on the times is not known; they are
  reported as measured. The as-built rebuild and the Pandas runs started before the log extract
  (16 Dec 18:00) and were not checked.
- Peak container memory reached 95-97% of 6 GiB in every Phase 5 full rebuild (figure includes file
  cache); there is little headroom for other work in the same container.
- The 3x runs ran once each, without a warm-up, on the same files as the 1x runs (warm file cache).
  The copy method keeps the same skew and file sizes as today, so it does not test a different data shape.
- About 13 s of the 70 s gap between default and tuned Spark in the comparison job is unexplained, so no
  setting is credited with it.
- The as-built and tuned full rebuilds differ in more than settings (day layout, an extra step), so the
  −141 s is reported as a whole, not as a tuning gain.
- Pandas peaks are sampled about every 3 s, so true peaks are higher than shown; the exit code is the proof.
