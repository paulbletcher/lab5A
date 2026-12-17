# ADR-002: Partition events by day and order lines by month, with zstd and default file sizes

Paths are relative to `work/`.

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Paul Bletcher

## Context

Mid-lab, Adwoa said most of her questions now look at the last 90 days, by day and by category. The
layout of the curated tables (partitioning, file size, compression) decides how much each of her
queries reads. It had to change on the existing tables without rewriting two years of history. Each
choice was measured on a copy of June to September 2026 (21.4 million events), with her two typical
queries (90 days and 7 days by day and category), three timed runs after a warm-up, one change at a
time (`evidence/phase4/layout_experiments_history.csv` and `.log`, 16 Dec). Every variant returned the
same result as the baseline.

| Variant | Files / size | 90-day query: read, median | 7-day query: read, median |
|---|---|---|---|
| A events by month, zstd, default file size | 4 / 383.1 MiB | 291.8 MiB, 2.44 s | 97.6 MiB, 0.65 s |
| B events by day | 122 / 324.8 MiB | 242.9 MiB, 2.76 s | 18.3 MiB, 0.43 s |
| C events by month, snappy | 4 / 547.6 MiB | 418.0 MiB, 2.44 s | 139.9 MiB, 0.61 s |
| D events by month, 16 MB files | 29 / 383.7 MiB | 292.4 MiB, 2.35 s | 97.7 MiB, 0.49 s |
| E1 order lines by month | 4 / 19.6 MiB | 0.79 s | 0.37 s |
| E2 order lines by day | 122 / 19.2 MiB | 0.85 s | 0.27 s |

## Decision

We partition `events` by day of `event_ts` and keep `order_lines` partitioned by month of `order_ts`,
both with zstd compression and Iceberg's default target file size. The events change was applied to
the existing table as a partition-spec change, so old files kept their layout until rewritten.

## Alternatives considered

### Alternative A: Keep events partitioned by month

- **How it would work:** the original layout, one partition per month.
- **Why it is attractive:** fewest files (4 for four months); the 90-day query was 0.3 s faster
  (2.44 s against 2.76 s), and month mode lines up with month partitions.
- **Why rejected:** the 7-day query read 97.6 MiB instead of 18.3 MiB (5 times more) and took 51%
  longer; the 90-day query is slower by days on every run (B 2.51-3.75 s against A 2.02-2.50 s), but
  only by 0.3 s at the median. Days also used 15% less disk.

### Alternative B: Months with a declared sort order by time and smaller files

- **How it would work:** keep monthly partitions but sort rows by `event_ts` inside each file and write
  smaller files, so the min/max statistics let a 7-day query skip most of each month.
- **Why it is attractive:** fewer, larger files than days, with most of the pruning benefit.
- **Why rejected:** not measured; a sort adds a full sort to every write of 107.5 million rows, and the
  day layout already gives the pruning with no sort. Variant D (smaller files without a sort) gained
  only 0.16 s on the 7-day query because rows are not ordered by time inside files.

### Alternative C: Snappy compression

- **How it would work:** the other common Parquet codec.
- **Why it is attractive:** cheaper to decompress, often faster to read.
- **Why rejected:** 43% more disk (547.6 against 383.1 MiB) and no faster on either query.

### Alternative D: Order lines by day too

- **How it would work:** the same day partitions as events.
- **Why it is attractive:** one rule for both tables; the 7-day query was 0.1 s faster.
- **Why rejected:** 730 files of about 0.16 MiB each over two years for a 0.1 s gain on a table of
  20 MiB per four months; the 90-day query was slower (0.85 against 0.79 s).

## Consequences

- **What this buys:** Adwoa's 7-day queries read 81% less and run about a third faster; 15% less disk
  for events.
- **What this costs:** 730 event partitions over two years, with files of about 2.5 MB today (February
  2026: 28 files of 2.0-3.6 MB; `evidence/phase4/evolve_files_events_after_history_2026-02.log`),
  growing to about 7.5 MB at triple volume. Iceberg's planning reads more manifest entries; measured
  query times do not show it. Compaction cannot be run on events without rewriting old monthly files
  into the day layout (`maintain_tables.py` skips events for that reason).
- **What it costs the client if I am wrong:** 90-day queries about 0.3 s slower (range 0-1.3 s across
  runs); nothing is lost, and the layout can be changed again without rewriting history.
- **What would make me revisit this:** queries mostly spanning many months; day files falling below
  about 1 MB; planning time showing up in query timings.

## What this survives

- **The mid-lab change itself:** applied with `evolve_tables.py`; the snapshot and every data file path
  stayed the same (`evidence/phase4/evolve_tables_history_run1.log`).
- **A month rerun:** writes the month in day files; counts for January to March 2026 unchanged and
  identical to a full rebuild (`evidence/phase4/evolve_compare_events_history_2026-02.log`).
- **Triple volume:** files grow from about 2.5 to about 7.5 MB, still within a sensible size.
