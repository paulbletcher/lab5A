# ADR-004: Leave the uneven raw read as it is and never shuffle on product

Paths are relative to `work/`.

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Paul Bletcher

## Context

Two sources of uneven work exist in the data. Product 10846 has 13.5% of all events and product 10043
10.8% (F-10); grouping or joining on product would send those rows to one task each. The raw exports
have two eras of very different file sizes: 30 large old-era files (693 MiB) and 9,199 small new-era
files (1,271 MiB). The brief asks how uneven work across tasks was dealt with, with Spark UI evidence.

Evidence (`evidence/phase4/tuning/asbuilt_stage_analysis.md`, as-built full rebuild, 16 Dec): the raw
read stage of `ingest_events` has 303 tasks with a task time of 0.44 s median and 39.8 s max (90 times
the median); yet its 748 task-seconds fill 4 cores for its whole 186.9 s, because the long old-era
tasks start first. Every other stage of the three main jobs has a max/median task time of 1.0-5.9, except the
9,199-task file listing (10.0, with no task over 0.3 s).
No stage shuffles on `product_id`; products are broadcast in `build_promo_performance`.

## Decision

We change nothing in the read: its unevenness costs no wall time. We keep product out of every shuffle
key (deduplication by `event_id`, writes by day, promotion matching against broadcast windows), and
leave Spark's skew-join handling on as a safety net.

## Alternatives considered

### Alternative A: Split the large old-era files into smaller read tasks

- **How it would work:** lower `spark.sql.files.maxPartitionBytes` so each large file is read by
  several tasks.
- **Why it is attractive:** the task times would even out and the Spark UI would look cleaner.
- **Why rejected:** the stage is already 100% busy on 4 cores; more, smaller tasks add scheduling cost
  for no wall-time gain.

### Alternative B: Salt the hot products

- **How it would work:** add a random suffix to the product key so its rows spread over several tasks,
  then combine.
- **Why it is attractive:** the standard fix for a skewed key.
- **Why rejected:** no step groups or joins on product with a shuffle, so there is nothing to fix;
  salting would add a step and make the code harder to follow.

## Consequences

- **What this buys:** no extra code or settings; evidence that the skew in the data does not reach the
  work.
- **What this costs:** the raw read's tail depends on the old-era files being read first; at triple
  volume the same 30 files are read three times, so the tail grows with them (the 3x comparison job
  still scaled 2.9×, ADR-001).
- **What it costs the client if I am wrong:** a slower read stage, by at most the length of the longest
  task (about 40 s).
- **What would make me revisit this:** a new step that groups by product with a shuffle (for example
  per-product reporting for Adwoa); a stage whose cores are not all busy until the end.

## What this survives

- **Triple volume and the hot products growing:** no shuffle key depends on product.
- **Shuffle partition settings:** screened in Phase 5 (200 vs 64 partitions): no measurable difference,
  because AQE coalesces both to the same tasks (`evidence/phase5/month_tuning/screening_shuffle.csv`).
