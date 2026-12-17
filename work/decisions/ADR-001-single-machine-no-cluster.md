# ADR-001: Run the curated history on one machine with Spark, without a cluster

Paths are relative to `work/`.

- **Status:** Accepted
- **Date:** 2026-12-16 (Consequences updated 2026-12-17 with the Phase 5 timings)
- **Decision owner:** Paul Bletcher

## Context

Nana asked whether Kloud Kart needs to pay for distributed processing (a cluster) to build its curated
history, at today's volume and at three times today's volume.

Today's volume: 107,493,893 unique clickstream events and 5,089,479 order lines over two years, from
9,255 export files of 2.16 GB (`data_findings.md`, Reconciliation; `evidence/phase1/regen_history.log`). Triple:
about 322 million events. Adwoa's 2 GB laptop cannot run her Pandas script on even 5% of the history
(exit code 137 at scale 0.05; `evidence/phase1/baseline/baseline_runs.csv`). The brief allows only the
provided containers: 4 CPUs / 6 GB for Spark, 2 CPUs / 2 GB for the laptop. Targets: full rebuild under
20 minutes, one month under 3 minutes.

To answer with a run rather than an opinion, the same job was run on three engines: read the raw
exports of both eras, unify them, drop invalid rows, keep one row per event, count events by date and
type. Every engine had to match the curated table's result fingerprint (`bench/question.py`).
Triple volume was made by reading the history three times, with ids and dates shifted in copies 2 and 3
so deduplication keeps them (`evidence/phase4/cluster_question_history.csv` and `.log`, 16 Dec).

| Engine and limits | 1x median (worst) | 3x | Peak memory 1x / 3x (MiB) |
|---|---|---|---|
| Spark, tuned, 4 CPUs / 6 GB | 245 s (271 s), 3 runs | 720 s, 1 run | 4,796 / 4,818 |
| DuckDB, 4 threads / 5 GB, same container | 170 s (179 s), 3 runs | 782 s, 1 run | 5,262 / 5,723 |
| DuckDB on the 2 CPU / 2 GB laptop | out of memory, all 3 runs | killed (137) | 1,770 / 1,960 |
| Pandas on the laptop (Adwoa's script) | killed (137) at 5% scale | not run | 1,787 at 5% |

## Decision

Kloud Kart does not need a cluster. We build the curated history with Spark on one ordinary machine of
about 4 cores and 6-8 GB of memory, today and at triple volume; Adwoa's 2 GB laptop is not enough for
any engine we tried.

## Alternatives considered

### Alternative A: A cluster of several machines

- **How it would work:** the same Spark jobs submitted to a multi-machine cluster instead of local mode.
- **Why it is attractive:** more cores and memory than any single machine; full rebuilds at triple
  volume and beyond would stay fast; no single machine to outgrow.
- **Why rejected:** one machine already completes the job at 1x in 245 s and at 3x in 720 s, with
  memory flat at about 4,800 MiB of 6,144 MiB. A cluster adds machines to run, secure and pay for that would sit
  idle between monthly runs. The cost was not priced (the brief gives no cloud budget), but at any price
  above zero it buys capacity the measurements show is not needed at today's volume or at triple.

### Alternative B: DuckDB on the same single machine

- **How it would work:** one DuckDB process in the same 4 CPU / 6 GB container, SQL over the exports.
- **Why it is attractive:** the fastest engine at today's volume (170 s against Spark's 245 s, 31% less),
  a single process with no Java runtime, simpler to install and to reason about.
- **Why rejected:** it slows down faster than Spark as volume grows: 4.6 times longer from 1x to 3x
  (170 → 782 s) against Spark's 2.9 times (245 → 720 s), so it is already slower at 3x. That 3x run had 66 s
  of Modern Standby inside it (`runtime_report.md`, Caveats) with an unknown effect, so the 3x speed
  comparison (782 against 720 s, one run each) is not decisive on its own. Its peak memory rose to
  5,723 MiB of the 6,144 MiB limit at 3x, leaving little headroom; Spark's stayed at 4,818 MiB. The
  rest of the pipeline (Iceberg commits, MERGE for corrections, time travel, maintenance procedures)
  is built and tested in Spark, and the same Spark code would run on a bigger machine or a cluster
  unchanged if Kloud Kart ever needed one.

### Alternative C: Keep Pandas on the analyst's laptop

- **How it would work:** Adwoa's current script, as is, on her 2 GB laptop.
- **Why it is attractive:** nothing new to buy, install or learn.
- **Why rejected:** it is killed for lack of memory at 5% of the history (exit code 137 at scale 0.05 and
  0.1 and on the full history). DuckDB on the same laptop also ran out of memory at 1x. No engine makes a
  2 GB machine enough.

## Consequences

- **What this buys:** no cluster to pay for or run; one machine that the person on call can reach;
  the comparison job kept about 1.3 GiB (1,326 MiB) of headroom at triple volume.
- **What this costs:** the full rebuild at today's volume takes 1,079 s warm and 1,103 s at worst,
  under the 20-minute target by about 100 s (`runtime_report.md`). At triple volume a full rebuild would
  take an estimated 3,130-3,240 s (52-54 minutes, 2.9-3.0 × the warm median), well over 20 minutes. This is an estimate from the comparison job's measured 2.9× scaling, not a
  measured rebuild. The decision still holds at that end: full rebuilds are for recovery, not routine;
  the routine job is the one-month run (138 s warm) and the job completes without running out of memory.
  Memory is the tighter limit: the full pipeline's container peaked at 5.71-5.84 GiB of 6 GiB as
  `docker stats` reports it (including reclaimable file cache), against 4,818 MiB (4.7 GiB) for the comparison job. If a 20-minute full rebuild at triple becomes a requirement, the next step is a bigger
  single machine (for example 8 cores and 16 GB; the lab host has 4 cores, 8 logical
  processors and 15.7 GiB, `evidence/phase5/machine_spec.txt`), before a cluster.
- **What it costs the client if I am wrong:** if volume grows past triple or memory headroom is gone,
  full rebuilds slow down or fail and a recovery takes longer. Switching costs little: the Spark jobs run
  unchanged on a bigger machine or a cluster; only where they are submitted changes.
- **What would make me revisit this:** volume beyond three times today's; any job failing for memory, or
  garbage collection growing faster than the data; a requirement for full rebuilds under 20 minutes at
  triple; the Module 5B streaming pipeline needing to share the machine with the batch jobs.

## What this survives

- **Triple volume:** completes on the same machine with flat memory (4,818 MiB at 3x, measured).
- **A job killed part-way:** every curated table is written in one Iceberg commit, so a killed run leaves
  the previous version readable and is recovered with the runbook (`runbooks/recovery.md`).
- **Losing the machine:** the curated tables rebuild from the raw exports and `.env` on any machine with
  the same containers.
- **Limits of the evidence:** the 3x runs ran once each without a warm-up, on the same files as the 1x
  runs (warm file cache); the copy method keeps today's skew and file sizes, so a different data shape
  at triple is not tested.
