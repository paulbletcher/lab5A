# ADR-003: Keep the first arrival of each event, the latest export of each order line, and apply Finance's corrections in one MERGE with an outcome per row

Paths are relative to `work/`.

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Paul Bletcher

## Context

Three kinds of repeated or changed rows reach the pipeline (`data_findings.md` F-03, F-06, F-07):
429,495 clickstream rows resent in February 2026 (the same `event_id`); 220,811 November 2025 order
lines exported twice with newer statuses in the second export; Finance's correction list of 1,891 rows,
with 2 exact duplicates and 5 lines that do not exist. Counting any of them twice inflates Nana's
promotion figures; applying corrections twice or to the wrong line changes revenue. The auditor must be
able to see the figures before and after the corrections.

## Decision

Events: we keep one row per `event_id`, the first valid copy by source file (the original arrival),
chosen with a deterministic window, never `dropDuplicates`. Order lines: we keep the latest export of
each `order_id` + `line_no`. Corrections: we classify every row of Finance's list into exactly one
outcome, then apply the valid ones in a single `MERGE INTO` that only changes lines whose discount or
reason still differ, so a re-run changes nothing.

## Alternatives considered

### Alternative A: `dropDuplicates(["event_id"])`

- **How it would work:** Spark keeps any one row per id.
- **Why it is attractive:** one line of code, and cheaper than a window.
- **Why rejected:** which copy survives is not defined, so two runs can keep different rows (different
  `source_file`) and month mode could differ from a full rebuild; the window gives the same answer every
  time.

### Alternative B: Overwrite corrected lines with a delete and an insert

- **How it would work:** delete the corrected lines, insert them back with Finance's figures.
- **Why it is attractive:** simple to reason about.
- **Why rejected:** two commits; a job killed between them leaves the lines missing, which Adwoa could
  see. The MERGE is one commit: readers see the old version until it lands.

### Alternative C: Apply Finance's list as given

- **How it would work:** merge every row of the list.
- **Why it is attractive:** no classification code.
- **Why rejected:** the 2 duplicates would be counted as separate changes and the 5 unknown lines would
  silently do nothing, so the reconciliation could not say what happened to each row.

## Consequences

- **What this buys:** every raw row and every correction row has one recorded outcome; a second run of
  the corrections adds no snapshot (`already_applied` 1,884, duplicate 2, rejected_unknown 5;
  `evidence/phase3/`); before/after figures by time travel: only FS2603A changed, revenue net
  2,574,131.01 → 2,267,005.20 GHS (−307,125.81) between `order_lines` snapshots 8510660398215303404
  and 3754077154070938134.
- **What this costs:** a full shuffle of all event columns for the window (the dedupe stage of `ingest_events`,
  354-421 s of the full rebuild; `evidence/phase4/tuning/asbuilt_stage_analysis.md`,
  `evidence/phase5/month_tuning/full_rebuild_stages.md`). A full orders
  rebuild wipes the corrections, so `apply_corrections` must always run after `ingest_orders`
  (`rebuild.sh` and `runbooks/recovery.md` enforce the order). In month mode, rows for lines outside
  the month get `outside_month` (2026-02: 1,886 rows), not a rejection.
- **What it costs the client if I am wrong:** if a resent copy were the corrected one, the first arrival
  would keep stale values; the resend rows share the original's `event_id`, but their other columns were
  not compared value by value.
- **What would make me revisit this:** resends that carry changed values; Finance sending corrections
  that replace earlier corrections; full rebuild time pressure (a cheaper key-only duplicate search is
  described in `runtime_report.md`).

## What this survives

- **A re-run** of any step: same rows kept, no double-applied correction.
- **A job killed mid-write:** each table changes in one commit.
- **A month rerun:** month results identical to a full rebuild, inside and outside the month, including
  corrections (`evidence/phase5/month_tuning/proof/`).
