# ADR-006: Move app order times back one hour only where the purchase event proves the shift

Paths are relative to `work/`.

- **Status:** Accepted
- **Date:** 2026-12-15
- **Decision owner:** Paul Bletcher

## Context

App orders from March 2025 to April 2026 carry an `order_ts` about one hour after their purchase event
(60.1-61.0 minutes; other orders 0.1-1.0 minutes; F-02). Uncorrected, about half of a two-hour flash
sale's app orders fall outside its window. 724,621 app orders are affected, with purchases from
2025-03-01 00:01:36 to 2026-04-30 23:58:08, and no normal app order inside that range
(`evidence/phase1/history/h2_window.csv`).

## Decision

We subtract one hour from an app order's `order_ts` only when its gap to the matching purchase event is
60-61 minutes and the purchase is between 1 March 2025 00:00 and 1 May 2026 00:00 (the code's
calendar bounds, which contain the window above). We keep the original in
`order_ts_original` with a corrected flag; any other unusual gap, or an order with no purchase event, is
flagged and left unchanged. The job stops before writing unless exactly 724,621 orders are corrected and
every corrected gap is 0-1 minute.

## Alternatives considered

### Alternative A: Shift every app order inside the calendar window

- **How it would work:** subtract one hour from all app orders between the two dates.
- **Why it is attractive:** simplest rule.
- **Why rejected:** it would wrongly shift the normal order at 2026-04-30 23:59:38, just after the
  shift ends.

### Alternative B: Subtract whatever the gap is

- **How it would work:** set `order_ts` to the purchase event time for every order.
- **Why it is attractive:** removes all differences.
- **Why rejected:** it guesses which clock is wrong for every order and destroys real delays between a
  purchase and its order.

### Alternative C: Use the purchase event time for promotion windows only

- **How it would work:** leave `order_ts` alone; match orders to windows by their event time.
- **Why it is attractive:** no change to the order data.
- **Why rejected:** needs every order to have an event, and leaves `order_ts` wrong for Finance and
  anyone else reading the table.

## Consequences

- **What this buys:** flash sale app orders land in the right hour; the gate proves the correction
  before anything is written (history: 724,621 corrected, every gap 0-1 minute;
  `docs/phase2_build_report.md`).
- **What this costs:** the rule depends on the purchase events, so an app order without one is never
  corrected (none existed); the gate's expected count is fixed for this history.
- **What it costs the client if I am wrong:** if the order clock were right and the event clock wrong,
  app orders would be one hour early in the table; promotion windows would then miss app orders at
  their start instead of their end.
- **What would make me revisit this:** new exports with the same shift outside the window; Kloud Kart
  confirming which clock was wrong.

## What this survives

- **A re-run or a month rerun:** the rule depends only on the exports, so it gives the same result.
- **New data:** a changed count stops the job loudly instead of correcting the wrong orders.
