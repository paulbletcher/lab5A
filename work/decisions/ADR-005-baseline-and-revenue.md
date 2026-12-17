# ADR-005: Compare each promotion with the same weekday and hours on up to four clean days, and count delivered and pending lines as revenue

Paths are relative to `work/`.

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Paul Bletcher

## Context

Nana wants to know what each promotion actually did, which needs a comparison with ordinary trading.
Adwoa's script reports totals inside each window with no comparison, and counts returned and pending
lines as revenue. 74 promotions: 72 two-hour flash sales in one category and 2 Black Fridays of 24
hours across all categories; none overlap. Pending lines bunch at month-end (about 70% of lines on days
27-31; F-05), and 90.7% of November 2025's pending lines later became delivered (F-03).

## Decision

Each promotion is compared with the same weekday and the same clock hours (the whole day for Black
Friday) on the 4 most recent clean days within the previous 8 weeks. A clean day has no promotion at
any time, lies inside the data (1 Oct 2024 to 30 Sep 2026) and is not a known gap day (12-13 Jul 2025).
If fewer than 2 clean days exist before, the clean days in the 4 weeks after are used and the row is
marked. Baseline = mean over the days used; lift = promotion − baseline and promotion ÷ baseline.
Revenue counts delivered and pending lines; cancelled and returned lines are excluded; pending revenue
is also shown on its own, and retail revenue (lines under 20 units) beside the total.

## Alternatives considered

### Alternative A: The previous 4 weeks only

- **How it would work:** same weekday and hours on the 4 weeks before.
- **Why it is attractive:** simpler and closer in time.
- **Why rejected:** promotions crowd some weeks: BLACKFRI25 loses 31 Oct and 21 Nov to flash sales, so
  4 weeks would leave only 2 clean days (14 and 7 Nov) instead of 4; 8 weeks gives it 14 Nov, 7 Nov, 24 Oct and 17 Oct.

### Alternative B: All ordinary days in the year

- **How it would work:** average over every non-promotion day.
- **Why it is attractive:** many days, low noise.
- **Why rejected:** ignores weekday and hour, which drive traffic far more than a promotion's category;
  growth of about 2% a month (events per month, `evidence/phase1/history/h1_event_types_by_month.csv`)
  would also bias it.

### Alternative C: Delivered lines only as revenue

- **How it would work:** count only lines already delivered.
- **Why it is attractive:** only money certainly kept.
- **Why rejected:** about 10 month-end promotions would look worse than their mid-month baseline days
  only because their orders had not been delivered yet when exported. Including pending overstates by
  at most about 9% of the pending part (the share that did not become delivered in November).

## Consequences

- **What this buys:** every promotion has a lift figure on views, cart adds, purchases, orders and
  revenue (`promo_performance`, 74 rows); the figures can be explained to Nana in one sentence.
- **What this costs:** a holiday can fall among the baseline days (FS2601A includes Christmas Day);
  growth of about 2% a month makes the baseline read about 1% low, so lift reads about 1% high; very
  high ratios on small baselines (Appliances sales: FS2510A, FS2601C, FS2608B), where the difference is
  steadier than the ratio.
- **What it costs the client if I am wrong:** lift slightly overstated (about 1% from growth, at most
  about 9% of pending revenue); no promotion changes from "worked" to "did not".
- **What would make me revisit this:** promotions that overlap; a holiday calendar from Kloud Kart;
  Finance deciding pending revenue must wait for delivery.

## What this survives

- **The October 2024 edge:** the first promotions have no history before them and use the following
  weeks, marked in the table.
- **Corrections:** the baseline did not change when Finance's corrections were applied; only FS2603A's
  own window did.
- **A reseller:** customer C0100001 buys 20-200 units per line; retail revenue is shown beside the
  total so one bulk order cannot make a promotion look good by chance.
