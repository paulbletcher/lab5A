# Improvement beyond the brief: month refresh of the promotion figures

## The problem it solves

The promotion table summarises all 74 promotions from the whole history. Before this change, every
one-month rerun recomputed all 74 rows from all 107 million events (74 s of the month command), even
though a month can only affect the promotions whose own day or comparison days fall in it. For Adwoa,
that made a routine month correction slow; for the Module 5B streaming pipeline, which will add new
data continuously, recomputing everything for each change will not scale.

## What I built

`build_promo_performance.py --month YYYY-MM`: works out which promotions use a day of the month (the
comparison days depend only on the promotion calendar, not on the data, so this needs no data read),
reads events and order lines for one date range around those promotions only, and replaces just their
rows in one commit. A full build stays the authority and is used when the table does not exist.
`check_tables.py --check promo_compare` proves the result: after month runs on 2026-02 and 2026-03, all
74 rows equal a full rebuild (`evidence/phase5/month_tuning/proof/`).

## What it is worth to Nana, Adwoa and Module 5B

- **Adwoa:** a month rerun refreshes the promotion figures in 18-22 s instead of 70-79 s (repeat runs); the whole month
  command now takes 138 s instead of 266 s on repeat runs (`evidence/phase5/month_tuning/README.md`).
- **Nana:** corrected figures for the affected promotions the same day a month is fixed.
- **Module 5B:** the same pattern (find what a change touches, refresh only that, prove it equals a full
  rebuild) is how a streaming pipeline can keep this table current.

## What it cost

About 2 hours of build and proof work. The table now holds rows computed at different times, so
each row's snapshot ids say which data it came from; rows not refreshed keep their older ids. It assumes
the promotion calendar has not changed since the last full build; if it has, a full build is required
(`runbooks/recovery.md`).
