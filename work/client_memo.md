# Memo to Nana

**From:** Paul Bletcher
**Date:** 2026-12-17
**Subject:** What your promotions did, and whether you need to buy more computing power

## What I found

Every one of your 74 promotions sold more than an ordinary day at the same weekday and hours. The
two-hour flash sales mostly brought 5 to 60 times the page views and revenue of an ordinary day; the two
Black Fridays about 2.5 times an ordinary Friday. The analyst's current report would have told you
something different: it shows no visits at all for any promotion after July 2025, because the website
renamed its events that month. It also counts November 2025 orders twice, counts returns as sales, and
places about half of the app orders in each sale's wrong hour, because the app recorded order times one
hour late from March 2025 to April 2026. I corrected all of these.

Every record is accounted for: of 107,923,388 website events, 429,495 resent copies were removed and
107,493,893 analysed; of 5,310,290 order lines, 220,811 older copies of re-sent orders were replaced
and 5,089,479 analysed; of Finance's 1,891 corrections, 1,884 were applied, 2 were repeats and 5
referred to orders that do not exist.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| A clean two-year history, rebuilt from the exports | Done; every record reconciled | Data findings report (data_findings.md) |
| Figures per promotion against ordinary days | Done, 74 promotions | Promotion results table; Decision note 5 (ADR-005) |
| Finance's corrections, with before and after | Done; only the 17 March 2026 fashion flash sale changed: revenue down 307,126 GHS | Before and after figures (evidence/phase3/) |
| A full rebuild in under 20 minutes | Met: about 18 minutes on every valid run of the final version (1,073-1,103 s) | Runtime report (runtime_report.md) |
| One month redone in under 3 minutes | Met on repeat runs (138 s); 192 s on the first run after a restart | Runtime report (runtime_report.md) |
| Whether you need a group of computers (a cluster) | No | Decision note 1 (ADR-001) |

## What I recommend

You do not need to pay for a group of computers. One ordinary computer with about 4 cores and 6-8 GB
of memory handles today's volume and three times it; the analyst's 2 GB laptop cannot, whatever
software runs on it. If volume grows past three times today's, buy a bigger single computer first.

Judge promotions on the revenue difference, not the ratio: some appliance sales show very high ratios
only because ordinary appliance sales in those hours are small. One large reseller buys in bulk; the
table shows revenue with and without bulk orders so a single large order does not flatter a sale.

## What I could not stand behind

- Whether promotions created new sales or only moved purchases from nearby days: the figures cover the
  promotion hours only.
- Whether the extra revenue covered the discounts given away: this needs the margin per product, which
  I do not have.
- Pending orders are counted as sales; about 1 in 10 of them may later be cancelled or returned.
- Holidays can fall among the comparison days (Christmas Day for one January sale, New Year's Day for
  another), and steady growth makes most comparisons read about 1% low.
- Why the app clock problem ends a minute or two before midnight on 30 April 2026 rather than at midnight.
