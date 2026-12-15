# Review of the analyst's promotion script

File reviewed: `analyst_promo_report.py` (supplied as is; the baseline measured with `work/scripts/run_baseline.ps1`; results in `work/evidence/phase1/baseline/baseline_runs.csv`).
Findings referenced (H1–H11) are confirmed in `work/notebooks/01_profile_dev.ipynb`, with evidence in `work/evidence/phase1/`.

## What the script does

1. Loads the product catalogue and the promotion calendar.
2. Loads every clickstream file and every order export into memory (`load_folder`), and computes order revenue as quantity × unit price − discount.
3. For each promotion, keeps events and orders inside the promotion's time window (and category), drops cancelled orders, and counts views (`page_view`), cart adds (`cart_add`), purchases, orders and revenue.
4. Writes one row per promotion to a CSV.

## Why it runs out of memory

| Problem                                | Where                                     | Why it matters                                                                                                  |
| -------------------------------------- | ----------------------------------------- | --------------------------------------------------------------------------------------------------------------- |
| Loads all data into memory at once     | `load_folder`                             | The full history (107 million events) does not fit in the 2 GB limit.                                           |
| Holds two copies while combining files | `frames = [...]` then `pd.concat(frames)` | The list of per-file tables and the combined table exist at the same time, roughly doubling memory at the peak. |
| Opens every file one by one            | `load_folder`                             | About 9,000 small files (H9) make loading slow before memory runs out.                                          |

## Logic bugs: why its numbers are wrong

| #   | Bug                                               | Where                         | Finding | Effect on the promotion numbers                                                                                                                     |
| --- | ------------------------------------------------- | ----------------------------- | ------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1   | Counts only `page_view` and `cart_add`            | `views =` and `carts =` lines | H1      | Every promotion after 14 Jul 2025 shows zero views and zero cart adds.                                                                              |
| 2   | Never removes duplicate events                    | `load_folder` on clickstream  | H5      | Views, cart adds and purchases on 10–12 Feb 2026 are roughly doubled.                                                                               |
| 3   | Reads both November 2025 exports                  | `load_folder` on orders       | H4      | November 2025 orders and revenue are counted twice.                                                                                                 |
| 4   | Counts `pending` and `returned` lines as revenue  | `status != "cancelled"`       | H11, H4 | Includes money not kept: returns, and pending orders that were later cancelled.                                                                     |
| 5   | Uses app `order_ts` as recorded                   | `o_win =` line                | H2      | App orders from Mar 2025 to Apr 2026 are one hour late, so about half of a two-hour flash sale's app orders fall in the wrong hour.                 |
| 6   | Does not apply Finance's corrections              | not in the script             | H3, H8  | FS2603A app revenue carries no discount and is overstated.                                                                                          |
| 7   | No comparison with ordinary days                  | the promotion loop            | brief   | Reports raw totals inside each window but cannot say whether a promotion changed anything, which is the question asked.                             |
| 8   | Reads files with no schema and combines both eras | `load_folder`                 | H7      | `customer_id` becomes a mix of numbers and text, and the two price columns are each half empty. Not used in this report, but a trap for any change. |

## What it gets right

- It filters events by `event_ts` (when the event happened), not by folder date, so late-arriving events (H6) do not distort it.
- Treating timestamps without a timezone as local time is correct for Ghana (UTC+0, no daylight saving).
- Windows use `>= start` and `< end`, so an event exactly at a promotion's end is not counted in two back-to-back promotions.
