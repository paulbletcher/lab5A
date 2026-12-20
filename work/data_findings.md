# Data findings — Kloud Kart

## Summary

The finding that most changes Nana's promotion decision is that the event names changed when the website and app moved to the new platform on 14 July 2025: `page_view` became `view` and `cart_add` became `add_to_cart`, and Adwoa's script still counts only the old names, so every promotion since then shows zero views and zero cart adds (`h1_event_types_by_month.csv`). Two more problems are almost as serious: app order times are one hour late for 724,621 orders between March 2025 and April 2026, which moves flash-sale orders into the wrong hour (`h2_window.csv`), and November 2025 was exported twice, so it is counted twice (`h4_line_match.csv`). The FS2603A fashion flash sale also shows no discount on any of its 1,884 app lines, which overstates its app revenue (`h3_promo_by_channel.csv`). Adwoa's script cannot be used as it is: it runs out of memory, finishing on the 2% copy of the history but killed by the 2 GB limit from the 5% copy upwards (`baseline/baseline_runs.csv`), and even where it finishes it gets the numbers wrong for the reasons listed in `work/docs/analyst_script_review.md`. Every finding below has been fixed or decided in the Phase 2 to 5 pipeline, with the evidence named under each one.

## Reconciliation

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Clickstream rows on disk | 107,923,388 | starting count | Old era 35,338,244 + new era 72,585,144; Spark counts equal the file footers (`era_read_check.csv`). |
| Exact duplicate event_ids removed | 429,495 | −429,495 | One resent file, `ingest_date=2026-02-16/part-00001-resend.parquet` (`h5_duplicate_summary.csv`, `inventory_files.csv`). See F-06. |
| Unique clickstream events | 107,493,893 | result | 107,923,388 − 429,495; equals the generator's own event count (`regen_history.log`). |
| Order lines in all exports | 5,310,290 | starting count | Early exports 1,594,772 + late exports 3,715,518 (`era_read_check.csv`, `orders_exports.csv`). |
| Lines superseded by the 2026-01-05 re-export of November 2025 | 220,811 | −220,811 | Every line of the 2025-12-02 export appears again in the 2026-01-05 export (`h4_line_match.csv`). See F-03. |
| Order lines kept | 5,089,479 | result | 5,310,290 − 220,811; equals the sum of monthly order lines (`purchases_vs_order_lines.csv`). |
| Finance correction rows | 1,891 | starting count | Finance's correction list (`h8_summary.csv`). |
| Exact duplicate correction rows | 2 | −2 | Identical rows (`h8_summary.csv`). See F-07. |
| Corrections for order lines in no export | 5 | −5 | All "customer complaint refund" (`h8_by_reason.csv`). See F-07. |
| Valid corrections | 1,884 | result | 1,891 − 2 − 5; all "promo discount not recorded on app orders" (`h8_by_reason.csv`). |

These counts come from Phase 1 profiling. The curated tables hold the same totals: 107,493,893 events and 5,089,479 order lines, 1,884 of them with a correction reason (`evidence/phase5/month_tuning/proof/proof_counts_history_after_full.log`; the pipeline's own reconciliation in `evidence/phase2/ingest_events_history.log` and `ingest_orders_history.log`).

## Findings, ranked by risk

I first wrote every check on the 2% dev copy (9,224 files, 2,156,831 events, `regen_dev.log`) so that each one ran in seconds, and recorded the results in `work/notebooks/01_profile_dev.ipynb` with evidence in `work/evidence/phase1/dev/`. I then ran the same checks on the full history in `work/notebooks/02_profile_history.ipynb`. All numbers below are full-history numbers from `work/evidence/phase1/history/`, unless a file in another folder is named.

### F-01: Event names renamed at the platform switch — Severity: Critical

- **What it is:** When the clickstream moved to the new platform (cut-over folder 13 July 2025, full traffic from 14 July 2025), two event names changed: `page_view` became `view` and `cart_add` became `add_to_cart`. `purchase`, `search` and `wishlist` kept their names.
- **How I detected it:** Section 4 of `02_profile_history.ipynb` counts each event type per month for both eras. Evidence: `h1_event_types_by_month.csv`.
- **Scale:** Every month from July 2025 onwards. For example, September 2026 has 4,065,228 `view` events and 554,303 `add_to_cart` events, and zero `page_view` or `cart_add` events (`h1_event_types_by_month.csv`).
- **Effect on the client's number:** Adwoa's script counts only `page_view` and `cart_add`, so every promotion after 14 July 2025 shows zero views and zero cart adds (`analyst_script_review.md`, bug 1). Any conversion rate built on those counts is meaningless for recent promotions.
- **What I did about it:** In Phase 2 the pipeline maps both names of each event to one standard name (`page_view` and `view` to view; `cart_add` and `add_to_cart` to add to cart) when the two eras are combined.
- **Residual risk:** Low once mapped. A future platform change could rename events again; Phase 2 should stop the job if an event type appears that is not in the known list.

### F-02: App order times one hour late — Severity: Critical

- **What it is:** App orders whose purchase happened between 2025-03-01 00:01:36 and 2026-04-30 23:58:08 have an `order_ts` one hour later than the purchase event: the gap is 60.1 to 61.0 minutes, against 0.1 to 1.0 minutes normally. Web and WhatsApp orders are never affected.
- **How I detected it:** Section 8 of `02_profile_history.ipynb` compares each order with its earliest purchase event, by channel and month; section 17 finds the exact start and end of the shift. Evidence: `h2_gap_by_channel_month.csv`, `h2_match_status.csv`, `h2_window.csv`.
- **Scale:** 724,621 app orders shifted (`h2_window.csv`). No normal app order falls inside the window; the last normal order before it was purchased at 2025-02-28 23:55:20 and the first normal order after it at 2026-04-30 23:59:38 (`h2_window.csv`). All 2,894,210 orders matched a purchase event, with no unmatched orders or events in any month (`h2_match_status.csv`).
- **Effect on the client's number:** Adwoa's script uses app `order_ts` as recorded (`analyst_script_review.md`, bug 5). In a two-hour flash sale, about half of the app orders move into the wrong hour: orders from the last hour fall outside the window, and orders from the hour before the sale move into it. Late-evening orders also move into the next day, or the next month on the last day of a month.
- **What I did about it:** Done in Phase 2 (`ingest_orders.py`): 724,621 app orders corrected, and the gate passed (0 corrected lines with a gap outside 0 to 1 minute; `evidence/phase2/ingest_orders_history.log`). The original value is kept in `order_ts_original` and the corrected flag in `ts_corrected` (`docs/phase2_build_report.md`, `decisions/ADR-006-app-time-correction.md`).
- **Residual risk:** Low for orders that have a purchase event, which is all of them today. Why the shift ends a minute or two before midnight on 30 April 2026 is not explained (see Could not verify).

### F-03: November 2025 exported twice — Severity: High

- **What it is:** November 2025's orders were exported on 2025-12-02 and again on 2026-01-05. Both exports hold the same 220,811 lines (`orders_exports.csv`, `h4_line_match.csv`).
- **How I detected it:** Section 2 of `02_profile_history.ipynb` lists the order export folders; section 7 matches the two exports on order_id + line_no. Evidence: `orders_exports.csv`, `h4_line_match.csv`, `h4_status_changes.csv`, `h4_value_changes.csv`.
- **Scale:** 220,811 lines in both exports. Only the status changed: 31,012 lines that were pending on 2 December were final by 5 January (28,123 delivered, 1,751 cancelled, 1,138 returned) (`h4_status_changes.csv`). Quantity, price, discount and order time changed on zero lines (`h4_value_changes.csv`).
- **Effect on the client's number:** Adwoa's script reads both exports (`analyst_script_review.md`, bug 3), so November 2025 orders and revenue are counted twice, including any November promotion.
- **What I did about it:** Done in Phase 2: the latest export of each order_id + line_no is kept; 220,811 older lines superseded (see Reconciliation; `evidence/phase2/ingest_orders_history.log`).
- **Residual risk:** Low. Any future re-export is handled by the same rule; the pipeline should report how many lines each re-export replaced.

### F-04: FS2603A app discounts not recorded — Severity: High

- **What it is:** For FS2603A (Flash sale: Fashion, 17 March 2026 18:00 to 20:00, 25% off; `h3_flagged_promotions.csv`), every app line has a discount of zero, while web and WhatsApp lines carry discounts.
- **How I detected it:** Section 9 of `02_profile_history.ipynb` counts lines with zero discount for each promotion and channel. Evidence: `h3_promo_by_channel.csv`, `h3_flagged_promotions.csv`.
- **Scale:** 1,884 app lines, all with zero discount; web has 2,087 lines with 281,291.80 GHS of discount and WhatsApp 407 lines with 49,298.95 GHS (`h3_promo_by_channel.csv`). The 1,884 is exactly the number of valid Finance corrections, all for "promo discount not recorded on app orders" (`h8_summary.csv`, `h8_by_reason.csv`; see F-07).
- **Effect on the client's number:** Adwoa's script does not apply Finance's corrections (`analyst_script_review.md`, bug 6), so FS2603A's app revenue includes discount that customers never paid, and the sale looks better than it was.
- **What I did about it:** Done in Phase 3 (`apply_corrections.py`): Finance's 1,884 valid corrections applied in one MERGE; the 2 duplicates and 5 unknown lines are recorded with their reasons in `correction_outcomes`. By time travel, FS2603A's net revenue fell by 307,125.81 GHS (`evidence/phase3/`, `decisions/ADR-003-duplicates-and-corrections.md`).
- **Residual risk:** Medium. The match between the two sets is by count; the merge in Phase 3 will confirm line by line that every correction lands on an FS2603A app line.

### F-05: Orders still pending at month-end — Severity: High

- **What it is:** Each month's export is taken on the 2nd of the next month, so orders placed in the last week of the month are often still pending when exported. Apart from November 2025, which was re-exported (F-03), these lines stay pending in the data and are never updated.
- **How I detected it:** Section 15 of `02_profile_history.ipynb` counts order lines by day of month and status in each regular export. Evidence: `h11_status_by_month_day.csv`, `h11_pending_share_by_day.csv`.
- **Scale:** The share of lines still pending is 0% on days 2 to 23, 5.06% on day 24, 6.83% on day 25, 30.29% on day 26 and 69.75% to 70.09% on days 27 to 31. Day 1 has 791 pending lines (0.5%), most likely late-evening app orders moved into the next month by F-02 (not checked line by line) (`h11_pending_share_by_day.csv`).
- **Effect on the client's number:** Adwoa's script counts every line that is not cancelled as revenue, including `pending` and `returned` (`analyst_script_review.md`, bug 4). This includes money that was not kept: returns, and pending orders that were later cancelled. In November 2025, 1,751 of the 31,012 pending lines were later cancelled and 1,138 returned (`h4_status_changes.csv`).
- **What I did about it:** Decided in Phase 3: delivered and pending lines count as revenue, and pending revenue is also shown on its own (`decisions/ADR-005-baseline-and-revenue.md`).
- **Residual risk:** Medium. Late-month promotions will always carry some uncertain revenue until the source system re-exports final statuses.

### F-06: Resent events counted twice — Severity: Medium

- **What it is:** One file of events, `ingest_date=2026-02-16/part-00001-resend.parquet`, repeats events that had already arrived. Each repeated event has the same event_id as the original.
- **How I detected it:** Section 6 of `02_profile_history.ipynb` looks for repeated event_ids and where they come from; section 5 compares purchase events with order lines per month. Evidence: `h5_duplicate_summary.csv`, `h5_duplicates_by_day.csv`, `h5_resend_by_event_type.csv`, `purchases_vs_order_lines.csv`, `inventory_files.csv`.
- **Scale:** 429,495 event_ids appear exactly twice (`h5_duplicate_summary.csv`), the full row count of the resend file (`inventory_files.csv`). Event dates: 141,611 on 10 February 2026, 142,290 on 11 February and 145,180 on 12 February, plus 124 on 9 February and 290 on 13 February, probably sessions crossing midnight (`h5_duplicates_by_day.csv`). 20,411 of the copies are purchases (`h5_resend_by_event_type.csv`), exactly February 2026's surplus of purchase events over order lines (`purchases_vs_order_lines.csv`).
- **Effect on the client's number:** Adwoa's script never removes duplicates (`analyst_script_review.md`, bug 2), so views, cart adds and purchases on 10 to 12 February 2026 are roughly doubled for any promotion in those days.
- **What I did about it:** Done in Phase 2: the first arrival of each event_id is kept; 429,495 rows removed (see Reconciliation). Purchase events now equal order lines in total, 5,089,479 each (`evidence/phase2/orders_checks_history.log`; not checked month by month).
- **Residual risk:** Low. The 124 and 290 events at the edges of the resend are not fully explained (see Could not verify).

### F-07: Finance's correction list has bad rows — Severity: Medium

- **What it is:** Finance's list of corrections contains rows that must not be applied: exact duplicates, and corrections for order lines that do not exist.
- **How I detected it:** Section 13 of `02_profile_history.ipynb` checks every correction against all order exports, re-export included. Evidence: `h8_summary.csv`, `h8_by_reason.csv`.
- **Scale:** 1,891 rows: 2 exact duplicates and 5 rows for order lines that exist in no export (all "customer complaint refund"), leaving 1,884 valid rows, all "promo discount not recorded on app orders" (`h8_summary.csv`, `h8_by_reason.csv`). These are the FS2603A app lines in F-04.
- **Effect on the client's number:** Adwoa's script ignores the list completely (`analyst_script_review.md`, bug 6). Applying it blindly would be wrong too: the 2 duplicates would double two corrections, and the 5 orphan refunds would have nothing to attach to.
- **What I did about it:** Done in Phase 3: 1,884 corrections applied in one MERGE; the 2 duplicates and 5 unknown lines recorded with their reasons in `correction_outcomes` (`evidence/phase3/apply_corrections_history_run1.log`, `decisions/ADR-003-duplicates-and-corrections.md`).
- **Residual risk:** Low. The 5 refunds may relate to orders outside this history; Finance should be told they were rejected.

### F-08: Format and value changes between eras — Severity: Medium

- **What it is:** The same fields are stored differently before and after each system change. Clickstream prices: `price_ghs` (decimal cedis) in the old era, `price_pesewas` (whole pesewas) in the new era. Anonymous visitors: `customer_id` is null in the old era and 0 in the new era. Orders: `customer_id` is a number in early exports and "C" plus digits in late exports.
- **How I detected it:** Sections 1 and 12 of `02_profile_history.ipynb` read the file schemas and compare values per era. Evidence: `schema_eras.csv`, `h7_price_units.csv`, `h7_click_customer_id.csv`, `h7_order_customer_id_format.csv`.
- **Scale:** Event prices match catalogue prices (median ratio 1.0) only when `price_pesewas` is divided by 100 (68,044,056 new-era events compared; `h7_price_units.csv`). Anonymous events: 11,048,623 with null in the old era and 22,725,749 with 0 in the new era (`h7_click_customer_id.csv`). Order customer_id: 1,594,772 numeric lines and 3,494,707 "C" plus digits lines in the regular exports (`h7_order_customer_id_format.csv`).
- **Effect on the client's number:** Not used in Adwoa's current report, but her script reads files without a schema and mixes both eras, so `customer_id` becomes a mix of numbers and text and each price column is half empty (`analyst_script_review.md`, bug 8). Any change that uses price or customer would be wrong.
- **What I did about it:** Done in Phase 2: each era is read with its own explicit schema; prices are DECIMAL(12,2) cedis; an anonymous customer is null in both eras; the schema contract stops the job on any changed column (`docs/phase2_build_report.md`, `evidence/phase2/contract_selftest_dev.log`).
- **Residual risk:** Low. The two order `customer_id` formats are the same customers: every order's customer matches its purchase event's customer in both eras (old 906,739, new 1,987,471, 0 mismatches; `docs/phase2_build_report.md`).

### F-09: Late-arriving events — Severity: Medium

- **What it is:** Clickstream folders are named by the date the data arrived, not the date the event happened. Many events arrive one or more days after they happened.
- **How I detected it:** Section 10 of `02_profile_history.ipynb` compares each event's date with its folder date. Evidence: `h6_late_summary.csv`, `h6_new_lag_days.csv`, `h6_old_lag_months.csv`.
- **Scale:** In the new era, 9,678,736 of 72,585,144 events (13.3%) arrived 1 to 7 days after their event date: 7,927,800 one day late, 1,321,694 two to three days late and 429,242 four to seven days late (`h6_late_summary.csv`, `h6_new_lag_days.csv`). The 4 to 7 day tail is mostly the resent duplicates (F-06). In the old era, 158,061 events were stored in the next month's folder (`h6_old_lag_months.csv`).
- **Effect on the client's number:** None for Adwoa's script: it filters by `event_ts`, so late events still land in the right promotion (`analyst_script_review.md`, "What it gets right"). A pipeline organised by folder date would put 13.3% of new-era events on the wrong day.
- **What I did about it:** Done in Phase 2: events are partitioned by event date (by day since Phase 4); a month rerun reads the month's folders and the next month's, so late events are kept, and month results equal a full rebuild (`evidence/phase5/month_tuning/proof/`).
- **Residual risk:** Low. Events arriving more than 7 days late have not been seen; the pipeline should report the maximum lag on every run.

### F-10: A few products carry most events — Severity: Low

- **What it is:** Events are spread very unevenly across products.
- **How I detected it:** Section 14 of `02_profile_history.ipynb` counts events per product. Evidence: `h10_top_products.csv`.
- **Scale:** Product 10846 (Ankara House Accessorie N231) has 13.48% of all events and product 10043 (Samsung Smartphone Q52) has 10.83%. Events with no product are 6.26%, and they are all searches (`h10_top_products.csv`, `decoy_search_null_product.csv`). These shares are of all 107,923,388 rows on disk, before duplicates are removed.
- **Effect on the client's number:** None. It is a performance risk: work grouped by product is uneven, so a few tasks take much longer than the rest. Adwoa's script loads everything into memory regardless (`analyst_script_review.md`).
- **What I did about it:** Checked in Phase 4: no step shuffles on product, so the hot products cause no task skew (`decisions/ADR-004-uneven-work.md`).
- **Residual risk:** Low; it affects run time, not results.

### F-11: Thousands of small files — Severity: Low

- **What it is:** For the first three months of the new platform the clickstream was written as many small files per day.
- **How I detected it:** Section 2 of `02_profile_history.ipynb` counts files and sizes per arrival day from the file footers. Evidence: `clickstream_files_per_day.csv`.
- **Scale:** 96 files a day from 14 July to 13 October 2025: 8,832 files over 92 days, averaging 27.4 KB to 55.7 KB each. From 14 October 2025 there is one file a day (355 days, all with one file except 16 February 2026, which has two because of the resend; F-06), averaging about 2.8 MB over the 354 one-file days (`clickstream_files_per_day.csv`).
- **Effect on the client's number:** None. Opening about 9,000 small files one by one makes Adwoa's script slow before it runs out of memory (`analyst_script_review.md`, "Why it runs out of memory").
- **What I did about it:** Done in Phase 4: the file listing moved to the driver (56-58 s to under 1 s); curated events are stored by day, about 2.3 MB per file on average (2.0-3.6 MB in February 2026; `evidence/phase5/month_tuning/month_warm1_scan_metrics.md`, `evidence/phase4/evolve_files_events_after_history_2026-02.log`, `runtime_report.md`, `decisions/ADR-002-table-layout.md`).
- **Residual risk:** Low; it affects run time, not results.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| 10,773 order lines with unit price 0 (`decoy_zero_price.csv`) | Products sold for nothing look like a pricing error. | Every one of them has promo code FREEGIFT: they are free gifts, and they also carry zero discount (`h3_promo_by_channel.csv`). |
| 35,569 lines of 20 to 200 units (`decoy_bulk_quantity.csv`) | Very large quantities look like typing errors. | They all come from one reseller buying in bulk, C0100001 (note 1). |
| Every search event has no product_id: 2,210,237 in the old era and 4,541,088 in the new (`decoy_search_null_product.csv`) | A missing product looks like lost data. | A search is typed text, not a product, so there is no product to record. |
| Near-zero activity at the platform cut-over, 12 and 13 July 2025 (note 2) | Normal days have 119,469 to 233,231 events (`decoy_july_events.csv`), so it looks like lost data. | It is the planned switch-over between the two systems. No day in the history has zero events (`gaps_event_dates.csv`). |
| Timestamps without a timezone in the old era (section 1 of `02_profile_history.ipynb`) | Times without a timezone are usually ambiguous. | Ghana is UTC+0 with no daylight saving, so local time and UTC are the same. |
| Purchase events and order lines differ by 1 to 3 in 14 months (`purchases_vs_order_lines.csv`) | They should be equal. | Outside February 2026 the differences add up to zero: purchases just before midnight at month-end whose order falls in the next month. February's difference is the resent duplicates (F-06). |
| Zero-discount lines inside promotion windows | Lines bought during a sale with no discount look like a missed discount. | They are lines without a promo code. Checked on the dev copy for FS2606A and FS2608B only (`evidence/phase3/bulk_and_zero_discount_dev.log`). |
| 113 events in September 2024 and 470 in October 2026 | The history runs from October 2024 to September 2026. | All of them belong to 69 sessions that cross midnight at the edges of the history (`evidence/phase2/edge_months_history.log`, `check_tables_edge_history.log`). |

Notes on the table:

1. The reseller C0100001 (`evidence/phase3/reseller_timing_history.log`). Phase 1 counted it twice, as old numeric id 100001 and new id C0100001 (`evidence/phase3/bulk_and_zero_discount_dev.log`). It does not target promotions: 7.8% of its orders and 7.5% of ordinary orders fall in promotion windows, which cover 1.1% of hours (`reseller_timing_history.log`).
2. The cut-over days: 258 events on 12 July 2025 (old system), 87 on 13 July 2025 (new platform) and no orders on 13 July (`decoy_july_events.csv`, `gaps_order_dates.csv`).

## Could not verify

- Why the app time shift ends at 23:58 to 23:59 on 30 April 2026, a minute or two before midnight, rather than exactly at midnight (`h2_window.csv`).
- The 124 duplicate events dated 9 February and 290 dated 13 February 2026, at the edges of the resend (`h5_duplicates_by_day.csv`). Sessions crossing midnight would explain them, but this is not proven.
- Whether `discount_ghs` is the discount for the whole line or per unit. I assumed per line, as Adwoa's script does.
- Whether promotions created new sales or only moved purchases from nearby days: the figures cover the promotion hours only.
- Whether the extra revenue covered the discounts given away: the margin per product is not in the data.
