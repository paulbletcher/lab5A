# Scan metrics: month_warm1_scan_metrics

Read from the Spark event logs `phase4_month_warm1_promo=eventlog_v2_local-1797464935804`, `phase4_month_warm1_corrections=eventlog_v2_local-1797464902081`, `phase5_month_warm1_pipeline=eventlog_v2_local-1797502039330`.
One row per Iceberg BatchScan in the last (adaptive) plan of each SQL execution; a scan
inside a cached DataFrame that reappears in a later plan is counted once.
files_read / files_skipped / bytes_read are Iceberg's scan-planning metrics
(number of result data files, number of skipped data files, total data file size); rows_out is the rows the
scan returned. filters is the filter text Spark shows for the scan (pushed to Iceberg).

| app | sql | table | files_read | files_skipped | bytes_read | rows_out | filters |
|---|---|---|---|---|---|---|---|
| phase4_month_warm1_promo | 10 | order_lines | 24 | 0 | 99010077 | 5089479 | status IN ('delivered', 'pending'), order_ts IS NOT NULL |
| phase4_month_warm1_promo | 10 | events | 732 | 0 | 1687990452 | 107493893 | event_ts IS NOT NULL |
| phase4_month_warm1_promo | 10 | order_lines | 24 | 0 | 99010077 | 5089479 | status IN ('delivered', 'pending'), order_ts IS NOT NULL |
| phase4_month_warm1_promo | 10 | events | 732 | 0 | 1687990452 | 107493893 | event_ts IS NOT NULL |
| phase4_month_warm1_corrections | 7 | order_lines | 24 | 0 | 99010077 | 5089479 | order_id IS NOT NULL, line_no IS NOT NULL |
| phase4_month_warm1_corrections | 9 | order_lines | 24 | 0 | 99010077 | 5089479 | order_id IS NOT NULL, line_no IS NOT NULL |
| phase5_month_warm1_pipeline | 8 | events | 28 | 673 | 67217156 | 4419701 | event_ts IS NOT NULL, event_ts >= 1769904000000000, event_ts < 1772323200000000 |
| phase5_month_warm1_pipeline | 17 | events | 30 | 702 | 71961574 | 4717926 | event_type IS NOT NULL, event_ts IS NOT NULL, event_type = 'purchase', order_id IS NOT NULL, event_ts >= 1769817600000000, event_ts < 1772409600000000 |
| phase5_month_warm1_pipeline | 19 | order_lines | 13 | 10 | 53993677 | 2751977 | ts_corrected IS NOT NULL, ts_corrected = true, (order_ts < 1769904000000000 OR order_ts >= 1772323200000000) |
| phase5_month_warm1_pipeline | 22 | order_lines | 24 | 0 | 99010077 | 5089479 | order_ts IS NOT NULL |
| phase5_month_warm1_pipeline | 32 | order_lines | 24 | 0 | 99010077 | 5089479 | order_id IS NOT NULL, line_no IS NOT NULL |
| phase5_month_warm1_pipeline | 32 | order_lines | 1 | 22 | 4086934 | 209168 | order_ts IS NOT NULL, order_ts >= 1769904000000000, order_ts < 1772323200000000, order_id IS NOT NULL, line_no IS NOT NULL |
| phase5_month_warm1_pipeline | 34 | order_lines | 1 | 22 | 4086934 | 209168 | order_ts IS NOT NULL, order_ts >= 1769904000000000, order_ts < 1772323200000000, order_id IS NOT NULL, line_no IS NOT NULL |
| phase5_month_warm1_pipeline | 49 | order_lines | 3 | 21 | 13293711 | 655336 | order_ts IS NOT NULL, order_ts >= 1768953600000000, order_ts < 1774742400000000, status IN ('delivered', 'pending') |
| phase5_month_warm1_pipeline | 49 | events | 67 | 665 | 162425126 | 10583530 | event_ts IS NOT NULL, event_ts >= 1768953600000000, event_ts < 1774742400000000 |
| phase5_month_warm1_pipeline | 49 | order_lines | 3 | 21 | 13293711 | 655336 | order_ts IS NOT NULL, order_ts >= 1768953600000000, order_ts < 1774742400000000, status IN ('delivered', 'pending') |
| phase5_month_warm1_pipeline | 49 | events | 67 | 665 | 162425126 | 10583530 | event_ts IS NOT NULL, event_ts >= 1768953600000000, event_ts < 1774742400000000 |

## Totals per application and table

| app | table | scans | files_read | files_skipped | bytes_read | rows_out |
|---|---|---|---|---|---|---|
| phase4_month_warm1_promo | order_lines | 2 | 48 | 0 | 198020154 | 10178958 |
| phase4_month_warm1_promo | events | 2 | 1464 | 0 | 3375980904 | 214987786 |
| phase4_month_warm1_corrections | order_lines | 2 | 48 | 0 | 198020154 | 10178958 |
| phase5_month_warm1_pipeline | events | 4 | 192 | 2705 | 464028982 | 30304687 |
| phase5_month_warm1_pipeline | order_lines | 7 | 69 | 96 | 286775121 | 14659943 |
