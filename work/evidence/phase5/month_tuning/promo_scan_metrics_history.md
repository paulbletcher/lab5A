# Scan metrics: promo_scan_metrics_history

Read from the Spark event logs `before=eventlog_v2_local-1797496886509`, `after_b2=eventlog_v2_local-1797496967961`.
One row per Iceberg BatchScan in the last (adaptive) plan of each SQL execution; a scan
inside a cached DataFrame that reappears in a later plan is counted once.
files_read / files_skipped / bytes_read are Iceberg's scan-planning metrics
(number of result data files, number of skipped data files, total data file size); rows_out is the rows the
scan returned. filters is the filter text Spark shows for the scan (pushed to Iceberg).

| app | sql | table | files_read | files_skipped | bytes_read | rows_out | filters |
|---|---|---|---|---|---|---|---|
| before | 10 | order_lines | 24 | 0 | 99010077 | 5089479 | status IN ('delivered', 'pending'), order_ts IS NOT NULL |
| before | 10 | events | 732 | 0 | 1687990452 | 107493893 | event_ts IS NOT NULL |
| before | 10 | order_lines | 24 | 0 | 99010077 | 5089479 | status IN ('delivered', 'pending'), order_ts IS NOT NULL |
| before | 10 | events | 732 | 0 | 1687990452 | 107493893 | event_ts IS NOT NULL |
| after_b2 | 12 | order_lines | 24 | 0 | 99010077 | 5089479 | ((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((order_ts >= 1727913600000000 AND order_ts < 1728000000000000) OR (order_ts >= 1728086400000000 AND order_ts < 17 |
| after_b2 | 12 | events | 311 | 421 | 770357535 | 50055528 | ((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((event_ts >= 1727913600000000 AND event_ts < 1728000000000000) OR (event_ts >= 1728086400000000 AND event_ts < 17 |
| after_b2 | 12 | order_lines | 24 | 0 | 99010077 | 5089479 | ((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((order_ts >= 1727913600000000 AND order_ts < 1728000000000000) OR (order_ts >= 1728086400000000 AND order_ts < 17 |
| after_b2 | 12 | events | 311 | 421 | 770357535 | 50055528 | ((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((event_ts >= 1727913600000000 AND event_ts < 1728000000000000) OR (event_ts >= 1728086400000000 AND event_ts < 17 |

## Totals per application and table

| app | table | scans | files_read | files_skipped | bytes_read | rows_out |
|---|---|---|---|---|---|---|
| before | order_lines | 2 | 48 | 0 | 198020154 | 10178958 |
| before | events | 2 | 1464 | 0 | 3375980904 | 214987786 |
| after_b2 | order_lines | 2 | 48 | 0 | 198020154 | 10178958 |
| after_b2 | events | 2 | 622 | 842 | 1540715070 | 100111056 |
