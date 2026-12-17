# Scan metrics: promo_scan_metrics_dev

Read from the Spark event logs `before=eventlog_v2_local-1797496706011`, `after_b2=eventlog_v2_local-1797496752052`.
One row per Iceberg BatchScan in the last (adaptive) plan of each SQL execution; a scan
inside a cached DataFrame that reappears in a later plan is counted once.
files_read / files_skipped / bytes_read are Iceberg's scan-planning metrics
(number of result data files, number of skipped data files, total data file size); rows_out is the rows the
scan returned. filters is the filter text Spark shows for the scan (pushed to Iceberg).

| app | sql | table | files_read | files_skipped | bytes_read | rows_out | filters |
|---|---|---|---|---|---|---|---|
| before | 10 | order_lines | 24 | 0 | 2238550 | 101727 | status IN ('delivered', 'pending'), order_ts IS NOT NULL |
| before | 10 | events | 52 | 0 | 35581337 | 2156831 | event_ts IS NOT NULL |
| before | 10 | order_lines | 24 | 0 | 2238550 | 101727 | status IN ('delivered', 'pending'), order_ts IS NOT NULL |
| before | 10 | events | 52 | 0 | 35581337 | 2156831 | event_ts IS NOT NULL |
| after_b2 | 12 | order_lines | 24 | 0 | 2238550 | 101727 | ((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((order_ts >= 1727913600000000 AND order_ts < 1728000000000000) OR (order_ts >= 1728086400000000 AND order_ts < 17 |
| after_b2 | 12 | events | 37 | 15 | 34878831 | 2113691 | ((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((event_ts >= 1727913600000000 AND event_ts < 1728000000000000) OR (event_ts >= 1728086400000000 AND event_ts < 17 |
| after_b2 | 12 | order_lines | 24 | 0 | 2238550 | 101727 | ((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((order_ts >= 1727913600000000 AND order_ts < 1728000000000000) OR (order_ts >= 1728086400000000 AND order_ts < 17 |
| after_b2 | 12 | events | 37 | 15 | 34878831 | 2113691 | ((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((((event_ts >= 1727913600000000 AND event_ts < 1728000000000000) OR (event_ts >= 1728086400000000 AND event_ts < 17 |

## Totals per application and table

| app | table | scans | files_read | files_skipped | bytes_read | rows_out |
|---|---|---|---|---|---|---|
| before | order_lines | 2 | 48 | 0 | 4477100 | 203454 |
| before | events | 2 | 104 | 0 | 71162674 | 4313662 |
| after_b2 | order_lines | 2 | 48 | 0 | 4477100 | 203454 |
| after_b2 | events | 2 | 74 | 30 | 69757662 | 4227382 |
