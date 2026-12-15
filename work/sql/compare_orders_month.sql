-- Prove a one-month ingest_orders run equals the full rebuild, using Iceberg time travel.
-- snap = the order_lines snapshot written by the full rebuild (before the month run);
-- month_start / month_end = the month's time window.
-- Usage: spark-sql --hivevar ns=lake.kloudkart_dev --hivevar snap=<snapshot_id>
--          --hivevar month_start=2025-11-01 --hivevar month_end=2025-12-01 -f compare_orders_month.sql
SET spark.sql.cli.print.header=true;

-- 1. Lines in the month: full rebuild against now (should be equal).
SELECT 'full_rebuild' AS version, count(*) AS lines FROM ${ns}.order_lines VERSION AS OF ${snap}
WHERE order_ts >= TIMESTAMP '${month_start}' AND order_ts < TIMESTAMP '${month_end}'
UNION ALL
SELECT 'after_month_run', count(*) FROM ${ns}.order_lines
WHERE order_ts >= TIMESTAMP '${month_start}' AND order_ts < TIMESTAMP '${month_end}';

-- 2. Lines that differ in any column except ingested_at, whole table, both directions (both 0).
SELECT
  (SELECT count(*) FROM (
      SELECT order_id, line_no, customer_id, product_id, quantity, unit_price_ghs, discount_ghs,
             promo_code, order_ts, order_ts_original, ts_corrected, ts_check, channel, city, status,
             exported_at, export_date, source_era, source_file
      FROM ${ns}.order_lines VERSION AS OF ${snap}
      EXCEPT ALL
      SELECT order_id, line_no, customer_id, product_id, quantity, unit_price_ghs, discount_ghs,
             promo_code, order_ts, order_ts_original, ts_corrected, ts_check, channel, city, status,
             exported_at, export_date, source_era, source_file
      FROM ${ns}.order_lines)) AS only_in_full_rebuild,
  (SELECT count(*) FROM (
      SELECT order_id, line_no, customer_id, product_id, quantity, unit_price_ghs, discount_ghs,
             promo_code, order_ts, order_ts_original, ts_corrected, ts_check, channel, city, status,
             exported_at, export_date, source_era, source_file
      FROM ${ns}.order_lines
      EXCEPT ALL
      SELECT order_id, line_no, customer_id, product_id, quantity, unit_price_ghs, discount_ghs,
             promo_code, order_ts, order_ts_original, ts_corrected, ts_check, channel, city, status,
             exported_at, export_date, source_era, source_file
      FROM ${ns}.order_lines VERSION AS OF ${snap})) AS only_after_month_run;

-- 3. Which months the month run rewrote: lines with an ingested_at newer than the full rebuild's
--    (should be the one month only).
SELECT date_format(order_ts, 'yyyy-MM') AS month, count(*) AS rewritten_lines
FROM ${ns}.order_lines
WHERE ingested_at > (SELECT max(ingested_at) FROM ${ns}.order_lines VERSION AS OF ${snap})
GROUP BY 1 ORDER BY 1;

-- 4. The month run's reconciliation row and run log rows.
SELECT r.month, r.raw_rows, r.rejected_rows, r.duplicate_rows AS superseded_rows, r.curated_rows,
       r.balanced, l.status
FROM ${ns}.reconciliation r JOIN ${ns}.run_log l ON r.run_id = l.run_id
WHERE r.source = 'order_lines' AND l.month IS NOT NULL AND l.status <> 'started'
ORDER BY r.checked_at DESC LIMIT 1;

-- 5. Commit history: the month run adds one overwrite snapshot.
SELECT snapshot_id, operation, committed_at, summary['deleted-records'] AS deleted,
       summary['added-records'] AS added
FROM ${ns}.order_lines.snapshots ORDER BY committed_at;
