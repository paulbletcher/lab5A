-- Checks on the curated order_lines table after an ingest_orders run.
-- Usage: spark-sql --hivevar ns=lake.kloudkart_dev -f check_orders.sql
SET spark.sql.cli.print.header=true;

-- 1. Lines and orders by H2 timestamp check and channel ('corrected' should be app only).
SELECT ts_check, channel, count(*) AS lines, count(DISTINCT order_id) AS orders
FROM ${ns}.order_lines GROUP BY ts_check, channel ORDER BY ts_check, channel;

-- 2. Corrected orders by month of the corrected order_ts (expected 2025-03 to 2026-04 only).
SELECT date_format(order_ts, 'yyyy-MM') AS month, count(DISTINCT order_id) AS corrected_orders,
       min(order_ts_original - order_ts) AS min_shift, max(order_ts_original - order_ts) AS max_shift
FROM ${ns}.order_lines WHERE ts_corrected GROUP BY 1 ORDER BY 1;

-- 3. Total distinct corrected orders (dev 14,524; history 724,621).
SELECT count(DISTINCT order_id) AS corrected_orders FROM ${ns}.order_lines WHERE ts_corrected;

-- 4. customer_id equivalence: each order's customer_id against its purchase events' customer_id,
--    formatted as 'C' + 7 digits, by export era.
WITH order_customer AS (
    SELECT order_id, source_era, min(customer_id) AS order_customer,
           count(DISTINCT customer_id) AS order_ids
    FROM ${ns}.order_lines GROUP BY order_id, source_era),
event_customer AS (
    SELECT order_id, min(customer_id) AS event_customer, count(DISTINCT customer_id) AS event_ids
    FROM ${ns}.events WHERE event_type = 'purchase' AND order_id IS NOT NULL GROUP BY order_id)
SELECT o.source_era,
       CASE WHEN e.order_id IS NULL THEN 'no_purchase_event'
            WHEN e.event_customer IS NULL THEN 'event_customer_null'
            WHEN o.order_ids > 1 OR e.event_ids > 1 THEN 'several_customer_ids'
            WHEN o.order_customer = format_string('C%07d', e.event_customer) THEN 'match'
            ELSE 'mismatch' END AS result,
       count(*) AS orders
FROM order_customer o LEFT JOIN event_customer e ON o.order_id = e.order_id
GROUP BY 1, 2 ORDER BY 1, 2;

-- 5. Up to 10 examples of mismatching orders (empty when all match).
WITH event_customer AS (
    SELECT order_id, min(customer_id) AS event_customer
    FROM ${ns}.events WHERE event_type = 'purchase' AND order_id IS NOT NULL GROUP BY order_id)
SELECT DISTINCT o.order_id, o.source_era, o.customer_id, e.event_customer
FROM ${ns}.order_lines o JOIN event_customer e ON o.order_id = e.order_id
WHERE o.customer_id <> format_string('C%07d', e.event_customer)
ORDER BY o.order_id LIMIT 10;

-- 6. Cross-check: curated order lines equal purchase events in the curated events table.
SELECT (SELECT count(*) FROM ${ns}.order_lines) AS curated_order_lines,
       (SELECT count(*) FROM ${ns}.events WHERE event_type = 'purchase') AS purchase_events;

-- 7. Reconciliation of the latest full order_lines run, per month.
SELECT month, raw_rows, rejected_rows, duplicate_rows AS superseded_rows, curated_rows, balanced
FROM ${ns}.reconciliation
WHERE run_id = (SELECT r.run_id FROM ${ns}.reconciliation r
                JOIN ${ns}.run_log l ON r.run_id = l.run_id
                WHERE r.source = 'order_lines' AND l.status = 'succeeded' AND l.month IS NULL
                ORDER BY r.checked_at DESC LIMIT 1)
ORDER BY month;

-- 8. Rejected order lines by reason (empty when there are none).
SELECT reason, month, count(*) AS lines FROM ${ns}.rejected_rows
WHERE source = 'order_lines' GROUP BY reason, month ORDER BY reason, month;

-- 9. Commit history of the order_lines table.
SELECT snapshot_id, operation, committed_at FROM ${ns}.order_lines.snapshots ORDER BY committed_at;
