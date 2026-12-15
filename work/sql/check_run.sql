-- Checks after an ingest run: run log, reconciliation and rejects.
-- Usage: spark-sql --hivevar ns=lake.kloudkart_dev -f check_run.sql

-- Latest run log rows (a run with only 'started' did not finish).
SELECT run_id, job, month, status, logged_at, rows_written, message
FROM ${ns}.run_log ORDER BY logged_at DESC LIMIT 10;

-- Reconciliation of the latest events run, per month.
SELECT month, raw_rows, rejected_rows, duplicate_rows, curated_rows, balanced
FROM ${ns}.reconciliation
WHERE run_id = (SELECT run_id FROM ${ns}.reconciliation WHERE source = 'events'
                ORDER BY checked_at DESC LIMIT 1)
ORDER BY month;

-- Rejected rows by source and reason.
SELECT source, reason, count(*) AS rows FROM ${ns}.rejected_rows GROUP BY source, reason;

-- Commit history of the events table.
SELECT snapshot_id, operation, committed_at FROM ${ns}.events.snapshots ORDER BY committed_at;
