-- Did each run finish? One row per run: its start and its ending status.
-- ending NULL means the run was killed (or is still running): it never wrote succeeded or failed.
-- Usage: spark-sql --hivevar ns=lake.kloudkart_dev -f run_status.sql
SET spark.sql.cli.print.header=true;

SELECT run_id, job, dataset, coalesce(month, 'all') AS month,
       min(CASE WHEN status = 'started' THEN logged_at END) AS started_at,
       max(CASE WHEN status IN ('succeeded', 'failed') THEN status END) AS ending,
       max(CASE WHEN status IN ('succeeded', 'failed') THEN logged_at END) AS ended_at,
       max(rows_written) AS rows_written,
       max(message) AS message
FROM ${ns}.run_log
GROUP BY run_id, job, dataset, month
ORDER BY started_at DESC
LIMIT 20;
