-- Make an earlier snapshot the current state of a table (one metadata commit, no data rewritten).
-- Find the snapshot_id with table_history.sql first.
-- Usage: spark-sql --hivevar db=kloudkart_dev --hivevar tbl=events --hivevar snap=<snapshot_id>
--          -f rollback_table.sql
SET spark.sql.cli.print.header=true;

CALL lake.system.rollback_to_snapshot('${db}.${tbl}', ${snap});

-- Verify: the current snapshot is now the one asked for, and the row count readers see.
SELECT snapshot_id AS current_snapshot, made_current_at
FROM lake.${db}.${tbl}.history ORDER BY made_current_at DESC LIMIT 1;
SELECT count(*) AS rows_now FROM lake.${db}.${tbl};
