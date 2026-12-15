-- A table's commits (snapshots), which snapshot is current, and its row count now.
-- Usage: spark-sql --hivevar db=kloudkart_dev --hivevar tbl=events -f table_history.sql
SET spark.sql.cli.print.header=true;

-- Every commit: when, what kind, and how many rows it added and removed.
SELECT snapshot_id, parent_id, operation, committed_at,
       summary['added-records'] AS added, summary['deleted-records'] AS deleted,
       summary['total-records'] AS total_after
FROM lake.${db}.${tbl}.snapshots ORDER BY committed_at;

-- Which snapshots have been the current one (a rollback shows is_current_ancestor = false
-- for the snapshots it undid).
SELECT made_current_at, snapshot_id, parent_id, is_current_ancestor
FROM lake.${db}.${tbl}.history ORDER BY made_current_at;

-- Rows readers see now.
SELECT count(*) AS rows_now FROM lake.${db}.${tbl};
