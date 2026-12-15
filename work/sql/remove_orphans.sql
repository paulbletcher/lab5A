-- Delete files in a table's folder that no snapshot refers to (left behind by a killed write).
-- older_than must be safely in the past (at least a day, and before any run that may still be
-- writing), so files of a write in progress are never touched. Run with dry_run=true first:
-- it lists what would be deleted without deleting anything.
-- Usage: spark-sql --hivevar db=kloudkart_dev --hivevar tbl=events
--          --hivevar older_than="2026-12-14 00:00:00" --hivevar dry_run=true -f remove_orphans.sql
SET spark.sql.cli.print.header=true;

CALL lake.system.remove_orphan_files(
    table => '${db}.${tbl}',
    older_than => TIMESTAMP '${older_than}',
    dry_run => ${dry_run});
