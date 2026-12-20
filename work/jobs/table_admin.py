"""Table maintenance with Iceberg procedures: roll a table back, or remove orphan files.

Iceberg exposes these only as stored procedures (CALL), so this is the one script that sends
Spark SQL; every argument is validated before it goes into the statement.
Usage:
  spark-submit --py-files common.py table_admin.py --dataset dev --table events
      --action rollback --snapshot <snapshot id>
  spark-submit --py-files common.py table_admin.py --dataset dev --table events
      --action remove_orphans --older-than "2026-12-14 00:00:00" [--apply]
remove_orphans is a dry run (lists files, deletes nothing) unless --apply is given.
"""

import argparse
import re
import sys
from datetime import UTC, datetime, timedelta

from pyspark.sql import functions as F

import common

JOB = "table_admin"


def older_than(value):
    """A 'YYYY-MM-DD HH:MM:SS' time at least 24 hours in the past (container clock, UTC)."""
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", value):
        raise argparse.ArgumentTypeError(
            f"--older-than must be 'YYYY-MM-DD HH:MM:SS', got {value!r}"
        )
    then = datetime.strptime(value, "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC)
    if then > datetime.now(UTC) - timedelta(hours=24):
        raise argparse.ArgumentTypeError(
            "--older-than must be at least 24 hours in the past"
        )
    return value


def rollback(spark, table, ident, args, log):
    """Make an earlier snapshot current (one metadata commit), then show the result."""
    result = spark.sql(
        f"CALL lake.system.rollback_to_snapshot('{ident}', {args.snapshot})"
    ).first()
    log.info(
        "previous snapshot %d, current snapshot %d",
        result["previous_snapshot_id"],
        result["current_snapshot_id"],
    )
    # Verify: the latest history entry is the chosen snapshot, and the rows readers now see.
    (
        spark.table(f"{table}.history")
        .select("made_current_at", "snapshot_id", "is_current_ancestor")
        .orderBy(F.col("made_current_at").desc())
        .show(5, truncate=False)
    )
    log.info("rows now: %d", spark.table(table).count())


def orphan_files(spark, ident, cutoff, apply):
    """Files in the table folder that no snapshot refers to and older than cutoff (validated by
    older_than); deleted only when apply is true. Returns the file locations."""
    dry_run = "false" if apply else "true"
    rows = spark.sql(
        f"CALL lake.system.remove_orphan_files(table => '{ident}', "
        f"older_than => TIMESTAMP '{cutoff}', dry_run => {dry_run})"
    ).collect()
    return [r["orphan_file_location"] for r in rows]


def remove_orphans(spark, table, ident, args, log):
    """List (dry run) or delete files in the table folder that no snapshot refers to."""
    files = orphan_files(spark, ident, args.older_than, args.apply)
    for path in files:
        log.info("orphan file: %s", path)
    log.info(
        "%s %d orphan file(s) older than %s",
        "deleted" if args.apply else "found (dry run)",
        len(files),
        args.older_than,
    )


ACTIONS = {"rollback": rollback, "remove_orphans": remove_orphans}


def main():
    parser = common.base_parser("Iceberg table maintenance")
    parser.add_argument("--table", choices=sorted(common.TABLES), required=True)
    parser.add_argument("--action", choices=sorted(ACTIONS), required=True)
    parser.add_argument(
        "--snapshot", type=int, help="snapshot id to roll back to (rollback)"
    )
    parser.add_argument(
        "--older-than", type=older_than, help="UTC time (remove_orphans)"
    )
    parser.add_argument(
        "--apply", action="store_true", help="really delete (remove_orphans)"
    )
    args = parser.parse_args()
    if args.action == "rollback" and not args.snapshot:
        parser.error("rollback needs --snapshot")
    if args.action == "remove_orphans" and not args.older_than:
        parser.error("remove_orphans needs --older-than")
    log = common.get_logger(JOB)
    table = common.table_name(args.table, args.dataset)
    ident = table.split(".", 1)[
        1
    ]  # the procedures take the table without the catalog name

    # Run the action; Spark is always stopped, even after an error.
    spark = common.get_spark(JOB)
    try:
        log.info("%s on %s", args.action, table)
        ACTIONS[args.action](spark, table, ident, args, log)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
