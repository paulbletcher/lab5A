"""Routine maintenance of every curated Iceberg table: tags, compaction, snapshot expiry, orphans.

Order of work (tags first, so expiry can never remove a snapshot the evidence needs):
  1. Tags: order_lines keeps the Phase 3 before/after snapshots as tags phase3_before and
     phase3_after; events keeps the last month-partitioned snapshot as phase4_before_dayspec.
     Every tagged snapshot must still exist, and an existing tag must point at the expected
     snapshot; otherwise the run stops before anything is expired.
  2. Compaction (rewrite_data_files) only on the bookkeeping tables that collect many small
     appended files: run_log, reconciliation, correction_outcomes, rejected_rows. The other
     tables are skipped with the reason logged. events is never compacted: its month files
     (spec 0) would be rewritten into the day spec (spec 1), which rewrites history.
  3. Snapshot expiry (expire_snapshots): keep the last --retain-last snapshots of each table
     (default 5) plus every tagged snapshot; data files only older snapshots used are deleted.
  4. Orphan files (remove_orphan_files, through table_admin.orphan_files): files no snapshot
     refers to and older than a 72-hour safety margin. A dry run lists them first, then they
     are deleted.

Before and after, per table: snapshot count, current data files and bytes, and the size of the
table folder on disk; plus the whole warehouse. A summary table ends the log.

Must not run while any other job is running (see the runbook).

Run inside the spark container:
    spark-submit --py-files common.py,table_admin.py maintain_tables.py --dataset dev [--retain-last 5]
"""

import subprocess
import sys
import time
import uuid
from datetime import UTC, datetime, timedelta

from pyspark.sql import functions as F

import common
import table_admin

JOB = "maintain_tables"

# Snapshots kept as tags, per dataset and table key.
#   phase3_before/after: order_lines before and after Finance's corrections (history:
#     work/evidence/phase3/apply_corrections_history_run1.log; dev: apply_corrections_dev_after.log)
#   phase4_before_dayspec: events before the first day-partitioned write (step 0 of the
#     Phase 4 tests: work/evidence/phase4/evolve_files_events_before_*.log)
TAGS = {
    "history": {
        "order_lines": {
            "phase3_before": 8510660398215303404,
            "phase3_after": 3754077154070938134,
        },
        "events": {"phase4_before_dayspec": 4523039679428673197},
    },
    "dev": {
        "order_lines": {
            "phase3_before": 6126397629027096413,
            "phase3_after": 6683712226052713265,
        },
        "events": {"phase4_before_dayspec": 5336365721194434122},
    },
}

# Compaction targets and options: tables that grow by many small appends. A file group is only
# rewritten when it has at least 2 files, so a partition with one file is left alone.
COMPACT = ["run_log", "reconciliation", "correction_outcomes", "rejects"]
COMPACT_OPTIONS = "map('min-input-files', '2')"
SKIP_COMPACTION = {
    "events": "partition spec changed (months -> days); compaction would rewrite the spec-0 "
    "month files into the day spec, i.e. rewrite history. Day files are already one per day.",
    "order_lines": "one file per month already; rewritten by every orders run",
    "products": "rewritten whole by every reference run (one file)",
    "promotions": "rewritten whole by every reference run (one file)",
    "promo_performance": "replaced whole by every build (one file)",
}

# Orphan clean-up only touches files older than this: Iceberg's own default margin.
ORPHAN_MARGIN_HOURS = 72


def du_bytes(path):
    """Bytes on disk under a folder (du -sb), 0 if the folder does not exist."""
    if not path.exists():
        return 0
    return int(
        subprocess.run(
            ["du", "-sb", str(path)], check=True, capture_output=True, text=True
        ).stdout.split()[0]
    )


def folder_of(table):
    """Folder of a table in the warehouse: lake.<namespace>.<table> -> warehouse/<namespace>/<table>."""
    _, namespace, name = table.split(".")
    return common.WAREHOUSE / namespace / name


def measure(spark, table):
    """Snapshot count, current data files and bytes, and folder size of one table."""
    files = spark.table(f"{table}.files").filter(F.col("content") == 0)
    current = files.agg(
        F.count(F.lit(1)).alias("n"), F.sum("file_size_in_bytes").alias("b")
    ).first()
    return {
        "snapshots": spark.table(f"{table}.snapshots").count(),
        "files": current["n"],
        "data_bytes": current["b"] or 0,
        "folder_bytes": du_bytes(folder_of(table)),
    }


def ensure_tags(spark, table, tags, log):
    """Create each tag once; stop if its snapshot is gone or the tag points elsewhere."""
    # Every tagged snapshot must still exist before anything is expired
    existing = {
        r["snapshot_id"]
        for r in spark.table(f"{table}.snapshots").select("snapshot_id").collect()
    }
    refs = {r["name"]: r["snapshot_id"] for r in spark.table(f"{table}.refs").collect()}
    for tag, snapshot in tags.items():
        if tag in refs:
            if refs[tag] != snapshot:
                raise RuntimeError(
                    f"{table}: tag {tag} points at {refs[tag]}, expected {snapshot}"
                )
            log.info("%s: tag %s already on snapshot %d", table, tag, snapshot)
            continue
        if snapshot not in existing:
            raise RuntimeError(
                f"{table}: snapshot {snapshot} for tag {tag} no longer exists"
            )
        spark.sql(
            f"ALTER TABLE {table} CREATE TAG IF NOT EXISTS {tag} AS OF VERSION {snapshot}"
        )
        log.info("%s: tag %s created on snapshot %d", table, tag, snapshot)


def compact(spark, key, table, ident, log):
    """Rewrite small files of a bookkeeping table into fewer files; skip every other table."""
    if key not in COMPACT:
        log.info(
            "%s: compaction skipped: %s",
            table,
            SKIP_COMPACTION.get(key, "not a compaction target"),
        )
        return
    r = (
        spark.sql(
            f"CALL lake.system.rewrite_data_files(table => '{ident}', "
            f"options => {COMPACT_OPTIONS})"
        )
        .first()
        .asDict()
    )
    log.info("%s: compaction %s", table, r)


def expire(spark, table, ident, retain_last, log):
    """Expire snapshots, keeping the newest retain_last and every tagged one."""
    # older_than = now, so retain_last alone decides (the procedure's default would keep 5 days)
    now = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S")
    r = (
        spark.sql(
            f"CALL lake.system.expire_snapshots(table => '{ident}', "
            f"older_than => TIMESTAMP '{now}', retain_last => {retain_last})"
        )
        .first()
        .asDict()
    )
    log.info("%s: expiry (retain_last %d) %s", table, retain_last, r)


def clean_orphans(spark, table, ident, log):
    """Dry run, log the list, then delete orphan files older than the safety margin."""
    cutoff = (datetime.now(UTC) - timedelta(hours=ORPHAN_MARGIN_HOURS)).strftime(
        "%Y-%m-%d %H:%M:%S"
    )
    cutoff = table_admin.older_than(
        cutoff
    )  # the same at-least-24-hours rule as table_admin
    found = table_admin.orphan_files(spark, ident, cutoff, apply=False)
    for path in found:
        log.info("%s: orphan file (dry run): %s", table, path)
    if found:
        deleted = table_admin.orphan_files(spark, ident, cutoff, apply=True)
        log.info(
            "%s: deleted %d orphan file(s) older than %s", table, len(deleted), cutoff
        )
    else:
        log.info("%s: no orphan files older than %s", table, cutoff)


def summary(log, before, after, wh_before, wh_after):
    """The before/after table at the end of the log."""
    log.info("summary (before -> after)")
    log.info(
        "%-22s %15s %15s %27s %27s",
        "table",
        "snapshots",
        "data files",
        "data bytes",
        "folder bytes",
    )
    for table in before:
        b, a = before[table], after.get(table, before[table])
        log.info(
            "%-22s %6d -> %-6d %6d -> %-6d %12d -> %-12d %12d -> %-12d",
            table.split(".")[-1],
            b["snapshots"],
            a["snapshots"],
            b["files"],
            a["files"],
            b["data_bytes"],
            a["data_bytes"],
            b["folder_bytes"],
            a["folder_bytes"],
        )
    log.info(
        "warehouse %s: %d -> %d bytes (%+d)",
        common.WAREHOUSE,
        wh_before,
        wh_after,
        wh_after - wh_before,
    )


def main():
    parser = common.base_parser("Routine maintenance of the curated Iceberg tables")
    parser.add_argument(
        "--retain-last",
        type=int,
        default=5,
        help="snapshots to keep per table besides tagged ones (default 5)",
    )
    args = parser.parse_args()
    if args.month:
        parser.error("maintenance covers whole tables; --month is not supported")
    if args.retain_last < 1:
        parser.error("--retain-last must be at least 1")
    log = common.get_logger(JOB)
    spark = common.get_spark(JOB)
    run_id = uuid.uuid4().hex
    t0 = time.time()

    # Record the start of the run in the shared run log
    common.ensure_shared_tables(spark, args.dataset)
    common.log_run(spark, args.dataset, run_id, JOB, args.month, "started")
    log.info(f"run {run_id} started (retain_last {args.retain_last})")

    try:
        # The tables that exist in this namespace, and their state before any change
        tables = {
            k: common.table_name(k, args.dataset)
            for k in common.TABLES
            if spark.catalog.tableExists(common.table_name(k, args.dataset))
        }
        wh_before = du_bytes(common.WAREHOUSE)
        before = {t: measure(spark, t) for t in tables.values()}

        # 1. Tags first, on every tagged table, so expiry below always keeps those snapshots
        for key, tags in TAGS[args.dataset].items():
            ensure_tags(spark, tables[key], tags, log)

        # 2-4. Per table: compaction, then expiry, then orphan clean-up
        for key, table in tables.items():
            ident = table.split(".", 1)[
                1
            ]  # the procedures take the table without the catalog
            compact(spark, key, table, ident, log)
            expire(spark, table, ident, args.retain_last, log)
            clean_orphans(spark, table, ident, log)

        # State after, and the summary
        after = {t: measure(spark, t) for t in tables.values()}
        summary(log, before, after, wh_before, du_bytes(common.WAREHOUSE))
        common.log_run(
            spark, args.dataset, run_id, JOB, args.month, "succeeded", len(tables)
        )
        log.info(
            f"{len(tables)} tables maintained in {time.time() - t0:.0f} s; run {run_id} succeeded"
        )
    except Exception as err:  # noqa: BLE001 - any failure is logged as a failed run, exit 1
        # Any failure, including a missing tagged snapshot, is recorded as a failed run
        log.error("%r", err)
        common.log_run(
            spark,
            args.dataset,
            run_id,
            JOB,
            args.month,
            "failed",
            message=repr(err)[:1000],
        )
        return 1
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
