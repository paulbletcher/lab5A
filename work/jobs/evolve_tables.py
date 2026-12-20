"""Evolve the curated tables in place for the mid-lab change requests.

Changes, in this order:
  1. order_lines gets a correction_reason column (Finance's reason for a corrected
     discount, filled by apply_corrections; null on lines that were never corrected).
  2. events is partitioned by day instead of by month, for the "last 90 days by day
     and category" queries: REPLACE PARTITION FIELD months(event_ts) WITH days(event_ts).
     Existing files keep the month layout (spec 0); only new writes use days.
     order_lines stays monthly (the Phase 4 layout experiment decides it).
  3. events gets write.distribution-mode = hash, so a write sends each day's rows to
     one task and produces about one file per day instead of one per task and day.

Every change is a metadata-only commit: no data file is read, rewritten or
deleted. To show that, the job logs the table's current snapshot id, its data
file count and total bytes, its files per partition spec id, its partition spec
and its distribution mode before and after each change, and fails if the set of
data files or the snapshot changed. Each change is skipped when the table already
has it, so a second run makes 0 changes.

Run inside the spark container:
    spark-submit --py-files common.py evolve_tables.py --dataset dev
"""

import sys
import time
import uuid

from pyspark.sql import functions as F

import common

JOB = "evolve_tables"

REASON_COLUMN = "correction_reason"
MONTH_SPEC = ["months(event_ts)"]
DAY_SPEC = ["days(event_ts)"]
DISTRIBUTION_KEY = "write.distribution-mode"


def partition_spec(spark, table):
    """The table's current partition fields as Spark describes them, e.g. ['days(event_ts)']."""
    # DESCRIBE lists them under "# Partitioning" as "Part 0", "Part 1", ...
    rows = spark.sql(f"DESCRIBE TABLE {table}").collect()
    names = [r["col_name"] for r in rows]
    if "# Partitioning" not in names:
        return []
    fields = []
    for r in rows[names.index("# Partitioning") + 1 :]:
        if not r["col_name"].startswith("Part "):
            break
        fields.append(r["data_type"])
    return fields


def table_property(spark, table, key):
    """One table property's value, or None when it is not set."""
    props = (
        spark.sql(f"SHOW TBLPROPERTIES {table}").filter(F.col("key") == key).collect()
    )
    return props[0]["value"] if props else None


def file_state(spark, table):
    """Snapshot id, data files, bytes, files per spec id, partition spec and distribution mode now."""
    # Data files of the current snapshot only (content 0; delete files are excluded)
    files = spark.table(f"{table}.files").filter(F.col("content") == 0)
    totals = files.agg(
        F.count("*").alias("n"), F.sum("file_size_in_bytes").alias("bytes")
    ).first()
    per_spec = {
        r["spec_id"]: r["count"] for r in files.groupBy("spec_id").count().collect()
    }
    paths = {r["file_path"] for r in files.select("file_path").collect()}
    return {
        "snapshot": common.current_snapshot(spark, table),
        "files": totals["n"],
        "bytes": totals["bytes"] or 0,
        "per_spec": per_spec,
        "paths": paths,
        "spec": partition_spec(spark, table),
        "distribution": table_property(spark, table, DISTRIBUTION_KEY),
    }


def log_state(log, table, when, state):
    """One log line with the numbers that show whether any data file changed."""
    log.info(
        "%s %s: snapshot %s, %d data files, %d bytes, files per spec_id %s, "
        "partition spec %s, %s %s",
        table,
        when,
        state["snapshot"],
        state["files"],
        state["bytes"],
        dict(sorted(state["per_spec"].items())),
        state["spec"],
        DISTRIBUTION_KEY,
        state["distribution"],
    )


def evolve(spark, table, name, already_done, change, log):
    """Apply one change unless it is already in place; fail if any data file was touched."""
    # Skip a change the table already has, so a re-run changes nothing (state logged as evidence)
    if already_done():
        log_state(
            log, table, f"{name} already in place, skipped;", file_state(spark, table)
        )
        return False

    # Record the files before, make the metadata-only change, record the files after
    before = file_state(spark, table)
    log_state(log, table, f"before {name}", before)
    change()
    after = file_state(spark, table)
    log_state(log, table, f"after {name}", after)

    # The proof: the same snapshot and exactly the same data files
    if after["paths"] != before["paths"] or after["snapshot"] != before["snapshot"]:
        raise RuntimeError(f"{table}: {name} changed the data files or the snapshot")
    log.info(
        "%s: %s done; snapshot and all %d data files unchanged",
        table,
        name,
        after["files"],
    )
    return True


def add_reason_column(spark, dataset, log):
    """1. Add correction_reason to order_lines (a schema change, no data rewritten)."""
    table = common.table_name("order_lines", dataset)
    return evolve(
        spark,
        table,
        f"ADD COLUMN {REASON_COLUMN}",
        already_done=lambda: REASON_COLUMN in spark.table(table).columns,
        change=lambda: spark.sql(
            f"ALTER TABLE {table} ADD COLUMNS "
            f"({REASON_COLUMN} STRING COMMENT '{common.CORRECTION_REASON_COMMENT}')"
        ),
        log=log,
    )


def partition_events_by_day(spark, dataset, log):
    """2. Partition new events files by day instead of by month (old files stay as they are)."""
    table = common.table_name("events", dataset)

    # Only the expected month spec may be replaced; anything else stops the run
    def change():
        spec = partition_spec(spark, table)
        if spec != MONTH_SPEC:
            raise RuntimeError(
                f"{table}: partition spec is {spec}, expected {MONTH_SPEC}"
            )
        spark.sql(
            f"ALTER TABLE {table} REPLACE PARTITION FIELD months(event_ts) WITH days(event_ts)"
        )

    return evolve(
        spark,
        table,
        "REPLACE PARTITION FIELD months(event_ts) WITH days(event_ts)",
        already_done=lambda: partition_spec(spark, table) == DAY_SPEC,
        change=change,
        log=log,
    )


def hash_distribute_events(spark, dataset, log):
    """3. Send each partition's rows to one writer task, so a day gets about one file."""
    table = common.table_name("events", dataset)
    return evolve(
        spark,
        table,
        f"SET {DISTRIBUTION_KEY} = hash",
        already_done=lambda: table_property(spark, table, DISTRIBUTION_KEY) == "hash",
        change=lambda: spark.sql(
            f"ALTER TABLE {table} SET TBLPROPERTIES ('{DISTRIBUTION_KEY}' = 'hash')"
        ),
        log=log,
    )


def parse_args(argv=None):
    """The job's arguments (argv None: the command line)."""
    parser = common.base_parser(
        "Evolve the curated tables for the mid-lab change requests"
    )
    args = parser.parse_args(argv)
    if args.month:
        parser.error("table changes apply to the whole table; --month is not supported")
    return args


def run(spark, args):
    """Make the table changes on an existing Spark session; 0 if it succeeded."""
    log = common.get_logger(JOB)
    run_id = uuid.uuid4().hex
    t0 = time.time()

    # Record the start of the run in the shared run log
    common.ensure_shared_tables(spark, args.dataset)
    common.log_run(spark, args.dataset, run_id, JOB, args.month, "started")
    log.info(f"run {run_id} started")

    try:
        # Make each change in order; rows_written counts the changes actually made in this run
        made = 0
        for step in (
            add_reason_column,
            partition_events_by_day,
            hash_distribute_events,
        ):
            made += step(spark, args.dataset, log)
        common.log_run(spark, args.dataset, run_id, JOB, args.month, "succeeded", made)
        log.info(
            f"{made} change(s) made in {time.time() - t0:.0f} s; run {run_id} succeeded"
        )
    except Exception as err:  # noqa: BLE001 - any failure is logged as a failed run, exit 1
        # Any failure, including a change that touched data files, is recorded as a failed run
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
    return 0


def main():
    """Run the job on its own: arguments, Spark session, run, stop Spark."""
    args = parse_args()
    spark = common.get_spark(JOB)
    try:
        return run(spark, args)
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
