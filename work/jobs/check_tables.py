"""Checks on the curated Iceberg tables, one function per check, DataFrame API only.

Usage: spark-submit --py-files common.py check_tables.py --dataset dev|history --check <name>
         [--table <table>] [--before <snapshot id>] [--month YYYY-MM]
Checks:
  events     rows per era and event type, leftover duplicates, anonymous as 0, commit history
  run        latest run log rows, latest reconciliation per source, rejects by source and reason
  status     one row per run with its ending (none = killed or still running)
  orders     H2 correction, customer_id equivalence, order lines against purchases,
             reconciliation, rejects, commit history
  reference  products and promotions: counts, parsed times, Black Fridays, reconciliation
  edge       events outside October 2024 to September 2026 and the sessions they belong to
  history    a table's snapshots and history, and its row count now (needs --table)
  compare    a month re-run against an earlier snapshot, by time travel
             (needs --table events|order_lines, --before and --month); exits 1 if they differ
  promo_compare  promo_performance now against an earlier snapshot of it, by time travel: every
             column except computed_at and the two snapshot-id columns (needs --before);
             exits 1 if any row differs
  files      data files per partition spec id, the month's files per spec id and partition,
             and rows in the month and the months either side (needs --table and --month)
"""

import sys

from pyspark.sql import functions as F

import common

JOB = "check_tables"
# Nominal history window: October 2024 to September 2026 (Phase 1).
WINDOW_START = "2024-10-01 00:00:00"
WINDOW_END = "2026-10-01 00:00:00"
TIME_COLUMNS = {"events": "event_ts", "order_lines": "order_ts"}


def show(df, rows=1000):
    """Print every row (up to rows) without cutting long values."""
    df.show(rows, truncate=False)


def ts(text):
    """A timestamp literal, read in the session time zone (UTC)."""
    return F.lit(text).cast("timestamp")


def latest_run_rows(reconciliation, sources):
    """Reconciliation rows of the latest run (by checked_at) for each of the given sources."""
    rows = reconciliation.filter(F.col("source").isin(*sources))
    latest = rows.groupBy("source").agg(
        F.max_by("run_id", "checked_at").alias("run_id")
    )
    return rows.join(latest, ["source", "run_id"])


def check_events(spark, args, log):
    """Curated events: rows per era, event types, leftover duplicates, anonymous as 0, commit history."""
    table = common.table_name("events", args.dataset)
    events = spark.table(table)
    # Rows per source era: together they must equal the curated total.
    log.info("rows per source era (should add up to the curated total)")
    show(events.groupBy("source_era").count().orderBy("source_era"))
    # Event types: only the five new-platform names may remain.
    log.info("event types (only view, search, add_to_cart, wishlist, purchase)")
    show(events.groupBy("event_type").count().orderBy("event_type"))
    # Duplicates and anonymous customers: both must be zero.
    total = events.count()
    distinct_ids = events.select("event_id").distinct().count()
    zero_customers = events.filter(F.col("customer_id") == 0).count()
    log.info(
        "total rows %d, distinct event_ids %d, leftover duplicates %d (should be 0)",
        total,
        distinct_ids,
        total - distinct_ids,
    )
    log.info("customers stored as 0: %d (should be 0)", zero_customers)
    # Commit history: one snapshot per write, from the table's own metadata.
    log.info("commit history of %s", table)
    show(
        spark.table(f"{table}.snapshots")
        .select("snapshot_id", "operation", "committed_at")
        .orderBy("committed_at")
    )


def check_run(spark, args, log):
    """Latest run log rows, the latest reconciliation of every source, and rejects by reason."""
    run_log = spark.table(common.table_name("run_log", args.dataset))
    reconciliation = spark.table(common.table_name("reconciliation", args.dataset))
    rejects = spark.table(common.table_name("rejects", args.dataset))
    # Latest run log rows: a run with only 'started' did not finish.
    log.info("latest 10 run log rows")
    show(
        run_log.select(
            "run_id", "job", "month", "status", "logged_at", "rows_written", "message"
        )
        .orderBy(F.col("logged_at").desc())
        .limit(10)
    )
    # Latest reconciliation of each source, every month it covers, with its balanced flag.
    log.info("latest reconciliation per source (every row must be balanced)")
    sources = [
        r["source"] for r in reconciliation.select("source").distinct().collect()
    ]
    latest = latest_run_rows(reconciliation, sources)
    show(
        latest.select(
            "source",
            "month",
            "raw_rows",
            "rejected_rows",
            "duplicate_rows",
            "curated_rows",
            "balanced",
            "run_id",
        ).orderBy("source", "month")
    )
    log.info(
        "unbalanced rows in the latest reconciliations: %d (should be 0)",
        latest.filter(~F.col("balanced")).count(),
    )
    # Rejected rows by source and reason (empty when there are none).
    log.info("rejected rows by source and reason")
    show(rejects.groupBy("source", "reason").count().orderBy("source", "reason"))


def check_status(spark, args, log):
    """One row per run, newest first: ending is null when the run never finished."""
    run_log = spark.table(common.table_name("run_log", args.dataset))
    ended = F.col("status").isin("succeeded", "failed")
    log.info("runs, newest first (ending null = killed, or still running)")
    show(
        run_log.groupBy("run_id", "job", "dataset", "month")
        .agg(
            F.min(F.when(F.col("status") == "started", F.col("logged_at"))).alias(
                "started_at"
            ),
            F.max(F.when(ended, F.col("status"))).alias("ending"),
            F.max(F.when(ended, F.col("logged_at"))).alias("ended_at"),
            F.max("rows_written").alias("rows_written"),
            F.max("message").alias("message"),
        )
        .select(
            "run_id",
            "job",
            "dataset",
            F.coalesce("month", F.lit("all")).alias("month"),
            "started_at",
            "ending",
            "ended_at",
            "rows_written",
            "message",
        )
        .orderBy(F.col("started_at").desc())
        .limit(20)
    )


def check_orders(spark, args, log):
    """Curated order lines: H2 correction, customer_id equivalence, cross-checks, reconciliation."""
    table = common.table_name("order_lines", args.dataset)
    lines = spark.table(table)
    events = spark.table(common.table_name("events", args.dataset))
    purchases = events.filter(
        (F.col("event_type") == "purchase") & F.col("order_id").isNotNull()
    )

    # 1. Lines and orders by H2 timestamp check and channel ('corrected' should be app only).
    log.info("lines and orders by ts_check and channel")
    show(
        lines.groupBy("ts_check", "channel")
        .agg(
            F.count(F.lit(1)).alias("lines"),
            F.countDistinct("order_id").alias("orders"),
        )
        .orderBy("ts_check", "channel")
    )

    # 2. Corrected orders by month of the corrected order_ts (expected 2025-03 to 2026-04 only).
    log.info("corrected orders by month, with the size of the shift")
    shift = F.col("order_ts_original") - F.col("order_ts")
    show(
        lines.filter(F.col("ts_corrected"))
        .groupBy(F.date_format("order_ts", "yyyy-MM").alias("month"))
        .agg(
            F.countDistinct("order_id").alias("corrected_orders"),
            F.min(shift).alias("min_shift"),
            F.max(shift).alias("max_shift"),
        )
        .orderBy("month")
    )

    # 3. Total distinct corrected orders (dev 14,524; history 724,621).
    corrected = (
        lines.filter(F.col("ts_corrected")).select("order_id").distinct().count()
    )
    log.info(
        "distinct corrected orders: %d (expected %d)",
        corrected,
        common.H2_EXPECTED_CORRECTED_ORDERS[args.dataset],
    )

    # 4. customer_id equivalence: each order against its purchase events' customer_id,
    #    formatted as 'C' + 7 digits, by export era.
    log.info("customer_id equivalence by export era")
    order_customer = lines.groupBy("order_id", "source_era").agg(
        F.min("customer_id").alias("order_customer"),
        F.countDistinct("customer_id").alias("order_ids"),
    )
    event_customer = purchases.groupBy("order_id").agg(
        F.min("customer_id").alias("event_customer"),
        F.countDistinct("customer_id").alias("event_ids"),
        F.lit(True).alias("has_event"),
    )
    result = (
        F.when(F.col("has_event").isNull(), F.lit("no_purchase_event"))
        .when(F.col("event_customer").isNull(), F.lit("event_customer_null"))
        .when(
            (F.col("order_ids") > 1) | (F.col("event_ids") > 1),
            F.lit("several_customer_ids"),
        )
        .when(
            F.col("order_customer")
            == F.format_string("C%07d", F.col("event_customer")),
            F.lit("match"),
        )
        .otherwise(F.lit("mismatch"))
    )
    show(
        order_customer.join(event_customer, "order_id", "left")
        .groupBy("source_era", result.alias("result"))
        .agg(F.count(F.lit(1)).alias("orders"))
        .orderBy("source_era", "result")
    )

    # 5. Up to 10 examples of mismatching orders (empty when all match).
    log.info("examples of mismatching orders (empty when all match)")
    show(
        lines.join(event_customer.select("order_id", "event_customer"), "order_id")
        .filter(
            F.col("customer_id") != F.format_string("C%07d", F.col("event_customer"))
        )
        .select("order_id", "source_era", "customer_id", "event_customer")
        .distinct()
        .orderBy("order_id")
        .limit(10)
    )

    # 6. Cross-check: curated order lines equal purchase events in the curated events table.
    log.info(
        "curated order lines %d, purchase events %d (should be equal)",
        lines.count(),
        events.filter(F.col("event_type") == "purchase").count(),
    )

    # 7. Reconciliation of the latest full order_lines run, per month.
    log.info("reconciliation of the latest full order_lines run")
    full_runs = (
        spark.table(common.table_name("run_log", args.dataset))
        .filter((F.col("status") == "succeeded") & F.col("month").isNull())
        .select("run_id")
    )
    reconciliation = (
        spark.table(common.table_name("reconciliation", args.dataset))
        .filter(F.col("source") == "order_lines")
        .join(full_runs, "run_id")
    )
    latest = reconciliation.agg(F.max_by("run_id", "checked_at").alias("run_id"))
    show(
        reconciliation.join(latest, "run_id")
        .select(
            "month",
            "raw_rows",
            "rejected_rows",
            F.col("duplicate_rows").alias("superseded_rows"),
            "curated_rows",
            "balanced",
        )
        .orderBy("month")
    )

    # 8. Rejected order lines by reason and month (empty when there are none).
    log.info("rejected order lines by reason and month")
    show(
        spark.table(common.table_name("rejects", args.dataset))
        .filter(F.col("source") == "order_lines")
        .groupBy("reason", "month")
        .agg(F.count(F.lit(1)).alias("lines"))
        .orderBy("reason", "month")
    )

    # 9. Commit history of the order_lines table.
    log.info("commit history of %s", table)
    show(
        spark.table(f"{table}.snapshots")
        .select("snapshot_id", "operation", "committed_at")
        .orderBy("committed_at")
    )


def check_reference(spark, args, log):
    """Products and promotions: counts, parsed times against the text, Black Fridays, reconciliation."""
    products = spark.table(common.table_name("products", args.dataset))
    promotions = spark.table(common.table_name("promotions", args.dataset))

    # 1. Products: rows and distinct product_id (both 1,200).
    log.info(
        "products %d, distinct product_ids %d (both 1,200)",
        products.count(),
        products.select("product_id").distinct().count(),
    )

    # 2. Promotions by kind (72 flash sales + 2 Black Fridays = 74).
    log.info("promotions by kind")
    kind = (
        F.when(F.col("promo_code").startswith("BLACKFRI"), F.lit("black_friday"))
        .when(F.col("promo_name").startswith("Flash sale:"), F.lit("flash_sale"))
        .otherwise(F.lit("other"))
    )
    show(
        promotions.groupBy(kind.alias("kind"))
        .agg(
            F.count(F.lit(1)).alias("promotions"),
            F.countDistinct("promo_code").alias("distinct_codes"),
        )
        .orderBy("kind")
    )

    # 3. Parsed times reproduce the original local text exactly (mismatches should be 0).
    log.info("parsed times against the original text, and promotion lengths")
    mismatch = (
        F.date_format("starts_at", "yyyy-MM-dd HH:mm") != F.col("starts_at_local")
    ) | (F.date_format("ends_at", "yyyy-MM-dd HH:mm") != F.col("ends_at_local"))
    hours = (F.unix_seconds("ends_at") - F.unix_seconds("starts_at")) / 3600
    show(
        promotions.agg(
            F.count(F.lit(1)).alias("promotions"),
            F.sum(F.when(mismatch, 1).otherwise(0)).alias("text_mismatches"),
            F.min(hours).alias("min_hours"),
            F.max(hours).alias("max_hours"),
        )
    )

    # 4. The two Black Fridays as stored.
    log.info("Black Fridays")
    show(
        promotions.filter(F.col("promo_code").startswith("BLACKFRI"))
        .select(
            "promo_code",
            "promo_name",
            "category",
            "discount_pct",
            "starts_at",
            "ends_at",
        )
        .orderBy("starts_at")
    )

    # 5. Promotions whose hero product is not in the products table (should be 0).
    missing = (
        promotions.filter(F.col("hero_product_id").isNotNull())
        .join(
            products,
            promotions["hero_product_id"] == products["product_id"],
            "left_anti",
        )
        .count()
    )
    log.info(
        "promotions whose hero product is not in products: %d (should be 0)", missing
    )

    # 6. Latest reconciliation rows for the reference sources.
    log.info("latest reconciliation of products and promotions")
    show(
        latest_run_rows(
            spark.table(common.table_name("reconciliation", args.dataset)),
            ["products", "promotions"],
        )
        .select(
            "source",
            "month",
            "raw_rows",
            "rejected_rows",
            "curated_rows",
            "balanced",
            "checked_at",
        )
        .orderBy("source")
    )

    # 7. Rejected reference rows (empty when there are none).
    log.info("rejected reference rows by source and reason")
    show(
        spark.table(common.table_name("rejects", args.dataset))
        .filter(F.col("source").isin("products", "promotions"))
        .groupBy("source", "reason")
        .count()
        .orderBy("source", "reason")
    )


def check_edge(spark, args, log):
    """Events outside the nominal history window, and whether their sessions cross midnight."""
    events = spark.table(common.table_name("events", args.dataset))
    edge = (F.col("event_ts") < ts(WINDOW_START)) | (
        F.col("event_ts") >= ts(WINDOW_END)
    )

    # 1. The edge events: when, which era, which type, which arrival folder.
    log.info("events before %s or from %s", WINDOW_START, WINDOW_END)
    folder = F.regexp_extract(
        "source_file", r"(ingest_date=[^/]+|year=[^/]+/month=[^/]+)", 1
    )
    show(
        events.filter(edge)
        .groupBy(
            F.date_format("event_ts", "yyyy-MM-dd").alias("event_day"),
            "source_era",
            "event_type",
            folder.alias("folder"),
        )
        .agg(
            F.count(F.lit(1)).alias("events"),
            F.min("event_ts").alias("first_ts"),
            F.max("event_ts").alias("last_ts"),
        )
        .orderBy("event_day", "event_type")
    )

    # 2. The sessions those events belong to: where each session starts and ends.
    log.info("sessions with edge events")
    edge_sessions = events.filter(edge).select("session_id").distinct()
    sessions = (
        events.join(edge_sessions, "session_id")
        .groupBy("session_id")
        .agg(
            F.min("event_ts").alias("session_start"),
            F.max("event_ts").alias("session_end"),
            F.count(F.lit(1)).alias("session_events"),
            F.sum(F.when(edge, 1).otherwise(0)).alias("edge_events"),
        )
    )
    show(sessions.orderBy("session_start"))

    # 3. Summary: how many edge sessions start inside the window.
    inside = (F.col("session_start") >= ts(WINDOW_START)) & (
        F.col("session_start") < ts(WINDOW_END)
    )
    summary = sessions.agg(
        F.count(F.lit(1)).alias("n"),
        F.sum(F.when(inside, 1).otherwise(0)).alias("inside"),
    ).first()
    log.info(
        "edge sessions %d, starting inside the window %d",
        summary["n"],
        summary["inside"] or 0,
    )


def check_history(spark, args, log):
    """A table's commits, which snapshots have been current, and the rows readers see now."""
    table = common.table_name(args.table, args.dataset)
    # Every commit: when, what kind, and how many rows it added and removed.
    log.info("snapshots of %s", table)
    summary = F.col("summary")
    show(
        spark.table(f"{table}.snapshots")
        .select(
            "snapshot_id",
            "parent_id",
            "operation",
            "committed_at",
            summary["added-records"].alias("added"),
            summary["deleted-records"].alias("deleted"),
            summary["total-records"].alias("total_after"),
        )
        .orderBy("committed_at")
    )
    # Which snapshots have been current (a rollback shows is_current_ancestor false for undone ones).
    log.info("history of %s", table)
    show(
        spark.table(f"{table}.history")
        .select("made_current_at", "snapshot_id", "parent_id", "is_current_ancestor")
        .orderBy("made_current_at")
    )
    log.info("rows now: %d", spark.table(table).count())


def check_compare(spark, args, log):
    """A month re-run equals the earlier snapshot: rows and fingerprint inside and outside the month."""
    table = common.table_name(args.table, args.dataset)
    time_col = F.col(TIME_COLUMNS[args.table])
    after = spark.table(table)
    # Time travel: Iceberg 1.11 dropped the "snapshot-id" read option in favour of versionAsOf.
    before = spark.read.option("versionAsOf", str(args.before)).table(table)
    columns = [c for c in after.columns if c != "ingested_at"]
    start = ts(f"{args.month}-01 00:00:00")
    end = F.add_months(start, 1).cast("timestamp")
    window = F.when((time_col >= start) & (time_col < end), F.lit("month")).otherwise(
        F.lit("outside")
    )

    # Rows and fingerprint (sum of a hash of every column except ingested_at) per window and version.
    def summarise(df, version):
        return (
            df.groupBy(window.alias("window"))
            .agg(
                F.count(F.lit(1)).alias("rows"),
                F.sum(F.hash(*columns)).alias("fingerprint"),
            )
            .withColumn("version", F.lit(version))
        )

    result = summarise(before, "before").unionByName(summarise(after, "after"))
    log.info(
        "%s: snapshot %d (before) against the current table (after), month %s",
        table,
        args.before,
        args.month,
    )
    rows = result.orderBy("window", F.col("version").desc()).collect()
    show(spark.createDataFrame(rows, result.schema))

    # The check fails if either window differs between before and after.
    found = {(r["window"], r["version"]): (r["rows"], r["fingerprint"]) for r in rows}
    differ = [
        w
        for w in ("month", "outside")
        if found.get((w, "before"), (0, None)) != found.get((w, "after"), (0, None))
    ]
    if differ:
        log.error("before and after differ in: %s", ", ".join(differ))
        return 1
    log.info("before and after are identical in the month and outside it")
    return 0


def check_promo_compare(spark, args, log):
    """promo_performance now equals an earlier snapshot of it in every figure column."""
    table = common.table_name("promo_performance", args.dataset)
    after = spark.table(table)
    before = spark.read.option("versionAsOf", str(args.before)).table(table)
    ignored = ["computed_at", "events_snapshot_id", "orders_snapshot_id"]
    columns = [c for c in after.columns if c not in ignored]

    # The inputs each version was built from (must be the same for a like-for-like comparison)
    for version, df in (("before", before), ("after", after)):
        inputs = (
            df.select("events_snapshot_id", "orders_snapshot_id").distinct().collect()
        )
        log.info(
            "%s: %d rows, built from events/order_lines snapshots %s",
            version,
            df.count(),
            [(r["events_snapshot_id"], r["orders_snapshot_id"]) for r in inputs],
        )

    # Rows in one version and not the other (duplicates counted), on every compared column
    only_before = before.select(*columns).exceptAll(after.select(*columns))
    only_after = after.select(*columns).exceptAll(before.select(*columns))
    n_before, n_after = only_before.count(), only_after.count()
    log.info(
        "%s: snapshot %d (before) against the current table (after); %d columns compared, "
        "ignoring %s",
        table,
        args.before,
        len(columns),
        ", ".join(ignored),
    )
    log.info("rows only before: %d; rows only after: %d", n_before, n_after)
    if n_before or n_after:
        show(
            only_before.withColumn("version", F.lit("before"))
            .unionByName(only_after.withColumn("version", F.lit("after")))
            .orderBy("promo_code")
        )
        log.error("before and after differ")
        return 1
    log.info("before and after are identical in every compared column")
    return 0


def check_files(spark, args, log):
    """Data file layout around a month: files per spec id and partition, and rows per month."""
    table = common.table_name(args.table, args.dataset)
    time_name = TIME_COLUMNS[args.table]
    start = ts(f"{args.month}-01 00:00:00")
    end = F.add_months(start, 1).cast("timestamp")
    files = spark.table(f"{table}.files").filter(F.col("content") == 0)
    log.info("%s: current snapshot %s", table, common.current_snapshot(spark, table))

    # 1. The whole table: data files and bytes per partition spec id.
    log.info("data files per spec_id (whole table)")
    show(
        files.groupBy("spec_id")
        .agg(
            F.count(F.lit(1)).alias("files"),
            F.sum("record_count").alias("rows"),
            F.sum("file_size_in_bytes").alias("bytes"),
        )
        .orderBy("spec_id")
    )

    # 2. Files holding rows of the month (by their min/max time), per spec id and partition value.
    bounds = F.col("readable_metrics")[time_name]
    log.info("data files with rows in %s, per spec_id and partition", args.month)
    show(
        files.filter((bounds["lower_bound"] < end) & (bounds["upper_bound"] >= start))
        .groupBy("spec_id", F.to_json("partition").alias("partition"))
        .agg(
            F.count(F.lit(1)).alias("files"),
            F.sum("record_count").alias("rows"),
            F.sum("file_size_in_bytes").alias("bytes"),
        )
        .orderBy("spec_id", "partition")
    )

    # 3. Rows in the month before, the month and the month after (equal before and after a re-run).
    first = F.add_months(start, -1).cast("timestamp")
    last = F.add_months(start, 2).cast("timestamp")
    in_range = spark.table(table).filter(
        (F.col(time_name) >= first) & (F.col(time_name) < last)
    )
    log.info("rows per month, %s and the months either side", args.month)
    per_month = in_range.groupBy(
        F.date_format(time_name, "yyyy-MM").alias("month")
    ).count()
    show(per_month.orderBy("month"))
    log.info("rows in the three months: %d", in_range.count())


CHECKS = {
    "events": check_events,
    "run": check_run,
    "status": check_status,
    "orders": check_orders,
    "reference": check_reference,
    "edge": check_edge,
    "history": check_history,
    "compare": check_compare,
    "files": check_files,
    "promo_compare": check_promo_compare,
}


def parse_args(argv=None):
    """The job's arguments (argv None: the command line)."""
    parser = common.base_parser("Checks on the curated tables")
    parser.add_argument("--check", choices=sorted(CHECKS), required=True)
    parser.add_argument(
        "--table",
        choices=sorted(common.TABLES),
        help="table key for history, compare and files",
    )
    parser.add_argument(
        "--before",
        type=int,
        help="snapshot id to compare against (compare, promo_compare)",
    )
    args = parser.parse_args(argv)
    if args.check == "history" and not args.table:
        parser.error("--check history needs --table")
    if args.check == "compare" and (
        args.table not in TIME_COLUMNS or not args.before or not args.month
    ):
        parser.error(
            "--check compare needs --table events|order_lines, --before and --month"
        )
    if args.check == "promo_compare" and not args.before:
        parser.error("--check promo_compare needs --before")
    if args.check == "files" and (args.table not in TIME_COLUMNS or not args.month):
        parser.error("--check files needs --table events|order_lines and --month")
    return args


def run(spark, args):
    """Run the one check asked for on an existing Spark session; its exit code."""
    log = common.get_logger(JOB)

    # Run the one check asked for
    log.info("check %s on %s", args.check, args.dataset)
    return CHECKS[args.check](spark, args, log) or 0


def main():
    """Run the job on its own: arguments, Spark session, run, stop Spark."""
    args = parse_args()
    spark = common.get_spark(f"{JOB}_{args.check}")
    try:
        return run(spark, args)
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
