"""Build promo_performance: one row per promotion with its window figures,
its ordinary-day baseline and the lift between them.

Baseline rule (ADR in decisions/): same weekday and clock hours as the
promotion; the 4 most recent clean days within the previous 8 weeks; if fewer
than 2 clean days exist before, the clean days in the 4 weeks after instead.
A clean day is inside the data, not a known gap day, and has no promotion.
Revenue counts delivered and pending lines; cancelled and returned are left out.
Retail revenue is the same, without bulk reseller lines (quantity 20 or more).

Full build (no --month): every promotion is computed and the table is replaced in one commit.

Month build (--month YYYY-MM, after a month run of the ingest jobs): windows depend only on the
promotion calendar, so all windows are built as in a full build, and the affected promotions are
those with any window day (own or baseline) inside the month. Only they are computed, reading
events and order_lines with one range predicate (from the earliest to the day after the latest
window day of the affected promotions), and only their rows are replaced, in one commit (a MERGE
on promo_code: Iceberg cannot overwrite some rows of a data file by a row filter). Replaced rows
get the current events and order_lines snapshot ids and computed_at; untouched rows keep theirs,
because a month run changes no event or order line outside the month. The whole table is checked
after the write. If promo_performance does not exist yet, a month build falls back to the full
build. A full build remains the authority.

Run inside the spark container:
    spark-submit --py-files common.py build_promo_performance.py --dataset dev [--month YYYY-MM]
"""

import sys
import time
import uuid
from datetime import date, timedelta

from pyspark.sql import Window
from pyspark.sql import functions as F

import common

JOB = "build_promo_performance"

# Baseline and revenue rules (agreed 16 Dec)
BEFORE_WEEKS = 8
AFTER_WEEKS = 4
BASELINE_DAYS = 4
MIN_BEFORE_DAYS = 2
REVENUE_STATUSES = ["delivered", "pending"]
BULK_MIN_QUANTITY = 20  # Phase 1 decoy: resellers order 20-200 units per line

# Data range and gap days, from Phase 1 evidence (gaps_*.csv)
DATA_FIRST_DAY = "2024-10-01"
DATA_LAST_DAY = "2026-09-30"
DATA_GAP_DAYS = ["2025-07-12", "2025-07-13"]

KEYS = ["promo_code", "kind", "w_start"]
LIFT_MEASURES = [
    "views",
    "cart_adds",
    "purchases",
    "orders",
    "revenue_net",
    "revenue_retail",
]
ALL_MEASURES = LIFT_MEASURES + ["revenue_pending"]


def is_money(measure):
    return measure.startswith("revenue")


def build_windows(promos):
    """One row per window: each promotion's own window plus its baseline days."""
    # Every day touched by any promotion (Black Friday ends at midnight, so step back one second)
    promo_days = promos.select(
        F.explode(
            F.sequence(
                F.to_date("starts_at"),
                F.to_date(F.col("ends_at") - F.expr("INTERVAL 1 SECOND")),
            )
        ).alias("w_day")
    ).distinct()

    # Candidate baseline windows: the promotion's own hours moved by whole weeks
    offsets = list(range(-BEFORE_WEEKS, 0)) + list(range(1, AFTER_WEEKS + 1))
    candidates = (
        promos.select(
            "promo_code",
            "category",
            "starts_at",
            "ends_at",
            F.explode(F.array(*[F.lit(o) for o in offsets])).alias("week_offset"),
        )
        .withColumn("w_start", F.expr("timestampadd(DAY, week_offset * 7, starts_at)"))
        .withColumn("w_end", F.expr("timestampadd(DAY, week_offset * 7, ends_at)"))
        .withColumn("w_day", F.to_date("w_start"))
        .withColumn(
            "direction", F.when(F.col("week_offset") < 0, "before").otherwise("after")
        )
    )

    # Keep clean days only: inside the data, not a gap day, no promotion that day
    clean = (
        candidates.filter(
            F.col("w_day").between(
                F.to_date(F.lit(DATA_FIRST_DAY)), F.to_date(F.lit(DATA_LAST_DAY))
            )
        )
        .filter(~F.col("w_day").cast("string").isin(DATA_GAP_DAYS))
        .join(promo_days, "w_day", "left_anti")
    )

    # Nearest 4 clean days each way; use "after" only when fewer than 2 exist before
    nearest = Window.partitionBy("promo_code", "direction").orderBy(
        F.abs("week_offset")
    )
    ranked = clean.withColumn("rank", F.row_number().over(nearest)).filter(
        F.col("rank") <= BASELINE_DAYS
    )
    n_before = (
        ranked.filter(F.col("direction") == "before")
        .groupBy("promo_code")
        .agg(F.count("*").alias("n_before"))
    )
    baseline = (
        ranked.join(n_before, "promo_code", "left")
        .fillna(0, subset=["n_before"])
        .filter(
            F.when(
                F.col("n_before") >= MIN_BEFORE_DAYS, F.col("direction") == "before"
            ).otherwise(F.col("direction") == "after")
        )
        .select(
            "promo_code",
            "category",
            "w_start",
            "w_end",
            "w_day",
            "direction",
            F.lit("baseline").alias("kind"),
        )
    )

    # The promotion's own window, in the same shape
    own = promos.select(
        "promo_code",
        "category",
        F.col("starts_at").alias("w_start"),
        F.col("ends_at").alias("w_end"),
        F.to_date("starts_at").alias("w_day"),
        F.lit(None).cast("string").alias("direction"),
        F.lit("promo").alias("kind"),
    )

    return own.unionByName(baseline).withColumnRenamed("category", "w_category")


def match_to_windows(rows, ts_col, windows):
    """Keep rows that fall inside a window: same day, inside the hours, matching category."""
    w = F.broadcast(windows.select(*KEYS, "w_end", "w_day", "w_category"))
    return rows.join(
        w,
        (rows["row_day"] == w["w_day"])
        & (rows[ts_col] >= w["w_start"])
        & (rows[ts_col] < w["w_end"])
        & ((w["w_category"] == "ALL") | (w["w_category"] == rows["category"])),
    )


def count_events(events, products, windows):
    """Views, cart adds and purchases per window."""
    ev = (
        events.select("event_ts", "event_type", "product_id")
        .join(
            F.broadcast(products.select("product_id", "category")), "product_id", "left"
        )
        .withColumn("row_day", F.to_date("event_ts"))
    )
    return (
        match_to_windows(ev, "event_ts", windows)
        .groupBy(*KEYS)
        .agg(
            F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("views"),
            F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).alias(
                "cart_adds"
            ),
            F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias(
                "purchases"
            ),
        )
    )


def count_orders(order_lines, products, windows):
    """Orders and revenue net of discount per window; only revenue statuses count."""
    lines = (
        order_lines.filter(F.col("status").isin(REVENUE_STATUSES))
        .select(
            "order_id",
            "product_id",
            "quantity",
            "unit_price_ghs",
            "discount_ghs",
            "status",
            "order_ts",
        )
        .join(
            F.broadcast(products.select("product_id", "category")), "product_id", "left"
        )
        .withColumn("row_day", F.to_date("order_ts"))
        .withColumn(
            "net_ghs",
            F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs"),
        )
    )
    return (
        match_to_windows(lines, "order_ts", windows)
        .groupBy(*KEYS)
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.sum("net_ghs").alias("revenue_net"),
            F.sum(
                F.when(
                    F.col("quantity") < BULK_MIN_QUANTITY, F.col("net_ghs")
                ).otherwise(F.lit(0))
            ).alias("revenue_retail"),
            F.sum(
                F.when(F.col("status") == "pending", F.col("net_ghs")).otherwise(
                    F.lit(0)
                )
            ).alias("revenue_pending"),
        )
    )


def combine(promos, windows, event_counts, order_counts):
    """One row per promotion: own figures, baseline averages, lift as difference and ratio."""
    # Every window gets figures, zero where nothing happened
    per_window = (
        windows.select(*KEYS, "w_day", "direction")
        .join(event_counts, KEYS, "left")
        .join(order_counts, KEYS, "left")
        .fillna(0, subset=ALL_MEASURES)
    )

    # The promotion's own figures, and the average over its baseline days
    own = per_window.filter(F.col("kind") == "promo").select(
        "promo_code",
        *[
            (F.col(m).cast("decimal(12,2)") if is_money(m) else F.col(m)).alias(
                f"promo_{m}"
            )
            for m in ALL_MEASURES
        ],
    )
    base = (
        per_window.filter(F.col("kind") == "baseline")
        .groupBy("promo_code")
        .agg(
            F.first("direction").alias("baseline_direction"),
            F.count("*").alias("baseline_days"),
            F.array_sort(F.collect_list("w_day")).alias("baseline_dates"),
            *[
                (
                    F.avg(m).cast("decimal(12,2)")
                    if is_money(m)
                    else F.round(F.avg(m), 2)
                ).alias(f"baseline_{m}")
                for m in ALL_MEASURES
            ],
        )
    )

    out = (
        promos.select(
            "promo_code",
            "promo_name",
            "category",
            "discount_pct",
            "starts_at",
            "ends_at",
        )
        .join(own, "promo_code", "left")
        .join(base, "promo_code", "left")
    )

    # Lift as a difference and as a ratio (no ratio when the baseline is zero)
    for m in LIFT_MEASURES:
        diff = F.col(f"promo_{m}") - F.col(f"baseline_{m}")
        out = out.withColumn(
            f"lift_{m}", diff.cast("decimal(12,2)") if is_money(m) else F.round(diff, 2)
        ).withColumn(
            f"lift_ratio_{m}",
            F.when(
                F.col(f"baseline_{m}") > 0,
                (F.col(f"promo_{m}") / F.col(f"baseline_{m}")).cast("decimal(10,4)"),
            ),
        )
    return out


def check(out, windows, n_promos, log):
    """Stop before writing if any rule is broken (n_promos: the rows expected in out)."""
    problems = []
    rows = out.count()
    if rows != n_promos:
        problems.append(f"{rows} rows for {n_promos} promotions")
    few = [
        r.promo_code
        for r in out.filter(
            F.coalesce("baseline_days", F.lit(0)) < MIN_BEFORE_DAYS
        ).collect()
    ]
    if few:
        problems.append(f"fewer than {MIN_BEFORE_DAYS} baseline days: {few}")
    no_views = [r.promo_code for r in out.filter(F.col("promo_views") == 0).collect()]
    if no_views:
        problems.append(f"zero views inside the window: {no_views}")
    crossing = windows.filter(
        F.to_date(F.col("w_end") - F.expr("INTERVAL 1 SECOND")) != F.col("w_day")
    ).count()
    if crossing:
        problems.append(f"{crossing} windows cross midnight")
    for p in problems:
        log.error(p)
    return not problems


def check_table(table, n_promos, log):
    """After a month build's write, the whole table: one row per promotion, every promotion with
    enough baseline days and with views inside its window."""
    problems = []
    rows = table.count()
    if rows != n_promos:
        problems.append(f"table has {rows} rows for {n_promos} promotions")
    few = [
        r.promo_code
        for r in table.filter(
            F.coalesce("baseline_days", F.lit(0)) < MIN_BEFORE_DAYS
        ).collect()
    ]
    if few:
        problems.append(f"table: fewer than {MIN_BEFORE_DAYS} baseline days: {few}")
    no_views = [r.promo_code for r in table.filter(F.col("promo_views") == 0).collect()]
    if no_views:
        problems.append(f"table: zero views inside the window: {no_views}")
    for p in problems:
        log.error(p)
    return not problems


def affected_promotions(windows, month):
    """Promotions with any window day (own or baseline) in the month, and the first and last
    window day of those promotions (None if no promotion is affected)."""
    start = date.fromisoformat(f"{month}-01")
    end = (start + timedelta(days=31)).replace(day=1)
    codes = sorted(
        r["promo_code"]
        for r in windows.filter(
            (F.col("w_day") >= F.lit(start)) & (F.col("w_day") < F.lit(end))
        )
        .select("promo_code")
        .distinct()
        .collect()
    )
    if not codes:
        return [], None
    span = (
        windows.filter(F.col("promo_code").isin(codes))
        .agg(F.min("w_day").alias("first"), F.max("w_day").alias("last"))
        .first()
    )
    return codes, (span["first"], span["last"])


def compute_promo_performance(
    spark, dataset, orders_snapshot=None, promo_codes=None, day_range=None
):
    """Work out one row per promotion from the curated tables of a dataset.

    Reads promotions, products, events and order_lines, builds each promotion's
    window and baseline days, counts events and orders into them and combines the
    figures with their lift. order_lines is read as it is now, or, when
    orders_snapshot is given, as it was at that Iceberg snapshot (time travel).
    With promo_codes, only those promotions are computed (windows are still built
    from every promotion, so their baseline days are the same as in a full build);
    day_range (first, last window day of those promotions) then limits the events
    and order_lines read to [first 00:00, day after last 00:00), one range predicate.
    Returns the figures without checks, snapshot ids or computed_at.
    """
    # Read the curated inputs; order_lines optionally as of an earlier snapshot
    promos = spark.table(common.table_name("promotions", dataset))
    products = spark.table(common.table_name("products", dataset))
    events = spark.table(common.table_name("events", dataset))
    orders_table = common.table_name("order_lines", dataset)
    if orders_snapshot is None:
        order_lines = spark.table(orders_table)
    else:
        order_lines = spark.read.option("versionAsOf", str(orders_snapshot)).table(
            orders_table
        )

    # Build the windows from every promotion
    windows = build_windows(promos).cache()

    # Month build: keep the affected promotions, and read only the days their windows span
    if promo_codes is not None:
        promos = promos.filter(F.col("promo_code").isin(promo_codes))
        windows = windows.filter(F.col("promo_code").isin(promo_codes))
        start = F.lit(f"{day_range[0].isoformat()} 00:00:00").cast("timestamp")
        end = F.lit(f"{(day_range[1] + timedelta(days=1)).isoformat()} 00:00:00").cast(
            "timestamp"
        )
        events = events.filter((F.col("event_ts") >= start) & (F.col("event_ts") < end))
        order_lines = order_lines.filter(
            (F.col("order_ts") >= start) & (F.col("order_ts") < end)
        )

    # Count events and orders into the windows
    return combine(
        promos,
        windows,
        count_events(events, products, windows),
        count_orders(order_lines, products, windows),
    )


def parse_args(argv=None):
    """The job's arguments (argv None: the command line)."""
    parser = common.base_parser(
        "Build promo_performance from the curated tables (or one month)"
    )
    return parser.parse_args(argv)


def merge_rows(spark, out, table):
    """Replace the rows of the promotions in out (and add any that are missing), in one commit."""
    # Freeze the few new rows (one per affected promotion) and make them visible to SQL under a
    # temporary name; a view over the computing plan itself fails in MERGE planning on Spark 4.1
    rows = spark.createDataFrame(out.collect(), out.schema)
    rows.createOrReplaceTempView("promo_rows_to_replace")

    # One MERGE on promo_code: every column of a matched row is replaced; other rows are untouched
    spark.sql(f"""
        MERGE INTO {table} t
        USING promo_rows_to_replace s
        ON t.promo_code = s.promo_code
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def run(spark, args):
    """Build the table on an existing Spark session; 0 on success, exits 1 on a failed check."""
    log = common.get_logger(JOB)
    tables = {
        key: common.table_name(key, args.dataset)
        for key in ["promotions", "events", "order_lines", "promo_performance"]
    }
    t0 = time.time()

    # Record the start of the run in the shared run log
    run_id = uuid.uuid4().hex
    common.ensure_shared_tables(spark, args.dataset)
    common.log_run(spark, args.dataset, run_id, JOB, args.month, "started")
    log.info(f"run {run_id} started (month: {args.month or 'all'})")

    def fail(message):
        """Log the problem, record a failed run, and stop."""
        log.error(message)
        common.log_run(
            spark, args.dataset, run_id, JOB, args.month, "failed", message=message
        )
        sys.exit(1)

    try:
        # Record which snapshots the figures come from
        promos = spark.table(tables["promotions"])
        events_snap = common.current_snapshot(spark, tables["events"])
        orders_snap = common.current_snapshot(spark, tables["order_lines"])
        n_promos = promos.count()
        log.info(
            f"{n_promos} promotions; events snapshot {events_snap}; "
            f"order_lines snapshot {orders_snap}"
        )

        # The same windows the computation uses, for the log line and the checks
        windows = build_windows(promos).cache()
        log.info(
            f"{windows.count()} windows "
            f"({windows.filter(F.col('kind') == 'baseline').count()} baseline)"
        )

        # A month build needs an existing table to replace rows in; otherwise build it whole
        month = args.month
        if month and not spark.catalog.tableExists(tables["promo_performance"]):
            log.info(
                f"{tables['promo_performance']} does not exist; falling back to the full build"
            )
            month = None

        # Month build: only the promotions with a window day in the month
        codes, day_range = None, None
        if month:
            codes, day_range = affected_promotions(windows, month)
            if not codes:
                log.info(
                    f"no promotion has a window day in {month}; nothing to replace"
                )
                common.log_run(
                    spark, args.dataset, run_id, JOB, args.month, "succeeded", 0
                )
                log.info(f"run {run_id} succeeded")
                return 0
            log.info(
                f"{len(codes)} promotion(s) with a window day in {month}: {', '.join(codes)}"
            )
            log.info(
                f"reading events and order_lines from {day_range[0]} 00:00 "
                f"to {day_range[1] + timedelta(days=1)} 00:00"
            )

        # Work out the figures, then stamp them with their snapshots and time
        out = (
            compute_promo_performance(
                spark, args.dataset, promo_codes=codes, day_range=day_range
            )
            .withColumn("events_snapshot_id", F.lit(events_snap))
            .withColumn("orders_snapshot_id", F.lit(orders_snap))
            .withColumn("computed_at", F.current_timestamp())
            .cache()
        )

        # Check the new rows before writing; a failed check is a failed run
        expected = len(codes) if month else n_promos
        if not check(out, windows, expected, log):
            fail("checks failed; promo_performance not written")

        # Full build: replace the table in one commit
        if not month:
            out.orderBy("starts_at").writeTo(tables["promo_performance"]).using(
                "iceberg"
            ).createOrReplace()
            common.log_run(
                spark, args.dataset, run_id, JOB, args.month, "succeeded", n_promos
            )
            log.info(
                f"wrote {n_promos} rows to {tables['promo_performance']} in {time.time() - t0:.0f} s"
            )
            log.info(f"run {run_id} succeeded")
            return 0

        # Month build: replace the affected rows in one commit, then check the whole table
        merge_rows(spark, out, tables["promo_performance"])
        log.info(
            f"replaced {len(codes)} row(s) in {tables['promo_performance']} "
            f"in {time.time() - t0:.0f} s"
        )
        if not check_table(spark.table(tables["promo_performance"]), n_promos, log):
            fail(
                f"checks on the whole table failed after replacing {len(codes)} row(s)"
            )
        common.log_run(
            spark, args.dataset, run_id, JOB, args.month, "succeeded", len(codes)
        )
        log.info(f"run {run_id} succeeded")
        return 0
    except SystemExit:
        raise
    except Exception as err:
        # Anything unexpected is also recorded as a failed run before it stops the job
        common.log_run(
            spark,
            args.dataset,
            run_id,
            JOB,
            args.month,
            "failed",
            message=repr(err)[:1000],
        )
        raise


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
