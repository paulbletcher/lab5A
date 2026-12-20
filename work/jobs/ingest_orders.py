"""Ingest the order exports into the curated Iceberg table `order_lines`.

Reads both export eras with their own explicit schemas, gives customer_id one text format,
rejects invalid lines with a reason, keeps only the latest export of each order line (the
2026-01-05 re-export supersedes November 2025), corrects the one-hour app time shift (H2)
against the purchase events in the curated `events` table, writes in one commit, reconciles
every line per month and records the run in the run log.
Run ingest_events first: the H2 correction reads its purchase events.
Usage: spark-submit --py-files common.py ingest_orders.py --dataset dev|history [--month YYYY-MM]
"""

import sys
import time
import uuid
from datetime import UTC, datetime, timedelta

from pyspark.sql import Window
from pyspark.sql import functions as F

import common

JOB = "ingest_orders"
SOURCE = "order_lines"
STATUSES = ["delivered", "cancelled", "returned", "pending"]
CHANNELS = ["web", "app", "whatsapp"]

# H2 window by purchase time: app orders were recorded one hour late from 2025-03-01 to the end
# of April 2026 (Phase 1, work/evidence/phase1/history/h2_window.csv).
H2_FROM = datetime(2025, 3, 1, tzinfo=UTC)
H2_TO = datetime(2026, 5, 1, tzinfo=UTC)

RAW_COLUMNS = [
    "order_id",
    "line_no",
    "customer_id",
    "product_id",
    "quantity",
    "unit_price_ghs",
    "discount_ghs",
    "promo_code",
    "order_ts_original",
    "channel",
    "city",
    "status",
    "exported_at",
    "export_date",
    "source_era",
    "source_file",
]
LINE_COLUMNS = [
    "order_id",
    "line_no",
    "customer_id",
    "product_id",
    "quantity",
    "unit_price_ghs",
    "discount_ghs",
    "promo_code",
    "order_ts",
    "order_ts_original",
    "ts_corrected",
    "ts_check",
    "channel",
    "city",
    "status",
    "exported_at",
    "export_date",
    "source_era",
    "source_file",
]

# Curated table definition: created once and never dropped, so later ALTERs survive rebuilds.
ORDER_LINES_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
    order_id           STRING,
    line_no            INT,
    customer_id        STRING,
    product_id         INT,
    quantity           INT,
    unit_price_ghs     DECIMAL(12,2),
    discount_ghs       DECIMAL(12,2),
    promo_code         STRING,
    order_ts           TIMESTAMP,
    order_ts_original  TIMESTAMP,
    ts_corrected       BOOLEAN,
    ts_check           STRING,
    channel            STRING,
    city               STRING,
    status             STRING,
    exported_at        TIMESTAMP,
    export_date        DATE,
    source_era         STRING,
    source_file        STRING,
    ingested_at        TIMESTAMP,
    correction_reason  STRING COMMENT '{reason_comment}'
) USING iceberg
PARTITIONED BY (months(order_ts))
"""


def month_bounds(month):
    """First instant of the month and of the next month, in UTC."""
    start = datetime.strptime(month, "%Y-%m").replace(tzinfo=UTC)
    end = (start + timedelta(days=32)).replace(day=1)
    return start, end


def read_era(spark, files, schema, era):
    """One export era with its own schema; old numeric customer_id becomes 'C' + 7 digits."""
    df = spark.read.schema(schema).parquet(*[str(f) for f in files])
    if era == "old":
        customer = F.when(
            F.col("customer_id").isNotNull(),
            F.format_string("C%07d", F.col("customer_id")),
        )
    else:
        customer = F.col("customer_id")
    return df.select(
        "order_id",
        "line_no",
        customer.alias("customer_id"),
        "product_id",
        "quantity",
        "unit_price_ghs",
        "discount_ghs",
        "promo_code",
        F.col("order_ts").cast("timestamp").alias("order_ts_original"),
        "channel",
        "city",
        "status",
        F.col("exported_at").cast("timestamp").alias("exported_at"),
        F.regexp_extract(
            F.col("_metadata.file_path"), r"export_date=(\d{4}-\d{2}-\d{2})", 1
        )
        .cast("date")
        .alias("export_date"),
        F.lit(era).alias("source_era"),
        F.col("_metadata.file_path").alias("source_file"),
    )


def purchase_times(spark, events_table, lo=None, hi=None):
    """Earliest purchase event per order_id from the curated events, optionally within [lo, hi)."""
    events = spark.table(events_table).filter(
        (F.col("event_type") == "purchase") & F.col("order_id").isNotNull()
    )
    if lo is not None:
        events = events.filter(
            (F.col("event_ts") >= F.lit(lo)) & (F.col("event_ts") < F.lit(hi))
        )
    return events.groupBy("order_id").agg(F.min("event_ts").alias("purchase_ts"))


def flag_rows(df, purchases):
    """Add the H2 correction, the month, a reject reason (null if valid) and a copy number."""
    gap = (
        F.timestamp_diff("SECOND", F.col("purchase_ts"), F.col("order_ts_original"))
        / 60
    )
    shifted = (
        (F.col("channel") == "app")
        & F.col("gap_min").between(60, 61)
        & (F.col("purchase_ts") >= F.lit(H2_FROM))
        & (F.col("purchase_ts") < F.lit(H2_TO))
    )
    ts_check = (
        F.when(F.col("purchase_ts").isNull(), F.lit("no_purchase_event"))
        .when(shifted, F.lit("corrected"))
        .when(F.col("gap_min").between(0, 1), F.lit("ok"))
        .otherwise(F.lit("unusual_gap"))
    )
    reason = (
        F.when(F.col("order_id").isNull(), F.lit("missing order_id"))
        .when(F.col("line_no").isNull(), F.lit("missing line_no"))
        .when(F.col("order_ts_original").isNull(), F.lit("missing order_ts"))
        .when(
            ~F.coalesce(F.col("quantity") > 0, F.lit(False)),
            F.lit("quantity not positive"),
        )
        .when(
            ~F.coalesce(F.col("status").isin(*STATUSES), F.lit(False)),
            F.lit("unknown status"),
        )
        .when(
            ~F.coalesce(F.col("channel").isin(*CHANNELS), F.lit(False)),
            F.lit("unknown channel"),
        )
    )
    latest_first = Window.partitionBy("order_id", "line_no").orderBy(
        F.col("reject_reason").isNotNull(),
        F.col("exported_at").desc(),
        F.col("source_file").desc(),
    )
    return (
        df.join(purchases, "order_id", "left")
        .withColumn("gap_min", gap)
        .withColumn("ts_check", ts_check)
        .withColumn("ts_corrected", F.col("ts_check") == "corrected")
        .withColumn(
            "order_ts",
            F.when(
                F.col("ts_corrected"),
                F.col("order_ts_original") - F.expr("INTERVAL 1 HOUR"),
            ).otherwise(F.col("order_ts_original")),
        )
        .withColumn(
            "month", F.coalesce(F.date_format("order_ts", "yyyy-MM"), F.lit("unknown"))
        )
        .withColumn("reject_reason", reason)
        .withColumn(
            "copy_no",
            F.when(F.col("reject_reason").isNull(), F.row_number().over(latest_first)),
        )
    )


def kept(flagged):
    """Valid lines from their latest export only."""
    return flagged.filter(F.col("reject_reason").isNull() & (F.col("copy_no") == 1))


def curated_rows(flagged):
    """Kept lines in the table's column order, stamped with the ingest time.

    correction_reason is always null here: the exports carry no corrections, and
    apply_corrections fills it afterwards.
    """
    return kept(flagged).select(
        *LINE_COLUMNS,
        F.current_timestamp().alias("ingested_at"),
        F.lit(None).cast("string").alias("correction_reason"),
    )


def rejected_rows(flagged, run_id):
    """Invalid lines with their reason and the whole record as JSON, for audit."""
    return flagged.filter(F.col("reject_reason").isNotNull()).select(
        F.lit(SOURCE).alias("source"),
        "month",
        F.col("reject_reason").alias("reason"),
        "source_file",
        F.to_json(F.struct(*RAW_COLUMNS)).alias("record"),
        F.lit(run_id).alias("run_id"),
        F.current_timestamp().alias("rejected_at"),
    )


def h2_stats(flagged):
    """Distinct corrected orders, and corrected lines whose new gap is not 0 to 1 minute."""
    new_gap = F.timestamp_diff("SECOND", F.col("purchase_ts"), F.col("order_ts")) / 60
    row = (
        kept(flagged)
        .filter(F.col("ts_corrected"))
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.count(F.when(~new_gap.between(0, 1), True)).alias("bad_gaps"),
        )
        .first()
    )
    return row["orders"], row["bad_gaps"]


def reconcile(spark, flagged, table, dataset, run_id, month=None):
    """Per month, raw lines must equal rejected + superseded + lines read back from the table."""
    expected = flagged.groupBy("month").agg(
        F.count(F.lit(1)).alias("raw_rows"),
        F.count(F.when(F.col("reject_reason").isNotNull(), True)).alias(
            "rejected_rows"
        ),
        F.count(F.when(F.col("copy_no") > 1, True)).alias("duplicate_rows"),
    )
    written = (
        spark.table(table)
        .groupBy(F.date_format("order_ts", "yyyy-MM").alias("month"))
        .agg(F.count(F.lit(1)).alias("curated_rows"))
    )
    if month:
        written = written.filter(F.col("month") == month)
    counts = ["raw_rows", "rejected_rows", "duplicate_rows", "curated_rows"]
    result = (
        expected.join(written, "month", "full_outer")
        .fillna(0, counts)
        .select(
            F.lit(run_id).alias("run_id"),
            F.lit(SOURCE).alias("source"),
            "month",
            *counts,
            (
                F.col("raw_rows")
                == F.col("rejected_rows")
                + F.col("duplicate_rows")
                + F.col("curated_rows")
            ).alias("balanced"),
            F.current_timestamp().alias("checked_at"),
        )
        .orderBy("month")
    )
    rows = result.collect()
    spark.createDataFrame(rows, result.schema).writeTo(
        common.table_name("reconciliation", dataset)
    ).append()
    return rows


def parse_args(argv=None):
    """The job's arguments (argv None: the command line)."""
    parser = common.base_parser(
        "Rebuild the curated order_lines table, or one month of it"
    )
    args = parser.parse_args(argv)
    return args


def run(spark, args):
    """Rebuild order_lines (or one month) on an existing Spark session; 0 if it succeeded."""
    log = common.get_logger(JOB)
    run_id = uuid.uuid4().hex
    started = time.time()
    expected_corrected = common.H2_EXPECTED_CORRECTED_ORDERS[args.dataset]

    # 1. Create the tables if missing and record the start of the run.
    common.ensure_shared_tables(spark, args.dataset)
    table = common.table_name("order_lines", args.dataset)
    events_table = common.table_name("events", args.dataset)
    spark.sql(
        ORDER_LINES_DDL.format(
            table=table, reason_comment=common.CORRECTION_REASON_COMMENT
        )
    )
    common.log_run(spark, args.dataset, run_id, JOB, args.month, "started")
    log.info("run %s started (month: %s)", run_id, args.month or "all")

    try:
        # 2. Check every order export against the contract before reading data.
        eras = common.list_source_files(args.dataset)
        for era in ("orders_old", "orders_new"):
            common.check_contract(eras[era], common.SOURCE_SCHEMAS[era], era, log)

        # 3. Read both eras (all exports: they are few), and the purchase times needed for H2.
        raw = read_era(spark, eras["orders_old"], common.ORDERS_OLD, "old").unionByName(
            read_era(spark, eras["orders_new"], common.ORDERS_NEW, "new")
        )
        if args.month:
            start, end = month_bounds(args.month)
            purchases = purchase_times(
                spark, events_table, start - timedelta(days=1), end + timedelta(days=1)
            )
        else:
            purchases = purchase_times(spark, events_table)

        # 4. Correct, flag rejects and superseded lines; in month mode keep only that month.
        flagged = flag_rows(raw, purchases)
        if args.month:
            flagged = flagged.filter(F.col("month") == args.month)
        flagged = flagged.persist()
        superseded = (
            flagged.filter(F.col("copy_no") > 1)
            .groupBy("export_date")
            .count()
            .orderBy("export_date")
            .collect()
        )
        for r in superseded:
            log.info(
                "lines superseded by a later export, from export %s: %d",
                r["export_date"],
                r["count"],
            )

        # 5. H2 gate before any write: every corrected gap must now be 0 to 1 minute, and the
        #    corrected orders must add up to the expected count. In month mode that is the
        #    month's new data plus the corrected orders already in the table for all other months.
        corrected_orders, bad_gaps = h2_stats(flagged)
        log.info(
            "H2: %d distinct orders corrected, %d corrected lines with a gap outside 0-1 min",
            corrected_orders,
            bad_gaps,
        )
        total_corrected = corrected_orders
        if args.month:
            in_month = (F.col("order_ts") >= F.lit(start)) & (
                F.col("order_ts") < F.lit(end)
            )
            other_months = (
                spark.table(table)
                .filter(F.col("ts_corrected") & ~in_month)
                .select("order_id")
                .distinct()
                .count()
            )
            total_corrected += other_months
            log.info(
                "H2: %d corrected orders already in the table outside %s, %d in total",
                other_months,
                args.month,
                total_corrected,
            )
        problem = None
        if bad_gaps:
            problem = f"H2 check failed: {bad_gaps} corrected lines have a new gap outside 0-1 minute"
        elif total_corrected != expected_corrected:
            problem = (
                f"H2 check failed: {total_corrected} orders corrected, "
                f"expected {expected_corrected}"
            )
        if problem:
            log.error(problem)
            flagged.unpersist()
            common.log_run(
                spark, args.dataset, run_id, JOB, args.month, "failed", message=problem
            )
            return 1

        # 6. Replace the table (or one month's time window), then this source's rejected rows,
        #    each in one commit.
        rejects = rejected_rows(flagged, run_id).writeTo(
            common.table_name("rejects", args.dataset)
        )
        if args.month:
            curated_rows(flagged).writeTo(table).overwrite(
                (F.col("order_ts") >= F.lit(start)) & (F.col("order_ts") < F.lit(end))
            )
            rejects.overwrite(
                (F.col("source") == SOURCE) & (F.col("month") == args.month)
            )
        else:
            curated_rows(flagged).writeTo(table).overwrite(F.lit(True))
            rejects.overwrite(F.col("source") == SOURCE)

        # 7. Reconcile every month (or the one month); the run fails if any month does not balance.
        rows = reconcile(spark, flagged, table, args.dataset, run_id, args.month)
        flagged.unpersist()
        totals = {
            k: sum(r[k] for r in rows)
            for k in ("raw_rows", "rejected_rows", "duplicate_rows", "curated_rows")
        }
        log.info("reconciliation totals: %s (%d months)", totals, len(rows))
        unbalanced = [r["month"] for r in rows if not r["balanced"]]
        if unbalanced:
            message = f"reconciliation failed for months {unbalanced}"
            log.error(message)
            common.log_run(
                spark,
                args.dataset,
                run_id,
                JOB,
                args.month,
                "failed",
                totals["curated_rows"],
                message,
            )
            return 1

        # 8. Record success only after every step has committed and balanced.
        common.log_run(
            spark,
            args.dataset,
            run_id,
            JOB,
            args.month,
            "succeeded",
            totals["curated_rows"],
        )
        log.info("run %s succeeded in %.0f s", run_id, time.time() - started)
        return 0
    except common.SchemaContractError as err:
        log.error("%s", err)
        common.log_run(
            spark,
            args.dataset,
            run_id,
            JOB,
            args.month,
            "failed",
            message=str(err)[:1000],
        )
        return 1
    except Exception as err:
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
