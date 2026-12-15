"""Ingest the clickstream exports into the curated Iceberg table `events`.

Reads both export eras with their own explicit schemas, unifies names, units and
types, rejects invalid rows with a reason, removes resent duplicates by event_id,
replaces the table in one commit, reconciles every row per month and records the
run in the run log.
Usage: spark-submit --py-files common.py ingest_events.py --dataset dev|history
"""

import sys
import time
import uuid

from pyspark.sql import Window
from pyspark.sql import functions as F

import common

JOB = "ingest_events"
EVENT_TYPES = ["view", "search", "add_to_cart", "wishlist", "purchase"]
EVENT_COLUMNS = ["event_id", "session_id", "customer_id", "product_id", "event_type",
                 "event_ts", "price_ghs", "device", "city", "referrer", "order_id",
                 "app_version", "source_era", "source_file"]

# Curated table definition: created once and never dropped, so later ALTERs survive rebuilds.
EVENTS_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
    event_id     STRING,
    session_id   STRING,
    customer_id  BIGINT,
    product_id   INT,
    event_type   STRING,
    event_ts     TIMESTAMP,
    price_ghs    DECIMAL(12,2),
    device       STRING,
    city         STRING,
    referrer     STRING,
    order_id     STRING,
    app_version  STRING,
    source_era   STRING,
    source_file  STRING,
    ingested_at  TIMESTAMP
) USING iceberg
PARTITIONED BY (months(event_ts))
"""


def read_old_era(spark, files):
    """Old storefront: rename event types, make timestamps UTC, convert price to exact cedis."""
    df = spark.read.schema(common.CLICKSTREAM_OLD).parquet(*[str(f) for f in files])
    return df.select(
        "event_id", "session_id", "customer_id", "product_id",
        F.when(F.col("event_type") == "page_view", F.lit("view"))
         .when(F.col("event_type") == "cart_add", F.lit("add_to_cart"))
         .otherwise(F.col("event_type")).alias("event_type"),
        F.col("event_ts").cast("timestamp").alias("event_ts"),
        F.round("price_ghs", 2).cast("decimal(12,2)").alias("price_ghs"),
        "device", "city", "referrer", "order_id",
        F.lit(None).cast("string").alias("app_version"),
        F.lit("old").alias("source_era"),
        F.col("_metadata.file_path").alias("source_file"),
    )


def read_new_era(spark, files):
    """New platform: anonymous customer 0 becomes null, pesewas become exact cedis."""
    df = spark.read.schema(common.CLICKSTREAM_NEW).parquet(*[str(f) for f in files])
    return df.select(
        "event_id", "session_id",
        F.when(F.col("customer_id") == 0, F.lit(None).cast("bigint"))
         .otherwise(F.col("customer_id")).alias("customer_id"),
        "product_id", "event_type", "event_ts",
        (F.col("price_pesewas").cast("decimal(14,0)") / 100).cast("decimal(12,2)").alias("price_ghs"),
        "device", "city", "referrer", "order_id", "app_version",
        F.lit("new").alias("source_era"),
        F.col("_metadata.file_path").alias("source_file"),
    )


def flag_rows(df):
    """Add the event month, a reject reason (null if valid) and a copy number for valid rows."""
    reason = (F.when(F.col("event_id").isNull(), F.lit("missing event_id"))
               .when(F.col("event_ts").isNull(), F.lit("missing event_ts"))
               .when(~F.coalesce(F.col("event_type").isin(*EVENT_TYPES), F.lit(False)),
                     F.lit("unknown event_type")))
    valid_first = Window.partitionBy("event_id").orderBy(
        F.col("reject_reason").isNotNull(), F.col("source_file"))
    return (df.withColumn("month", F.coalesce(F.date_format("event_ts", "yyyy-MM"), F.lit("unknown")))
              .withColumn("reject_reason", reason)
              .withColumn("copy_no", F.when(F.col("reject_reason").isNull(),
                                            F.row_number().over(valid_first))))


def curated_rows(flagged):
    """Valid rows, first copy only, stamped with the ingest time."""
    return (flagged.filter(F.col("reject_reason").isNull() & (F.col("copy_no") == 1))
                   .select(*EVENT_COLUMNS, F.current_timestamp().alias("ingested_at")))


def rejected_rows(flagged, run_id):
    """Invalid rows with their reason and the whole record as JSON, for audit."""
    return (flagged.filter(F.col("reject_reason").isNotNull())
                   .select(F.lit("events").alias("source"), "month",
                           F.col("reject_reason").alias("reason"), "source_file",
                           F.to_json(F.struct(*EVENT_COLUMNS)).alias("record"),
                           F.lit(run_id).alias("run_id"),
                           F.current_timestamp().alias("rejected_at")))


def reconcile(spark, flagged, events_table, dataset, run_id):
    """Per month, raw rows must equal rejected + duplicates + rows read back from the table."""
    expected = flagged.groupBy("month").agg(
        F.count(F.lit(1)).alias("raw_rows"),
        F.count(F.when(F.col("reject_reason").isNotNull(), True)).alias("rejected_rows"),
        F.count(F.when(F.col("copy_no") > 1, True)).alias("duplicate_rows"))
    written = (spark.table(events_table)
               .groupBy(F.date_format("event_ts", "yyyy-MM").alias("month"))
               .agg(F.count(F.lit(1)).alias("curated_rows")))
    counts = ["raw_rows", "rejected_rows", "duplicate_rows", "curated_rows"]
    result = (expected.join(written, "month", "full_outer")
              .fillna(0, counts)
              .select(F.lit(run_id).alias("run_id"), F.lit("events").alias("source"), "month",
                      *counts,
                      (F.col("raw_rows") == F.col("rejected_rows") + F.col("duplicate_rows")
                       + F.col("curated_rows")).alias("balanced"),
                      F.current_timestamp().alias("checked_at"))
              .orderBy("month"))
    rows = result.collect()
    spark.createDataFrame(rows, result.schema).writeTo(
        common.table_name("reconciliation", dataset)).append()
    return rows


def main():
    parser = common.base_parser("Rebuild the curated events table")
    args = parser.parse_args()
    if args.month:
        parser.error("--month is not supported by this job yet")
    log = common.get_logger(JOB)
    run_id = uuid.uuid4().hex
    started = time.time()

    # 1. Start Spark, create the tables if missing and record the start of the run.
    spark = common.get_spark(JOB)
    common.ensure_shared_tables(spark, args.dataset)
    events_table = common.table_name("events", args.dataset)
    spark.sql(EVENTS_DDL.format(table=events_table))
    common.log_run(spark, args.dataset, run_id, JOB, args.month, "started")
    log.info("run %s started", run_id)

    try:
        # 2. Check every clickstream file against the contract before reading data.
        eras = common.list_source_files(args.dataset)
        for era in ("clickstream_old", "clickstream_new"):
            common.check_contract(eras[era], common.SOURCE_SCHEMAS[era], era, log)

        # 3. Read both eras, unify them, flag rejects and duplicates, and keep the result for reuse.
        unified = read_old_era(spark, eras["clickstream_old"]).unionByName(
            read_new_era(spark, eras["clickstream_new"]))
        flagged = flag_rows(unified).persist()

        # 4. Replace the events table, then this source's rejected rows, each in one commit.
        curated_rows(flagged).writeTo(events_table).overwrite(F.lit(True))
        (rejected_rows(flagged, run_id)
            .writeTo(common.table_name("rejects", args.dataset))
            .overwrite(F.col("source") == "events"))

        # 5. Reconcile every month; the run fails if any month does not balance.
        rows = reconcile(spark, flagged, events_table, args.dataset, run_id)
        flagged.unpersist()
        totals = {k: sum(r[k] for r in rows)
                  for k in ("raw_rows", "rejected_rows", "duplicate_rows", "curated_rows")}
        log.info("reconciliation totals: %s", totals)
        unbalanced = [r["month"] for r in rows if not r["balanced"]]
        if unbalanced:
            message = f"reconciliation failed for months {unbalanced}"
            log.error(message)
            common.log_run(spark, args.dataset, run_id, JOB, args.month, "failed",
                           totals["curated_rows"], message)
            return 1

        # 6. Record success only after every step has committed and balanced.
        common.log_run(spark, args.dataset, run_id, JOB, args.month, "succeeded",
                       totals["curated_rows"])
        log.info("run %s succeeded in %.0f s", run_id, time.time() - started)
        return 0
    except common.SchemaContractError as err:
        log.error("%s", err)
        common.log_run(spark, args.dataset, run_id, JOB, args.month, "failed",
                       message=str(err)[:1000])
        return 1
    except Exception as err:
        common.log_run(spark, args.dataset, run_id, JOB, args.month, "failed",
                       message=repr(err)[:1000])
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
