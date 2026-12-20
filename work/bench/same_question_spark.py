"""The same question (question.py) answered by Spark in local mode (the 4 CPU / 6 GB container).

Reads the raw clickstream exports with the explicit schemas of ingest_events, unifies
both eras, drops invalid rows, keeps the first valid row per event_id by source file,
counts events by UTC date and event_type, and collects that small aggregate (the
output is discarded). With --source curated it counts the curated events table
instead, the reference the raw answer must match at --copies 1.
Usage: spark-submit --py-files common.py,question.py same_question_spark.py
       --dataset dev|history [--copies N] [--source raw|curated]
"""

import argparse
import sys
import time

from pyspark.sql import functions as F

import common
import question


def read_era(spark, files, era, copy):
    """One era, one copy: explicit schema, unified names, types and units (as ingest_events)."""
    if era == "old":
        df = spark.read.schema(common.CLICKSTREAM_OLD).parquet(*files)
        event_type = F.col("event_type")
        for old_name, name in question.OLD_EVENT_TYPES.items():
            event_type = F.when(F.col("event_type") == old_name, F.lit(name)).otherwise(
                event_type
            )
        columns = [
            F.col("customer_id"),
            event_type.alias("event_type"),
            F.col("event_ts").cast("timestamp").alias("event_ts"),
            F.round("price_ghs", 2).cast("decimal(12,2)").alias("price_ghs"),
            F.lit(None).cast("string").alias("app_version"),
        ]
    else:
        df = spark.read.schema(common.CLICKSTREAM_NEW).parquet(*files)
        columns = [
            F.when(F.col("customer_id") == 0, F.lit(None).cast("bigint"))
            .otherwise(F.col("customer_id"))
            .alias("customer_id"),
            F.col("event_type"),
            F.col("event_ts"),
            (F.col("price_pesewas").cast("decimal(14,0)") / 100)
            .cast("decimal(12,2)")
            .alias("price_ghs"),
            F.col("app_version"),
        ]
    unified = df.select(
        F.concat(F.col("event_id"), F.lit(question.suffix(copy))).alias("event_id"),
        "session_id",
        "product_id",
        "device",
        "city",
        "referrer",
        "order_id",
        *columns,
        F.lit(era).alias("source_era"),
        F.col("_metadata.file_path").alias("source_file"),
    )
    days = question.shift_days(copy)
    if days:
        unified = unified.withColumn(
            "event_ts", F.col("event_ts") + F.expr(f"INTERVAL {days} DAYS")
        )
    return unified


def raw_answer(spark, dataset, copies):
    """The question on the raw exports: unify, validate, deduplicate, count by date and type."""
    old_files, new_files = question.source_files(dataset)

    # Every copy re-reads the files of both eras
    parts = [
        read_era(spark, files, era, copy)
        for copy in range(1, copies + 1)
        for era, files in (("old", old_files), ("new", new_files))
        if files
    ]
    unified = parts[0]
    for part in parts[1:]:
        unified = unified.unionByName(part)

    # Valid rows only; per event_id the first by source file (ties broken by content)
    valid = unified.filter(
        F.col("event_id").isNotNull()
        & F.col("event_ts").isNotNull()
        & F.col("event_type").isin(*question.EVENT_TYPES)
    )
    first = valid.groupBy("event_id").agg(
        F.min(F.struct("source_file", "event_ts", "event_type")).alias("f")
    )

    # Count by UTC event date and event_type (the session runs in UTC)
    return first.groupBy(
        F.date_format(F.to_date("f.event_ts"), "yyyy-MM-dd").alias("event_date"),
        F.col("f.event_type").alias("event_type"),
    ).count()


def curated_answer(spark, dataset):
    """The same counts from the curated events table, the reference at --copies 1."""
    return (
        spark.table(common.table_name("events", dataset))
        .groupBy(
            F.date_format(F.to_date("event_ts"), "yyyy-MM-dd").alias("event_date"),
            "event_type",
        )
        .count()
    )


def main():
    parser = argparse.ArgumentParser(description="The same question, answered by Spark")
    parser.add_argument("--dataset", choices=["dev", "history"], required=True)
    parser.add_argument("--copies", type=int, default=1)
    parser.add_argument("--source", choices=["raw", "curated"], default="raw")
    args = parser.parse_args()
    if args.source == "curated" and args.copies != 1:
        parser.error("--source curated only answers --copies 1")

    spark = common.get_spark(f"same_question_spark_{args.dataset}_x{args.copies}")
    try:
        # Plan and run the question; collect the small aggregate and discard it after hashing
        started = time.perf_counter()
        answer = (
            raw_answer(spark, args.dataset, args.copies)
            if args.source == "raw"
            else curated_answer(spark, args.dataset)
        )
        rows = [
            (r["event_date"], r["event_type"], r["count"]) for r in answer.collect()
        ]
        seconds = time.perf_counter() - started
        print(question.result_line(question.fingerprint(rows), seconds), flush=True)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
