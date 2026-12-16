"""Apply Finance's correction list to order_lines in one MERGE.

Sets each corrected line's discount_ghs and its correction_reason (Finance's
reason column). Every correction row gets one outcome, recorded in
correction_outcomes:
  applied             the line existed and its discount was changed (reason set too)
  reason_added        the line already had Finance's discount; only its reason was set
  already_applied     the line already has Finance's discount and reason (a re-run is safe)
  duplicate           an exact copy (same discount and reason) of an earlier row in the list
  rejected_unknown    no such order line in order_lines
  rejected_conflict   the same line listed with different discounts, or with the same
                      discount but different reasons
  rejected_too_large  the discount is bigger than the line's value
  rejected_unreadable a value in the row could not be read

Must run after ingest_orders: a full orders rebuild rewrites order_lines from
the exports and removes the corrections. Needs the correction_reason column
(evolve_tables adds it to an existing table; new tables are created with it).

Run inside the spark container:
    spark-submit --py-files common.py apply_corrections.py --dataset dev
"""

import sys
import time
import uuid

from pyspark.sql import Window
from pyspark.sql import functions as F

import common

JOB = "apply_corrections"
KEY = ["order_id", "line_no"]


def read_corrections(spark, path, log):
    """Read Finance's list with the explicit schema; stop if the header changed."""
    # Stop loudly if Finance renamed, added or removed a column
    common.check_csv_header(path, common.CORRECTIONS, "corrections", log)

    # Read with fixed types, and number each row in file order
    return (spark.read.option("header", True)
            .schema(common.CORRECTIONS)
            .csv(str(path))
            .withColumn("list_row", F.monotonically_increasing_id()))


def classify(corr, lines):
    """Give every correction row exactly one outcome."""
    # How many different (discount, reason) pairs Finance gave for each line (unreadable rows,
    # with no discount, are not counted), and copy numbers for exact repeats
    per_line = Window.partitionBy(*KEY)
    same_row = Window.partitionBy(*KEY, "correct_discount_ghs", "reason").orderBy("list_row")
    pair = F.when(F.col("correct_discount_ghs").isNotNull(),
                  F.struct("correct_discount_ghs", "reason"))
    c = (corr
         .withColumn("n_values", F.size(F.collect_set(pair).over(per_line)))
         .withColumn("copy_no", F.row_number().over(same_row)))

    # Look up each line's current discount, reason and total value in order_lines
    current = lines.select(
        *KEY,
        F.lit(True).alias("line_found"),
        F.col("discount_ghs").alias("old_discount_ghs"),
        F.col("correction_reason").alias("old_reason"),
        (F.col("quantity") * F.col("unit_price_ghs")).cast("decimal(12,2)").alias("line_value_ghs"))
    c = c.join(current, KEY, "left")

    # Decide the outcome; the first rule that matches wins
    same_discount = F.col("correct_discount_ghs") == F.col("old_discount_ghs")
    outcome = (
        F.when(F.col("line_no").isNull() | F.col("correct_discount_ghs").isNull(), "rejected_unreadable")
         .when(F.col("n_values") > 1, "rejected_conflict")
         .when(F.col("copy_no") > 1, "duplicate")
         .when(F.col("line_found").isNull(), "rejected_unknown")
         .when(F.col("correct_discount_ghs") > F.col("line_value_ghs"), "rejected_too_large")
         .when(same_discount & ~F.col("reason").eqNullSafe(F.col("old_reason")), "reason_added")
         .when(same_discount, "already_applied")
         .otherwise("applied"))
    # old_reason is only needed to decide; correction_outcomes keeps its existing columns
    return c.withColumn("outcome", outcome).drop("line_found", "n_values", "copy_no", "old_reason")


def merge_corrections(spark, to_apply, table):
    """Update every line to apply in one commit."""
    # Make the rows to apply visible to SQL under a temporary name
    to_apply.select(*KEY, "correct_discount_ghs", "reason").createOrReplaceTempView("corrections_to_apply")

    # One MERGE: match on order and line; only change lines whose discount or reason still differ
    spark.sql(f"""
        MERGE INTO {table} t
        USING corrections_to_apply s
        ON t.order_id = s.order_id AND t.line_no = s.line_no
        WHEN MATCHED AND (t.discount_ghs <> s.correct_discount_ghs
                          OR NOT (t.correction_reason <=> s.reason))
          THEN UPDATE SET t.discount_ghs = s.correct_discount_ghs,
                          t.correction_reason = s.reason
    """)


def main():
    parser = common.base_parser("Apply Finance's correction list to order_lines")
    args = parser.parse_args()
    if args.month:
        parser.error("corrections are applied to the whole table; --month is not supported")
    log = common.get_logger(JOB)
    spark = common.get_spark(JOB)
    run_id = uuid.uuid4().hex
    t0 = time.time()
    orders_table = common.table_name("order_lines", args.dataset)
    outcomes_table = common.table_name("correction_outcomes", args.dataset)
    corrections_path = common.DATASETS[args.dataset] / "corrections" / "finance_corrections.csv"

    # Record the start of the run in the shared run log
    common.ensure_shared_tables(spark, args.dataset)
    common.log_run(spark, args.dataset, run_id, JOB, args.month, "started")
    log.info(f"run {run_id} started")

    def fail(message):
        """Log the problem, record a failed run, and stop."""
        log.error(message)
        common.log_run(spark, args.dataset, run_id, JOB, args.month, "failed", message=message[:1000])
        sys.exit(1)

    try:
        # The table must have the reason column (evolve_tables adds it to older tables)
        if "correction_reason" not in spark.table(orders_table).columns:
            fail(f"{orders_table} has no correction_reason column; run evolve_tables.py first")

        # Note the snapshot before anything changes (the auditor's "before")
        before = common.current_snapshot(spark, orders_table)

        # Classify every row, then freeze the result so the merge cannot change it
        corr = read_corrections(spark, corrections_path, log)
        total = corr.count()
        classified = classify(corr, spark.table(orders_table))
        rows = spark.createDataFrame(classified.collect(), classified.schema)
        counts = {r["outcome"]: r["count"] for r in rows.groupBy("outcome").count().collect()}
        log.info(f"{total} correction rows; order_lines snapshot before {before}; outcomes {counts}")

        # Reconcile: every row in Finance's list has exactly one outcome
        if sum(counts.values()) != total:
            fail(f"outcomes add up to {sum(counts.values())}, not {total}")

        # Apply in one commit, but only when something needs changing
        to_apply = rows.filter(F.col("outcome").isin("applied", "reason_added"))
        n_apply = counts.get("applied", 0)
        n_reason = counts.get("reason_added", 0)
        if n_apply or n_reason:
            zero_before = to_apply.filter((F.col("outcome") == "applied")
                                          & (F.col("old_discount_ghs") == 0)).count()
            log.info(f"applying {n_apply} corrections ({zero_before} had a zero discount before); "
                     f"adding the reason to {n_reason} lines already corrected")
            merge_corrections(spark, to_apply, orders_table)
            after = common.current_snapshot(spark, orders_table)
        else:
            after = before
            log.info("nothing to change; no merge, no new snapshot")

        # Check the table now holds Finance's discount and reason (null-safe) on every valid line
        valid = rows.filter(F.col("outcome").isin("applied", "reason_added", "already_applied"))
        wrong = (spark.table(orders_table)
                 .join(valid.select(*KEY, "correct_discount_ghs", "reason"), KEY)
                 .filter((F.col("discount_ghs") != F.col("correct_discount_ghs"))
                         | ~F.col("correction_reason").eqNullSafe(F.col("reason")))
                 .count())
        if wrong:
            fail(f"{wrong} lines do not hold Finance's discount and reason after the merge")

        # Record every row's outcome with this run and both snapshot ids
        record = (rows
                  .withColumn("run_id", F.lit(run_id))
                  .withColumn("snapshot_before", F.lit(before))
                  .withColumn("snapshot_after", F.lit(after))
                  .withColumn("recorded_at", F.current_timestamp())
                  .drop("list_row"))
        if spark.catalog.tableExists(outcomes_table):
            record.writeTo(outcomes_table).append()
        else:
            record.writeTo(outcomes_table).using("iceberg").create()
        log.info(f"order_lines snapshot after {after}; done in {time.time() - t0:.0f} s")

        # Record success only after the merge, the check and the outcomes have all committed
        common.log_run(spark, args.dataset, run_id, JOB, args.month, "succeeded", n_apply + n_reason)
        log.info(f"run {run_id} succeeded")
    except SystemExit:
        raise
    except common.SchemaContractError as err:
        fail(str(err))
    except Exception as err:
        # Anything unexpected is also recorded as a failed run before it stops the job
        common.log_run(spark, args.dataset, run_id, JOB, args.month, "failed",
                       message=repr(err)[:1000])
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()