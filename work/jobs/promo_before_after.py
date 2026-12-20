"""Before/after promotion figures for Finance's corrections, by time travel.

Works out the promotion figures twice from the same tables: once with
order_lines as it was at the --before snapshot (before the corrections), and
once at --after (default: the current snapshot). Saves both, plus a
side-by-side comparison, to work/evidence/phase3/.

Run inside the spark container:
    spark-submit --py-files common.py,build_promo_performance.py \
        promo_before_after.py --dataset dev --before 6126397629027096413
"""

import csv
import uuid
from functools import reduce

from pyspark.sql import functions as F

import build_promo_performance as bpp
import common

JOB = "promo_before_after"

# The figures Finance's corrections can move (discounts only touch revenue)
COMPARE = [
    "promo_revenue_net",
    "promo_revenue_retail",
    "lift_revenue_net",
    "lift_ratio_revenue_net",
    "lift_revenue_retail",
    "lift_ratio_revenue_retail",
]


def save_csv(df, path):
    """Write a small table (74 rows) to one CSV file."""
    rows = df.collect()
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(df.columns)
        writer.writerows([list(r) for r in rows])


def main():
    # Command line: which dataset, and which two snapshots to compare
    parser = common.base_parser("Before/after promotion figures by time travel")
    parser.add_argument(
        "--before",
        type=int,
        required=True,
        help="order_lines snapshot id before the corrections",
    )
    parser.add_argument(
        "--after", type=int, help="order_lines snapshot id after (default: current)"
    )
    args = parser.parse_args()
    if args.month:
        parser.error(
            "the before/after comparison covers every promotion; --month is not supported"
        )
    log = common.get_logger(JOB)
    spark = common.get_spark(JOB)
    run_id = uuid.uuid4().hex
    orders_table = common.table_name("order_lines", args.dataset)

    # Record the start of the run in the shared run log
    common.ensure_shared_tables(spark, args.dataset)
    common.log_run(spark, args.dataset, run_id, JOB, args.month, "started")
    log.info(f"run {run_id} started")

    try:
        after = args.after or common.current_snapshot(spark, orders_table)
        log.info(
            f"comparing order_lines snapshot {args.before} (before) with {after} (after)"
        )

        # Work out the promotion figures with order_lines as it was at each snapshot
        before_df = bpp.compute_promo_performance(
            spark, args.dataset, orders_snapshot=args.before
        )
        after_df = bpp.compute_promo_performance(
            spark, args.dataset, orders_snapshot=after
        )

        # Put the two side by side and mark every promotion whose figures differ
        b = before_df.select(
            "promo_code", "starts_at", *[F.col(c).alias(f"{c}_before") for c in COMPARE]
        )
        a = after_df.select(
            "promo_code", *[F.col(c).alias(f"{c}_after") for c in COMPARE]
        )
        differs = reduce(
            lambda x, y: x | y,
            [~F.col(f"{c}_before").eqNullSafe(F.col(f"{c}_after")) for c in COMPARE],
        )
        side = (
            b.join(a, "promo_code").withColumn("changed", differs).orderBy("starts_at")
        )

        # Save the before figures, the after figures and the comparison as evidence
        out = common.WORK_ROOT / "evidence" / "phase3"
        out.mkdir(parents=True, exist_ok=True)
        save_csv(
            before_df.orderBy("starts_at"), out / f"promo_before_{args.dataset}.csv"
        )
        save_csv(after_df.orderBy("starts_at"), out / f"promo_after_{args.dataset}.csv")
        save_csv(side, out / f"promo_before_after_{args.dataset}.csv")

        # Report which promotions the corrections changed
        changed = [r.promo_code for r in side.filter("changed").collect()]
        log.info(f"{len(changed)} promotions changed: {changed}")

        # Record success; rows written = promotions in the comparison file
        common.log_run(
            spark, args.dataset, run_id, JOB, args.month, "succeeded", side.count()
        )
        log.info(f"run {run_id} succeeded")
    except Exception as err:
        # Anything unexpected is recorded as a failed run before it stops the job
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
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
