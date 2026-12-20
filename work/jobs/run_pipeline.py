"""Run the pipeline (a full rebuild, or one month) in one Spark session.

The steps and their order are those rebuild.sh used to run with one spark-submit each:
  check_sources, evolve_tables, ingest_reference, ingest_events, ingest_orders,
  apply_corrections, build_promo_performance, check_tables --check status.
A month run (--month YYYY-MM) skips evolve_tables and ingest_reference (listed as SKIPPED) and
passes --month to ingest_events, ingest_orders, apply_corrections and build_promo_performance.
Each step is the job's own run(spark, args), with its arguments parsed by the job's own
parse_args, so every job still runs alone with spark-submit exactly as before. The cache is
cleared between steps. The run stops at the first failing step (a non-zero result, a stop on a
failed check, or an error) and exits with code 1.

With --log-dir, each step's job log lines also go to <log dir>/NN_<step>.log, and one line per
step (number, step, result, seconds; tab separated) goes to <log dir>/steps.tsv, written as each
step ends, for rebuild.sh's summary.

Usage: spark-submit --py-files common.py run_pipeline.py --dataset dev|history [--month YYYY-MM]
       [--log-dir FOLDER]
"""

import logging
import sys
import time
from pathlib import Path

import apply_corrections
import build_promo_performance
import check_sources
import check_tables
import common
import evolve_tables
import ingest_events
import ingest_orders
import ingest_reference

JOB = "run_pipeline"


def plan(dataset, month):
    """The steps in order: (name, job module, its arguments, or None when the run skips it)."""
    base = ["--dataset", dataset]
    month_args = ["--month", month] if month else []
    full_only = None if month else base
    return [
        ("check_sources", check_sources, base),
        ("evolve_tables", evolve_tables, full_only),
        ("ingest_reference", ingest_reference, full_only),
        ("ingest_events", ingest_events, base + month_args),
        ("ingest_orders", ingest_orders, base + month_args),
        ("apply_corrections", apply_corrections, base + month_args),
        ("build_promo_performance", build_promo_performance, base + month_args),
        ("check_tables", check_tables, base + ["--check", "status"]),
    ]


def run_step(spark, module, argv, log):
    """Run one job's run(spark, args); True if it succeeded."""
    try:
        result = module.run(spark, module.parse_args(argv))
    except SystemExit as stop:
        # A job stops with sys.exit on a failed check; exit code 0 or None is a success
        result = stop.code
    except Exception:
        log.exception("step failed with an error")
        return False
    return result in (0, None)


def main():
    parser = common.base_parser("Run the pipeline in one Spark session")
    parser.add_argument(
        "--log-dir", type=Path, help="folder for the step logs and steps.tsv"
    )
    args = parser.parse_args()
    log = common.get_logger(JOB)
    steps_file = args.log_dir / "steps.tsv" if args.log_dir else None

    # One Spark session for every step
    spark = common.get_spark(JOB)
    log.info(
        "Spark application %s; dataset %s, month %s",
        spark.sparkContext.applicationId,
        args.dataset,
        args.month or "all",
    )
    failed = False
    try:
        for number, (name, module, argv) in enumerate(
            plan(args.dataset, args.month), start=1
        ):
            # A step this run leaves out is listed, not run
            if argv is None:
                log.info("step %d: %s skipped", number, name)
                result, seconds = "SKIPPED", 0
            else:
                # Each step's log lines also go to its own file
                handler = None
                if args.log_dir:
                    handler = logging.FileHandler(
                        args.log_dir / f"{number:02d}_{name}.log", encoding="utf-8"
                    )
                    handler.setFormatter(
                        logging.Formatter(
                            "%(asctime)s %(levelname)s %(name)s %(message)s",
                            "%Y-%m-%dT%H:%M:%S",
                        )
                    )
                    logging.getLogger().addHandler(handler)

                # Run the step on a clean cache and time it
                log.info("step %d: %s %s", number, name, " ".join(argv))
                spark.catalog.clearCache()
                start = time.time()
                ok = run_step(spark, module, argv, log)
                seconds = round(time.time() - start)
                result = "OK" if ok else "FAILED"
                log.info("step %d: %s %s in %d s", number, name, result, seconds)
                if handler:
                    logging.getLogger().removeHandler(handler)
                    handler.close()

            # Record the step's row as soon as it ends
            if steps_file:
                with open(steps_file, "a", encoding="utf-8") as rows:
                    rows.write(f"{number}\t{name}\t{result}\t{seconds}\n")

            # Stop at the first failing step
            if result == "FAILED":
                failed = True
                break
    finally:
        spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
