"""Current snapshot id and row count of every curated table of a dataset (reads only).

Also counts order_lines rows that hold a correction_reason, and rejected rows per source.
Used to show that a run leaves the same table contents as an earlier one.
Usage: spark-submit --py-files common.py proof_counts.py dev|history
"""

import sys

from pyspark.sql import functions as F

import common

TABLES = [
    "events",
    "order_lines",
    "products",
    "promotions",
    "promo_performance",
    "rejects",
    "correction_outcomes",
]


def main():
    dataset = sys.argv[1]
    spark = common.get_spark("proof_counts")
    try:
        for key in TABLES:
            table = common.table_name(key, dataset)
            df = spark.table(table)

            # Extra detail for the tables where a count alone says too little
            extra = ""
            if key == "rejects":
                by_source = sorted(
                    (r[0], r[1]) for r in df.groupBy("source").count().collect()
                )
                extra = f" by source {by_source}"
            if key == "order_lines":
                with_reason = df.filter(F.col("correction_reason").isNotNull()).count()
                extra = f"; with correction_reason {with_reason}"

            # One line per table
            print(
                f"COUNT {key:20} snapshot {common.current_snapshot(spark, table)} "
                f"rows {df.count()}{extra}"
            )
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
