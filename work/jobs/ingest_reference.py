"""Ingest the reference data into the curated Iceberg tables `products` and `promotions`.

Products come from one Parquet file, promotions from one CSV. Each is checked against its
contract (Parquet footer, CSV header), read with its explicit schema, cleaned of invalid rows
(rejected with a reason) and replaces its table in one commit. Promotion times are Ghana local
time, which is UTC, so they are parsed straight into UTC timestamps. Each table is reconciled
with month 'all', and the run is recorded in the run log.
Finance's corrections are not ingested here (Phase 3).
Usage: spark-submit --py-files common.py ingest_reference.py --dataset dev|history
"""

import sys
import time
import uuid

from pyspark.sql import functions as F

import common

JOB = "ingest_reference"
MONTH = "all"
TIME_FORMAT = "yyyy-MM-dd HH:mm"

# Curated table definitions: created once and never dropped, so later ALTERs survive rebuilds.
PRODUCTS_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
    product_id      INT,
    product_name    STRING,
    category        STRING,
    subcategory     STRING,
    brand           STRING,
    list_price_ghs  DECIMAL(12,2),
    launched_on     DATE,
    ingested_at     TIMESTAMP
) USING iceberg
"""

PROMOTIONS_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
    promo_code       STRING,
    promo_name       STRING,
    category         STRING,
    hero_product_id  INT,
    discount_pct     INT,
    starts_at        TIMESTAMP,
    ends_at          TIMESTAMP,
    starts_at_local  STRING,
    ends_at_local    STRING,
    ingested_at      TIMESTAMP
) USING iceberg
"""


def flag_products(df):
    """Products: the only rule is that product_id is present."""
    return df.withColumn(
        "reject_reason",
        F.when(F.col("product_id").isNull(), F.lit("missing product_id")),
    )


def flag_promotions(df):
    """Promotions: parse local times (Ghana = UTC); reject unparsable times or end not after start."""
    parsed = df.withColumn(
        "starts_at", F.try_to_timestamp("starts_at_local", F.lit(TIME_FORMAT))
    ).withColumn("ends_at", F.try_to_timestamp("ends_at_local", F.lit(TIME_FORMAT)))
    reason = (
        F.when(F.col("starts_at").isNull(), F.lit("starts_at_local does not parse"))
        .when(F.col("ends_at").isNull(), F.lit("ends_at_local does not parse"))
        .when(F.col("ends_at") <= F.col("starts_at"), F.lit("end not after start"))
    )
    return parsed.withColumn("reject_reason", reason)


def write_source(spark, flagged, source, columns, raw_columns, dataset, run_id, log):
    """Replace the table with the valid rows, then this source's rejects, each in one commit;
    reconcile against the table read back and return the reconciliation row."""
    table = common.table_name(source, dataset)
    flagged = flagged.persist()
    (
        flagged.filter(F.col("reject_reason").isNull())
        .select(*columns, F.current_timestamp().alias("ingested_at"))
        .writeTo(table)
        .overwrite(F.lit(True))
    )
    (
        flagged.filter(F.col("reject_reason").isNotNull())
        .select(
            F.lit(source).alias("source"),
            F.lit(MONTH).alias("month"),
            F.col("reject_reason").alias("reason"),
            "source_file",
            F.to_json(F.struct(*raw_columns)).alias("record"),
            F.lit(run_id).alias("run_id"),
            F.current_timestamp().alias("rejected_at"),
        )
        .writeTo(common.table_name("rejects", dataset))
        .overwrite(F.col("source") == source)
    )

    # Reconcile: raw rows = rejected + rows read back from the table (reference has no duplicates).
    counts = flagged.agg(
        F.count(F.lit(1)).alias("raw"),
        F.count(F.when(F.col("reject_reason").isNotNull(), True)).alias("rejected"),
    ).first()
    flagged.unpersist()
    curated = spark.table(table).count()
    row = (
        run_id,
        source,
        MONTH,
        counts["raw"],
        counts["rejected"],
        0,
        curated,
        counts["raw"] == counts["rejected"] + curated,
    )
    (
        spark.createDataFrame(
            [row],
            "run_id STRING, source STRING, month STRING, raw_rows BIGINT, "
            "rejected_rows BIGINT, duplicate_rows BIGINT, curated_rows BIGINT, "
            "balanced BOOLEAN",
        )
        .withColumn("checked_at", F.current_timestamp())
        .writeTo(common.table_name("reconciliation", dataset))
        .append()
    )
    log.info(
        "%s: raw %d, rejected %d, curated %d, balanced %s",
        source,
        counts["raw"],
        counts["rejected"],
        curated,
        row[-1],
    )
    return row


def parse_args(argv=None):
    """The job's arguments (argv None: the command line)."""
    parser = common.base_parser("Rebuild the curated products and promotions tables")
    args = parser.parse_args(argv)
    if args.month:
        parser.error("--month does not apply to reference data")
    return args


def run(spark, args):
    """Rebuild products and promotions on an existing Spark session; 0 if it succeeded."""
    log = common.get_logger(JOB)
    run_id = uuid.uuid4().hex
    started = time.time()
    root = common.DATASETS[args.dataset] / "reference"
    products_file = root / "products.parquet"
    promotions_file = root / "promotions.csv"

    # 1. Create the tables if missing and record the start of the run.
    common.ensure_shared_tables(spark, args.dataset)
    spark.sql(PRODUCTS_DDL.format(table=common.table_name("products", args.dataset)))
    spark.sql(
        PROMOTIONS_DDL.format(table=common.table_name("promotions", args.dataset))
    )
    common.log_run(spark, args.dataset, run_id, JOB, args.month, "started")
    log.info("run %s started", run_id)

    try:
        # 2. Check both files against the contract before reading data.
        common.check_contract([products_file], common.PRODUCTS, "products", log)
        common.check_csv_header(promotions_file, common.PROMOTIONS, "promotions", log)

        # 3. Products: explicit schema, flag, replace the table.
        product_cols = [f.name for f in common.PRODUCTS.fields]
        products = (
            spark.read.schema(common.PRODUCTS)
            .parquet(str(products_file))
            .withColumn("source_file", F.col("_metadata.file_path"))
        )
        rows = [
            write_source(
                spark,
                flag_products(products),
                "products",
                product_cols,
                product_cols + ["source_file"],
                args.dataset,
                run_id,
                log,
            )
        ]

        # 4. Promotions: explicit schema (no inference), parse times, flag, replace the table.
        promo_raw = [f.name for f in common.PROMOTIONS.fields]
        promotions = (
            spark.read.schema(common.PROMOTIONS)
            .option("header", True)
            .option("mode", "PERMISSIVE")
            .csv(str(promotions_file))
            .withColumn("source_file", F.col("_metadata.file_path"))
        )
        promo_cols = [
            "promo_code",
            "promo_name",
            "category",
            "hero_product_id",
            "discount_pct",
            "starts_at",
            "ends_at",
            "starts_at_local",
            "ends_at_local",
        ]
        rows.append(
            write_source(
                spark,
                flag_promotions(promotions),
                "promotions",
                promo_cols,
                promo_raw + ["source_file"],
                args.dataset,
                run_id,
                log,
            )
        )

        # 5. The run fails if either table does not balance.
        unbalanced = [r[1] for r in rows if not r[-1]]
        curated = sum(r[6] for r in rows)
        if unbalanced:
            message = f"reconciliation failed for {unbalanced}"
            log.error(message)
            common.log_run(
                spark, args.dataset, run_id, JOB, args.month, "failed", curated, message
            )
            return 1

        # 6. Record success only after every step has committed and balanced.
        common.log_run(
            spark, args.dataset, run_id, JOB, args.month, "succeeded", curated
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
