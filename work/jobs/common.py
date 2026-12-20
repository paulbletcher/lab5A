"""Shared building blocks for the Lab 5A batch jobs.

Every job imports this module, so paths, table names, source schemas,
logging, the Spark session and the schema-contract check live in one place.
Run-specific choices (dataset, month) come from command-line arguments.
"""

import argparse
import logging
import re
import sys
from pathlib import Path

import pyarrow.parquet as pq
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

# Raw exports (read-only evidence) and curated table names.
DATA_ROOT = Path("/home/jovyan/data")
DATASETS = {"dev": DATA_ROOT / "dev", "history": DATA_ROOT / "history"}
# Project folder in the container (jobs, evidence); jobs may write evidence under it.
WORK_ROOT = Path("/home/jovyan/work")
# Iceberg warehouse of the catalog `lake` (spark-defaults.conf); one folder per namespace and table.
WAREHOUSE = Path("/home/jovyan/lake/warehouse")
TABLES = {
    "events": "events",
    "order_lines": "order_lines",
    "products": "products",
    "promotions": "promotions",
    "rejects": "rejected_rows",
    "reconciliation": "reconciliation",
    "run_log": "run_log",
    "promo_performance": "promo_performance",
    "correction_outcomes": "correction_outcomes",
}

# First order export with string customer_id (Phase 1, schema_eras.csv); the date is the 2nd
# because orders are exported on the second day of the next month.
ORDERS_NEW_ERA_FROM = "2025-08-02"

# H2: app orders whose order_ts is one hour late, per dataset. ingest_orders fails unless it
# corrects exactly this many distinct orders. Evidence (Phase 1):
#   dev:     work/evidence/phase1/dev/h2_gap_by_channel_month.csv (app orders 2025-03 to 2026-04)
#   history: work/evidence/phase1/history/h2_window.csv (shifted_orders)
H2_EXPECTED_CORRECTED_ORDERS = {
    "dev": 14524,
    "history": 724621,
}  # the number of app orders that Phase 1 proved have a timestamp one hour too late (finding H2), on each dataset.

# Explicit schemas, one per source era. Never inferred, never merged.
CLICKSTREAM_OLD = StructType(
    [
        StructField("event_id", StringType()),
        StructField("session_id", StringType()),
        StructField("customer_id", LongType()),
        StructField("product_id", IntegerType()),
        StructField("event_type", StringType()),
        StructField("event_ts", TimestampNTZType()),
        StructField("price_ghs", DoubleType()),
        StructField("device", StringType()),
        StructField("city", StringType()),
        StructField("referrer", StringType()),
        StructField("order_id", StringType()),
    ]
)

CLICKSTREAM_NEW = StructType(
    [
        StructField("event_id", StringType()),
        StructField("session_id", StringType()),
        StructField("customer_id", LongType()),
        StructField("product_id", IntegerType()),
        StructField("event_type", StringType()),
        StructField("event_ts", TimestampType()),
        StructField("price_pesewas", LongType()),
        StructField("device", StringType()),
        StructField("city", StringType()),
        StructField("referrer", StringType()),
        StructField("order_id", StringType()),
        StructField("app_version", StringType()),
    ]
)

ORDERS_OLD = StructType(
    [
        StructField("order_id", StringType()),
        StructField("line_no", IntegerType()),
        StructField("customer_id", LongType()),
        StructField("product_id", IntegerType()),
        StructField("quantity", IntegerType()),
        StructField("unit_price_ghs", DecimalType(12, 2)),
        StructField("discount_ghs", DecimalType(12, 2)),
        StructField("promo_code", StringType()),
        StructField("order_ts", TimestampNTZType()),
        StructField("channel", StringType()),
        StructField("city", StringType()),
        StructField("status", StringType()),
        StructField("exported_at", TimestampNTZType()),
    ]
)

ORDERS_NEW = StructType(
    [
        StructField("order_id", StringType()),
        StructField("line_no", IntegerType()),
        StructField("customer_id", StringType()),
        StructField("product_id", IntegerType()),
        StructField("quantity", IntegerType()),
        StructField("unit_price_ghs", DecimalType(12, 2)),
        StructField("discount_ghs", DecimalType(12, 2)),
        StructField("promo_code", StringType()),
        StructField("order_ts", TimestampNTZType()),
        StructField("channel", StringType()),
        StructField("city", StringType()),
        StructField("status", StringType()),
        StructField("exported_at", TimestampNTZType()),
    ]
)

PRODUCTS = StructType(
    [
        StructField("product_id", IntegerType()),
        StructField("product_name", StringType()),
        StructField("category", StringType()),
        StructField("subcategory", StringType()),
        StructField("brand", StringType()),
        StructField("list_price_ghs", DecimalType(12, 2)),
        StructField("launched_on", DateType()),
    ]
)

PROMOTIONS = StructType(
    [
        StructField("promo_code", StringType()),
        StructField("promo_name", StringType()),
        StructField("category", StringType()),
        StructField("hero_product_id", IntegerType()),
        StructField("discount_pct", IntegerType()),
        StructField("starts_at_local", StringType()),
        StructField("ends_at_local", StringType()),
    ]
)

CORRECTIONS = StructType(
    [
        StructField("order_id", StringType()),
        StructField("line_no", IntegerType()),
        StructField("correct_discount_ghs", DecimalType(12, 2)),
        StructField("reason", StringType()),
        StructField("raised_on", DateType()),
    ]
)

# order_lines.correction_reason: its comment, shared by the table DDL and evolve_tables.
CORRECTION_REASON_COMMENT = (
    "Reason Finance gave for the corrected discount (finance_corrections.csv); "
    "set by apply_corrections, null if the line was never corrected"
)

SOURCE_SCHEMAS = {
    "clickstream_old": CLICKSTREAM_OLD,
    "clickstream_new": CLICKSTREAM_NEW,
    "orders_old": ORDERS_OLD,
    "orders_new": ORDERS_NEW,
}


class SchemaContractError(Exception):
    """Raised when a raw export does not match the schema the jobs expect."""


# How each Spark type appears in a Parquet footer read by pyarrow.
_ARROW_NAMES = {
    StringType: "string",
    IntegerType: "int32",
    LongType: "int64",
    DoubleType: "double",
    DateType: "date32[day]",
    TimestampNTZType: "timestamp[us]",
    TimestampType: "timestamp[us, tz=UTC]",
}


def _arrow_type(spark_type):
    if isinstance(spark_type, DecimalType):
        return f"decimal128({spark_type.precision}, {spark_type.scale})"
    return _ARROW_NAMES[type(spark_type)]


def table_name(key, dataset):
    """Full Iceberg name; dev gets its own namespace so it never touches history."""
    namespace = (
        "lake.kloudkart" if dataset == "history" else f"lake.kloudkart_{dataset}"
    )
    return f"{namespace}.{TABLES[key]}"


def list_source_files(dataset):
    """Sort every raw Parquet file into exactly one era; stop on anything unrecognised."""
    root = DATASETS[dataset]
    eras = {name: [] for name in SOURCE_SCHEMAS}
    unknown = []
    for path in sorted((root / "clickstream").rglob("*.parquet")):
        folder = path.parent.relative_to(root / "clickstream").as_posix()
        if re.fullmatch(r"year=\d{4}/month=\d{2}", folder):
            eras["clickstream_old"].append(path)
        elif re.fullmatch(r"ingest_date=\d{4}-\d{2}-\d{2}", folder):
            eras["clickstream_new"].append(path)
        else:
            unknown.append(path)
    for path in sorted((root / "orders").rglob("*.parquet")):
        match = re.fullmatch(r"export_date=(\d{4}-\d{2}-\d{2})", path.parent.name)
        if not match or path.parent.parent != root / "orders":
            unknown.append(path)
        elif match.group(1) < ORDERS_NEW_ERA_FROM:
            eras["orders_old"].append(path)
        else:
            eras["orders_new"].append(path)
    if unknown:
        listed = "\n  ".join(str(p) for p in unknown[:20])
        raise SchemaContractError(
            f"{len(unknown)} file(s) in no known export folder. Stopping before any write.\n  {listed}"
        )
    return eras


def check_contract(files, schema, source, log):
    """Compare every file's footer with the expected schema; stop on any difference."""
    expected = {f.name: _arrow_type(f.dataType) for f in schema.fields}
    problems = []
    for path in files:
        found = {f.name: str(f.type) for f in pq.read_schema(path)}
        for col, typ in expected.items():
            if col not in found:
                problems.append(f"{path}: column '{col}' is missing")
            elif found[col] != typ:
                problems.append(
                    f"{path}: column '{col}' is {found[col]}, expected {typ}"
                )
        for col in sorted(found.keys() - expected.keys()):
            problems.append(f"{path}: unexpected column '{col}' ({found[col]})")
    if problems:
        shown = "\n  ".join(problems[:20])
        raise SchemaContractError(
            f"{source}: {len(problems)} schema problem(s) across {len(files)} file(s). "
            f"Stopping before any write.\n  {shown}"
        )
    log.info("%s: schema contract OK for %d file(s)", source, len(files))


def check_csv_header(path, schema, source, log):
    """Check a CSV's header row names exactly the expected columns, in order."""
    with open(path, encoding="utf-8") as handle:
        header = handle.readline().strip().split(",")
    expected = [f.name for f in schema.fields]
    if header != expected:
        raise SchemaContractError(
            f"{source}: header is {header}, expected {expected}. Stopping before any write."
        )
    log.info("%s: header OK", source)


def get_logger(job):
    """Log to stdout with a timestamp and the job name on every line."""
    logging.basicConfig(
        level=logging.INFO,
        stream=sys.stdout,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    return logging.getLogger(job)


def _month(value):
    if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", value):
        raise argparse.ArgumentTypeError(f"--month must be YYYY-MM, got {value!r}")
    return value


def base_parser(description):
    """Arguments every job accepts: which dataset, and optionally one month."""
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--dataset", choices=sorted(DATASETS), required=True)
    parser.add_argument(
        "--month", type=_month, help="YYYY-MM: reprocess only this month"
    )
    return parser


# Tuning settings every job gets (Phase 4 screening, work/evidence/phase4/tuning/screening_history.*):
#   listing threshold: list up to 100,000 file paths on the driver instead of in a Spark job of
#   one task per path (history clickstream: listing job 57-72 s -> under 1 s)
#   cached plans: let AQE coalesce the shuffles inside cached DataFrames, so tiny cached tables
#   are not read as 200 tasks (build_promo_performance on history: median 91 s -> 82 s)
# Screened and not kept: spark.sql.inMemoryColumnarStorage.compressed=false (no gain, more memory).
TUNING = {
    "spark.sql.sources.parallelPartitionDiscovery.threshold": "100000",
    "spark.sql.optimizer.canChangeCachedPlanOutputPartitioning": "true",
}


def get_spark(app_name):
    """Spark session in UTC with dynamic partition overwrite and the TUNING settings;
    catalog comes from spark-defaults.conf."""
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
    )
    for key, value in TUNING.items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


def current_snapshot(spark, table):
    """Snapshot id the table's main branch points at now."""
    return (
        spark.table(f"{table}.refs")
        .filter(F.col("name") == "main")
        .first()["snapshot_id"]
    )


def ensure_namespace(spark, dataset):
    """Create the Iceberg namespace for this dataset if it does not exist yet."""
    namespace = table_name("events", dataset).rsplit(".", 1)[0]
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")


# Shared operational tables: rejected rows, reconciliation results and the run log.
REJECTS_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
    source       STRING,
    month        STRING,
    reason       STRING,
    source_file  STRING,
    record       STRING,
    run_id       STRING,
    rejected_at  TIMESTAMP
) USING iceberg
PARTITIONED BY (source, month)
"""

RECONCILIATION_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
    run_id          STRING,
    source          STRING,
    month           STRING,
    raw_rows        BIGINT,
    rejected_rows   BIGINT,
    duplicate_rows  BIGINT,
    curated_rows    BIGINT,
    balanced        BOOLEAN,
    checked_at      TIMESTAMP
) USING iceberg
"""

RUN_LOG_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
    run_id        STRING,
    job           STRING,
    dataset       STRING,
    month         STRING,
    status        STRING,
    logged_at     TIMESTAMP,
    rows_written  BIGINT,
    message       STRING
) USING iceberg
"""


def ensure_shared_tables(spark, dataset):
    """Create the namespace and the three shared operational tables if they are missing."""
    ensure_namespace(spark, dataset)
    spark.sql(REJECTS_DDL.format(table=table_name("rejects", dataset)))
    spark.sql(RECONCILIATION_DDL.format(table=table_name("reconciliation", dataset)))
    spark.sql(RUN_LOG_DDL.format(table=table_name("run_log", dataset)))


def log_run(
    spark, dataset, run_id, job, month, status, rows_written=None, message=None
):
    """Append one status row (started, succeeded or failed) to the run log, in its own commit."""
    schema = (
        "run_id STRING, job STRING, dataset STRING, month STRING, status STRING, "
        "rows_written BIGINT, message STRING"
    )
    row = spark.createDataFrame(
        [(run_id, job, dataset, month, status, rows_written, message)], schema
    )
    (
        row.withColumn("logged_at", F.current_timestamp())
        .select(
            "run_id",
            "job",
            "dataset",
            "month",
            "status",
            "logged_at",
            "rows_written",
            "message",
        )
        .writeTo(table_name("run_log", dataset))
        .append()
    )
