"""File-layout experiments for the runtime report: one query, several table layouts.

Copies curated events and order_lines for 2026-06-01 to 2026-09-30 into test tables in a
separate namespace (lake.kloudkart_lab for history, lake.kloudkart_dev_lab for dev). Each
test table differs from its baseline in one thing:
  A  events, months(event_ts), Iceberg defaults (zstd, 512 MB target file size)   baseline
  B  events, days(event_ts)
  C  events, months(event_ts), codec snappy
  D  events, months(event_ts), write.target-file-size-bytes = 16 MB
  E1 order_lines, months(order_ts)                                                baseline
  E2 order_lines, days(order_ts)
All are written with write.distribution-mode = hash, like the real tables.

Adwoa's query, defined once per source and run for two windows: the last 90 days of data
(2026-07-03 to 2026-09-30) and the last 7 days (2026-09-24 to 2026-09-30); joined to products
for category; events counted by day, category and event_type, order_lines revenue
(delivered + pending, net of discount) by day and category.

All test tables are built first. Then, per query window and source: one warm-up of every
variant, then the timed runs interleaved across variants (A,B,C,D,A,B,C,D,... and
E1,E2,E1,E2,...), so drift over time affects every variant alike.

Per table: data files, total bytes, average file size, the codec found in a Parquet footer;
per query: 3 timed runs (median and worst seconds), and the files and bytes the scan read
(last timed run), from the Iceberg scan node's SQL metrics in the Spark UI REST API. Every
variant must return exactly the result of its baseline for the same window (row count and
fingerprint); otherwise the run fails. One result row per variant and query window goes to
work/evidence/phase4/layout_experiments_<dataset>.csv and the log.
The test namespace is dropped with PURGE at the end (and any leftovers at the start).

Run alone (nothing else on Spark), inside the spark container:
    spark-submit --py-files common.py layout_experiments.py --dataset dev
"""

import csv
import hashlib
import json
import statistics
import sys
import time
import urllib.request
import uuid

import pyarrow.parquet as pq
from pyspark.sql import functions as F
from pyspark.sql.functions import partitioning as P

import common

JOB = "layout_experiments"

# Input period, and the query windows: the last 90 and the last 7 days of data
INPUT_START, INPUT_END = "2026-06-01 00:00:00", "2026-10-01 00:00:00"
QUERIES = {
    "90d": ("2026-07-03 00:00:00", "2026-10-01 00:00:00"),
    "7d": ("2026-09-24 00:00:00", "2026-10-01 00:00:00"),
}
REVENUE_STATUSES = ["delivered", "pending"]
TIMED_RUNS = 3
MB = 1024 * 1024

# The variants: source table, time column, partition transform and table properties
VARIANTS = [
    {
        "name": "A",
        "source": "events",
        "baseline": "A",
        "partition": "months",
        "props": {},
        "change": "baseline: months, Iceberg defaults",
    },
    {
        "name": "B",
        "source": "events",
        "baseline": "A",
        "partition": "days",
        "props": {},
        "change": "days(event_ts)",
    },
    {
        "name": "C",
        "source": "events",
        "baseline": "A",
        "partition": "months",
        "props": {"write.parquet.compression-codec": "snappy"},
        "change": "codec snappy",
    },
    {
        "name": "D",
        "source": "events",
        "baseline": "A",
        "partition": "months",
        "props": {"write.target-file-size-bytes": str(16 * MB)},
        "change": "target file size 16 MB",
    },
    {
        "name": "E1",
        "source": "order_lines",
        "baseline": "E1",
        "partition": "months",
        "props": {},
        "change": "baseline: months, Iceberg defaults",
    },
    {
        "name": "E2",
        "source": "order_lines",
        "baseline": "E1",
        "partition": "days",
        "props": {},
        "change": "days(order_ts)",
    },
]
TIME_COLUMN = {"events": "event_ts", "order_lines": "order_ts"}
TRANSFORMS = {"months": P.months, "days": P.days}


def ts(text):
    """A timestamp literal in the session time zone (UTC)."""
    return F.lit(text).cast("timestamp")


def lab_namespace(dataset):
    """The test namespace: the dataset's namespace with _lab appended."""
    return common.table_name("events", dataset).rsplit(".", 1)[0] + "_lab"


def build_table(spark, variant, source_df, table, log):
    """Create the test table empty with its layout, then append the input in one write."""
    # Empty table with the partition transform and properties (hash distribution for all)
    props = {"write.distribution-mode": "hash", **variant["props"]}
    writer = (
        source_df.limit(0)
        .writeTo(table)
        .using("iceberg")
        .partitionedBy(TRANSFORMS[variant["partition"]](TIME_COLUMN[variant["source"]]))
    )
    for key, value in props.items():
        writer = writer.tableProperty(key, value)
    writer.create()

    # One append, so the write path applies the table's distribution and file size settings
    t0 = time.time()
    source_df.writeTo(table).append()
    log.info("%s: written in %.0f s with %s", table, time.time() - t0, props)


def layout_stats(spark, table):
    """Data files, bytes, average file size and the codec of the first data file."""
    files = spark.table(f"{table}.files").filter(F.col("content") == 0)
    agg = files.agg(
        F.count(F.lit(1)).alias("n"),
        F.sum("file_size_in_bytes").alias("b"),
        F.sum("record_count").alias("rows"),
    ).first()
    first = files.select("file_path").first()["file_path"]
    codec = (
        pq.ParquetFile(first.replace("file:", "", 1))
        .metadata.row_group(0)
        .column(0)
        .compression
    )
    return {
        "data_files": agg["n"],
        "total_bytes": agg["b"],
        "rows": agg["rows"],
        "avg_file_mb": round(agg["b"] / agg["n"] / MB, 2),
        "codec_found": codec,
    }


def adwoa_query(spark, source, table, products, window):
    """Adwoa's query on one table for one window: by day and category (and event type)."""
    time_col = TIME_COLUMN[source]
    start, end = QUERIES[window]
    rows = spark.table(table).filter(
        (F.col(time_col) >= ts(start)) & (F.col(time_col) < ts(end))
    )
    rows = rows.join(F.broadcast(products), "product_id", "left").withColumn(
        "day", F.to_date(time_col)
    )
    if source == "events":
        # Searches have no product, so their category is null; they are still counted
        return rows.groupBy("day", "category", "event_type").agg(
            F.count(F.lit(1)).alias("events")
        )
    net = F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")
    return (
        rows.filter(F.col("status").isin(REVENUE_STATUSES))
        .groupBy("day", "category")
        .agg(F.sum(net).alias("revenue_net_ghs"))
    )


def fingerprint(rows):
    """Row count and a SHA-256 over the sorted result rows (order-independent)."""
    text = "\n".join(sorted(repr(tuple(r)) for r in rows))
    return len(rows), hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


def scan_metrics(spark, description, table, log):
    """Files and bytes read by the scan of `table` in the SQL execution with this description.

    Read from the Spark UI REST API (/api/v1/applications/<app>/sql?details=true): the Iceberg
    BatchScan node of that table reports 'number of result data files', 'number of skipped
    data files' and 'total data file size (bytes)'. The UI is updated asynchronously, so this retries briefly.
    """
    sc = spark.sparkContext
    url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/sql?details=true&planDescription=false&length=10000"
    for _ in range(20):
        executions = json.loads(urllib.request.urlopen(url, timeout=10).read())
        mine = [
            e
            for e in executions
            if e.get("description") == description and e.get("status") == "COMPLETED"
        ]
        if mine:
            break
        time.sleep(0.5)
    else:
        log.warning("no completed SQL execution described %r in the UI", description)
        return {}
    nodes = [
        n
        for n in mine[-1]["nodes"]
        if n["nodeName"].startswith("BatchScan") and table in n["nodeName"]
    ]
    if not nodes:
        log.warning("no BatchScan node for %s in %r", table, description)
        return {}
    metrics = {m["name"]: m["value"] for m in nodes[0]["metrics"]}

    def number(name):
        value = metrics.get(name)
        return (
            int(str(value).split()[0].replace(",", "")) if value is not None else None
        )

    return {
        "raw": metrics,
        "files_scanned": number("number of result data files"),
        "files_skipped": number("number of skipped data files"),
        "bytes_scanned": number("total data file size (bytes)"),
    }


def run_once(spark, query, label):
    """Run the query once under a job description (to find it in the UI); rows and seconds."""
    sc = spark.sparkContext
    sc.setJobDescription(label)
    t0 = time.perf_counter()
    rows = query.collect()
    elapsed = time.perf_counter() - t0
    sc.setJobDescription(None)
    return rows, elapsed


def time_group(spark, group, window, tables, products, log):
    """Warm up every variant of a group, then the timed runs interleaved across the variants."""
    out = {v["name"]: {"seconds": []} for v in group}

    def fresh_query(v):
        # A new DataFrame per run: re-collecting the same DataFrame reuses its physical plan and
        # finished shuffle stages, so the scan would not run again and nothing would be measured
        return adwoa_query(spark, v["source"], tables[v["name"]], products, window)

    # Warm-ups first: they also give each variant's result fingerprint
    for v in group:
        rows, _ = run_once(spark, fresh_query(v), f"layout:{window}:{v['name']}:warmup")
        out[v["name"]]["result"] = fingerprint(rows)

    # Timed runs, interleaved: round 1 of every variant, then round 2, ...
    for run in range(1, TIMED_RUNS + 1):
        for v in group:
            label = f"layout:{window}:{v['name']}:run{run}"
            _, elapsed = run_once(spark, fresh_query(v), label)
            out[v["name"]]["seconds"].append(elapsed)
            log.info("%s: %.2f s", label, elapsed)
            if run == TIMED_RUNS:
                out[v["name"]]["scan"] = scan_metrics(
                    spark, label, tables[v["name"]], log
                )
                log.info(
                    "%s scan metrics: %s", label, out[v["name"]]["scan"].get("raw")
                )
    return out


def plausible(stats, scan):
    """Scan numbers must fit the table: at least 1 file, no more files or bytes than it has."""
    files, size = scan.get("files_scanned"), scan.get("bytes_scanned")
    if files is None or size is None:
        return "no metrics"
    if not (0 < files <= stats["data_files"]) or not (0 < size <= stats["total_bytes"]):
        return "NO"
    return "yes"


def write_results(rows, dataset, log):
    """The results as CSV evidence, and as a readable table in the log."""
    out = common.WORK_ROOT / "evidence" / "phase4"
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"layout_experiments_{dataset}.csv"
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    log.info("results written to %s", path)
    log.info(
        "%-3s %-5s %-34s %6s %9s %8s %-7s %8s %8s %6s %10s %7s %-7s",
        "var",
        "query",
        "change",
        "files",
        "MB",
        "avg MB",
        "codec",
        "median s",
        "worst s",
        "scan f",
        "scan MB",
        "result",
        "matches",
    )
    for r in rows:
        log.info(
            "%-3s %-5s %-34s %6d %9.1f %8.2f %-7s %8.2f %8.2f %6s %10s %7d %-7s",
            r["variant"],
            r["query"],
            r["change"],
            r["data_files"],
            r["total_bytes"] / MB,
            r["avg_file_mb"],
            r["codec_found"],
            r["median_s"],
            r["worst_s"],
            r["files_scanned"],
            ""
            if r["bytes_scanned"] in (None, "")
            else f"{r['bytes_scanned'] / MB:.1f}",
            r["result_rows"],
            r["matches_baseline"],
        )


def drop_lab(spark, namespace, log):
    """Drop every test table with PURGE (data files deleted), then the namespace."""
    if not spark.catalog.databaseExists(namespace):
        return
    for t in spark.catalog.listTables(namespace):
        spark.sql(f"DROP TABLE IF EXISTS {namespace}.{t.name} PURGE")
        log.info("dropped %s.%s with PURGE", namespace, t.name)
    spark.sql(f"DROP NAMESPACE IF EXISTS {namespace}")


def main():
    parser = common.base_parser("File-layout experiments for the runtime report")
    args = parser.parse_args()
    if args.month:
        parser.error("the experiments use a fixed period; --month is not supported")
    log = common.get_logger(JOB)
    spark = common.get_spark(JOB)
    run_id = uuid.uuid4().hex
    lab = lab_namespace(args.dataset)
    t0 = time.time()

    # Record the start of the run in the shared run log
    common.ensure_shared_tables(spark, args.dataset)
    common.log_run(spark, args.dataset, run_id, JOB, args.month, "started")
    log.info(
        f"run {run_id} started; test namespace {lab}; Spark UI {spark.sparkContext.uiWebUrl}"
    )

    try:
        # The UI REST API is needed for the scan metrics
        if not spark.sparkContext.uiWebUrl:
            raise RuntimeError("Spark UI is disabled; scan metrics cannot be read")

        # Start clean: remove leftovers of an earlier failed run, then create the namespace
        drop_lab(spark, lab, log)
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {lab}")

        # Input: the curated tables for June to September 2026, at their current snapshots
        products = spark.table(common.table_name("products", args.dataset)).select(
            "product_id", "category"
        )
        sources = {}
        for source, time_col in TIME_COLUMN.items():
            table = common.table_name(source, args.dataset)
            sources[source] = spark.table(table).filter(
                (F.col(time_col) >= ts(INPUT_START)) & (F.col(time_col) < ts(INPUT_END))
            )
            log.info(
                "input %s at snapshot %s: %d rows",
                table,
                common.current_snapshot(spark, table),
                sources[source].count(),
            )

        # Build and measure every test table first
        tables, stats = {}, {}
        for v in VARIANTS:
            tables[v["name"]] = f"{lab}.{v['source']}_{v['name'].lower()}"
            build_table(spark, v, sources[v["source"]], tables[v["name"]], log)
            stats[v["name"]] = layout_stats(spark, tables[v["name"]])
            log.info("%s: %s", tables[v["name"]], stats[v["name"]])

        # Per query window and source: warm-ups, then interleaved timed runs
        results = []
        for window in QUERIES:
            for source, time_col in TIME_COLUMN.items():
                group = [v for v in VARIANTS if v["source"] == source]
                timed = time_group(spark, group, window, tables, products, log)
                for v in group:
                    t, s = timed[v["name"]], stats[v["name"]]
                    n_rows, fp = t["result"]
                    scan = t.get("scan", {})
                    results.append(
                        {
                            "dataset": args.dataset,
                            "variant": v["name"],
                            "query": window,
                            "table": tables[v["name"]],
                            "change": v["change"],
                            "partition": f"{v['partition']}({time_col})",
                            "properties": json.dumps(
                                {"write.distribution-mode": "hash", **v["props"]}
                            ),
                            **s,
                            "median_s": round(statistics.median(t["seconds"]), 2),
                            "worst_s": round(max(t["seconds"]), 2),
                            "run_seconds": " ".join(f"{x:.2f}" for x in t["seconds"]),
                            "files_scanned": scan.get("files_scanned"),
                            "files_skipped": scan.get("files_skipped"),
                            "bytes_scanned": scan.get("bytes_scanned"),
                            "scan_plausible": plausible(s, scan),
                            "result_rows": n_rows,
                            "result_fingerprint": fp,
                            "matches_baseline": (n_rows, fp)
                            == timed[v["baseline"]]["result"],
                        }
                    )

        # Record, then fail the run if any variant's result differs from its baseline
        write_results(results, args.dataset, log)
        differ = [
            f"{r['variant']} {r['query']}" for r in results if not r["matches_baseline"]
        ]
        if differ:
            raise RuntimeError(
                f"query result differs from the baseline for {differ}; timings not comparable"
            )
        implausible = [
            f"{r['variant']} {r['query']}"
            for r in results
            if r["scan_plausible"] != "yes"
        ]
        if implausible:
            log.warning(
                "scan metrics missing or implausible for %s; see the raw metrics above",
                implausible,
            )

        # Remove the test tables and their files
        drop_lab(spark, lab, log)
        common.log_run(
            spark, args.dataset, run_id, JOB, args.month, "succeeded", len(results)
        )
        log.info(
            f"{len(results)} variants measured in {time.time() - t0:.0f} s; run {run_id} succeeded"
        )
    except Exception as err:  # noqa: BLE001 - any failure is logged as a failed run, exit 1
        # The test tables stay for inspection; the next run drops them first
        log.error("%r", err)
        common.log_run(
            spark,
            args.dataset,
            run_id,
            JOB,
            args.month,
            "failed",
            message=repr(err)[:1000],
        )
        return 1
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
