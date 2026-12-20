"""The same question (question.py) answered by DuckDB, one process, in-memory database.

Reads the raw clickstream exports with explicit columns and casts (the types of the
ingest_events schemas; no hive partition columns), unifies both eras, drops invalid
rows, keeps the first valid row per event_id by source file (plain aggregates: min file
per event_id, then a join back), counts events by UTC date and event_type, and fetches
that small aggregate (the output is discarded). DuckDB may spill to --temp-dir (inside
the container, not on the bind mount) when --memory-limit is reached.
Usage: python same_question_duckdb.py --dataset dev|history [--copies N]
       --threads T --memory-limit 5GB [--temp-dir DIR]
DuckDB is pinned (DUCKDB_VERSION) and installed under work/tmp/pylib (put it on PYTHONPATH).
"""

import argparse
import shutil
import sys
import time
from pathlib import Path

import duckdb

import question

DUCKDB_VERSION = "2.0.1"


def files_literal(files):
    """A DuckDB list literal of file paths."""
    return "[" + ", ".join("'" + f.replace("'", "''") + "'" for f in files) + "]"


def era_select(files, era, copy):
    """One era, one copy: explicit columns, unified names, types and units (as ingest_events)."""
    days = question.shift_days(copy)
    if era == "old":
        mapping = " ".join(
            f"WHEN '{old}' THEN '{new}'"
            for old, new in question.OLD_EVENT_TYPES.items()
        )
        customer = "CAST(customer_id AS BIGINT)"
        event_type = f"CASE CAST(event_type AS VARCHAR) {mapping} ELSE CAST(event_type AS VARCHAR) END"
        event_ts = "CAST(event_ts AS TIMESTAMP)"  # stored without zone: UTC wall time
        price = "CAST(round(CAST(price_ghs AS DOUBLE), 2) AS DECIMAL(12,2))"
        app_version = "CAST(NULL AS VARCHAR)"
    else:
        customer = (
            "CASE WHEN customer_id = 0 THEN NULL ELSE CAST(customer_id AS BIGINT) END"
        )
        event_type = "CAST(event_type AS VARCHAR)"
        event_ts = "CAST(event_ts AS TIMESTAMPTZ) AT TIME ZONE 'UTC'"  # instant -> UTC wall time
        price = "CAST(CAST(price_pesewas AS DECIMAL(14,0)) / 100 AS DECIMAL(12,2))"
        app_version = "CAST(app_version AS VARCHAR)"
    return f"""
        SELECT CAST(event_id AS VARCHAR) || '{question.suffix(copy)}' AS event_id,
               CAST(session_id AS VARCHAR) AS session_id,
               {customer} AS customer_id,
               CAST(product_id AS INTEGER) AS product_id,
               {event_type} AS event_type,
               {event_ts} + INTERVAL {days} DAY AS event_ts,
               {price} AS price_ghs,
               CAST(device AS VARCHAR) AS device, CAST(city AS VARCHAR) AS city,
               CAST(referrer AS VARCHAR) AS referrer, CAST(order_id AS VARCHAR) AS order_id,
               {app_version} AS app_version,
               '{era}' AS source_era, filename AS source_file
        FROM read_parquet({files_literal(files)}, filename = true, hive_partitioning = false)"""


def unified_sql(dataset, copies):
    """All copies of both eras, unified; every copy re-reads the files."""
    old_files, new_files = question.source_files(dataset)
    scans = [
        era_select(files, era, copy)
        for copy in range(1, copies + 1)
        for era, files in (("old", old_files), ("new", new_files))
        if files
    ]
    return " UNION ALL ".join(scans)


def valid_sql(dataset, copies):
    """Valid rows only, each with the position of its source file in path order (file_no)."""
    types = ", ".join(f"'{t}'" for t in question.EVENT_TYPES)
    return f"""
        SELECT u.event_id, f.file_no, u.event_ts, u.event_type
        FROM ({unified_sql(dataset, copies)}) u JOIN files f USING (source_file)
        WHERE u.event_id IS NOT NULL AND u.event_ts IS NOT NULL AND u.event_type IN ({types})"""


def answer(con, dataset, copies):
    """Deduplicate with plain aggregates, count by UTC date and event_type, check one row per id.

    1. firsts: per event_id the smallest file_no, i.e. min(source_file) as a number, so the
       aggregate state is an integer that DuckDB can spill (a min over a struct of strings
       ran out of memory on the laptop setting).
    2. Join the valid rows back to firsts on (event_id, file_no) and count.
    The joined rows must equal the number of event_ids: more would mean one event_id twice in
    its first file, which this formulation does not break.
    """
    all_files = sorted(f for era in question.source_files(dataset) for f in era)
    con.execute(
        "CREATE TEMP TABLE files AS SELECT source_file, "
        "CAST(row_number() OVER (ORDER BY source_file) AS INTEGER) AS file_no "
        "FROM (SELECT unnest(?::VARCHAR[]) AS source_file)",
        [all_files],
    )
    con.execute(f"""
        CREATE TEMP TABLE firsts AS
        SELECT event_id, min(file_no) AS file_no
        FROM ({valid_sql(dataset, copies)}) GROUP BY event_id""")
    rows = con.execute(f"""
        SELECT strftime(CAST(v.event_ts AS DATE), '%Y-%m-%d') AS event_date,
               v.event_type AS event_type, count(*) AS n
        FROM ({valid_sql(dataset, copies)}) v
        JOIN firsts f ON v.event_id = f.event_id AND v.file_no = f.file_no
        GROUP BY ALL""").fetchall()
    ids = con.execute("SELECT count(*) FROM firsts").fetchone()[0]
    kept = sum(n for _, _, n in rows)
    if kept != ids:
        raise SystemExit(
            f"ASSERT FAILED: {kept} rows kept for {ids} event_ids "
            "(expected exactly one row per event_id)"
        )
    return rows


def main():
    parser = argparse.ArgumentParser(
        description="The same question, answered by DuckDB"
    )
    parser.add_argument("--dataset", choices=["dev", "history"], required=True)
    parser.add_argument("--copies", type=int, default=1)
    parser.add_argument("--threads", type=int, required=True)
    parser.add_argument("--memory-limit", required=True, help="e.g. 5GB")
    parser.add_argument("--temp-dir", default="/tmp/duckdb_spill")
    args = parser.parse_args()
    if duckdb.__version__ != DUCKDB_VERSION:
        raise SystemExit(f"duckdb {duckdb.__version__} found, {DUCKDB_VERSION} pinned")

    # A fresh spill folder per run, removed afterwards
    spill = Path(args.temp_dir)
    shutil.rmtree(spill, ignore_errors=True)
    spill.mkdir(parents=True)
    con = duckdb.connect()
    try:
        # Engine settings: threads, memory limit and spill folder; UTC; no ordering promise
        con.execute(f"SET threads = {args.threads}")
        con.execute(f"SET memory_limit = '{args.memory_limit}'")
        con.execute(f"SET temp_directory = '{spill}'")
        con.execute("SET preserve_insertion_order = false")
        con.execute("SET TimeZone = 'UTC'")

        # Run the question; fetch the small aggregate and discard it after hashing
        started = time.perf_counter()
        rows = answer(con, args.dataset, args.copies)
        seconds = time.perf_counter() - started
        print(question.result_line(question.fingerprint(rows), seconds), flush=True)
        return 0
    finally:
        con.close()
        shutil.rmtree(spill, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
