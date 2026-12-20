"""Iceberg scan metrics of finished Spark applications, read from their event logs (no Spark needed).

For every BatchScan node of the given tables in the final (adaptive) physical plan of each SQL
execution: the data files Iceberg planned to read and skipped, the bytes of the files it read,
the rows it returned, and the pushed-down filter text. Values are the SQL metrics Spark recorded
(driver-side Iceberg metrics and task-side row counts), summed per node. Writes a Markdown table.
Usage: python scan_metrics.py --out NAME --out-dir FOLDER --app LABEL=EVENTLOG [--app ...]
       [--table events --table order_lines]
"""

import argparse
import io
import json
import re
import sys
from collections import defaultdict
from pathlib import Path

import zstandard

EVENTS = Path("/home/jovyan/lake/spark-events")
# Iceberg's scan metric names, as Spark shows them, and the short column name used here
METRICS = {
    "number of result data files": "files_read",
    "number of skipped data files": "files_skipped",
    "total data file size (bytes)": "bytes_read",
    "number of output rows": "rows_out",
}


def events(event_log):
    """Every event of a rolling, zstd-compressed event log, in order."""
    for part in sorted((EVENTS / event_log).glob("events_*")):
        with open(part, "rb") as raw:
            stream = zstandard.ZstdDecompressor().stream_reader(
                raw, read_across_frames=True
            )
            for line in io.TextIOWrapper(stream, encoding="utf-8"):
                yield json.loads(line)


def scan_nodes(plan, tables):
    """BatchScan nodes of the given tables in a plan tree, with their metric accumulator ids."""
    found = []
    stack = [plan]
    while stack:
        node = stack.pop()
        stack.extend(node.get("children", []))
        name = node.get("nodeName", "")
        match = re.search(r"BatchScan \S+?\.(\w+)$", name.strip())
        if match and match.group(1) in tables:
            ids = {
                METRICS[m["name"]]: m["accumulatorId"]
                for m in node.get("metrics", [])
                if m["name"] in METRICS
            }
            found.append((match.group(1), ids, node.get("simpleString", "")))
    return found


def analyse(label, event_log, tables):
    """One row per physical BatchScan of the given tables (the last plan of each SQL execution;
    a scan inside a cached DataFrame appears in later plans with the same metrics: counted once)."""
    plans, values = {}, defaultdict(int)
    for e in events(event_log):
        kind = e["Event"]
        if kind.endswith("SQLExecutionStart") or kind.endswith(
            "SQLAdaptiveExecutionUpdate"
        ):
            plans[e["executionId"]] = e["sparkPlanInfo"]
        elif kind.endswith("DriverAccumUpdates"):
            for acc_id, value in e["accumUpdates"]:
                values[acc_id] += value
        elif kind == "SparkListenerTaskEnd":
            for acc in e.get("Task Info", {}).get("Accumulables", []):
                if (
                    isinstance(acc.get("Update"), (int, str))
                    and str(acc.get("Update")).lstrip("-").isdigit()
                ):
                    values[acc["ID"]] += int(acc["Update"])
    rows, seen = [], set()
    for exec_id in sorted(plans):
        for table, ids, text in scan_nodes(plans[exec_id], tables):
            if tuple(sorted(ids.values())) in seen:
                continue
            seen.add(tuple(sorted(ids.values())))
            row = {"app": label, "sql": exec_id, "table": table}
            row.update({col: values.get(ids.get(col), 0) for col in METRICS.values()})
            filters = re.search(r", filters=(.*?), runtimeFilters=", text)
            row["filters"] = (filters.group(1) if filters else "")[:300]
            rows.append(row)
    return rows


def main():
    parser = argparse.ArgumentParser(
        description="Iceberg scan metrics from Spark event logs"
    )
    parser.add_argument("--out", required=True, help="file name without extension")
    parser.add_argument(
        "--out-dir", type=Path, required=True, help="folder for the .md"
    )
    parser.add_argument("--app", action="append", required=True, help="LABEL=EVENTLOG")
    parser.add_argument(
        "--table", action="append", default=None, help="table name (repeatable)"
    )
    args = parser.parse_args()
    tables = set(args.table or ["events", "order_lines"])

    # Every BatchScan of the chosen tables, per application
    rows = []
    for item in args.app:
        label, log = item.split("=", 1)
        rows += analyse(label, log, tables)

    # Markdown table, plus a total per application and table
    cols = [
        "app",
        "sql",
        "table",
        "files_read",
        "files_skipped",
        "bytes_read",
        "rows_out",
        "filters",
    ]
    lines = [
        f"# Scan metrics: {args.out}",
        "",
        "Read from the Spark event logs " + ", ".join(f"`{a}`" for a in args.app) + ".",
        "One row per Iceberg BatchScan in the last (adaptive) plan of each SQL execution; a scan",
        "inside a cached DataFrame that reappears in a later plan is counted once.",
        "files_read / files_skipped / bytes_read are Iceberg's scan-planning metrics",
        "(number of result data files, number of skipped data files, total data file size); rows_out is the rows the",
        "scan returned. filters is the filter text Spark shows for the scan (pushed to Iceberg).",
        "",
        "| " + " | ".join(cols) + " |",
        "|" + "---|" * len(cols),
    ]
    lines += [
        "| " + " | ".join(str(r[c]).replace("|", "/") for c in cols) + " |"
        for r in rows
    ]
    totals = defaultdict(lambda: defaultdict(int))
    for r in rows:
        for c in ("files_read", "files_skipped", "bytes_read", "rows_out"):
            totals[(r["app"], r["table"])][c] += r[c]
    lines += [
        "",
        "## Totals per application and table",
        "",
        "| app | table | scans | files_read | files_skipped | bytes_read | rows_out |",
        "|---|---|---|---|---|---|---|",
    ]
    for (app, table), t in totals.items():
        scans = sum(1 for r in rows if r["app"] == app and r["table"] == table)
        lines.append(
            f"| {app} | {table} | {scans} | {t['files_read']} | {t['files_skipped']} | "
            f"{t['bytes_read']} | {t['rows_out']} |"
        )
    args.out_dir.mkdir(parents=True, exist_ok=True)
    (args.out_dir / f"{args.out}.md").write_text(
        "\n".join(lines) + "\n", encoding="utf-8"
    )
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main())
