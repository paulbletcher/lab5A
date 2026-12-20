"""Per-stage analysis of finished Spark applications, read from their event logs (no Spark needed).

For each completed stage: job, duration, task count, input bytes and records, shuffle read
and write, memory and disk spill, GC time, the operators it ran (RDD scopes), and task-time
skew (median, p95 and max task duration, max/median) plus record skew (max/median records
read per task). Also the effective SQL settings recorded at application start.
Writes a Markdown table and a CSV.
Usage: python stage_analysis.py --out NAME --app LABEL=EVENTLOG [--app LABEL=EVENTLOG ...]
       [--out-dir FOLDER]   (default: work/evidence/phase4/tuning)
"""

import argparse
import csv
import io
import json
import statistics
import sys
from collections import defaultdict
from pathlib import Path

import zstandard

EVENTS = Path("/home/jovyan/lake/spark-events")
OUT_DIR = Path("/home/jovyan/work/evidence/phase4/tuning")
MB = 1024 * 1024
SETTINGS = [
    "spark.sql.shuffle.partitions",
    "spark.sql.adaptive.enabled",
    "spark.sql.adaptive.coalescePartitions.enabled",
    "spark.sql.adaptive.coalescePartitions.minPartitionSize",
    "spark.sql.adaptive.advisoryPartitionSizeInBytes",
    "spark.sql.adaptive.skewJoin.enabled",
    "spark.sql.files.maxPartitionBytes",
    "spark.sql.files.openCostInBytes",
    "spark.sql.sources.parallelPartitionDiscovery.threshold",
    "spark.sql.autoBroadcastJoinThreshold",
    "spark.driver.memory",
    "spark.master",
    "spark.default.parallelism",
]


def events(event_log):
    """Every event of a rolling, zstd-compressed event log, in order."""
    for part in sorted((EVENTS / event_log).glob("events_*")):
        with open(part, "rb") as raw:
            stream = zstandard.ZstdDecompressor().stream_reader(
                raw, read_across_frames=True
            )
            for line in io.TextIOWrapper(stream, encoding="utf-8"):
                yield json.loads(line)


def pct(values, q):
    """The q-quantile (0..1) of a list, nearest rank."""
    ordered = sorted(values)
    return ordered[
        min(len(ordered) - 1, max(0, int(round(q * len(ordered) + 0.5)) - 1))
    ]


def analyse(label, event_log):
    """Stage rows and the recorded settings of one application."""
    tasks = defaultdict(list)
    stage_job, stages, props, sql_desc, job_sql = {}, [], {}, {}, {}
    for e in events(event_log):
        kind = e["Event"]
        if kind == "SparkListenerEnvironmentUpdate":
            props = dict(e.get("Spark Properties", {}))
        elif kind.endswith("SQLExecutionStart"):
            sql_desc[str(e["executionId"])] = e["description"]
        elif kind == "SparkListenerJobStart":
            for sid in e["Stage IDs"]:
                stage_job[sid] = e["Job ID"]
            job_sql[e["Job ID"]] = e.get("Properties", {}).get("spark.sql.execution.id")
        elif kind == "SparkListenerTaskEnd" and e.get("Task Metrics"):
            m, info = e["Task Metrics"], e["Task Info"]
            sr, sw = (
                m.get("Shuffle Read Metrics", {}),
                m.get("Shuffle Write Metrics", {}),
            )
            tasks[(e["Stage ID"], e["Stage Attempt ID"])].append(
                {
                    "ms": info["Finish Time"] - info["Launch Time"],
                    "in_bytes": m.get("Input Metrics", {}).get("Bytes Read", 0),
                    "in_records": m.get("Input Metrics", {}).get("Records Read", 0),
                    "sr_bytes": sr.get("Remote Bytes Read", 0)
                    + sr.get("Local Bytes Read", 0),
                    "sr_records": sr.get("Total Records Read", 0),
                    "sw_bytes": sw.get("Shuffle Bytes Written", 0),
                    "mem_spill": m.get("Memory Bytes Spilled", 0),
                    "disk_spill": m.get("Disk Bytes Spilled", 0),
                    "gc_ms": m.get("JVM GC Time", 0),
                }
            )
        elif kind == "SparkListenerStageCompleted":
            stages.append(e["Stage Info"])

    rows = []
    for s in sorted(stages, key=lambda s: s["Submission Time"]):
        t = tasks[(s["Stage ID"], s["Stage Attempt ID"])]
        if not t:
            continue
        ms = [x["ms"] for x in t]
        recs = [x["in_records"] + x["sr_records"] for x in t]
        med, rec_med = statistics.median(ms), statistics.median(recs)
        scopes = []
        for rdd in sorted(s.get("RDD Info", []), key=lambda r: r["RDD ID"]):
            name = json.loads(rdd["Scope"])["name"] if rdd.get("Scope") else rdd["Name"]
            if name not in scopes:
                scopes.append(name)
        job = stage_job.get(s["Stage ID"])
        rows.append(
            {
                "app": label,
                "job": job,
                "sql": sql_desc.get(str(job_sql.get(job)), "")[:40],
                "stage": s["Stage ID"],
                "name": s["Stage Name"][:50],
                "tasks": len(t),
                "duration_s": round(
                    (s["Completion Time"] - s["Submission Time"]) / 1000, 1
                ),
                "input_mb": round(sum(x["in_bytes"] for x in t) / MB, 1),
                "input_records": sum(x["in_records"] for x in t),
                "shuffle_read_mb": round(sum(x["sr_bytes"] for x in t) / MB, 1),
                "shuffle_write_mb": round(sum(x["sw_bytes"] for x in t) / MB, 1),
                "spill_memory_mb": round(sum(x["mem_spill"] for x in t) / MB, 1),
                "spill_disk_mb": round(sum(x["disk_spill"] for x in t) / MB, 1),
                "gc_s": round(sum(x["gc_ms"] for x in t) / 1000, 1),
                "task_s_median": round(med / 1000, 2),
                "task_s_p95": round(pct(ms, 0.95) / 1000, 2),
                "task_s_max": round(max(ms) / 1000, 2),
                "time_skew": round(max(ms) / med, 1) if med else "",
                "record_skew": round(max(recs) / rec_med, 1) if rec_med else "",
                "operators": " > ".join(scopes),
            }
        )
    return rows, {k: props.get(k, "(default)") for k in SETTINGS}


def main():
    parser = argparse.ArgumentParser(
        description="Per-stage analysis from Spark event logs"
    )
    parser.add_argument("--out", required=True, help="file name without extension")
    parser.add_argument("--app", action="append", required=True, help="LABEL=EVENTLOG")
    parser.add_argument(
        "--out-dir", type=Path, default=OUT_DIR, help="folder for the .md and .csv"
    )
    args = parser.parse_args()
    out_dir = args.out_dir

    # Analyse every application
    rows, settings = [], {}
    for item in args.app:
        label, log = item.split("=", 1)
        app_rows, settings[label] = analyse(label, log)
        rows += app_rows

    # CSV with every column, Markdown with the readable ones
    out_dir.mkdir(parents=True, exist_ok=True)
    with open(out_dir / f"{args.out}.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    cols = [
        "app",
        "job",
        "stage",
        "tasks",
        "duration_s",
        "input_mb",
        "shuffle_read_mb",
        "shuffle_write_mb",
        "spill_memory_mb",
        "spill_disk_mb",
        "gc_s",
        "task_s_median",
        "task_s_p95",
        "task_s_max",
        "time_skew",
        "record_skew",
        "operators",
    ]
    lines = [
        f"# Stage analysis: {args.out}",
        "",
        "Read from the Spark event logs " + ", ".join(f"`{a}`" for a in args.app) + ".",
        "Durations are stage wall time; task times are launch to finish; skew = max / median.",
        "Record skew compares records read per task (input + shuffle). Stages that Spark",
        "skipped (reused shuffle output) are not listed.",
        "",
        "| " + " | ".join(cols) + " |",
        "|" + "---|" * len(cols),
    ]
    lines += ["| " + " | ".join(str(r[c])[:160] for c in cols) + " |" for r in rows]
    lines += [
        "",
        "## Settings recorded at application start",
        "",
        "| setting | " + " | ".join(settings) + " |",
        "|---|" + "---|" * len(settings),
    ]
    lines += [
        f"| {k} | " + " | ".join(settings[a][k] for a in settings) + " |"
        for k in SETTINGS
    ]
    lines += ["", "(default) = not set anywhere, so Spark's built-in default applies."]
    (out_dir / f"{args.out}.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))
    return 0


if __name__ == "__main__":
    sys.exit(main())
