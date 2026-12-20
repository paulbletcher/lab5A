"""Run one engine command, measure it, and append one row to the cluster-question CSV.

Measures wall seconds (process start to exit, so JVM or Python start-up is included),
the exit code (a process killed by signal N is recorded as 128+N, so 137 = killed,
usually by the kernel for running out of memory), and peak memory sampled every
0.2 s in two ways: the summed RSS of the command's process tree, and the container's
anonymous memory (cgroup v2 memory.stat 'anon', the memory the limit can kill for;
page cache is left out). The engine's RESULT line gives the fingerprint and its own
query seconds. stderr goes to work/logs/cluster_question/; for Spark runs the event-log
name (from that stderr) is recorded so the history server can show the run.
Usage: python measure.py --dataset D --engine E --setting S --copies N --run R
       [--note TEXT] -- command...
"""

import argparse
import csv
import datetime
import os
import re
import subprocess
import sys
import threading
import time
from pathlib import Path

import psutil

WORK = Path("/home/jovyan/work")
CGROUP = Path("/sys/fs/cgroup")
FIELDS = [
    "dataset",
    "engine",
    "setting",
    "copies",
    "run",
    "started_utc",
    "wall_s",
    "query_s",
    "exit_code",
    "peak_tree_rss_mb",
    "peak_container_anon_mb",
    "container_limit_mb",
    "result_rows",
    "events",
    "fingerprint",
    "versions",
    "event_log",
    "note",
]
MB = 1024 * 1024


def container_anon():
    """Anonymous memory of this container's cgroup, in bytes (None if not readable)."""
    try:
        for line in (CGROUP / "memory.stat").read_text().splitlines():
            if line.startswith("anon "):
                return int(line.split()[1])
    except OSError:
        return None
    return None


def container_limit():
    """The container's memory limit, in MB (None if unlimited or not readable)."""
    try:
        value = (CGROUP / "memory.max").read_text().strip()
    except OSError:
        return None
    return None if value == "max" else round(int(value) / MB)


def tree_rss(proc):
    """Summed RSS of a process and all its descendants, in bytes."""
    total = 0
    try:
        for p in [proc] + proc.children(recursive=True):
            try:
                total += p.memory_info().rss
            except psutil.Error:
                pass
    except psutil.Error:
        pass
    return total


def versions():
    """Engine versions for the record."""
    found = []
    spark_home = Path(os.environ.get("SPARK_HOME", "/usr/local/spark"))
    jars = sorted(spark_home.glob("jars/spark-core_*.jar"))
    if jars:
        found.append("spark " + jars[0].stem.split("-")[-1])
    try:
        sys.path.insert(0, str(WORK / "tmp" / "pylib"))
        import duckdb

        found.append("duckdb " + duckdb.__version__)
    except ImportError:
        pass
    return "; ".join(found)


def main():
    parser = argparse.ArgumentParser(description="Measure one engine run")
    for name in ("dataset", "engine", "setting", "run"):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--copies", type=int, required=True)
    parser.add_argument("--note", default="", help="free text kept with the row")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command

    # Where the row and the engine's stderr go
    csv_path = WORK / "evidence" / "phase4" / f"cluster_question_{args.dataset}.csv"
    err_dir = WORK / "logs" / "cluster_question"
    err_dir.mkdir(parents=True, exist_ok=True)
    label = f"{args.dataset}_{args.setting}_x{args.copies}_{args.run}"

    # Start the command and sample memory every 0.2 s until it exits
    started_utc = datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    peak = {"rss": 0, "anon": 0}
    t0 = time.perf_counter()
    with open(err_dir / f"{label}.err", "w", encoding="utf-8") as err:
        child = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=err, text=True)
        proc = psutil.Process(child.pid)
        done = threading.Event()

        def sample():
            while not done.is_set():
                peak["rss"] = max(peak["rss"], tree_rss(proc))
                anon = container_anon()
                if anon is not None:
                    peak["anon"] = max(peak["anon"], anon)
                done.wait(0.2)

        sampler = threading.Thread(target=sample, daemon=True)
        sampler.start()
        output = child.stdout.read()
        code = child.wait()
        wall = time.perf_counter() - t0
        done.set()
        sampler.join()
    exit_code = 128 - code if code < 0 else code
    # Spark's event log, named in its stderr (e.g. eventlog_v2_local-1797448446011)
    logged = re.search(
        r"Logging events to file:\S*/spark-events/([^/\s]+)",
        (err_dir / f"{label}.err").read_text(encoding="utf-8", errors="replace"),
    )

    # The engine's RESULT line (absent if it failed or was killed)
    match = re.search(
        r"RESULT rows=(\d+) events=(\d+) sha256=([0-9a-f]+) query_s=([\d.]+)", output
    )
    row = {
        "dataset": args.dataset,
        "engine": args.engine,
        "setting": args.setting,
        "copies": args.copies,
        "run": args.run,
        "started_utc": started_utc,
        "wall_s": f"{wall:.2f}",
        "query_s": match.group(4) if match else "",
        "exit_code": exit_code,
        "peak_tree_rss_mb": round(peak["rss"] / MB),
        "peak_container_anon_mb": round(peak["anon"] / MB) if peak["anon"] else "",
        "container_limit_mb": container_limit() or "",
        "result_rows": match.group(1) if match else "",
        "events": match.group(2) if match else "",
        "fingerprint": match.group(3) if match else "",
        "versions": versions(),
        "event_log": logged.group(1) if logged else "",
        "note": args.note,
    }

    # Append the row (header if the file is new) and show it
    new_file = not csv_path.exists()
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    with open(csv_path, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        if new_file:
            writer.writeheader()
        writer.writerow(row)
    print(
        f"{label}: exit {exit_code}, wall {wall:.1f} s, query {row['query_s'] or '-'} s, "
        f"peak tree RSS {row['peak_tree_rss_mb']} MB, container anon "
        f"{row['peak_container_anon_mb']} MB, rows {row['result_rows'] or '-'}, "
        f"fingerprint {row['fingerprint'][:16] or '-'}",
        flush=True,
    )
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
