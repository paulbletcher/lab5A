"""Seconds each Spark run of the cluster question spent listing the raw files.

For every Spark row of the CSV: the listing job's stage in the run's event log (Spark
defaults: one 'parquet at ...' stage with one task per file path, run before the query),
and the driver-side listing Spark reports in its stderr ('It took N ms to list leaf
files for M paths'; with spark_tuned all listing happens there). The event-log name in
the CSV is the run's name in the history server.
Usage: python listing_seconds.py --dataset dev|history
"""

import argparse
import csv
import io
import json
import re
import sys
from pathlib import Path

import zstandard

WORK = Path("/home/jovyan/work")
EVENTS = Path("/home/jovyan/lake/spark-events")


def listing_stages(event_log):
    """(stage name, tasks, seconds) of every 'parquet at' stage in a rolling, zstd event log."""
    stages = []
    for part in sorted((EVENTS / event_log).glob("events_*")):
        with open(part, "rb") as raw:
            stream = zstandard.ZstdDecompressor().stream_reader(
                raw, read_across_frames=True
            )
            for line in io.TextIOWrapper(stream, encoding="utf-8"):
                event = json.loads(line)
                if event.get("Event") != "SparkListenerStageCompleted":
                    continue
                info = event["Stage Info"]
                if info["Stage Name"].startswith("parquet at"):
                    stages.append(
                        (
                            info["Stage Name"],
                            info["Number of Tasks"],
                            (info["Completion Time"] - info["Submission Time"]) / 1000,
                        )
                    )
    return stages


def driver_listing(err_file):
    """Seconds and paths of the driver-side listings reported in the run's stderr."""
    text = (
        err_file.read_text(encoding="utf-8", errors="replace")
        if err_file.exists()
        else ""
    )
    found = [
        (int(ms), int(paths))
        for ms, paths in re.findall(
            r"It took (\d+) ms to list leaf files for (\d+) paths", text
        )
    ]
    return sum(ms for ms, _ in found) / 1000, sum(p for _, p in found)


def main():
    parser = argparse.ArgumentParser(description="Listing seconds of the Spark runs")
    parser.add_argument("--dataset", choices=["dev", "history"], required=True)
    args = parser.parse_args()
    with open(
        WORK / "evidence" / "phase4" / f"cluster_question_{args.dataset}.csv",
        encoding="utf-8",
    ) as f:
        rows = [r for r in csv.DictReader(f) if r["engine"] == "spark"]

    # One line per Spark run: listing stage (event log) and driver listing (stderr)
    print(
        f"{'setting':<16} {'copies':>6} {'run':<7} {'event log':<34} {'listing stage s':>15} "
        f"{'tasks':>6} {'driver listing s':>16} {'paths':>6} {'wall s':>7}"
    )
    for r in rows:
        stages = listing_stages(r["event_log"]) if r["event_log"] else []
        label = f"{r['dataset']}_{r['setting']}_x{r['copies']}_{r['run']}"
        seconds, paths = driver_listing(
            WORK / "logs" / "cluster_question" / f"{label}.err"
        )
        print(
            f"{r['setting']:<16} {r['copies']:>6} {r['run']:<7} {r['event_log'] or '-':<34} "
            f"{sum(s for _, _, s in stages):>15.1f} {sum(t for _, t, _ in stages):>6} "
            f"{seconds:>16.1f} {paths:>6} {float(r['wall_s']):>7.1f}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
