"""Tuning screen: run one job once, measure it, and append one row to the screening CSV.

Runs a job with spark-submit exactly as rebuild.sh does (settings come only from
common.get_spark and spark-defaults.conf), and records wall seconds, exit code, peak
memory (container anonymous memory and process-tree RSS, sampled every 0.2 s), the
Spark event-log name, the events table's current snapshot after the run, and, from the
event log, the times of the stages that carry the work of ingest_events:
  listing      the Spark job that lists the raw file paths ('parquet at', no scan)
  read_shuffle the raw scan and the shuffle by event_id for deduplication
  window_cache the sort, window and build of the persisted `flagged` DataFrame
  write_shuffle the read of that cache and the shuffle for the table's distribution
  write        the stage that writes the data files
With --summarize it prints the screening table instead (one line per row and job); with
--reclassify it recomputes the stage columns of every recorded row from its event log.
--conf KEY=VALUE (repeatable) passes a setting to spark-submit for this run only (for a setting
get_spark does not set itself); --csv chooses the screening file (default: the Phase 4 file of
the dataset); --against baseline judges every row against row 0 instead of the row before.
Usage: python screen_run.py --dataset D --row N --change TEXT --job JOB [--month M] --run R
                            [--conf KEY=VALUE ...] [--csv PATH]
       python screen_run.py --dataset D --summarize [--csv PATH] [--against previous|baseline]
       python screen_run.py --dataset D --reclassify [--csv PATH]
"""

import argparse
import csv
import datetime
import json
import re
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

import psutil

sys.path.insert(0, str(Path(__file__).parent))
import measure
import stage_analysis

WORK = Path("/home/jovyan/work")
WAREHOUSE = Path("/home/jovyan/lake/warehouse")
NAMESPACE = {"dev": "kloudkart_dev", "history": "kloudkart"}
ROLES = ["listing", "read_shuffle", "window_cache", "write_shuffle", "write"]
FIELDS = (
    [
        "dataset",
        "row",
        "change",
        "job",
        "month",
        "run",
        "started_utc",
        "wall_s",
        "exit_code",
        "peak_container_anon_mb",
        "peak_tree_rss_mb",
        "event_log",
        "events_snapshot",
    ]
    + [f"{r}_s" for r in ROLES]
    + ["stage_ids", "shuffle_write_mb", "spill_disk_mb", "gc_s"]
)
# What each row claims; the summary judges it against the row before
CLAIMS = {
    "1": "listing on the driver removes the ~57-72 s listing job (not screened on the month run)",
    "2": "a file number instead of the path makes the shuffle, cache and write stages faster",
    "3": "AQE may coalesce cached plans: fewer tiny tasks, faster build_promo_performance",
    "4": "an uncompressed in-memory cache is cheaper to build and read",
}


def csv_path(args):
    """The screening file: --csv, or the Phase 4 file of the dataset."""
    return (
        args.csv
        or WORK / "evidence" / "phase4" / "tuning" / f"screening_{args.dataset}.csv"
    )


def current_snapshot(dataset, table):
    """The table's current snapshot id, from its newest Iceberg metadata file (no Spark)."""
    meta = WAREHOUSE / NAMESPACE[dataset] / table / "metadata"
    version = (meta / "version-hint.text").read_text().strip()
    return json.loads((meta / f"v{version}.metadata.json").read_text()).get(
        "current-snapshot-id"
    )


def stage_roles(event_log):
    """Seconds and stage id of each work-carrying stage of ingest_events, from its event log."""
    rows, _ = stage_analysis.analyse("job", event_log)
    found = {}

    def pick(role, matches, key="duration_s"):
        if matches:
            best = max(matches, key=lambda r: r[key])
            found[role] = (best["duration_s"], best["stage"])

    ops = lambda r: r["operators"]
    pick(
        "listing",
        [
            r
            for r in rows
            if r["name"].startswith("parquet at") and "Scan" not in ops(r)
        ],
    )
    pick("read_shuffle", [r for r in rows if "Scan parquet" in ops(r)])
    pick(
        "window_cache",
        [
            r
            for r in rows
            if "Window" in ops(r)
            and "InMemoryTableScan" not in ops(r)
            and "Scan parquet" not in ops(r)
        ],
    )
    pick(
        "write_shuffle",
        [
            r
            for r in rows
            if "InMemoryTableScan" in ops(r) and r["shuffle_write_mb"] > 0
        ],
        key="shuffle_write_mb",
    )
    # The write reads the distribution shuffle and nothing else (with cached-plan coalescing on,
    # the window stage starts with AQEShuffleRead too, so it is excluded by its Window)
    pick(
        "write",
        [
            r
            for r in rows
            if ops(r).startswith("AQEShuffleRead")
            and r["shuffle_read_mb"] > 0
            and "Window" not in ops(r)
            and "InMemoryTableScan" not in ops(r)
        ],
        key="shuffle_read_mb",
    )
    totals = {
        "shuffle_write_mb": round(sum(r["shuffle_write_mb"] for r in rows), 1),
        "spill_disk_mb": round(sum(r["spill_disk_mb"] for r in rows), 1),
        "gc_s": round(sum(r["gc_s"] for r in rows), 1),
    }
    return found, totals


def run(args):
    """Run the job once, measure it and append its row."""
    # Run logs: work/logs/screening/, or with --csv a subfolder named after it (so a new screening
    # never overwrites the run logs of an earlier one with the same row numbers)
    log_dir = WORK / "logs" / "screening"
    if args.csv:
        log_dir = log_dir / args.csv.stem
    log_dir.mkdir(parents=True, exist_ok=True)
    label = f"{args.dataset}_row{args.row}_{args.job}_{args.run}"
    command = ["spark-submit", "--py-files", str(WORK / "jobs" / "common.py")]
    for setting in args.conf:
        command += ["--conf", setting]
    command += [str(WORK / "jobs" / f"{args.job}.py"), "--dataset", args.dataset]
    if args.month:
        command += ["--month", args.month]

    # Run, sampling memory every 0.2 s until the job exits
    started = datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    peak = {"rss": 0, "anon": 0}
    t0 = time.perf_counter()
    with open(log_dir / f"{label}.log", "w", encoding="utf-8") as out:
        child = subprocess.Popen(command, stdout=out, stderr=subprocess.STDOUT)
        proc, done = psutil.Process(child.pid), threading.Event()

        def sample():
            while not done.is_set():
                peak["rss"] = max(peak["rss"], measure.tree_rss(proc))
                peak["anon"] = max(peak["anon"], measure.container_anon() or 0)
                done.wait(0.2)

        sampler = threading.Thread(target=sample, daemon=True)
        sampler.start()
        code = child.wait()
        wall = time.perf_counter() - t0
        done.set()
        sampler.join()
    exit_code = 128 - code if code < 0 else code

    # Event log, stage roles and the events snapshot the run left
    text = (log_dir / f"{label}.log").read_text(encoding="utf-8", errors="replace")
    logged = re.search(r"Logging events to file:\S*/spark-events/([^/\s]+)", text)
    event_log = logged.group(1) if logged else ""
    roles, totals = (
        stage_roles(event_log)
        if event_log and args.job == "ingest_events"
        else ({}, {})
    )
    row = {
        "dataset": args.dataset,
        "row": args.row,
        "change": args.change,
        "job": args.job,
        "month": args.month or "",
        "run": args.run,
        "started_utc": started,
        "wall_s": f"{wall:.1f}",
        "exit_code": exit_code,
        "peak_container_anon_mb": round(peak["anon"] / measure.MB),
        "peak_tree_rss_mb": round(peak["rss"] / measure.MB),
        "event_log": event_log,
        "events_snapshot": current_snapshot(args.dataset, "events"),
        **{f"{r}_s": roles[r][0] if r in roles else "" for r in ROLES},
        "stage_ids": " ".join(f"{r}={roles[r][1]}" for r in ROLES if r in roles),
        **{k: totals.get(k, "") for k in ("shuffle_write_mb", "spill_disk_mb", "gc_s")},
    }

    # Append (header if new) and show
    path = csv_path(args)
    new_file = not path.exists()
    with open(path, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        if new_file:
            writer.writeheader()
        writer.writerow(row)
    print(
        f"{label}: exit {exit_code}, {wall:.1f} s, peak anon {row['peak_container_anon_mb']} MB, "
        f"{event_log}, "
        + ", ".join(f"{r} {roles[r][0]} s" for r in ROLES if r in roles),
        flush=True,
    )
    return exit_code


def reclassify(args):
    """Recompute the stage columns of every ingest_events row from its event log."""
    path = csv_path(args)
    with open(path, encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    for r in rows:
        if r["job"] == "ingest_events" and r["event_log"]:
            roles, totals = stage_roles(r["event_log"])
            r.update({f"{x}_s": roles[x][0] if x in roles else "" for x in ROLES})
            r["stage_ids"] = " ".join(f"{x}={roles[x][1]}" for x in ROLES if x in roles)
            r.update(
                {k: totals[k] for k in ("shuffle_write_mb", "spill_disk_mb", "gc_s")}
            )
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    print(f"reclassified {len(rows)} rows of {path.name}")
    return 0


def summarize(args):
    """The screening table: per row and job, timings, memory, stage medians and the verdict."""
    path = csv_path(args)
    with open(path, encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    groups = {}
    for r in rows:
        groups.setdefault((r["job"], r["row"]), []).append(r)

    def med(values):
        values = [float(v) for v in values if v not in ("", None)]
        return statistics.median(values) if values else None

    def fmt(x):
        return "-" if x is None else f"{x:.1f}"

    print(f"tuning screen, dataset {args.dataset}: {len(rows)} runs")
    print(
        f"{'job':<24} {'row':>3} {'change':<44} {'runs':>4} {'median s':>8} {'worst s':>7} "
        f"{'excl list s':>11} {'peak MB':>7} "
        + " ".join(f"{r:>13}" for r in ROLES)
        + f" {'exit':<5} hypothesis held?"
    )
    previous = {}
    for (job, row_no), runs in sorted(
        groups.items(), key=lambda g: (g[0][0], int(g[0][1]))
    ):
        ok = [r for r in runs if r["exit_code"] == "0"]
        walls = [float(r["wall_s"]) for r in ok]
        excl = [float(r["wall_s"]) - float(r["listing_s"] or 0) for r in ok]
        verdict = "baseline" if row_no == "0" else "-"
        other = (
            "the row before" if args.against == "previous" else "the baseline (row 0)"
        )
        if row_no != "0" and job in previous and excl:
            prev = previous[job]
            if max(excl) < min(prev):
                verdict = f"yes: every run faster than every run of {other}"
            elif min(excl) > max(prev):
                verdict = f"no: every run slower than every run of {other}"
            else:
                verdict = f"inconclusive: run ranges overlap {other}"
        # The reference for the next row: the row before, or only ever row 0
        if excl and (args.against == "previous" or row_no == "0"):
            previous[job] = excl
        print(
            f"{job:<24} {row_no:>3} {runs[0]['change'][:44]:<44} {len(runs):>4} "
            f"{fmt(med(walls)):>8} {fmt(max(walls) if walls else None):>7} {fmt(med(excl)):>11} "
            f"{max(int(r['peak_container_anon_mb']) for r in runs):>7} "
            + " ".join(f"{fmt(med(r[f'{x}_s'] for r in ok)):>13}" for x in ROLES)
            + f" {','.join(sorted({r['exit_code'] for r in runs})):<5} {verdict}"
        )
    print(
        "excl list s = wall seconds minus the listing stage, so row 2 is judged without row 1's change;"
        " verdicts compare these."
    )
    # The Phase 4 claims belong to the Phase 4 file only
    if not args.csv:
        for row_no, claim in CLAIMS.items():
            print(f"claim row {row_no}: {claim}")
    print("event logs per row and job:")
    for (job, row_no), runs in sorted(
        groups.items(), key=lambda g: (g[0][0], int(g[0][1]))
    ):
        print(
            f"  {job} row {row_no}: "
            + ", ".join(
                f"run {r['run']} {r['event_log']} ({r['stage_ids']})"
                if r["stage_ids"]
                else f"run {r['run']} {r['event_log']}"
                for r in runs
            )
        )
    return 0


def main():
    parser = argparse.ArgumentParser(
        description="Tuning screen: one measured run, or the summary"
    )
    parser.add_argument("--dataset", choices=["dev", "history"], required=True)
    parser.add_argument("--summarize", action="store_true")
    parser.add_argument("--reclassify", action="store_true")
    parser.add_argument("--row")
    parser.add_argument("--change", default="")
    parser.add_argument("--job", choices=["ingest_events", "build_promo_performance"])
    parser.add_argument("--month")
    parser.add_argument("--run")
    parser.add_argument(
        "--conf", action="append", default=[], help="KEY=VALUE for spark-submit"
    )
    parser.add_argument(
        "--csv", type=Path, help="screening file (default: the Phase 4 file)"
    )
    parser.add_argument(
        "--against",
        choices=["previous", "baseline"],
        default="previous",
        help="judge each row against the row before (default) or row 0",
    )
    args = parser.parse_args()
    if args.summarize:
        return summarize(args)
    if args.reclassify:
        return reclassify(args)
    if not (args.row and args.job and args.run):
        parser.error("--row, --job and --run are needed for a run")
    return run(args)


if __name__ == "__main__":
    sys.exit(main())
