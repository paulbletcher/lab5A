"""Summarise the cluster-question CSV of a dataset as a readable table, with the fingerprint checks.

Per engine setting and copies: runs (timed + warm-ups), median and worst wall seconds of
the successful timed runs, median engine query seconds, peak memory (container anonymous
memory and process-tree RSS), exit codes, and whether the fingerprint is right.
Fingerprint right: at copies 1 it equals the curated events table's; at copies N every
successful run agrees and has N times the result rows and events of copies 1.
Usage: python summarize.py --dataset dev|history   (exit 1 if a check fails)
"""

import argparse
import csv
import statistics
import sys
from collections import defaultdict
from pathlib import Path

WORK = Path("/home/jovyan/work")


def references(ok):
    """The right (fingerprint, rows, events) per copies value, and the problems found."""
    problems, refs = [], {}
    curated = {
        (r["fingerprint"], r["result_rows"], r["events"])
        for r in ok
        if r["engine"] == "curated"
    }
    if len(curated) != 1:
        problems.append(f"{len(curated)} curated reference results (need exactly 1)")
    else:
        refs[1] = next(iter(curated))
    by_copies = defaultdict(set)
    for r in ok:
        if r["engine"] != "curated":
            by_copies[int(r["copies"])].add(
                (r["fingerprint"], r["result_rows"], r["events"])
            )
    for copies, found in sorted(by_copies.items()):
        if copies == 1:
            if 1 in refs and found != {refs[1]}:
                problems.append("copies 1 does not match the curated events table")
            continue
        if len(found) != 1:
            problems.append(f"copies {copies}: {len(found)} different results")
            continue
        fp, rows, events = next(iter(found))
        if 1 in refs and (int(rows), int(events)) != (
            copies * int(refs[1][1]),
            copies * int(refs[1][2]),
        ):
            problems.append(
                f"copies {copies}: {rows} rows / {events} events, not {copies} x copies 1"
            )
            continue
        refs[copies] = (fp, rows, events)
    return refs, problems


def main():
    parser = argparse.ArgumentParser(description="Summarise the cluster-question runs")
    parser.add_argument("--dataset", choices=["dev", "history"], required=True)
    args = parser.parse_args()
    with open(
        WORK / "evidence" / "phase4" / f"cluster_question_{args.dataset}.csv",
        encoding="utf-8",
    ) as f:
        rows = list(csv.DictReader(f))
    ok = [r for r in rows if r["exit_code"] == "0" and r["fingerprint"]]
    refs, problems = references(ok)

    # One line per engine setting and copies
    groups = defaultdict(list)
    for r in rows:
        groups[(r["setting"], int(r["copies"]))].append(r)
    print(f"cluster question, dataset {args.dataset}: {len(rows)} runs recorded")
    print(
        f"{'setting':<22} {'copies':>6} {'runs':>8} {'median s':>9} {'worst s':>8} {'query s':>8} "
        f"{'peak anon MB':>12} {'peak RSS MB':>11} {'exit codes':<10} {'rows':>6} {'events':>11} "
        f"{'fingerprint':<16} {'OK':<3}"
    )
    for (setting, copies), runs in sorted(groups.items()):
        timed = [r for r in runs if r["run"] != "warmup"]
        warm = len(runs) - len(timed)
        good = [r for r in timed if r["exit_code"] == "0"]
        walls = [float(r["wall_s"]) for r in good]
        queries = [float(r["query_s"]) for r in good if r["query_s"]]
        anon = max(
            (
                int(r["peak_container_anon_mb"])
                for r in runs
                if r["peak_container_anon_mb"]
            ),
            default=0,
        )
        rss = max(
            (int(r["peak_tree_rss_mb"]) for r in runs if r["peak_tree_rss_mb"]),
            default=0,
        )
        prints = {r["fingerprint"] for r in runs if r["fingerprint"]}
        found = {
            (r["fingerprint"], r["result_rows"], r["events"])
            for r in runs
            if r["fingerprint"]
        }
        right = (
            "-"
            if not found
            else "yes"
            if copies in refs and found == {refs[copies]}
            else "NO"
        )
        last = next((r for r in reversed(runs) if r["fingerprint"]), runs[-1])
        nan = float("nan")
        print(
            f"{setting:<22} {copies:>6} {f'{len(timed)}+{warm}w' if warm else str(len(timed)):>8} "
            f"{statistics.median(walls) if walls else nan:>9.1f} {max(walls) if walls else nan:>8.1f} "
            f"{statistics.median(queries) if queries else nan:>8.1f} {anon:>12} {rss:>11} "
            f"{','.join(sorted({r['exit_code'] for r in runs})):<10} "
            f"{last['result_rows'] or '-':>6} {last['events'] or '-':>11} "
            f"{' / '.join(sorted(p[:16] for p in prints)) or '-':<16} {right:<3}"
        )

    # Notes stored with the runs, and runs that did not succeed
    notes = sorted(
        {(r["setting"], r["copies"], r["note"]) for r in rows if r.get("note")}
    )
    for setting, copies, note in notes:
        print(f"note {setting} x{copies}: {note}")
    failed = [
        f"{r['setting']} x{r['copies']} {r['run']} (exit {r['exit_code']})"
        for r in rows
        if r["exit_code"] != "0"
    ]
    if failed:
        print(
            "runs that did not succeed (137 = killed by the kernel): "
            + ", ".join(failed)
        )
    wrong = [
        f"{s} x{c}"
        for (s, c), runs in groups.items()
        for r in runs
        if r["fingerprint"]
        and (
            c not in refs
            or (r["fingerprint"], r["result_rows"], r["events"]) != refs[c]
        )
    ]
    if wrong:
        problems.append("wrong fingerprint in " + ", ".join(sorted(set(wrong))))
    print("CHECKS " + ("PASS" if not problems else "FAIL: " + "; ".join(problems)))
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
