"""Wall-clock spans of the Spark jobs and SQL executions of finished applications, read from their
event logs (no Spark needed).

Stage durations overlap when jobs run at the same time, so summing them overstates the time a
step takes; this prints when each job and SQL execution started and ended, in seconds from the
application's start, with the code line that triggered it.
Usage: python job_spans.py EVENTLOG [EVENTLOG ...]
"""

import io
import json
import sys
from pathlib import Path

import zstandard

EVENTS = Path("/home/jovyan/lake/spark-events")


def events(event_log):
    """Every event of a rolling, zstd-compressed event log, in order."""
    for part in sorted((EVENTS / event_log).glob("events_*")):
        with open(part, "rb") as raw:
            stream = zstandard.ZstdDecompressor().stream_reader(
                raw, read_across_frames=True
            )
            for line in io.TextIOWrapper(stream, encoding="utf-8"):
                yield json.loads(line)


def spans(event_log):
    """Print the application span, then every job and SQL execution with start, end and length."""
    jobs, sql, start, end = {}, {}, None, None
    for e in events(event_log):
        kind = e["Event"]
        if kind == "SparkListenerApplicationStart":
            start = e["Timestamp"]
        elif kind == "SparkListenerApplicationEnd":
            end = e["Timestamp"]
        elif kind.endswith("SQLExecutionStart"):
            sql[e["executionId"]] = [e["description"][:80], e["time"], None]
        elif kind.endswith("SQLExecutionEnd"):
            sql[e["executionId"]][2] = e["time"]
        elif kind == "SparkListenerJobStart":
            sql_id = e.get("Properties", {}).get("spark.sql.execution.id")
            jobs[e["Job ID"]] = [e["Submission Time"], None, sql_id]
        elif kind == "SparkListenerJobEnd":
            jobs[e["Job ID"]][1] = e["Completion Time"]

    # Seconds from the application start
    def s(ms):
        return (ms - start) / 1000 if ms else float("nan")

    print(f"== {event_log}: application span {s(end):.1f} s")
    for job_id, (begin, finish, sql_id) in sorted(jobs.items()):
        print(
            f"job {job_id:4} {s(begin):7.1f} - {s(finish):7.1f}  {s(finish) - s(begin):6.1f} s  sql {sql_id}"
        )
    for sql_id, (text, begin, finish) in sorted(sql.items()):
        print(
            f"sql {sql_id:4} {s(begin):7.1f} - {s(finish):7.1f}  {s(finish) - s(begin):6.1f} s  {text}"
        )


def main():
    for event_log in sys.argv[1:]:
        spans(event_log)
    return 0


if __name__ == "__main__":
    sys.exit(main())
