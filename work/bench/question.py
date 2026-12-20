"""The "same question" asked of every engine, and what every engine must agree on.

Question: from the raw clickstream exports (both eras), unify names, types and units,
drop invalid rows (missing event_id or event_ts, unknown event_type), keep one row per
event_id (its original arrival: the first valid row by source file, as ingest_events
does), then count events by event date (UTC) and event_type.

Volume: copy 1 is the data as exported. Copies 2..N re-read the same files, suffix
event_id with _c<N> and shift event_ts by (N-1) * SHIFT_DAYS days, so deduplication
keeps them and each copy lands on its own dates.

This module is plain Python (no Spark, no DuckDB) so both engine scripts can share it.
"""

import hashlib
import re
from pathlib import Path

DATA_ROOT = Path("/home/jovyan/data")
EVENT_TYPES = ["view", "search", "add_to_cart", "wishlist", "purchase"]
# Old storefront names for the same event types (as in ingest_events)
OLD_EVENT_TYPES = {"page_view": "view", "cart_add": "add_to_cart"}
# Larger than the span of either dataset, so copies never share an event date
SHIFT_DAYS = 1000


def source_files(dataset):
    """The raw clickstream files of each era, sorted; stop on any file of no known era."""
    root = DATA_ROOT / dataset / "clickstream"
    old, new, unknown = [], [], []
    for path in sorted(root.rglob("*.parquet")):
        folder = path.parent.relative_to(root).as_posix()
        if re.fullmatch(r"year=\d{4}/month=\d{2}", folder):
            old.append(str(path))
        elif re.fullmatch(r"ingest_date=\d{4}-\d{2}-\d{2}", folder):
            new.append(str(path))
        else:
            unknown.append(str(path))
    if unknown:
        raise SystemExit(
            f"{len(unknown)} clickstream file(s) of no known era, e.g. {unknown[0]}"
        )
    return old, new


def suffix(copy):
    """The event_id suffix of a copy ('' for the original)."""
    return "" if copy == 1 else f"_c{copy}"


def shift_days(copy):
    """Days added to event_ts in a copy (0 for the original)."""
    return (copy - 1) * SHIFT_DAYS


def fingerprint(rows):
    """Row count, total events and SHA-256 of the sorted aggregate.

    rows: (event_date as YYYY-MM-DD, event_type, count) in any order.
    """
    lines = sorted(f"{d}|{t}|{int(n)}" for d, t, n in rows)
    digest = hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest()
    return {
        "rows": len(lines),
        "events": sum(int(n) for _, _, n in rows),
        "sha256": digest,
    }


def result_line(fp, query_seconds):
    """The one line every engine script prints; measure.py parses it."""
    return (
        f"RESULT rows={fp['rows']} events={fp['events']} sha256={fp['sha256']} "
        f"query_s={query_seconds:.2f}"
    )
