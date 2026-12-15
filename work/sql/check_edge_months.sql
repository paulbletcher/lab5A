-- Events outside the nominal history window (before 2024-10-01 or from 2026-10-01).
-- Do their sessions start inside the window (sessions crossing midnight)?
-- Usage: spark-sql --hivevar ns=lake.kloudkart_dev -f check_edge_months.sql

-- 1. The edge events: when, which era, which type, which arrival folder.
SELECT date_format(event_ts, 'yyyy-MM-dd') AS event_day, source_era, event_type,
       regexp_extract(source_file, '(ingest_date=[^/]+|year=[^/]+/month=[^/]+)', 1) AS folder,
       count(*) AS events, min(event_ts) AS first_ts, max(event_ts) AS last_ts
FROM ${ns}.events
WHERE event_ts < TIMESTAMP '2024-10-01' OR event_ts >= TIMESTAMP '2026-10-01'
GROUP BY 1, 2, 3, 4 ORDER BY 1, 3;

-- 2. The sessions those events belong to: where does each session start and end?
SELECT session_id, min(event_ts) AS session_start, max(event_ts) AS session_end,
       count(*) AS session_events,
       sum(CASE WHEN event_ts < TIMESTAMP '2024-10-01' OR event_ts >= TIMESTAMP '2026-10-01'
                THEN 1 ELSE 0 END) AS edge_events
FROM ${ns}.events
WHERE session_id IN (SELECT session_id FROM ${ns}.events
                     WHERE event_ts < TIMESTAMP '2024-10-01' OR event_ts >= TIMESTAMP '2026-10-01')
GROUP BY session_id ORDER BY session_start;

-- 3. Summary: how many edge sessions start inside the window.
SELECT count(*) AS edge_sessions,
       sum(CASE WHEN session_start >= TIMESTAMP '2024-10-01'
                 AND session_start < TIMESTAMP '2026-10-01' THEN 1 ELSE 0 END) AS start_inside_window
FROM (SELECT session_id, min(event_ts) AS session_start
      FROM ${ns}.events
      WHERE session_id IN (SELECT session_id FROM ${ns}.events
                           WHERE event_ts < TIMESTAMP '2024-10-01' OR event_ts >= TIMESTAMP '2026-10-01')
      GROUP BY session_id) s;
