-- Checks on the curated events table after an ingest run.
-- Usage: spark-sql --hivevar ns=lake.kloudkart_dev -f check_events.sql

-- Rows per source era (should add up to the unique event count).
SELECT source_era, count(*) AS events FROM ${ns}.events GROUP BY source_era;

-- Event types (only the five new-platform names should remain).
SELECT event_type, count(*) AS events FROM ${ns}.events GROUP BY event_type ORDER BY event_type;

-- Duplicates left after deduplication (should be 0).
SELECT count(*) - count(DISTINCT event_id) AS leftover_duplicates FROM ${ns}.events;

-- Anonymous shoppers still stored as 0 (should be 0).
SELECT count(*) AS zero_customers FROM ${ns}.events WHERE customer_id = 0;

-- The table's commit history (one overwrite snapshot per run).
SELECT snapshot_id, operation, committed_at FROM ${ns}.events.snapshots;