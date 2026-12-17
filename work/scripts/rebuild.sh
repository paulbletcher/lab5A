#!/usr/bin/env bash
# rebuild.sh: rebuild the Kloud Kart curated tables in the one correct order.
#
# Usage (from the repository root, on the host):
#   docker compose exec spark bash /home/jovyan/work/scripts/rebuild.sh <dev|history> [YYYY-MM]
#
# All steps run in one Spark session: one spark-submit of jobs/run_pipeline.py, which runs each
# job's own run() in this order:
# Full run: check_sources, evolve_tables, ingest_reference, ingest_events, ingest_orders,
#           apply_corrections, build_promo_performance, check_tables (status).
# Month run: the same 8 steps, but evolve_tables and ingest_reference are SKIPPED (listed in the
#           summary with 0 s); --month goes to ingest_events, ingest_orders, apply_corrections
#           (the month's lines only) and build_promo_performance (the promotions with a window
#           day in the month only). A month run assumes the table definitions are already up to
#           date: on a new or rebuilt namespace, run a full rebuild first.
# Stops at the first failing step. In work/logs/<run folder>/: pipeline.log (all output, Spark's
# included), NN_<step>.log (each step's job log lines), steps.tsv and summary.txt.

# Stop on any error, on unset variables, and on failures inside pipes
set -euo pipefail

# Fixed locations inside the container
JOBS=/home/jovyan/work/jobs
LOG_ROOT=/home/jovyan/work/logs

# Spark writes one event log per application (one per run) here; the history server reads them
EVENTS_DIR=/home/jovyan/lake/spark-events

# Keep the exact arguments, so the summary records the command that was run
ARGS="$*"

# Print how to call the script, then stop with exit code 2 (bad arguments)
usage() {
  echo "Usage: bash rebuild.sh <dev|history> [YYYY-MM]" >&2
  exit 2
}

# Require one or two arguments
if [[ $# -lt 1 || $# -gt 2 ]]; then
  usage
fi
DATASET=$1
MONTH=${2:-}

# Accept only the two known datasets
case "$DATASET" in
  dev|history) ;;
  *) echo "ERROR: dataset must be 'dev' or 'history', got '$DATASET'" >&2; usage ;;
esac

# If a month is given, it must be a real YYYY-MM month (01 to 12)
if [[ -n "$MONTH" && ! "$MONTH" =~ ^[0-9]{4}-(0[1-9]|1[0-2])$ ]]; then
  echo "ERROR: month must look like 2026-02, got '$MONTH'" >&2
  usage
fi

# Make a log folder for this run, named by UTC time, dataset and month
RUN_ID=$(date -u +%Y%m%dT%H%M%SZ)
LOG_DIR="$LOG_ROOT/${RUN_ID}_${DATASET}${MONTH:+_$MONTH}"
mkdir -p "$LOG_DIR"

# The --month argument, only when a month was given
MONTH_ARGS=()
if [[ -n "$MONTH" ]]; then
  MONTH_ARGS=(--month "$MONTH")
fi

# Name of the newest Spark event log (empty if there is none)
newest_event_log() {
  ls -t "$EVENTS_DIR" 2>/dev/null | head -n 1 || true
}

# Remember the newest event log before the run, to spot the one the run creates
APP_BEFORE=$(newest_event_log)

# Reset bash's built-in timer so the total covers the one spark-submit
SECONDS=0

# Run every step in one Spark session; a non-zero exit means a step failed
RESULT=0
echo "[$(date -u +%H:%M:%S)] run_pipeline --dataset $DATASET ${MONTH_ARGS[*]}"
if ! spark-submit --py-files "$JOBS/common.py" "$JOBS/run_pipeline.py" --dataset "$DATASET" \
    "${MONTH_ARGS[@]}" --log-dir "$LOG_DIR" >"$LOG_DIR/pipeline.log" 2>&1; then
  RESULT=1
fi

# The event log of this run ("-" if Spark never started)
APP=$(newest_event_log)
if [[ -z "$APP" || "$APP" == "$APP_BEFORE" ]]; then
  APP="-"
fi

# The summary: one row per step from steps.tsv (a skipped step has no Spark app), the time
# outside the steps (Spark start-up and shutdown), and the total
print_summary() {
  local step_total=0
  {
    echo "Run $RUN_ID  dataset=$DATASET  month=${MONTH:-all}"
    echo "Command: bash /home/jovyan/work/scripts/rebuild.sh $ARGS"
    printf '%-4s %-26s %-8s %8s  %s\n' "#" "step" "result" "seconds" "spark_app"
    if [[ -f "$LOG_DIR/steps.tsv" ]]; then
      while IFS=$'\t' read -r number name result seconds; do
        local app="$APP"
        [[ "$result" == SKIPPED ]] && app="-"
        printf '%-4s %-26s %-8s %8s  %s\n' "$number" "$name" "$result" "$seconds" "$app"
        step_total=$((step_total + seconds))
      done <"$LOG_DIR/steps.tsv"
    fi
    echo "Outside the steps (Spark start-up and shutdown): $((SECONDS - step_total)) s"
    echo "Total: ${SECONDS} s   Logs: $LOG_DIR"
  } | tee "$LOG_DIR/summary.txt"
}
print_summary

# On failure: show the end of the run's log, then stop with exit code 1
if [[ "$RESULT" -ne 0 ]]; then
  echo "Last lines of $LOG_DIR/pipeline.log:" >&2
  tail -n 20 "$LOG_DIR/pipeline.log" >&2
  exit 1
fi
