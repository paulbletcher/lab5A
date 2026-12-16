#!/usr/bin/env bash
# rebuild.sh: rebuild the Kloud Kart curated tables in the one correct order.
#
# Usage (from the repository root, on the host):
#   docker compose exec spark bash /home/jovyan/work/scripts/rebuild.sh <dev|history> [YYYY-MM]
#
# Full run: check_sources, evolve_tables, ingest_reference, ingest_events, ingest_orders,
#           apply_corrections, build_promo_performance, check_tables (status).
# Month run: the same, without ingest_reference; --month goes to events and orders only.
# Stops at the first failing step. Each step's log goes to work/logs/<run folder>/.

# Stop on any error, on unset variables, and on failures inside pipes
set -euo pipefail

# Fixed locations inside the container
JOBS=/home/jovyan/work/jobs
LOG_ROOT=/home/jovyan/work/logs

# Spark writes one event log per job here; the history server reads them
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

# Rows of the summary table, filled in as steps finish
SUMMARY=()
STEP_NO=0

# Print the summary table to the screen and save it to summary.txt
print_summary() {
  {
    echo "Run $RUN_ID  dataset=$DATASET  month=${MONTH:-all}"
    echo "Command: bash /home/jovyan/work/scripts/rebuild.sh $ARGS"
    printf '%-4s %-26s %-8s %8s  %s\n' "#" "step" "result" "seconds" "spark_app"
    printf '%s\n' "${SUMMARY[@]}"
    echo "Total: ${SECONDS} s   Logs: $LOG_DIR"
  } | tee "$LOG_DIR/summary.txt"
}

# Name of the newest Spark event log (empty if there is none)
newest_event_log() {
  ls -t "$EVENTS_DIR" 2>/dev/null | head -n 1 || true
}

# Run one job with spark-submit, time it, log it, and stop the script if it fails
run_step() {
  local name=$1
  shift
  STEP_NO=$((STEP_NO + 1))
  local log="$LOG_DIR/$(printf '%02d' "$STEP_NO")_${name}.log"
  local start=$SECONDS
  local result=OK
  echo "[$(date -u +%H:%M:%S)] step $STEP_NO: $name $*"

  # Remember the newest event log before the job, to spot the one this job creates
  local app_before app_after
  app_before=$(newest_event_log)

  # Run the job; any non-zero exit marks the step as failed
  if ! spark-submit --py-files "$JOBS/common.py" "$JOBS/$name.py" "$@" >"$log" 2>&1; then
    result=FAILED
  fi

  # The event log this job wrote ("-" if the job never got as far as starting Spark)
  app_after=$(newest_event_log)
  if [[ -z "$app_after" || "$app_after" == "$app_before" ]]; then
    app_after="-"
  fi

  # Add the step's row to the summary
  SUMMARY+=("$(printf '%-4s %-26s %-8s %8s  %s' "$STEP_NO" "$name" "$result" "$((SECONDS - start))" "$app_after")")

  # On failure: show the summary and the end of the step's log, then stop
  if [[ "$result" == FAILED ]]; then
    print_summary
    echo "Last lines of $log:" >&2
    tail -n 20 "$log" >&2
    exit 1
  fi
}

# Reset bash's built-in timer so the total covers only the steps
SECONDS=0

# The pipeline, in its one correct order
run_step check_sources --dataset "$DATASET"

# Bring the table definitions up to date (column, day partitions); a second run changes nothing
run_step evolve_tables --dataset "$DATASET"

if [[ -z "$MONTH" ]]; then
  run_step ingest_reference --dataset "$DATASET"
fi
run_step ingest_events --dataset "$DATASET" "${MONTH_ARGS[@]}"
run_step ingest_orders --dataset "$DATASET" "${MONTH_ARGS[@]}"
run_step apply_corrections --dataset "$DATASET"
run_step build_promo_performance --dataset "$DATASET"
run_step check_tables --dataset "$DATASET" --check status

# Everything passed: show the summary
print_summary