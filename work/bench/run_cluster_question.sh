#!/usr/bin/env bash
# Run the cluster question on the host (Git Bash or any POSIX shell next to docker compose).
#
#   work/bench/run_cluster_question.sh DATASET COPIES "RUNS" "SETTINGS" ["NOTE"]
#   e.g. work/bench/run_cluster_question.sh dev 1 "warmup 1 2 3" "curated spark duckdb4 laptop"
#   NOTE (optional) is stored with every row of this call, e.g. why there is no warm-up.
#
# Settings:
#   curated  Spark counts the curated events table (reference fingerprint; copies 1 only)
#   spark    Spark local mode in the spark container (4 CPU / 6 GB), Spark defaults
#   spark_tuned  as spark, with only spark.sql.sources.parallelPartitionDiscovery.threshold=100000
#            (the 9,000+ file paths are listed on the driver, not by a Spark job of one task each)
#   duckdb4  DuckDB in the spark container: 4 threads, memory limit 5GB
#   laptop   DuckDB in the pandas "analyst laptop" container (2 CPU / 2 GB): 2 threads, 1.5GB
# DuckDB spills to /tmp/duckdb_spill inside its container (not the slow Windows bind mount).
# Runs are interleaved: the first run name for every setting, then the second, and so on.
# Every run appends one row to work/evidence/phase4/cluster_question_DATASET.csv (measure.py);
# a run whose container died before measure.py could write is recorded here instead. The summary
# table goes to work/evidence/phase4/cluster_question_DATASET.log. Run nothing else meanwhile.
set -o pipefail
export MSYS_NO_PATHCONV=1

DATASET=$1; COPIES=$2; RUNS=$3; SETTINGS=$4; NOTE=${5:-}
[ -n "$SETTINGS" ] || { echo "usage: $0 DATASET COPIES \"RUNS\" \"SETTINGS\""; exit 2; }
cd "$(dirname "$0")/../.." || exit 2

W=/home/jovyan/work
CSV=work/evidence/phase4/cluster_question_$DATASET.csv
PYLIB=$W/tmp/pylib
SPARK_ARGS="--py-files $W/jobs/common.py,$W/bench/question.py $W/bench/same_question_spark.py"
DUCK="python $W/bench/same_question_duckdb.py --dataset $DATASET --copies $COPIES"

run_one() {   # setting run
    local setting=$1 run=$2 engine before t0 code
    local measure="python $W/bench/measure.py --dataset $DATASET --copies $COPIES --run $run --note"
    before=$(cat "$CSV" 2>/dev/null | wc -l)
    t0=$(date +%s.%N)
    case $setting in
        curated) engine=curated
            [ "$COPIES" = 1 ] || { echo "curated answers copies 1 only"; return; }
            docker compose exec -T spark $measure "$NOTE" --setting curated --engine curated -- \
                spark-submit $SPARK_ARGS --dataset "$DATASET" --copies 1 --source curated ;;
        spark) engine=spark
            docker compose exec -T spark $measure "$NOTE" --setting spark_local4_6g --engine spark -- \
                spark-submit $SPARK_ARGS --dataset "$DATASET" --copies "$COPIES" ;;
        spark_tuned) engine=spark
            docker compose exec -T spark $measure "$NOTE" --setting spark_tuned --engine spark -- \
                spark-submit --conf spark.sql.sources.parallelPartitionDiscovery.threshold=100000 \
                $SPARK_ARGS --dataset "$DATASET" --copies "$COPIES" ;;
        duckdb4) engine=duckdb
            docker compose exec -T -e PYTHONPATH=$PYLIB spark $measure "$NOTE" --setting duckdb_4t_5g --engine duckdb -- \
                $DUCK --threads 4 --memory-limit 5GB --temp-dir /tmp/duckdb_spill ;;
        laptop) engine=duckdb
            docker compose --profile baseline run --rm -T -e PYTHONPATH=$PYLIB --entrypoint python pandas \
                $W/bench/measure.py --dataset "$DATASET" --copies "$COPIES" --run "$run" --note "$NOTE" \
                --setting laptop_duckdb_2t_1.5g --engine duckdb -- \
                $DUCK --threads 2 --memory-limit 1.5GB --temp-dir /tmp/duckdb_spill ;;
        *) echo "unknown setting $setting"; exit 2 ;;
    esac
    code=$?
    # The container itself was killed before measure.py wrote its row: record it from here
    if [ "$(cat "$CSV" 2>/dev/null | wc -l)" -eq "$before" ]; then
        [ -s "$CSV" ] || echo "dataset,engine,setting,copies,run,started_utc,wall_s,query_s,exit_code,peak_tree_rss_mb,peak_container_anon_mb,container_limit_mb,result_rows,events,fingerprint,versions,event_log,note" > "$CSV"
        echo "$DATASET,$engine,$setting,$COPIES,$run,$(date -u +%Y-%m-%dT%H:%M:%SZ),$(awk -v a="$t0" -v b="$(date +%s.%N)" 'BEGIN { printf "%.2f", b - a }'),,$code,,,,,,,,,container killed before measure.py wrote: $NOTE" >> "$CSV"
        echo "$setting $run: container exited $code before measure.py recorded the run"
    fi
}

for run in $RUNS; do
    for setting in $SETTINGS; do
        run_one "$setting" "$run"
    done
done

docker compose exec -T spark python $W/bench/summarize.py --dataset "$DATASET" \
    | tee "work/evidence/phase4/cluster_question_$DATASET.log"
