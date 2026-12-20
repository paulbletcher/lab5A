# Kloud Kart curated history (Module 5A lab)

Kloud Kart's analyst, Adwoa, measures promotions with a Pandas script that runs out of memory on her
2 GB laptop and gets several numbers wrong. This project rebuilds two years of Kloud Kart's raw
exports (107.5 million clickstream events, 5.1 million order lines and Finance's correction list)
into curated Apache Iceberg tables with Spark on one machine, applies the corrections with a before
and after view, and reports what each of the 74 promotions did. It also answers the owner, Nana:
whether Kloud Kart needs a cluster (no), and whether a full rebuild fits in 20 minutes and one month
in 3 minutes.

Everything runs in Docker on one machine: a JupyterLab and Spark 4.1 container (4 CPUs / 6 GB) with
the Iceberg catalog `lake`, and a 2 CPU / 2 GB "laptop" container for the Pandas baseline.

## Deliverables

| Deliverable | What it is |
|---|---|
| [work/client_memo.md](work/client_memo.md) | Memo to Nana: what the promotions did, what was built, what to buy |
| [work/data_findings.md](work/data_findings.md) | Every data problem found, ranked by risk, with the reconciliation and what was done |
| [work/runtime_report.md](work/runtime_report.md) | Timings against the targets, the Pandas baseline, tuning and file layout before and after |
| [work/improvement.md](work/improvement.md) | The improvement beyond the brief: month refresh of the promotion figures |
| [work/runbooks/recovery.md](work/runbooks/recovery.md) | Recovery runbook: failed runs, one-month reruns, rollbacks, schema changes, maintenance |
| [ADR-001](work/decisions/ADR-001-single-machine-no-cluster.md) | One machine with Spark, no cluster |
| [ADR-002](work/decisions/ADR-002-table-layout.md) | Events by day, order lines by month, zstd, default file size |
| [ADR-003](work/decisions/ADR-003-duplicates-and-corrections.md) | Duplicates, re-exports and Finance's corrections |
| [ADR-004](work/decisions/ADR-004-uneven-work.md) | Uneven work across tasks |
| [ADR-005](work/decisions/ADR-005-baseline-and-revenue.md) | Promotion baseline and what counts as revenue |
| [ADR-006](work/decisions/ADR-006-app-time-correction.md) | The one-hour app order time correction |
| [work/docs/analyst_script_review.md](work/docs/analyst_script_review.md) | Why Adwoa's script runs out of memory and where its numbers go wrong |
| [work/docs/phase2_build_report.md](work/docs/phase2_build_report.md) | Build report of the batch pipeline (Phase 2) |
| [work/postmortems/](work/postmortems/) | Empty: the failure drills have not happened yet |

## Run order

Run every command from the repository root.

Prerequisites: Docker Desktop with about 8 GB of memory for Docker (the Spark container is limited
to 6 GB and the Pandas "laptop" container to 2 GB).

1. Set up once. Copy [.env.example](.env.example) to `.env` and set `COHORT` and `JUPYTER_TOKEN`
   (`.env` is never committed). Then start the containers:

   ```bash
   docker compose up -d
   ```

2. Generate the exports once, inside the container. The raw exports in `/home/jovyan/data` are
   evidence: nothing in this project writes to them.

   ```bash
   docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/dev --scale 0.02'
   docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort "$COHORT" --out /home/jovyan/data/history'
   ```

3. Full rebuild of every curated table, in the one correct order and in one Spark session:

   ```bash
   docker compose exec spark bash /home/jovyan/work/scripts/rebuild.sh dev        # 2% copy, about 3 minutes
   docker compose exec spark bash /home/jovyan/work/scripts/rebuild.sh history    # full history, about 18 minutes
   ```

4. One month, after a full rebuild of the same dataset (a month run skips the table changes, so a new
   or rebuilt namespace needs a full rebuild first):

   ```bash
   docker compose exec spark bash /home/jovyan/work/scripts/rebuild.sh history 2026-02
   ```

5. Query the tables. Open JupyterLab at http://127.0.0.1:8888 (the token is `JUPYTER_TOKEN` in `.env`),
   or use Spark SQL from the shell:

   ```bash
   docker compose exec spark spark-sql
   ```

   The tables are `lake.kloudkart.<table>` (history) and `lake.kloudkart_dev.<table>` (dev copy).
   For example, the five promotions with the highest revenue lift on the dev copy:

   ```sql
   SELECT promo_code, starts_at, promo_revenue_net, baseline_revenue_net, lift_ratio_revenue_net
   FROM lake.kloudkart_dev.promo_performance
   ORDER BY lift_ratio_revenue_net DESC
   LIMIT 5;
   ```

   While a Spark session runs, its UI is at http://127.0.0.1:4040. Finished runs are in the history
   server: start it with `docker compose --profile history up -d spark-history`, then open
   http://127.0.0.1:18080.

6. Stop the containers when done. This keeps the data volumes:

   ```bash
   docker compose down
   ```

   `docker compose down -v` also deletes the volumes `kk-data` and `kk-lake`: the generated exports
   and every curated table are lost and steps 2 and 3 must be run again.

Each run writes `work/logs/<run>/summary.txt` with every step's result and seconds; every step must
read `OK`. Recovery and single-job commands are in [the runbook](work/runbooks/recovery.md).

## What each folder holds

| Path | What it holds |
|---|---|
| [docker-compose.yml](docker-compose.yml), [spark-defaults.conf](spark-defaults.conf) | The containers and their pinned limits; Iceberg and the `lake` catalog |
| [generate_history.py](generate_history.py) | Generator of the raw exports (run as in step 2) |
| [analyst_promo_report.py](analyst_promo_report.py) | Adwoa's Pandas script, unchanged (the baseline) |
| [work/jobs/](work/jobs/) | The Spark jobs: `run_pipeline.py` runs them in order; each also runs alone with `spark-submit` |
| [work/scripts/](work/scripts/) | `rebuild.sh` (the pipeline) and `run_baseline.ps1` (the Pandas baseline) |
| [work/bench/](work/bench/) | Measuring tools: the cluster comparison, screening runs, stage analysis of Spark event logs |
| [work/notebooks/](work/notebooks/) | Profiling of the dev copy and the history (Phase 1) and promotion exploration |
| [work/evidence/](work/evidence/) | Logs, CSVs and timing summaries behind every number, one folder per phase |
| [work/decisions/](work/decisions/) | Architecture decision records ADR-001 to ADR-006 |
| [work/docs/](work/docs/) | The analyst script review and the Phase 2 build report |
| [work/runbooks/](work/runbooks/) | The recovery runbook |
| [work/postmortems/](work/postmortems/) | Postmortems of the failure drills (none yet) |
| [work/baseline_report.csv](work/baseline_report.csv) | The output of Adwoa's script on the dev copy |

Not in git: `.env`, `work/logs/` (run logs) and `work/tmp/` (scratch). The generated data and the
Iceberg warehouse live in the Docker volumes `kk-data` and `kk-lake`, not in this folder.

The notebooks keep their outputs because they are the profiling evidence; the outputs were checked
and hold no tokens. Logs over 1 MB in `work/evidence/` are full run logs, kept as evidence.

Tested on: commit fee7de3, 20 December 2026; Intel Core i7-1165G7 (4 cores, 8 logical
processors), 15.7 GiB RAM, Windows 11 Business 10.0.26300, Docker 29.9.3 with 8 CPUs and 7.6 GiB
(`work/evidence/phase5/machine_spec.txt`).
