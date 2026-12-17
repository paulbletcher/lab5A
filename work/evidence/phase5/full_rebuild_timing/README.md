# Phase 5: full-rebuild timing on AC (history)

Command: `docker compose exec spark bash /home/jovyan/work/scripts/rebuild.sh history`, three runs in a
row on 2026-12-17 (UTC): cold (after `docker compose down`, `wsl --shutdown`, Docker Desktop restart,
`docker compose up -d`, done by hand just before 11:55), then warm1 and warm2. Nothing else ran.
This repeats the full-rebuild timing of `../month_tuning/` (1283, 1378 and 1163 s), which was taken partly
on battery (`../month_tuning/full_rebuild_stages.md`, `../month_tuning/power_events_2026-12-17.txt`).

| Run | File | Total s | ingest_events s | Battery before / after | Peak container memory |
|---|---|---|---|---|---|
| cold | `20261217T115640Z_history_full_cold.txt` | 1103 | 923 | 75 % / 79 % | 5.84 GiB of 6 GiB (97.3 %) |
| warm1 | `20261217T121506Z_history_full_warm1.txt` | 1073 | 885 | 79 % / 100 % | 5.71 GiB (95.1 %) |
| warm2 | `20261217T123302Z_history_full_warm2.txt` | 1084 | 897 | 100 % / 100 % | 5.74 GiB (95.6 %) |

Warm median (mean of the two warm runs, as in Phase 4): 1079 s; worst: 1103 s (cold). Target 1,200 s:
met. Phase 4 (`../../phase4/timing/*_history_tuned_*.txt`): warm median 1179 s, worst 1210 s.

Conditions, per run at the end of each file: on AC before and after every run; power plan Balanced
(381b4222-f694-41f0-9685-ff5bb260df2e), not changed; standby on AC 0 (never) before, during and after
(it was already 0); no Kernel-Power event 105 (power source), 42/107 (sleep, resume) or 506/507
(Modern Standby) in any run window, so no run was voided and none repeated. The timing driver's
keep-awake request (SetThreadExecutionState) did not start (a quoting error), so none was held; the
event check is what shows the machine stayed awake.

Memory: `docker stats --no-stream` for the container, one sample, then a 2 s pause (actual interval
3.6 s mean); raw samples in `work/logs/phase5_full_rebuild_timing/*_docker_stats.csv`. The usage is the
container's cgroup memory as Docker reports it, against the 6 GiB limit in docker-compose.yml.
CPU above 400 % (4 CPUs) appears in single samples (peak 444-495 %): Docker measures CPU over its
own short window, so single readings can exceed the quota.
