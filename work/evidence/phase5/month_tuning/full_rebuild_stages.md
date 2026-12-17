# ingest_events in full history rebuilds: Phase 4 against Phase 5

Stages of the ingest_events step only (pipeline apps: stages whose job was submitted between the
step's start and end lines in pipeline.log; the boundary seconds also catch a few tiny run_log
stages of the steps either side). Columns from stage_analysis.analyse. No memory columns: the
event logs hold no executor memory metrics (spark.eventLog.logStageExecutorMetrics is off) and
rebuild.sh does not sample container memory, so no run has a peak-memory figure.

## p4_warm1 (889 s, own app): `eventlog_v2_local-1797461870056`

| stage | tasks | duration_s | shuffle_read_mb | shuffle_write_mb | spill_disk_mb | gc_s | task_s_median | task_s_max | operators |
|---|---|---|---|---|---|---|---|---|---|
| 0 | 4 | 1.9 | 0.0 | 0.0 | 0.0 | 0.0 | 1.55 | 1.78 | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| 1 | 303 | 158.6 | 0.0 | 7865.9 | 0.0 | 28.0 | 0.43 | 30.01 | Scan parquet  > WholeStageCodegen (1) > WholeStageCodegen (2) > Union > Exchange |
| 3 | 200 | 353.9 | 7865.9 | 0.0 | 0.0 | 79.7 | 6.86 | 10.4 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan |
| 5 | 200 | 95.5 | 0.0 | 7477.1 | 0.0 | 10.4 | 1.78 | 4.6 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > In |
| 8 | 22 | 219.3 | 7477.1 | 0.0 | 0.0 | 129.3 | 40.18 | 45.27 | AQEShuffleRead |
| 10 | 200 | 5.4 | 0.0 | 0.0 | 0.0 | 0.9 | 0.12 | 0.29 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > In |
| 13 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | AQEShuffleRead |
| 15 | 200 | 15.4 | 0.0 | 0.3 | 0.0 | 7.3 | 0.29 | 0.77 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > In |
| 16 | 187 | 31.3 | 0.0 | 0.0 | 0.0 | 2.6 | 0.31 | 1.59 | BatchScan lake.kloudkart.events > WholeStageCodegen (1) > Exchange |
| 20 | 1 | 0.2 | 0.4 | 0.0 | 0.0 | 0.0 | 0.18 | 0.18 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > E |
| 24 | 1 | 0.1 | 0.4 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > E |
| 29 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | AQEShuffleRead > WholeStageCodegen (6) > mapPartitionsInternal |
| 30 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.15 | 0.17 | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| 31 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.08 | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |

## p5_proof (852 s, untimed): `eventlog_v2_local-1797499179769`

| stage | tasks | duration_s | shuffle_read_mb | shuffle_write_mb | spill_disk_mb | gc_s | task_s_median | task_s_max | operators |
|---|---|---|---|---|---|---|---|---|---|
| 53 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.12 | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| 54 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.1 | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| 55 | 303 | 154.6 | 0.0 | 7865.9 | 0.0 | 31.4 | 0.43 | 30.23 | Scan parquet  > WholeStageCodegen (1) > WholeStageCodegen (2) > Union > Exchange |
| 57 | 200 | 356.5 | 7865.9 | 0.0 | 0.0 | 86.9 | 7.02 | 9.7 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan |
| 59 | 200 | 88.3 | 0.0 | 7477.4 | 0.0 | 9.7 | 1.62 | 4.57 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > In |
| 62 | 22 | 205.1 | 7477.4 | 0.0 | 0.0 | 127.6 | 37.53 | 39.9 | AQEShuffleRead |
| 64 | 200 | 5.7 | 0.0 | 0.0 | 0.0 | 0.9 | 0.12 | 0.36 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > In |
| 67 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | AQEShuffleRead |
| 69 | 200 | 16.0 | 0.0 | 0.3 | 0.0 | 8.9 | 0.29 | 0.68 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > In |
| 70 | 187 | 33.2 | 0.0 | 0.0 | 0.0 | 3.3 | 0.33 | 1.13 | BatchScan lake.kloudkart.events > WholeStageCodegen (1) > Exchange |
| 74 | 1 | 0.2 | 0.4 | 0.0 | 0.0 | 0.0 | 0.18 | 0.18 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > E |
| 78 | 1 | 0.1 | 0.4 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > E |
| 83 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | AQEShuffleRead > WholeStageCodegen (6) > mapPartitionsInternal |
| 84 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.16 | 0.16 | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| 85 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.09 | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |

## p5_warm2 (969 s, fastest timed): `eventlog_v2_local-1797505164429`

| stage | tasks | duration_s | shuffle_read_mb | shuffle_write_mb | spill_disk_mb | gc_s | task_s_median | task_s_max | operators |
|---|---|---|---|---|---|---|---|---|---|
| 53 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.13 | 0.14 | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| 54 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.1 | 0.16 | 0.16 | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| 55 | 303 | 177.9 | 0.0 | 7865.9 | 0.0 | 36.0 | 0.51 | 29.95 | Scan parquet  > WholeStageCodegen (1) > WholeStageCodegen (2) > Union > Exchange |
| 57 | 200 | 411.3 | 7865.9 | 0.0 | 0.0 | 104.3 | 7.91 | 11.11 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan |
| 59 | 200 | 89.5 | 0.0 | 7477.2 | 0.0 | 12.9 | 1.71 | 3.63 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > In |
| 62 | 22 | 238.7 | 7477.2 | 0.0 | 0.0 | 145.5 | 43.59 | 49.89 | AQEShuffleRead |
| 64 | 200 | 6.6 | 0.0 | 0.0 | 0.0 | 1.2 | 0.14 | 0.51 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > In |
| 67 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | AQEShuffleRead |
| 69 | 200 | 16.9 | 0.0 | 0.3 | 0.0 | 9.3 | 0.33 | 0.57 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > In |
| 70 | 187 | 36.0 | 0.0 | 0.0 | 0.0 | 3.1 | 0.38 | 1.72 | BatchScan lake.kloudkart.events > WholeStageCodegen (1) > Exchange |
| 74 | 1 | 0.2 | 0.4 | 0.0 | 0.0 | 0.0 | 0.23 | 0.23 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > E |
| 78 | 1 | 0.1 | 0.4 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > E |
| 83 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | AQEShuffleRead > WholeStageCodegen (6) > mapPartitionsInternal |
| 84 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.2 | 0.21 | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| 85 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.09 | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| 86 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.1 | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |

## p5_warm1 (1126 s, slowest timed): `eventlog_v2_local-1797503786417`

| stage | tasks | duration_s | shuffle_read_mb | shuffle_write_mb | spill_disk_mb | gc_s | task_s_median | task_s_max | operators |
|---|---|---|---|---|---|---|---|---|---|
| 51 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| 52 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.14 | 0.17 | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| 53 | 4 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.13 | 0.14 | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| 54 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.12 | 0.12 | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| 55 | 303 | 197.7 | 0.0 | 7865.9 | 0.0 | 36.5 | 0.51 | 37.17 | Scan parquet  > WholeStageCodegen (1) > WholeStageCodegen (2) > Union > Exchange |
| 57 | 200 | 440.6 | 7865.9 | 0.0 | 0.0 | 104.3 | 8.33 | 18.08 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan |
| 59 | 200 | 94.3 | 0.0 | 7480.8 | 0.0 | 12.0 | 1.75 | 5.35 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > In |
| 62 | 22 | 328.5 | 7480.8 | 0.0 | 0.0 | 175.9 | 60.67 | 66.55 | AQEShuffleRead |
| 64 | 200 | 7.4 | 0.0 | 0.0 | 0.0 | 1.0 | 0.14 | 0.88 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > In |
| 67 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | AQEShuffleRead |
| 69 | 200 | 46.0 | 0.0 | 0.3 | 0.0 | 10.3 | 0.34 | 3.21 | Exchange > WholeStageCodegen (3) > Window > WholeStageCodegen (4) > AdaptiveSparkPlan > In |
| 70 | 187 | 27.6 | 0.0 | 0.0 | 0.0 | 3.8 | 0.46 | 1.7 | BatchScan lake.kloudkart.events > WholeStageCodegen (1) > Exchange |
| 74 | 1 | 0.5 | 0.4 | 0.0 | 0.0 | 0.0 | 0.44 | 0.44 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > E |
| 78 | 1 | 0.1 | 0.4 | 0.0 | 0.0 | 0.0 | 0.08 | 0.08 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > E |
| 83 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.05 | 0.05 | AQEShuffleRead > WholeStageCodegen (6) > mapPartitionsInternal |
| 84 | 4 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.23 | 0.25 | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| 85 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.08 | 0.1 | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| 86 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.12 | 0.12 | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |

## Summary per run

| run | stages | sum of stage s | task GC s |
|---|---|---|---|
| p4_warm1 (889 s, own app) | 14 | 882.0 | 258.2 |
| p5_proof (852 s, untimed) | 15 | 860.2 | 268.7 |
| p5_warm2 (969 s, fastest timed) | 16 | 978.0 | 312.4 |
| p5_warm1 (1126 s, slowest timed) | 18 | 1143.8 | 343.8 |

## The six work stages side by side: seconds (task GC seconds)

| stage | p4_warm1 (889 s, own app) | p5_proof (852 s, untimed) | p5_warm2 (969 s, fastest timed) | p5_warm1 (1126 s, slowest timed) |
|---|---|---|---|---|
| raw scan + shuffle write | 158.6 (28.0) | 154.6 (31.4) | 177.9 (36.0) | 197.7 (36.5) |
| dedupe window + cache | 353.9 (79.7) | 356.5 (86.9) | 411.3 (104.3) | 440.6 (104.3) |
| cache read + distribution shuffle | 95.5 (10.4) | 88.3 (9.7) | 89.5 (12.9) | 94.3 (12.0) |
| write data files | 219.3 (129.3) | 205.1 (127.6) | 238.7 (145.5) | 328.5 (175.9) |
| reconcile window | 15.4 (7.3) | 16.0 (8.9) | 16.9 (9.3) | 46.0 (10.3) |
| reconcile scan of events | 31.3 (2.6) | 33.2 (3.3) | 36.0 (3.1) | 27.6 (3.8) |

## Power during the runs (Windows System log, Microsoft-Windows-Kernel-Power, host clock UTC)

Event 105 'Power source change': 2026-12-17 10:24:15 AcOnline=false (battery 22,697 of 25,319 mWh);
2026-12-17 10:59:11 AcOnline=true (battery 7,490 mWh). Full list: power_events_2026-12-17.txt.

| run | ran (UTC) | power |
|---|---|---|
| p4_warm1 | 2026-12-16 22:56:57-23:16:26 | AC (no power-source change); Modern Standby entered 23:14:39, left 23:15:23 (corrected 17 Dec: first written as no power event) |
| p5_proof | 2026-12-17 09:19:36-09:36:35 | AC; Modern Standby entered 09:23:27, left 09:24:33 (untimed run) |
| p5_cold | 10:14:55-10:36:18 | AC until 10:24:15, then battery |
| p5_warm1 | 10:36:19-10:59:17 | battery the whole run (AC back at 10:59:11, 6 s before the end) |
| p5_warm2 | 10:59:18-11:18:41 | AC (battery charging from about 30 %) |
| Phase 5 month timing | 10:03:56-10:12:08 | AC |
