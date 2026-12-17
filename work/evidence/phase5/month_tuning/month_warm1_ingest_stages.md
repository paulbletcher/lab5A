# Stage analysis: month_warm1_ingest_stages

Read from the Spark event logs `events=eventlog_v2_local-1797464791222`, `orders=eventlog_v2_local-1797464853049`.
Durations are stage wall time; task times are launch to finish; skew = max / median.
Record skew compares records read per task (input + shuffle). Stages that Spark
skipped (reused shuffle output) are not listed.

| app | job | stage | tasks | duration_s | input_mb | shuffle_read_mb | shuffle_write_mb | spill_memory_mb | spill_disk_mb | gc_s | task_s_median | task_s_p95 | task_s_max | time_skew | record_skew | operators |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| events | 0 | 0 | 4 | 1.6 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 1.33 | 1.56 | 1.56 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| events | 1 | 1 | 4 | 9.3 | 12.1 | 0.0 | 348.7 | 0.0 | 0.0 | 1.8 | 8.45 | 9.3 | 9.3 | 1.1 | 1.3 | Scan parquet  > WholeStageCodegen (1) > Exchange |
| events | 2 | 3 | 6 | 20.1 | 0.0 | 348.7 | 0.0 | 0.0 | 0.0 | 3.3 | 13.23 | 13.79 | 13.79 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > Window > WholeStageCodegen (3) > AdaptiveSparkPlan |
| events | 3 | 5 | 6 | 4.6 | 332.5 | 0.0 | 315.1 | 0.0 | 0.0 | 0.3 | 3.25 | 3.64 | 3.64 | 1.1 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > Window > WholeStageCodegen (3) > AdaptiveSparkPlan > InMemoryTableScan > WholeStageCodegen (1) > Exchange |
| events | 4 | 8 | 5 | 7.4 | 0.0 | 315.1 | 0.0 | 0.0 | 0.0 | 1.5 | 6.13 | 6.57 | 6.57 | 1.1 | 1.1 | AQEShuffleRead |
| events | 5 | 10 | 6 | 0.1 | 332.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.07 | 0.07 | 1.1 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > Window > WholeStageCodegen (3) > AdaptiveSparkPlan > InMemoryTableScan > WholeStageCodegen (1) > Exchange |
| events | 6 | 13 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 |  | AQEShuffleRead |
| events | 7 | 15 | 6 | 1.7 | 332.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 1.24 | 1.4 | 1.4 | 1.1 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > Window > WholeStageCodegen (3) > AdaptiveSparkPlan > InMemoryTableScan > Exchange |
| events | 8 | 16 | 7 | 2.8 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.75 | 1.16 | 1.16 | 1.5 | 1.1 | BatchScan lake.kloudkart.events > WholeStageCodegen (1) > Exchange |
| events | 9 | 20 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| events | 10 | 24 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| events | 11 | 29 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > mapPartitionsInternal |
| events | 12 | 30 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.11 | 0.11 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| events | 13 | 31 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.1 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| orders | 0 | 0 | 4 | 1.7 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 1.34 | 1.58 | 1.58 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| orders | 1 | 1 | 8 | 2.7 | 2.2 | 0.0 | 1.9 | 0.0 | 0.0 | 0.6 | 1.3 | 2.22 | 2.22 | 1.7 | 1.1 | BatchScan lake.kloudkart.events > WholeStageCodegen (3) > Exchange |
| orders | 2 | 2 | 9 | 12.7 | 0.1 | 0.0 | 194.1 | 0.0 | 0.0 | 2.2 | 4.73 | 5.67 | 5.67 | 1.2 | 2.6 | Scan parquet  > WholeStageCodegen (1) > WholeStageCodegen (2) > Union > Exchange |
| orders | 3 | 4 | 1 | 9.6 | 0.0 | 1.9 | 0.0 | 0.0 | 0.0 | 0.0 | 0.54 | 0.54 | 0.54 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (4) > BroadcastExchange |
| orders | 4 | 6 | 5 | 10.0 | 0.0 | 194.1 | 0.0 | 0.0 | 0.0 | 1.1 | 9.72 | 9.86 | 9.86 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (5) > Window > WholeStageCodegen (6) > mapPartitionsInternal |
| orders | 5 | 8 | 5 | 0.2 | 15.9 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.12 | 0.13 | 0.13 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (5) > Window > WholeStageCodegen (6) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) > Exchange |
| orders | 6 | 10 | 5 | 0.3 | 15.9 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.27 | 0.28 | 0.28 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (5) > Window > WholeStageCodegen (6) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) > Exchange |
| orders | 7 | 13 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (2) > mapPartitionsInternal |
| orders | 8 | 14 | 5 | 1.2 | 0.1 | 0.0 | 5.0 | 0.0 | 0.0 | 0.1 | 1.07 | 1.18 | 1.18 | 1.1 | 1.2 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (1) > Exchange |
| orders | 9 | 16 | 4 | 0.4 | 0.0 | 5.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.42 | 0.43 | 0.43 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > Exchange |
| orders | 10 | 19 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 | 1.0 | Exchange > WholeStageCodegen (3) > mapPartitionsInternal |
| orders | 11 | 21 | 5 | 0.5 | 15.9 | 0.0 | 10.5 | 0.0 | 0.0 | 0.0 | 0.45 | 0.46 | 0.46 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (5) > Window > WholeStageCodegen (6) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) > Exchange |
| orders | 12 | 24 | 1 | 1.2 | 0.0 | 10.5 | 0.0 | 0.0 | 0.0 | 0.0 | 1.23 | 1.23 | 1.23 | 1.0 | 1.0 | AQEShuffleRead |
| orders | 13 | 26 | 5 | 0.1 | 15.9 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.06 | 0.06 | 0.06 | 1.1 | 1.0 | AQEShuffleRead > WholeStageCodegen (5) > Window > WholeStageCodegen (6) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (1) > Exchange |
| orders | 14 | 29 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 |  | AQEShuffleRead |
| orders | 15 | 30 | 8 | 1.1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.5 | 0.77 | 0.77 | 1.5 | 1.1 | BatchScan lake.kloudkart.order_lines > WholeStageCodegen (1) > Exchange |
| orders | 16 | 32 | 5 | 1.3 | 15.9 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.21 | 0.27 | 0.27 | 1.3 | 1.0 | AQEShuffleRead > WholeStageCodegen (5) > Window > WholeStageCodegen (6) > mapPartitionsInternal > InMemoryTableScan > WholeStageCodegen (2) > Exchange |
| orders | 17 | 36 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.09 | 0.09 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| orders | 18 | 40 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| orders | 19 | 45 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > mapPartitionsInternal |
| orders | 20 | 46 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.1 | 0.1 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| orders | 21 | 47 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.1 | 0.1 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |

## Settings recorded at application start

| setting | events | orders |
|---|---|---|
| spark.sql.shuffle.partitions | (default) | (default) |
| spark.sql.adaptive.enabled | (default) | (default) |
| spark.sql.adaptive.coalescePartitions.enabled | (default) | (default) |
| spark.sql.adaptive.coalescePartitions.minPartitionSize | (default) | (default) |
| spark.sql.adaptive.advisoryPartitionSizeInBytes | (default) | (default) |
| spark.sql.adaptive.skewJoin.enabled | (default) | (default) |
| spark.sql.files.maxPartitionBytes | (default) | (default) |
| spark.sql.files.openCostInBytes | (default) | (default) |
| spark.sql.sources.parallelPartitionDiscovery.threshold | 100000 | 100000 |
| spark.sql.autoBroadcastJoinThreshold | (default) | (default) |
| spark.driver.memory | 4g | 4g |
| spark.master | local[*] | local[*] |
| spark.default.parallelism | (default) | (default) |

(default) = not set anywhere, so Spark's built-in default applies.
