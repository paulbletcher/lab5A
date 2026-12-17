# Stage analysis: screening_shuffle_stages

Read from the Spark event logs `baseline_run1=eventlog_v2_local-1797501030811`, `partitions64_run1=eventlog_v2_local-1797501218127`, `aqe_off_run1=eventlog_v2_local-1797501399972`.
Durations are stage wall time; task times are launch to finish; skew = max / median.
Record skew compares records read per task (input + shuffle). Stages that Spark
skipped (reused shuffle output) are not listed.

| app | job | stage | tasks | duration_s | input_mb | shuffle_read_mb | shuffle_write_mb | spill_memory_mb | spill_disk_mb | gc_s | task_s_median | task_s_p95 | task_s_max | time_skew | record_skew | operators |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| baseline_run1 | 0 | 0 | 4 | 1.9 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 1.56 | 1.84 | 1.84 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| baseline_run1 | 1 | 1 | 4 | 9.4 | 12.1 | 0.0 | 348.7 | 0.0 | 0.0 | 2.5 | 8.34 | 9.34 | 9.34 | 1.1 | 1.3 | Scan parquet  > WholeStageCodegen (1) > Exchange |
| baseline_run1 | 2 | 3 | 6 | 23.2 | 0.0 | 348.7 | 0.0 | 0.0 | 0.0 | 3.2 | 13.65 | 14.7 | 14.7 | 1.1 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > Window > WholeStageCodegen (3) > AdaptiveSparkPlan |
| baseline_run1 | 3 | 5 | 6 | 4.8 | 332.5 | 0.0 | 315.1 | 0.0 | 0.0 | 0.3 | 3.35 | 3.46 | 3.46 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > Window > WholeStageCodegen (3) > AdaptiveSparkPlan > InMemoryTableScan > WholeStageCodegen (1) > Exchange |
| baseline_run1 | 4 | 8 | 5 | 8.2 | 0.0 | 315.1 | 0.0 | 0.0 | 0.0 | 1.1 | 7.06 | 7.6 | 7.6 | 1.1 | 1.1 | AQEShuffleRead |
| baseline_run1 | 5 | 10 | 6 | 0.1 | 332.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.08 | 0.08 | 1.1 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > Window > WholeStageCodegen (3) > AdaptiveSparkPlan > InMemoryTableScan > WholeStageCodegen (1) > Exchange |
| baseline_run1 | 6 | 13 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 |  | AQEShuffleRead |
| baseline_run1 | 7 | 15 | 6 | 1.0 | 332.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.67 | 0.69 | 0.69 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > Window > WholeStageCodegen (3) > AdaptiveSparkPlan > InMemoryTableScan > Exchange |
| baseline_run1 | 8 | 16 | 7 | 2.2 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.7 | 1.11 | 1.11 | 1.6 | 1.1 | BatchScan lake.kloudkart.events > WholeStageCodegen (1) > Exchange |
| baseline_run1 | 9 | 20 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.13 | 0.13 | 0.13 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| baseline_run1 | 10 | 24 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.03 | 0.03 | 0.03 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| baseline_run1 | 11 | 29 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > mapPartitionsInternal |
| baseline_run1 | 12 | 30 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.12 | 0.12 | 0.12 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| baseline_run1 | 13 | 31 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.1 | 0.1 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| partitions64_run1 | 0 | 0 | 4 | 1.9 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 1.5 | 1.73 | 1.73 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| partitions64_run1 | 1 | 1 | 4 | 9.0 | 12.1 | 0.0 | 347.5 | 0.0 | 0.0 | 1.7 | 8.05 | 9.0 | 9.0 | 1.1 | 1.3 | Scan parquet  > WholeStageCodegen (1) > Exchange |
| partitions64_run1 | 2 | 3 | 6 | 19.1 | 0.0 | 347.5 | 0.0 | 0.0 | 0.0 | 3.2 | 12.31 | 12.53 | 12.53 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > Window > WholeStageCodegen (3) > AdaptiveSparkPlan |
| partitions64_run1 | 3 | 5 | 6 | 4.0 | 332.2 | 0.0 | 315.1 | 0.0 | 0.0 | 0.1 | 2.62 | 2.8 | 2.8 | 1.1 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > Window > WholeStageCodegen (3) > AdaptiveSparkPlan > InMemoryTableScan > WholeStageCodegen (1) > Exchange |
| partitions64_run1 | 4 | 8 | 5 | 7.2 | 0.0 | 315.1 | 0.0 | 0.0 | 0.0 | 1.3 | 6.4 | 6.56 | 6.56 | 1.0 | 1.0 | AQEShuffleRead |
| partitions64_run1 | 5 | 10 | 6 | 0.1 | 332.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.07 | 0.08 | 0.08 | 1.1 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > Window > WholeStageCodegen (3) > AdaptiveSparkPlan > InMemoryTableScan > WholeStageCodegen (1) > Exchange |
| partitions64_run1 | 6 | 13 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.02 | 0.02 | 0.02 | 1.0 |  | AQEShuffleRead |
| partitions64_run1 | 7 | 15 | 6 | 1.3 | 332.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.89 | 1.0 | 1.0 | 1.1 | 1.0 | AQEShuffleRead > WholeStageCodegen (2) > Window > WholeStageCodegen (3) > AdaptiveSparkPlan > InMemoryTableScan > Exchange |
| partitions64_run1 | 8 | 16 | 7 | 2.3 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.57 | 1.19 | 1.19 | 2.1 | 1.2 | BatchScan lake.kloudkart.events > WholeStageCodegen (1) > Exchange |
| partitions64_run1 | 9 | 20 | 1 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.14 | 0.14 | 0.14 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| partitions64_run1 | 10 | 24 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | AQEShuffleRead > WholeStageCodegen (3) > WholeStageCodegen (4) > WholeStageCodegen (5) > Exchange |
| partitions64_run1 | 11 | 29 | 1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.01 | 0.01 | 0.01 | 1.0 | 1.0 | AQEShuffleRead > mapPartitionsInternal |
| partitions64_run1 | 12 | 30 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.11 | 0.11 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| partitions64_run1 | 13 | 31 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.11 | 0.11 | 0.11 | 1.0 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| aqe_off_run1 | 0 | 0 | 4 | 1.9 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 1.48 | 1.84 | 1.84 | 1.2 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| aqe_off_run1 | 1 | 1 | 4 | 11.2 | 12.1 | 0.0 | 348.7 | 0.0 | 0.0 | 3.3 | 10.16 | 11.19 | 11.19 | 1.1 | 1.3 | Scan parquet  > WholeStageCodegen (1) > Exchange |
| aqe_off_run1 | 1 | 2 | 200 | 24.2 | 0.0 | 348.7 | 321.0 | 0.0 | 0.0 | 5.7 | 0.42 | 0.88 | 1.82 | 4.3 | 1.0 | Exchange > WholeStageCodegen (2) > Window > WholeStageCodegen (3) > InMemoryTableScan > WholeStageCodegen (1) |
| aqe_off_run1 | 1 | 3 | 200 | 8.0 | 0.0 | 321.0 | 0.0 | 0.0 | 0.0 | 1.0 | 0.03 | 1.11 | 2.0 | 74.2 |  | Exchange |
| aqe_off_run1 | 2 | 5 | 200 | 1.2 | 350.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.03 | 0.05 | 0.08 | 3.1 | 1.0 | Exchange > WholeStageCodegen (2) > Window > WholeStageCodegen (3) > InMemoryTableScan > WholeStageCodegen (1) |
| aqe_off_run1 | 2 | 6 | 200 | 1.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.03 | 0.04 | 0.04 | 1.6 |  | Exchange |
| aqe_off_run1 | 3 | 7 | 7 | 1.5 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.79 | 1.0 | 1.0 | 1.3 | 1.1 | BatchScan lake.kloudkart.events > WholeStageCodegen (3) > Exchange |
| aqe_off_run1 | 3 | 9 | 200 | 3.5 | 350.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.3 | 0.04 | 0.09 | 0.28 | 7.4 | 1.0 | Exchange > WholeStageCodegen (2) > Window > WholeStageCodegen (3) > InMemoryTableScan > WholeStageCodegen (1) |
| aqe_off_run1 | 3 | 10 | 200 | 1.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.03 | 0.05 | 0.14 | 4.7 |  | Exchange > WholeStageCodegen (2) > WholeStageCodegen (4) > WholeStageCodegen (5) |
| aqe_off_run1 | 4 | 14 | 200 | 1.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.03 | 0.05 | 0.06 | 1.8 |  | Exchange > WholeStageCodegen (2) > WholeStageCodegen (4) > WholeStageCodegen (5) |
| aqe_off_run1 | 4 | 15 | 1 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.04 | 0.04 | 0.04 | 1.0 | 1.0 | Exchange > WholeStageCodegen (6) > mapPartitionsInternal |
| aqe_off_run1 | 5 | 16 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.09 | 0.1 | 0.1 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |
| aqe_off_run1 | 6 | 17 | 4 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.11 | 0.11 | 1.1 |  | parallelize > PythonRDD > mapPartitions > map > WholeStageCodegen (1) |

## Settings recorded at application start

| setting | baseline_run1 | partitions64_run1 | aqe_off_run1 |
|---|---|---|---|
| spark.sql.shuffle.partitions | (default) | 64 | (default) |
| spark.sql.adaptive.enabled | (default) | (default) | false |
| spark.sql.adaptive.coalescePartitions.enabled | (default) | (default) | (default) |
| spark.sql.adaptive.coalescePartitions.minPartitionSize | (default) | (default) | (default) |
| spark.sql.adaptive.advisoryPartitionSizeInBytes | (default) | (default) | (default) |
| spark.sql.adaptive.skewJoin.enabled | (default) | (default) | (default) |
| spark.sql.files.maxPartitionBytes | (default) | (default) | (default) |
| spark.sql.files.openCostInBytes | (default) | (default) | (default) |
| spark.sql.sources.parallelPartitionDiscovery.threshold | 100000 | 100000 | 100000 |
| spark.sql.autoBroadcastJoinThreshold | (default) | (default) | (default) |
| spark.driver.memory | 4g | 4g | 4g |
| spark.master | local[*] | local[*] | local[*] |
| spark.default.parallelism | (default) | (default) | (default) |

(default) = not set anywhere, so Spark's built-in default applies.
